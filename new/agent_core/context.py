"""插件上下文端口：组合系统提示/绑定/技能贡献/ContextSourceProvider 为真实可消费 ContextPort。"""
from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from .contracts import (
    ContentRef, EventDraft, JsonValue, NodeRef, ProjectedMessage, TaskView, content_ref_to_dict,
    digest_bytes, digest_json, normalize_json,
)
from .context_sources import (
    ContextSourceConsumer, ContextSourceProvider, ContextSourceRequest,
)
from .errors import ContextIntegrityError, PluginContractError
from .events import MESSAGE_INSTRUCTION_SOURCES, MODEL_PURPOSES
from .plugins import HostPlugin, ModelBinding, ModelBindingContext, tool_schema_digest_from_plugin
from .policy import ContextRequest
from .projections import EventMessageProjector
from .session import ContextFrame
from .task_store import TaskStore

SystemProvider = Callable[[ContextRequest], Awaitable[str]]
BindingProvider = Callable[[ContextRequest], Awaitable[Mapping[str, JsonValue]]]
InstructionProvider = Callable[[ContextRequest], Awaitable["ContextInstruction | None"]]
ToolSchemaDigestProvider = Callable[[ContextRequest], str]


@dataclass(frozen=True)
class ContextInstruction:
    """节点初始/纠错 user 指令；只作为指令文本，不授予权限。"""

    message_id: str
    content_ref: ContentRef
    source: str = "runtime_instruction"

    def __post_init__(self) -> None:
        if type(self.message_id) is not str or not self.message_id:
            raise ContextIntegrityError("ContextInstruction.message_id 不能为空")
        if not isinstance(self.content_ref, ContentRef):
            raise ContextIntegrityError("ContextInstruction.content_ref 必须是 ContentRef")
        if self.source not in MESSAGE_INSTRUCTION_SOURCES:
            raise ContextIntegrityError(f"ContextInstruction.source 非法: {self.source!r}")


class PluginContextPort:
    """真实上下文端口：事件投影 + 插件 ContextSourceProvider + 可选指令/绑定/工具声明摘要。"""

    def __init__(self, store: TaskStore, *, plugin: HostPlugin | None = None,
                 system_provider: SystemProvider | None = None,
                 binding_provider: BindingProvider | None = None,
                 context_sources: ContextSourceProvider | None = None,
                 instruction_provider: InstructionProvider | None = None,
                 tool_schema_digest_provider: ToolSchemaDigestProvider | None = None,
                 projector: EventMessageProjector | None = None,
                 actor: Mapping[str, JsonValue] | None = None) -> None:
        self.store = store
        self.plugin = plugin
        self.system_provider = system_provider
        self.binding_provider = binding_provider
        if context_sources is None and plugin is not None:
            context_sources = plugin.context_sources()
        self.context_sources = context_sources
        self.instruction_provider = instruction_provider
        self.tool_schema_digest_provider = tool_schema_digest_provider
        self.projector = projector
        self.actor: dict[str, JsonValue] = dict(actor) if actor is not None else {
            "kind": "runtime", "id": "plugin-context"
        }

    async def _system_prompt(self, ctx: ContextRequest) -> str:
        if self.system_provider is None:
            return ""
        value = self.system_provider(ctx)
        if hasattr(value, "__await__"):
            value = await value
        if type(value) is not str:
            raise ContextIntegrityError("system_provider 必须返回字符串")
        return value

    async def _binding(self, ctx: ContextRequest) -> dict[str, JsonValue]:
        raw: Any
        if self.binding_provider is not None:
            raw = self.binding_provider(ctx)
            if hasattr(raw, "__await__"):
                raw = await raw
        elif self.plugin is not None:
            raw = self.plugin.model_binding(ModelBindingContext(
                task_id=ctx.task_id, node_id=ctx.node_id, purpose=ctx.purpose or "node_round"))
            if isinstance(raw, ModelBinding):
                raw = raw.binding
        else:
            raw = {}
        normalized = normalize_json(raw)
        if not isinstance(normalized, dict):
            raise ContextIntegrityError("模型绑定必须是 JSON 对象")
        return normalized

    def _tool_digest(self, ctx: ContextRequest, node_ref: NodeRef) -> str:
        if self.tool_schema_digest_provider is not None:
            value = self.tool_schema_digest_provider(ctx)
            if type(value) is not str:
                raise ContextIntegrityError("tool_schema_digest_provider 必须返回字符串")
            return value
        if self.plugin is not None:
            return tool_schema_digest_from_plugin(self.plugin, allowed_tools=node_ref.allowed_tools)
        return ""

    async def build(self, ctx: ContextRequest) -> ContextFrame:
        if not isinstance(ctx, ContextRequest):
            raise ContextIntegrityError("PluginContextPort.build 需要 ContextRequest")
        node_ref = ctx.node_ref
        if node_ref is None:
            raise ContextIntegrityError("PluginContextPort 需要 ContextRequest.node_ref")
        if node_ref.task_id != ctx.task_id or node_ref.node_id != ctx.node_id:
            raise ContextIntegrityError("ContextRequest 与 NodeRef 身份不一致")
        if (type(node_ref.branch_id) is not str or not node_ref.branch_id
                or node_ref.branch_id != ctx.branch_id):
            raise ContextIntegrityError("PluginContextPort 需要一致的 branch_id")
        if node_ref.visit != ctx.visit:
            raise ContextIntegrityError("ContextRequest 与 NodeRef visit 不一致")
        purpose = ctx.purpose or "node_round"
        if purpose not in MODEL_PURPOSES:
            raise ContextIntegrityError(f"未知模型用途: {purpose!r}")
        view: TaskView = ctx.view if ctx.view is not None else await self.store.load(ctx.task_id)
        if view.task_id != ctx.task_id:
            raise ContextIntegrityError("TaskView 与 ContextRequest 任务不一致")
        system_prompt = await self._system_prompt(ctx)
        system_digest = digest_bytes(system_prompt.encode("utf-8"))
        projector = self.projector or EventMessageProjector(system_prompt=system_prompt or None)
        projected = tuple(projector.project(view, node_id=ctx.node_id, visit=ctx.visit))
        source_request = ContextSourceRequest(
            task_id=ctx.task_id, node_ref=node_ref, view=view, projected_messages=projected,
            purpose=purpose, policy_decision_id=str(ctx.facts.get("policy_decision_id") or ""),
            facts=dict(ctx.facts),
        )
        consumer = ContextSourceConsumer(self.store, provider=self.context_sources,
                                         projector=projector, actor=self.actor)
        enrichment = await consumer.collect(source_request, provider=self.context_sources)
        messages: list[ProjectedMessage] = list(enrichment.messages)
        new_messages: list[EventDraft] = list(enrichment.new_messages)
        if self.instruction_provider is not None:
            instruction_raw = self.instruction_provider(ctx)
            if hasattr(instruction_raw, "__await__"):
                instruction_raw = await instruction_raw
            if instruction_raw is not None:
                if not isinstance(instruction_raw, ContextInstruction):
                    raise ContextIntegrityError("instruction_provider 必须返回 ContextInstruction 或 None")
                instruction_event_id = (
                    f"ev:context-instruction:{ctx.node_id}:{ctx.visit}:{purpose}:{instruction_raw.message_id}"
                )
                instruction_draft = EventDraft(
                    event_id=instruction_event_id, type="message.instruction",
                    payload={
                        "message_id": instruction_raw.message_id, "node_id": node_ref.node_id,
                        "branch_id": node_ref.branch_id, "visit": node_ref.visit, "role": "user",
                        "content_ref": content_ref_to_dict(instruction_raw.content_ref),
                        "source": instruction_raw.source, "source_event_id": None,
                        "request_id": ctx.request_id or None, "purpose": purpose,
                    },
                    branch_id=node_ref.branch_id, node_id=node_ref.node_id, visit=node_ref.visit,
                    role=node_ref.role, stage=node_ref.stage, owner_scope=node_ref.owner_scope,
                    target_url=node_ref.target_url, actor=self.actor,
                )
                new_messages.append(instruction_draft)
                messages.append(ProjectedMessage(
                    role="user", message_id=instruction_raw.message_id,
                    content_ref=instruction_raw.content_ref, is_model_reply=False,
                    runtime_reference=False, kind="instruction", source_event_id=instruction_event_id,
                ))
        binding = await self._binding(ctx)
        bind_digest = digest_json(binding)
        max_output_tokens = binding.get("max_output_tokens")
        max_tokens = max_output_tokens if isinstance(max_output_tokens, int) and not isinstance(max_output_tokens, bool) and max_output_tokens >= 0 else None
        estimated_input_tokens = ctx.facts.get("estimated_input_tokens")
        estimated = estimated_input_tokens if isinstance(estimated_input_tokens, int) and not isinstance(estimated_input_tokens, bool) and estimated_input_tokens >= 0 else None
        tool_schema_digest = self._tool_digest(ctx, node_ref)
        return ContextFrame(
            messages=tuple(messages), new_messages=tuple(new_messages),
            system_prompt=system_prompt if system_prompt else None,
            system_digest=system_digest, tool_schema_digest=tool_schema_digest,
            binding=binding, bind_digest=bind_digest,
            estimated_input_tokens=estimated, max_output_tokens=max_tokens,
            request_id=ctx.request_id or None, purpose=purpose,
        )


__all__ = [
    "BindingProvider", "ContextInstruction", "InstructionProvider", "PluginContextPort",
    "SystemProvider", "ToolSchemaDigestProvider",
]
