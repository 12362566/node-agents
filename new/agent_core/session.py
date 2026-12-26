"""异步 NodeSession 与模型/工具/上下文/事件端口；未知效果恢复不重放。"""
from __future__ import annotations

import hashlib
import inspect
import json
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from typing import Any, Literal, Protocol

from .contracts import (
    ClaimLease, CommittedEvent, ContentRef, EventDraft, JsonValue, NodeContext, NodeOutcome, NodeRef,
    ProjectedMessage, RecoveryReport, TaskView, WriteFence, canonical_json_bytes, content_ref_from_dict,
    content_ref_to_dict, digest_bytes, digest_json, normalize_json, utc_now_iso,
)
from .errors import (
    ContextIntegrityError, ContentIntegrityError, EventValidationError, ObligationConflictError,
    PluginContractError, ProjectionError, RecoveryError, StaleClaimError, ToolConflictError,
)
from .events import EventContract, EventRegistry
from .guard import PolicyCommitResult, PolicyCommitter
from .node_read import NodeClaimBinding, bind_node_claim, node_claim_scope, reset_node_claim
from .node_result import (
    commit_node_result, existing_node_frontier, make_node_frontier_draft,
    make_node_limited_draft, node_frontiers_from_view, outcome_from_frontier,
)
from .obligations import ObligationLedger
from .policy import (
    ContextRequest, Decision, HostPolicy, NodeCatalog, NodeResultRequest, PolicyResult,
    ToolEffectRequest, sanitize_error_message,
)
from .plugins import enforce_node_contract_tools, tool_specs_from_plugin
from .projections import EventMessageProjector
from .task_store import TaskStore, TaskTransaction


@dataclass(frozen=True)
class ToolSpec:
    name: str
    description: str = ""
    parameters: Mapping[str, JsonValue] = field(default_factory=lambda: {"type": "object", "properties": {}})


@dataclass(frozen=True)
class ModelToolCall:
    native_call_id: str | None
    name: str
    arguments: Mapping[str, JsonValue]
    position: int = 0


@dataclass(frozen=True)
class ModelRequest:
    request_id: str
    task_id: str
    node_id: str
    branch_id: str | None
    visit: int
    purpose: str
    messages: tuple[ProjectedMessage, ...]
    tools: tuple[ToolSpec, ...]
    system_prompt: str | None
    system_digest: str
    tool_schema_digest: str
    binding: Mapping[str, JsonValue]
    bind_digest: str
    estimated_input_tokens: int | None
    max_output_tokens: int | None
    round: int = 0


@dataclass(frozen=True)
class ModelResponse:
    content: str = ""
    tool_calls: tuple[ModelToolCall, ...] = ()
    finish_reason: str = "stop"
    usage: Mapping[str, JsonValue] = field(default_factory=dict)
    provider_response_id: str | None = None
    message_id: str | None = None


@dataclass(frozen=True)
class ContextFrame:
    messages: tuple[ProjectedMessage, ...] = ()
    new_messages: tuple[EventDraft, ...] = ()
    system_prompt: str | None = None
    system_digest: str | None = None
    tool_schema_digest: str = ""
    binding: Mapping[str, JsonValue] = field(default_factory=dict)
    bind_digest: str | None = None
    estimated_input_tokens: int | None = None
    max_output_tokens: int | None = None
    request_id: str | None = None
    purpose: str = "node_round"
    obligation_proofs: tuple[Any, ...] = ()


@dataclass(frozen=True)
class ToolObservation:
    """同事务插件观察回调返回：工具终态收据与业务观察在同一事务提交。"""

    plugin_writes: tuple[Any, ...] = ()
    events: tuple[EventDraft, ...] = ()


@dataclass(frozen=True)
class ToolObservationContext:
    ctx: "ToolInvocationContext"
    call: "ToolCall"
    result_payload: Mapping[str, JsonValue]
    artifact_ref: ContentRef | None = None
    artifact: Mapping[str, JsonValue] | None = None
    exec_handle_ref: str | None = None
    state: str = ""
    success: bool = False


@dataclass(frozen=True)
class ToolCall:
    call_id: str
    native_call_id: str | None
    name: str
    raw_arguments_ref: ContentRef
    raw_arguments_digest: str
    raw_arguments: Mapping[str, JsonValue] = field(default_factory=dict)
    position: int = 0


@dataclass(frozen=True)
class ToolInvocationContext:
    task_id: str
    node_id: str
    branch_id: str | None
    visit: int
    role: str
    stage: str
    owner_scope: str
    target_url: str | None
    claim_generation: int
    fence: WriteFence
    request_id: str
    assistant_message_id: str
    turn_id: str
    actor: Mapping[str, JsonValue] = field(default_factory=dict)
    allowed_tools: tuple[str, ...] | None = None


@dataclass(frozen=True)
class ToolExecutionResult:
    call_id: str
    receipt_id: str
    state: str
    success: bool
    model_message_ref: ContentRef
    artifact_ref: ContentRef | None = None
    error_code: str = ""
    error_message: str = ""
    failure_provenance: str = "before_admission"
    duration_ms: float | None = None
    receipt_digest: str = ""
    admission_id: str | None = None
    effect_identity_digest: str | None = None
    exec_handle_ref: str | None = None


@dataclass(frozen=True)
class BoundToolCall:
    final_arguments: Mapping[str, JsonValue]
    bound_defaults_digest: str = ""
    normalization_ref: ContentRef | None = None
    effect_identity: Mapping[str, JsonValue] = field(default_factory=dict)
    purpose: str = "node_tool"


@dataclass(frozen=True)
class ToolTransportResult:
    success: bool
    content: str = ""
    artifact: Mapping[str, JsonValue] | None = None
    duration_ms: float | None = None
    error_code: str = ""
    error_message: str = ""
    transport_kind: str = "other"
    exec_handle_ref: str | None = None


class ModelPort(Protocol):
    async def complete(self, request: ModelRequest) -> ModelResponse: ...


class ToolPort(Protocol):
    def tool_specs(self, ctx: NodeContext) -> Sequence[ToolSpec]: ...
    async def invoke(self, call: ToolCall, ctx: ToolInvocationContext) -> ToolExecutionResult: ...


class ContextPort(Protocol):
    async def build(self, ctx: ContextRequest) -> ContextFrame: ...


class ToolBinder(Protocol):
    async def bind(self, call: ToolCall, ctx: ToolInvocationContext) -> BoundToolCall: ...


class ToolExecutor(Protocol):
    async def execute(self, call: ToolCall, final_arguments: Mapping[str, JsonValue],
                      ctx: ToolInvocationContext) -> ToolTransportResult: ...


class NodeSession(Protocol):
    async def run(self, node_ref: NodeRef, fence: WriteFence) -> NodeOutcome: ...
    async def resume(self, node_ref: NodeRef, fence: WriteFence) -> NodeOutcome: ...
    async def recover(self, task_id: str, fence: WriteFence) -> RecoveryReport: ...


_DEFAULT_RESUME_ERROR = ("Tool call {tool_name!r} (call_id={call_id}) may have produced external side effects; "
                        "its outcome is unknown and recovery will not replay it.")


def _resume_error_text(call_id: str, tool_name: str,
                       provider: Callable[[str, str], str] | None) -> str:
    if provider is not None:
        text = provider(call_id, tool_name)
        if type(text) is not str or not text:
            raise RecoveryError("resume_error_provider 必须返回非空字符串")
        return sanitize_error_message(text, limit=2000)
    return _DEFAULT_RESUME_ERROR.format(tool_name=tool_name, call_id=call_id)


def _tool_execution_result_from_payload(payload: Mapping[str, JsonValue]) -> ToolExecutionResult:
    model_ref = content_ref_from_dict(payload["model_message_ref"])
    artifact_value = payload.get("artifact_ref")
    artifact_ref = content_ref_from_dict(artifact_value) if artifact_value is not None else None
    admission = payload.get("admission_id")
    duration = payload.get("duration_ms")
    return ToolExecutionResult(
        call_id=str(payload["call_id"]), receipt_id=str(payload["receipt_id"]),
        state=str(payload["state"]), success=bool(payload["success"]), model_message_ref=model_ref,
        artifact_ref=artifact_ref, error_code=str(payload.get("error_code") or ""),
        error_message=str(payload.get("error_message") or ""),
        failure_provenance=str(payload.get("failure_provenance") or "unknown"),
        duration_ms=float(duration) if isinstance(duration, (int, float)) else None,
        receipt_digest=str(payload.get("receipt_digest") or ""),
        admission_id=str(admission) if isinstance(admission, str) else None,
        effect_identity_digest=str(payload.get("effect_identity_digest") or ""),
        exec_handle_ref=payload.get("exec_handle_ref") if isinstance(payload.get("exec_handle_ref"), str) else None,
    )


def _node_envelope(node_ref: NodeRef) -> dict[str, Any]:
    return {
        "branch_id": node_ref.branch_id, "node_id": node_ref.node_id, "visit": node_ref.visit,
        "role": node_ref.role, "stage": node_ref.stage, "owner_scope": node_ref.owner_scope,
        "target_url": node_ref.target_url,
    }


def _ctx_envelope(ctx: ToolInvocationContext) -> dict[str, Any]:
    return {
        "branch_id": ctx.branch_id, "node_id": ctx.node_id, "visit": ctx.visit,
        "role": ctx.role, "stage": ctx.stage, "owner_scope": ctx.owner_scope,
        "target_url": ctx.target_url,
    }


def _make_tool_result_payload(*, call_id: str, tool_name: str, receipt_id: str,
                              admission_id: str | None, effect_identity_digest: str,
                              state: str, success: bool, model_message_ref: ContentRef,
                              artifact_ref: ContentRef | None, error_code: str, error_message: str,
                              failure_provenance: str, duration_ms: float | None,
                              exec_handle_ref: str | None = None) -> dict[str, JsonValue]:
    core: dict[str, JsonValue] = {
        "call_id": call_id, "tool_name": tool_name, "receipt_id": receipt_id,
        "admission_id": admission_id, "effect_identity_digest": effect_identity_digest,
        "state": state, "terminal": True, "success": success,
        "model_message_ref": content_ref_to_dict(model_message_ref),
        "artifact_ref": content_ref_to_dict(artifact_ref) if artifact_ref is not None else None,
        "exec_handle_ref": exec_handle_ref,
        "error_code": error_code, "error_message": sanitize_error_message(error_message, limit=1000),
        "failure_provenance": failure_provenance, "duration_ms": duration_ms,
    }
    core["receipt_digest"] = digest_json(core)
    return core


def _make_tool_result_draft(*, envelope: Mapping[str, Any], actor: Mapping[str, JsonValue],
                            payload: Mapping[str, JsonValue], event_id: str) -> EventDraft:
    return EventDraft(
        event_id=event_id, type="tool.result", payload=payload,
        branch_id=envelope.get("branch_id"), node_id=envelope.get("node_id"), visit=envelope.get("visit"),
        role=envelope.get("role"), stage=envelope.get("stage"), owner_scope=envelope.get("owner_scope"),
        target_url=envelope.get("target_url"), actor=actor,
    )


def _payload_owner(ctx_or_info: Any, name: str) -> Any:
    return getattr(ctx_or_info, name)


class GuardedToolPort:
    """框架工具端口：bind 冻结最终参数 -> H-TOOL -> 准入 -> transport_started -> 执行 -> 封存/终态。"""

    def __init__(self, store: TaskStore, committer: PolicyCommitter,
                 specs: Sequence[ToolSpec] | None = None, *,
                 binder: ToolBinder, executor: ToolExecutor, plugin: Any | None = None,
                 resume_error_provider: Callable[[str, str], str] | None = None,
                 observer: Any | None = None, observation: Any | None = None) -> None:
        if plugin is not None and specs is not None:
            raise ValueError("HostPlugin.tools() 是唯一工具声明来源：plugin 与 specs 不能同时传入")
        if plugin is None and specs is None:
            raise TypeError("GuardedToolPort 需要 specs 或 plugin")
        if observer is not None and observation is not None:
            raise ValueError("observer 与 observation 不能同时传入")
        candidate_observer = observer if observer is not None else observation
        if candidate_observer is None and plugin is not None:
            plugin_observer = getattr(plugin, "observe_tool_result", None)
            if callable(plugin_observer):
                candidate_observer = plugin
        self.observer = candidate_observer
        self.store = store
        self.committer = committer
        self.plugin = plugin
        if plugin is not None:
            self._specs = tuple(tool_specs_from_plugin(plugin))
        else:
            self._specs = tuple(specs or ())
            names = [spec.name for spec in self._specs]
            if len(names) != len(set(names)):
                raise ValueError("ToolSpec 名称不能重复")
        self.binder = binder
        self.executor = executor
        self.resume_error_provider = resume_error_provider

    def tool_specs(self, ctx: NodeContext) -> Sequence[ToolSpec]:
        if self.plugin is not None:
            return tool_specs_from_plugin(self.plugin, allowed_tools=ctx.allowed_tools)
        allowed = ctx.allowed_tools
        if allowed is None:
            return tuple(self._specs)
        allowed_set = set(allowed)
        return tuple(spec for spec in self._specs if spec.name in allowed_set)

    async def _execute_transport(self, call: ToolCall, final_args: Mapping[str, Any],
                                 ctx: ToolInvocationContext) -> Any:
        binding = NodeClaimBinding.from_tool_invocation(ctx)
        token = bind_node_claim(binding)
        try:
            return await self.executor.execute(call, final_args, ctx)
        finally:
            reset_node_claim(token)

    async def _observe_result(self, tx: TaskTransaction, *, ctx: ToolInvocationContext,
                              call: ToolCall, payload: Mapping[str, JsonValue]) -> None:
        observer = self.observer
        if observer is None:
            return
        if str(payload.get("state") or "") != "native_succeeded" or not bool(payload.get("success")):
            return
        target = getattr(observer, "observe_tool_result", None)
        if target is None:
            target = observer if callable(observer) else None
        if not callable(target):
            raise PluginContractError("工具观察回调不可调用")
        artifact_ref_value = payload.get("artifact_ref")
        artifact_ref = content_ref_from_dict(artifact_ref_value) if isinstance(artifact_ref_value, Mapping) else None
        artifact: Mapping[str, JsonValue] | None = None
        if artifact_ref is not None:
            raw_artifact = await self.store.get_content(artifact_ref)
            try:
                decoded = json.loads(raw_artifact.decode("utf-8"))
            except Exception as exc:
                raise PluginContractError(f"工具观察回调无法读取 artifact: {exc}") from None
            if not isinstance(decoded, Mapping):
                raise PluginContractError("工具 artifact 必须是 JSON 对象")
            artifact = decoded
        exec_handle_ref = payload.get("exec_handle_ref") if isinstance(payload.get("exec_handle_ref"), str) else None
        observation_ctx = ToolObservationContext(
            ctx=ctx, call=call, result_payload=dict(payload), artifact_ref=artifact_ref,
            artifact=artifact, exec_handle_ref=exec_handle_ref,
            state=str(payload.get("state") or ""), success=bool(payload.get("success")),
        )
        kwargs_pool: dict[str, Any] = {
            "ctx": ctx, "context": ctx, "call": call, "result": observation_ctx,
            "observation": observation_ctx, "observation_context": observation_ctx,
            "result_payload": dict(payload), "payload": dict(payload),
            "artifact_ref": artifact_ref, "artifact": artifact, "exec_handle_ref": exec_handle_ref,
            "state": str(payload.get("state") or ""), "success": bool(payload.get("success")),
            "tool_name": call.name, "model_message_ref": payload.get("model_message_ref"),
            "obs": observation_ctx,
        }
        try:
            signature = inspect.signature(target)
            parameters = [item for item in signature.parameters.values()
                          if item.kind in (inspect.Parameter.POSITIONAL_OR_KEYWORD,
                                           inspect.Parameter.KEYWORD_ONLY,
                                           inspect.Parameter.POSITIONAL_ONLY)]
            accepts_kwargs = any(item.kind == inspect.Parameter.VAR_KEYWORD
                                 for item in signature.parameters.values())
            kwargs = {item.name: kwargs_pool[item.name] for item in parameters
                      if item.name in kwargs_pool}
            if not kwargs and len(parameters) == 1:
                observation = target(observation_ctx)
            else:
                kwargs = ({item.name: kwargs_pool[item.name] for item in parameters
                           if item.name in kwargs_pool} if not accepts_kwargs else kwargs_pool)
                observation = target(**kwargs)
        except (TypeError, ValueError):
            observation = target(observation_ctx)
        if inspect.isawaitable(observation):
            observation = await observation
        if not isinstance(observation, ToolObservation):
            raise PluginContractError("工具观察回调必须返回 ToolObservation（允许空观察，不得静默丢弃）")
        drafts: list[EventDraft] = []
        if observation.plugin_writes:
            from .plugins import PluginMutation, _business_write_draft, _mutation_payload
            node_ref = NodeRef(
                task_id=ctx.task_id, node_id=ctx.node_id, branch_id=ctx.branch_id, visit=ctx.visit,
                node_type="", role=ctx.role, stage=ctx.stage, owner_scope=ctx.owner_scope,
                target_url=ctx.target_url, subject={}, inputs_ref=None, source_refs=(),
            )
            for mutation in observation.plugin_writes:
                if not isinstance(mutation, PluginMutation):
                    raise PluginContractError("观察 plugin_writes 项必须是 PluginMutation")
                payload_plugin = _mutation_payload(mutation, task_id=ctx.task_id)
                mutation_digest = digest_json(payload_plugin)
                receipt = await tx.plugin_write(mutation.plugin, payload_plugin)
                drafts.append(_business_write_draft(
                    mutation=mutation, receipt=receipt, node_ref=node_ref,
                    mutation_digest=mutation_digest,
                ))
        for event_draft in observation.events:
            if not isinstance(event_draft, EventDraft):
                raise PluginContractError("观察 events 项必须是 EventDraft")
            drafts.append(event_draft)
        if drafts:
            await tx.append(drafts)

    @staticmethod
    def _find_terminal(view: TaskView, call_id: str) -> Mapping[str, JsonValue] | None:
        for event in view.history:
            if event.type == "tool.result" and event.payload.get("call_id") == call_id:
                return event.payload
        return None

    def _find_events(self, view: TaskView, call_id: str, event_type: str) -> tuple[CommittedEvent, ...]:
        return tuple(event for event in view.history
                     if event.type == event_type and event.payload.get("call_id") == call_id)

    @staticmethod
    def _result_from_existing(view: TaskView, call_id: str, payload: Mapping[str, JsonValue],
                              bound_final_digest: str) -> ToolExecutionResult:
        finalized = next((event for event in view.history
                          if event.type == "tool.finalized" and event.payload.get("call_id") == call_id), None)
        if finalized is not None and finalized.payload.get("final_arguments_digest") != bound_final_digest:
            raise ToolConflictError("call_id 已存在终态但最终参数摘要变化，拒绝复用")
        return _tool_execution_result_from_payload(payload)

    async def invoke(self, call: ToolCall, ctx: ToolInvocationContext) -> ToolExecutionResult:
        if ctx.fence.kind != "claim" or ctx.fence.generation != ctx.claim_generation:
            raise RecoveryError("ToolPort.invoke 需要当前 claim 栅栏")
        view = await self.store.load(ctx.task_id)
        call_events = self._find_events(view, call.call_id, "tool.call")
        if call_events:
            if call_events[0].payload.get("raw_arguments_digest") != call.raw_arguments_digest:
                raise ToolConflictError("同一 call_id 的原始参数摘要冲突")
        existing_terminal = self._find_terminal(view, call.call_id)
        existing_admitted = self._find_events(view, call.call_id, "tool.admitted")
        existing_started = self._find_events(view, call.call_id, "tool.transport_started")
        if existing_terminal is None and (existing_admitted or existing_started):
            raise RecoveryError("该 call 已有准入/传输记录但无终态，必须经恢复流程处理")

        bound = await self.binder.bind(call, ctx)
        if not isinstance(bound, BoundToolCall):
            raise ToolConflictError("ToolBinder 必须返回 BoundToolCall")
        final_args_normalized = normalize_json(bound.final_arguments)
        if not isinstance(final_args_normalized, dict):
            raise ToolConflictError("最终参数必须是 JSON 对象")
        final_args: dict[str, JsonValue] = final_args_normalized
        final_bytes = canonical_json_bytes(final_args)
        final_ref = await self.store.put_content(final_bytes, encoding="utf-8", media_type="application/json")
        final_digest = final_ref.digest
        if existing_terminal is not None:
            return self._result_from_existing(view, call.call_id, existing_terminal, final_digest)
        bound_defaults_digest = bound.bound_defaults_digest or digest_json({})
        normalization_ref = bound.normalization_ref
        if normalization_ref is not None and not isinstance(normalization_ref, ContentRef):
            raise ToolConflictError("normalization_ref 必须是 ContentRef")
        purpose = bound.purpose or "node_tool"
        plugin_identity_raw = normalize_json(bound.effect_identity)
        plugin_identity: dict[str, JsonValue] = plugin_identity_raw if isinstance(plugin_identity_raw, dict) else {}
        baseline: dict[str, JsonValue] = {
            "task_id": ctx.task_id, "target_url": ctx.target_url, "node_id": ctx.node_id,
            "visit": ctx.visit, "claim_kind": "claim",
            "claim_identity": f"generation:{ctx.claim_generation}", "tool_name": call.name,
            "normalized_arguments_digest": final_digest, "purpose": purpose,
            "execution_id": ctx.turn_id, "turn_id": ctx.turn_id, "position": call.position,
        }
        effect_identity = {**plugin_identity, **baseline}
        effect_identity_digest = digest_json(effect_identity)

        # 同 effect_identity 的已终态收据精确复用；参数/身份冲突拒绝，不重发外部效果
        for event in view.history:
            if event.type == "tool.result" and event.payload.get("effect_identity_digest") == effect_identity_digest:
                other_call_id = str(event.payload.get("call_id"))
                if other_call_id != call.call_id:
                    finalized_existing = next((item for item in view.history
                                               if item.type == "tool.finalized"
                                               and item.payload.get("call_id") == other_call_id), None)
                    if finalized_existing is not None and finalized_existing.payload.get("final_arguments_digest") != final_digest:
                        raise ToolConflictError("效果身份冲突：最终参数摘要不一致")
                reused = self._result_from_existing(view, other_call_id, event.payload, final_digest)
                if other_call_id == call.call_id:
                    return reused
                existing_payload = event.payload
                existing_model_ref = content_ref_from_dict(existing_payload["model_message_ref"])
                existing_artifact_value = existing_payload.get("artifact_ref")
                existing_artifact_ref = (content_ref_from_dict(existing_artifact_value)
                                         if existing_artifact_value is not None else None)
                admission_value = existing_payload.get("admission_id")
                existing_duration = existing_payload.get("duration_ms")
                payload = _make_tool_result_payload(
                    call_id=call.call_id, tool_name=call.name,
                    receipt_id=str(existing_payload["receipt_id"]),
                    admission_id=str(admission_value) if isinstance(admission_value, str) else None,
                    effect_identity_digest=effect_identity_digest,
                    state=str(existing_payload["state"]), success=bool(existing_payload["success"]),
                    model_message_ref=existing_model_ref, artifact_ref=existing_artifact_ref,
                    error_code=str(existing_payload.get("error_code") or ""),
                    error_message=str(existing_payload.get("error_message") or ""),
                    failure_provenance=str(existing_payload.get("failure_provenance") or "unknown"),
                    duration_ms=float(existing_duration) if isinstance(existing_duration, (int, float)) else None,
                    exec_handle_ref=(existing_payload.get("exec_handle_ref")
                                     if isinstance(existing_payload.get("exec_handle_ref"), str) else None),
                )
                reuse_draft = _make_tool_result_draft(
                    envelope=_ctx_envelope(ctx), actor={"kind": "runtime", "id": "tool-port"},
                    payload=payload, event_id=f"ev:tool.result:{call.call_id}",
                )
                tx_reuse = await self.store.begin(ctx.task_id, ctx.fence)
                try:
                    await tx_reuse.append([reuse_draft])
                    await self._observe_result(tx_reuse, ctx=ctx, call=call, payload=payload)
                    await tx_reuse.commit()
                except BaseException:
                    rollback_reuse = getattr(tx_reuse, "rollback", None)
                    if callable(rollback_reuse):
                        await rollback_reuse()
                    raise
                return _tool_execution_result_from_payload(payload)

        finalized_payload: dict[str, JsonValue] = {
            "call_id": call.call_id,
            "final_arguments_ref": content_ref_to_dict(final_ref),
            "final_arguments_digest": final_digest,
            "normalization_ref": content_ref_to_dict(normalization_ref) if normalization_ref is not None else None,
            "bound_defaults_digest": bound_defaults_digest,
            "effect_identity": effect_identity,
            "effect_identity_digest": effect_identity_digest,
            "purpose": purpose,
        }
        finalized_draft = EventDraft(
            event_id=f"ev:tool.finalized:{call.call_id}", type="tool.finalized", payload=finalized_payload,
            actor={"kind": "runtime", "id": "tool-port"}, **_ctx_envelope(ctx),
        )
        policy_request = ToolEffectRequest(
            task_id=ctx.task_id, target_url=ctx.target_url, node_id=ctx.node_id, visit=ctx.visit,
            claim_generation=ctx.claim_generation, call_id=call.call_id, tool_name=call.name,
            purpose=purpose, raw_arguments_ref=call.raw_arguments_ref,
            final_arguments_ref=final_ref, final_arguments_digest=final_digest,
            effect_identity=effect_identity, effect_identity_digest=effect_identity_digest,
            reused_receipt_ref=None, source_grants_ref=None,
            execution_context={"turn_id": ctx.turn_id, "assistant_message_id": ctx.assistant_message_id,
                               "node_type_role": ctx.role, "stage": ctx.stage,
                               "owner_scope": ctx.owner_scope},
        )
        input_digest = digest_json({"call_id": call.call_id, "raw_arguments_digest": call.raw_arguments_digest,
                                    "final_arguments_digest": final_digest,
                                    "effect_identity_digest": effect_identity_digest})
        holder: dict[str, Any] = {"denied": None, "admission_id": None}

        async def on_allow(tx: TaskTransaction, decision_id: str, result: PolicyResult,
                           obligation_ids: tuple[str, ...]) -> None:
            admission_id = "adm:" + hashlib.sha256(
                f"{call.call_id}:{effect_identity_digest}".encode("utf-8")).hexdigest()[:24]
            holder["admission_id"] = admission_id
            admitted_payload: dict[str, JsonValue] = {
                "call_id": call.call_id, "admission_id": admission_id,
                "effect_identity_digest": effect_identity_digest,
                "final_arguments_digest": final_digest, "purpose": purpose,
                "policy_decision_id": decision_id, "claim_generation": ctx.claim_generation,
                "reused_receipt_id": None,
            }
            await tx.append([EventDraft(
                event_id=f"ev:tool.admitted:{call.call_id}", type="tool.admitted", payload=admitted_payload,
                actor={"kind": "runtime", "id": "tool-port"}, **_ctx_envelope(ctx),
            )])

        async def on_deny(tx: TaskTransaction, decision_id: str, result: PolicyResult,
                          obligation_ids: tuple[str, ...]) -> None:
            reason = result.reason_code or "policy_denied"
            message = result.message or reason
            text = f"Tool call {call.name!r} ({call.call_id}) rejected before admission: {reason}"
            if message and message != reason:
                text = text + f" ({message})"
            model_ref = await self.store.put_content(text.encode("utf-8"), encoding="utf-8",
                                                     media_type="text/plain; charset=utf-8")
            payload = _make_tool_result_payload(
                call_id=call.call_id, tool_name=call.name,
                receipt_id=f"receipt:{call.call_id}:pre_transport_rejected", admission_id=None,
                effect_identity_digest=effect_identity_digest, state="pre_transport_rejected",
                success=False, model_message_ref=model_ref, artifact_ref=None,
                error_code=reason, error_message=message, failure_provenance="before_admission", duration_ms=None,
            )
            await tx.append([_make_tool_result_draft(
                envelope=_ctx_envelope(ctx), actor={"kind": "runtime", "id": "tool-port"},
                payload=payload, event_id=f"ev:tool.result:{call.call_id}",
            )])
            holder["denied"] = _tool_execution_result_from_payload(payload)

        commit_result = await self.committer.commit(
            task_id=ctx.task_id, fence=ctx.fence, hook="tool_final_args", request=policy_request,
            subject_ref=call.call_id, input_digest=input_digest,
            on_allow=on_allow, on_deny=on_deny, view=view,
            actor={"kind": "runtime", "id": "tool-port"}, branch_id=ctx.branch_id, target_url=ctx.target_url,
            events_before_decision=(finalized_draft,),
        )
        if commit_result.decision is Decision.DENY:
            denied_result = holder["denied"]
            if denied_result is None:
                raise ToolConflictError("H-TOOL deny 未产生 pre_transport_rejected 收据")
            return denied_result
        admission_id = holder["admission_id"]
        if not isinstance(admission_id, str) or not admission_id:
            raise ToolConflictError("H-TOOL allow 未产生准入")
        if digest_json(final_args) != final_digest:
            raise ToolConflictError("最终参数在 H-TOOL 后发生变化，拒绝执行")
        # transport_started 必须在进入外部传输前独立 lease-fenced 提交
        transport_kind = getattr(self.executor, "transport_kind", "other")
        if transport_kind not in ("container_exec", "container_capture", "container_pty", "other"):
            transport_kind = "other"
        async def _run_transport(admission_claim_generation: int) -> ToolExecutionResult:
            tx_start = await self.store.begin(ctx.task_id, ctx.fence)
            try:
                await tx_start.append([EventDraft(
                    event_id=f"ev:tool.transport_started:{call.call_id}", type="tool.transport_started",
                    payload={
                        "call_id": call.call_id, "admission_id": admission_id,
                        "effect_identity_digest": effect_identity_digest, "transport_kind": transport_kind,
                        "claim_generation": admission_claim_generation, "exec_handle_ref": None,
                    },
                    actor={"kind": "runtime", "id": "tool-port"}, **_ctx_envelope(ctx),
                )])
                await tx_start.commit()
            except BaseException:
                rollback = getattr(tx_start, "rollback", None)
                if callable(rollback):
                    await rollback()
                raise
            try:
                transport = await self._execute_transport(call, final_args, ctx)
            except Exception as exc:
                text = _resume_error_text(call.call_id, call.name, self.resume_error_provider)
                model_ref = await self.store.put_content(text.encode("utf-8"), encoding="utf-8",
                                                         media_type="text/plain; charset=utf-8")
                payload = _make_tool_result_payload(
                    call_id=call.call_id, tool_name=call.name, receipt_id=f"receipt:{call.call_id}",
                    admission_id=admission_id, effect_identity_digest=effect_identity_digest,
                    state="effect_unknown", success=False, model_message_ref=model_ref, artifact_ref=None,
                    error_code="transport_error", error_message=f"{type(exc).__name__}: {exc}",
                    failure_provenance="unknown", duration_ms=None,
                )
                transport_content = text
                artifact_ref = None
                duration_ms = None
                sealed_kind = transport_kind
                exec_handle_ref = None
            else:
                if not isinstance(transport, ToolTransportResult):
                    raise ToolConflictError("ToolExecutor 必须返回 ToolTransportResult")
                state = "native_succeeded" if transport.success else "native_failed"
                transport_content = transport.content
                duration_ms = transport.duration_ms
                artifact_ref = None
                if transport.artifact is not None:
                    artifact_ref = await self.store.put_content(
                        canonical_json_bytes(transport.artifact), encoding="utf-8", media_type="application/json")
                if type(transport_content) is not str:
                    transport_content = str(transport_content)
                model_ref = await self.store.put_content(transport_content.encode("utf-8"), encoding="utf-8",
                                                         media_type="text/plain; charset=utf-8")
                payload = _make_tool_result_payload(
                    call_id=call.call_id, tool_name=call.name, receipt_id=f"receipt:{call.call_id}",
                    admission_id=admission_id, effect_identity_digest=effect_identity_digest,
                    state=state, success=bool(transport.success), model_message_ref=model_ref,
                    artifact_ref=artifact_ref, error_code=transport.error_code,
                    error_message=transport.error_message, failure_provenance="after_transport",
                    duration_ms=duration_ms, exec_handle_ref=transport.exec_handle_ref,
                )
                sealed_kind = transport.transport_kind if transport.transport_kind in (
                    "container_exec", "container_capture", "container_pty", "other") else "other"
                exec_handle_ref = transport.exec_handle_ref
            if isinstance(payload.get("model_message_ref"), Mapping):
                model_ref_final = content_ref_from_dict(payload['model_message_ref'])
            else:
                model_ref_final = model_ref
            sealed_draft = EventDraft(
                event_id=f"ev:tool.transport_sealed:{call.call_id}", type="tool.transport_sealed",
                payload={
                    "call_id": call.call_id, "admission_id": admission_id,
                    "transport_result_ref": content_ref_to_dict(model_ref_final),
                    "transport_result_digest": model_ref_final.digest, "duration_ms": duration_ms,
                    "exec_handle_ref": (payload.get("exec_handle_ref")
                                        if isinstance(payload.get("exec_handle_ref"), str) else None),
                },
                actor={"kind": "runtime", "id": "tool-port"}, **_ctx_envelope(ctx),
            )
            result_draft = _make_tool_result_draft(
                envelope=_ctx_envelope(ctx), actor={"kind": "runtime", "id": "tool-port"},
                payload=payload, event_id=f"ev:tool.result:{call.call_id}",
            )
            tx_end = await self.store.begin(ctx.task_id, ctx.fence)
            try:
                await tx_end.append([sealed_draft, result_draft])
                await self._observe_result(tx_end, ctx=ctx, call=call, payload=payload)
                await tx_end.commit()
            except BaseException:
                rollback = getattr(tx_end, "rollback", None)
                if callable(rollback):
                    await rollback()
                raise
            return _tool_execution_result_from_payload(payload)

        return await _run_transport(ctx.claim_generation)

    async def resume_admitted(self, call_id: str, ctx: ToolInvocationContext) -> ToolExecutionResult:
        """恢复 admitted_not_started：核验原最终参数/准入/决定后最多启动一次，同一最终参数传输。"""
        if ctx.fence.kind != "claim" or ctx.fence.generation != ctx.claim_generation:
            raise RecoveryError("resume_admitted 需要当前 claim 栅栏")
        view = await self.store.load(ctx.task_id)
        terminal = self._find_terminal(view, call_id)
        if terminal is not None:
            return _tool_execution_result_from_payload(terminal)
        started = self._find_events(view, call_id, "tool.transport_started")
        if started:
            raise RecoveryError("存在 transport_started 无终态：必须先恢复为 effect_unknown，不能重发")
        calls = self._find_events(view, call_id, "tool.call")
        finalized = self._find_events(view, call_id, "tool.finalized")
        admitted = self._find_events(view, call_id, "tool.admitted")
        if not calls or not finalized or not admitted:
            raise RecoveryError("resume_admitted 需要已提交的 tool.call/finalized/admitted")
        call_event = calls[0]
        final_payload = finalized[0].payload
        admit_payload = admitted[0].payload
        final_ref = content_ref_from_dict(final_payload["final_arguments_ref"])
        final_digest = str(final_payload["final_arguments_digest"])
        effect_identity_digest = str(admit_payload["effect_identity_digest"])
        if final_payload.get("effect_identity_digest") != effect_identity_digest:
            raise RecoveryError("effect identity 摘要不一致")
        policy_id = str(admit_payload["policy_decision_id"])
        allow_decision = any(event.type == "policy.decision"
                             and event.payload.get("decision_id") == policy_id
                             and event.payload.get("hook") == "tool_final_args"
                             and event.payload.get("decision") == "allow"
                             for event in view.history)
        if not allow_decision:
            raise RecoveryError("找不到对应 H-TOOL allow 决定")
        data = await self.store.get_content(final_ref)
        if final_ref.digest != final_digest:
            raise RecoveryError("final_arguments_ref 摘要与 final_arguments_digest 不符")
        final_args_raw = normalize_json(json.loads(data.decode("utf-8")))
        if not isinstance(final_args_raw, dict):
            raise RecoveryError("最终参数不是 JSON 对象")
        final_args: dict[str, JsonValue] = final_args_raw
        if digest_json(final_args) != final_digest:
            raise RecoveryError("最终参数重算摘要不符")
        raw_args_data = await self.store.get_content(content_ref_from_dict(call_event.payload["raw_arguments_ref"]))
        raw_args = normalize_json(json.loads(raw_args_data.decode("utf-8")))
        if not isinstance(raw_args, dict):
            raw_args = {}
        call = ToolCall(call_id=call_id, native_call_id=call_event.payload.get("native_call_id"),
                        name=str(call_event.payload["tool_name"]),
                        raw_arguments_ref=content_ref_from_dict(call_event.payload["raw_arguments_ref"]),
                        raw_arguments_digest=str(call_event.payload["raw_arguments_digest"]),
                        raw_arguments=raw_args, position=int(final_payload["effect_identity"].get("position", 0))
                        if isinstance(final_payload.get("effect_identity"), Mapping) else 0)
        admission_id = str(admit_payload["admission_id"])
        claim_generation = ctx.claim_generation
        tx_start = await self.store.begin(ctx.task_id, ctx.fence)
        try:
            await tx_start.append([EventDraft(
                event_id=f"ev:tool.transport_started:{call_id}", type="tool.transport_started",
                payload={"call_id": call_id, "admission_id": admission_id,
                         "effect_identity_digest": effect_identity_digest, "transport_kind": "other",
                         "claim_generation": claim_generation, "exec_handle_ref": None},
                actor={"kind": "recovery", "id": "tool-port"}, **_ctx_envelope(ctx),
            )])
            await tx_start.commit()
        except BaseException:
            rollback_tx = getattr(tx_start, "rollback", None)
            if callable(rollback_tx):
                await rollback_tx()
            raise
        try:
            transport = await self._execute_transport(call, final_args, ctx)
        except Exception as exc:
            text = _resume_error_text(call_id, call.name, self.resume_error_provider)
            model_ref = await self.store.put_content(text.encode("utf-8"), encoding="utf-8",
                                                     media_type="text/plain; charset=utf-8")
            payload = _make_tool_result_payload(
                call_id=call_id, tool_name=call.name, receipt_id=f"receipt:{call_id}",
                admission_id=admission_id, effect_identity_digest=effect_identity_digest,
                state="effect_unknown", success=False, model_message_ref=model_ref, artifact_ref=None,
                error_code="transport_error", error_message=f"{type(exc).__name__}: {exc}",
                failure_provenance="unknown", duration_ms=None,
            )
            duration_ms = None
        else:
            if not isinstance(transport, ToolTransportResult):
                raise ToolConflictError("ToolExecutor 必须返回 ToolTransportResult")
            state = "native_succeeded" if transport.success else "native_failed"
            artifact_ref = None
            if transport.artifact is not None:
                artifact_ref = await self.store.put_content(
                    canonical_json_bytes(transport.artifact), encoding="utf-8", media_type="application/json")
            model_ref = await self.store.put_content(str(transport.content).encode("utf-8"), encoding="utf-8",
                                                     media_type="text/plain; charset=utf-8")
            duration_ms = transport.duration_ms
            payload = _make_tool_result_payload(
                call_id=call_id, tool_name=call.name, receipt_id=f"receipt:{call_id}",
                admission_id=admission_id, effect_identity_digest=effect_identity_digest,
                state=state, success=bool(transport.success), model_message_ref=model_ref,
                artifact_ref=artifact_ref, error_code=transport.error_code,
                error_message=transport.error_message, failure_provenance="after_transport",
                duration_ms=duration_ms, exec_handle_ref=transport.exec_handle_ref,
            )
        sealed_draft = EventDraft(
            event_id=f"ev:tool.transport_sealed:{call_id}", type="tool.transport_sealed",
            payload={"call_id": call_id, "admission_id": admission_id,
                     "transport_result_ref": content_ref_to_dict(model_ref),
                     "transport_result_digest": model_ref.digest, "duration_ms": duration_ms,
                     "exec_handle_ref": (payload.get("exec_handle_ref")
                                         if isinstance(payload.get("exec_handle_ref"), str) else None)},
            actor={"kind": "recovery", "id": "tool-port"}, **_ctx_envelope(ctx),
        )
        result_draft = _make_tool_result_draft(
            envelope=_ctx_envelope(ctx), actor={"kind": "recovery", "id": "tool-port"},
            payload=payload, event_id=f"ev:tool.result:{call_id}",
        )
        tx_end = await self.store.begin(ctx.task_id, ctx.fence)
        try:
            await tx_end.append([sealed_draft, result_draft])
            await self._observe_result(tx_end, ctx=ctx, call=call, payload=payload)
            await tx_end.commit()
        except BaseException:
            rollback_tx = getattr(tx_end, "rollback", None)
            if callable(rollback_tx):
                await rollback_tx()
            raise
        return _tool_execution_result_from_payload(payload)


_TOOL_EVENT_TYPES = frozenset({"tool.call", "tool.finalized", "tool.admitted", "tool.transport_started",
                               "tool.transport_sealed", "tool.result"})


@dataclass
class _CallState:
    call: CommittedEvent | None = None
    finalized: CommittedEvent | None = None
    admitted: CommittedEvent | None = None
    started: CommittedEvent | None = None
    sealed: CommittedEvent | None = None
    result: CommittedEvent | None = None


def _collect_call_states(view: TaskView) -> dict[str, _CallState]:
    states: dict[str, _CallState] = {}
    for event in view.history:
        if event.type not in _TOOL_EVENT_TYPES:
            continue
        call_id = event.payload.get("call_id")
        if type(call_id) is not str or not call_id:
            raise RecoveryError(f"{event.type} 缺少 call_id")
        state = states.setdefault(call_id, _CallState())
        if event.type == "tool.call":
            if state.call is not None:
                raise RecoveryError(f"tool.call 重复: {call_id}")
            state.call = event
        elif event.type == "tool.finalized":
            state.finalized = event
        elif event.type == "tool.admitted":
            state.admitted = event
        elif event.type == "tool.transport_started":
            state.started = event
        elif event.type == "tool.transport_sealed":
            state.sealed = event
        elif event.type == "tool.result":
            state.result = event
    for call_id, state in states.items():
        if state.call is None:
            raise RecoveryError(f"工具事件缺少配对 tool.call: {call_id}")
    return states


async def recover_task(store: TaskStore, task_id: str, fence: WriteFence, *,
                       resume_error_provider: Callable[[str, str], str] | None = None) -> RecoveryReport:
    """任务恢复：transport 已开始但无终态 -> 追加唯一 effect_unknown 收据；不重发任何外部效果。"""
    view = await store.load(task_id)
    states = _collect_call_states(view)
    pending_unadmitted: list[str] = []
    admitted_not_started: list[str] = []
    effect_unknown: list[str] = []
    completed: list[str] = []
    drafts: list[EventDraft] = []
    for call_id, state in states.items():
        if state.result is not None:
            completed.append(call_id)
            continue
        if state.started is not None:
            if state.admitted is None:
                raise RecoveryError(f"transport_started 缺少准入记录: {call_id}")
            effect_unknown.append(call_id)
            call_event = state.call
            assert call_event is not None
            tool_name = str(call_event.payload.get("tool_name"))
            admission_id = str(state.admitted.payload["admission_id"])
            identity_digest = str(state.admitted.payload.get("effect_identity_digest") or "")
            if not identity_digest:
                raise RecoveryError(f"准入缺少 effect_identity_digest: {call_id}")
            text = _resume_error_text(call_id, tool_name, resume_error_provider)
            model_ref = await store.put_content(text.encode("utf-8"), encoding="utf-8",
                                                media_type="text/plain; charset=utf-8")
            payload = _make_tool_result_payload(
                call_id=call_id, tool_name=tool_name, receipt_id=f"receipt:{call_id}",
                admission_id=admission_id, effect_identity_digest=identity_digest,
                state="effect_unknown", success=False, model_message_ref=model_ref, artifact_ref=None,
                error_code="effect_unknown", error_message=text, failure_provenance="unknown",
                duration_ms=None,
            )
            envelope = {
                "branch_id": call_event.branch_id, "node_id": call_event.node_id, "visit": call_event.visit,
                "role": call_event.role, "stage": call_event.stage, "owner_scope": call_event.owner_scope,
                "target_url": call_event.target_url,
            }
            drafts.append(_make_tool_result_draft(
                envelope=envelope, actor={"kind": "recovery", "id": "agent-core"},
                payload=payload, event_id=f"ev:tool.result:{call_id}",
            ))
        elif state.admitted is not None:
            if state.finalized is None:
                raise RecoveryError(f"准入缺少 finalized: {call_id}")
            admitted_not_started.append(call_id)
        elif state.finalized is not None:
            raise RecoveryError(f"finalized 后缺少准入终态，无法证明未进入传输: {call_id}")
        else:
            pending_unadmitted.append(call_id)
    tx = await store.begin(task_id, fence)
    try:
        seqs: list[int] = []
        if drafts:
            committed = await tx.append(drafts)
            seqs = [event.seq for event in committed]
        await tx.commit()
    except BaseException:
        rollback = getattr(tx, "rollback", None)
        if callable(rollback):
            await rollback()
        raise
    updated_view = await store.load(task_id)
    ledger = ObligationLedger(updated_view)
    snapshot_seq = updated_view.snapshot.snapshot_seq if updated_view.snapshot is not None else 0
    node_frontiers = node_frontiers_from_view(updated_view)
    return RecoveryReport(
        task_id=task_id, snapshot_seq=snapshot_seq, last_seq=updated_view.last_seq,
        effect_unknown_calls=tuple(effect_unknown), pending_unadmitted_calls=tuple(pending_unadmitted),
        admitted_not_started_calls=tuple(admitted_not_started), completed_calls=tuple(completed),
        open_obligation_ids=ledger.open_ids(), replayed_calls=(), recovered_event_seqs=tuple(seqs),
        node_frontiers=node_frontiers,
    )


class RuntimeNodeSession:
    """异步 NodeSession：原生模型/工具循环、事件化 C-MESSAGE/C-MODEL/C-RESULT 与恢复。"""

    def __init__(self, store: TaskStore, model: ModelPort, tools: ToolPort, context: ContextPort,
                 policy: HostPolicy | PolicyCommitter, *, catalog: NodeCatalog | None = None,
                 timeout: float = 5.0, policy_version: str = "agent-core/hard-policy-v1",
                 actor: Mapping[str, JsonValue] | None = None,
                 resume_error_provider: Callable[[str, str], str] | None = None) -> None:
        self.store = store
        self.model = model
        self.tools = tools
        self.context = context
        if isinstance(policy, PolicyCommitter):
            self.committer = policy
            self.catalog = catalog if catalog is not None else getattr(getattr(policy, "engine", None), "catalog", None)
        else:
            self.committer = PolicyCommitter(store, policy, catalog=catalog, timeout=timeout,
                                             policy_version=policy_version, actor=actor)
            self.catalog = catalog
        self.actor: dict[str, JsonValue] = dict(actor) if actor is not None else {"kind": "runtime", "id": "node-session"}
        self.resume_error_provider = resume_error_provider

    async def recover(self, task_id: str, fence: WriteFence) -> RecoveryReport:
        return await recover_task(self.store, task_id, fence, resume_error_provider=self.resume_error_provider)

    def _existing_finished(self, view: TaskView, node_ref: NodeRef) -> NodeOutcome | None:
        for event in view.history:
            if (event.type == "node.finished" and event.payload.get("node_id") == node_ref.node_id
                    and event.payload.get("visit") == node_ref.visit):
                payload = event.payload
                result_value = payload.get("result_ref")
                completion_value = payload.get("completion_ref")
                outcome_value = str(payload.get("outcome"))
                return NodeOutcome(
                    task_id=node_ref.task_id, node_id=node_ref.node_id, visit=node_ref.visit,
                    status=outcome_value,
                    reason_code=("node_stopped" if outcome_value == "stopped" else "already_finished"),
                    result_ref=content_ref_from_dict(result_value) if result_value is not None else None,
                    result_digest=payload.get("result_digest") if isinstance(payload.get("result_digest"), str) else None,
                    completion_ref=content_ref_from_dict(completion_value) if completion_value is not None else None,
                    open_items=tuple(str(item) for item in payload.get("open_items") or []),
                    obligation_ids=tuple(str(item) for item in payload.get("obligation_ids") or []),
                    decision_id=str(payload.get("decision_id")), model_rounds=0,
                )
        return None

    def _node_events(self, view: TaskView, node_ref: NodeRef) -> list[CommittedEvent]:
        result: list[CommittedEvent] = []
        for event in view.history:
            event_node = event.payload.get("node_id") if isinstance(event.payload.get("node_id"), str) else event.node_id
            event_visit = event.payload.get("visit") if isinstance(event.payload.get("visit"), int) else event.visit
            if event_node == node_ref.node_id and event_visit == node_ref.visit:
                result.append(event)
        return result

    def _rounds_used(self, view: TaskView, node_ref: NodeRef) -> int:
        events = self._node_events(view, node_ref)
        auxiliary = {
            str(event.payload.get("request_id") or "")
            for event in events
            if event.type == "model.requested"
            and str(event.payload.get("purpose") or "") != "node_round"
        }
        return sum(
            1 for event in events
            if event.type == "model.responded"
            and str(event.payload.get("request_id") or "") not in auxiliary
        )

    async def _inputs_ref(self, node_ref: NodeRef) -> ContentRef:
        if node_ref.inputs_ref is not None:
            return node_ref.inputs_ref
        return await self.store.put_content(b"{}", encoding="utf-8", media_type="application/json")

    async def _ensure_node_started(self, node_ref: NodeRef, fence: WriteFence, view: TaskView) -> None:
        if node_ref.branch_id is None:
            raise RecoveryError("NodeSession 需要 branch_id")
        for event in view.history:
            if (event.type in ("node.started", "node.created")
                    and event.payload.get("node_id") == node_ref.node_id
                    and (event.visit == node_ref.visit if event.type == "node.started" else True)):
                if (event.payload.get("node_type") != node_ref.node_type
                        or event.payload.get("role") != node_ref.role
                        or event.payload.get("stage") != node_ref.stage
                        or event.payload.get("owner_scope") != node_ref.owner_scope):
                    raise RecoveryError("节点身份创建后不可改写")
        started = next((event for event in view.history
                        if event.type == "node.started" and event.payload.get("node_id") == node_ref.node_id
                        and event.visit == node_ref.visit), None)
        if started is not None:
            if started.payload.get("node_type") != node_ref.node_type or started.payload.get("role") != node_ref.role:
                raise RecoveryError("node.started 与 NodeRef 身份不一致")
            return
        inputs_ref = await self._inputs_ref(node_ref)
        payload: dict[str, JsonValue] = {
            "node_id": node_ref.node_id, "branch_id": node_ref.branch_id, "visit": node_ref.visit,
            "node_type": node_ref.node_type, "role": node_ref.role, "stage": node_ref.stage,
            "owner_scope": node_ref.owner_scope, "subject": normalize_json(node_ref.subject),
            "inputs_ref": content_ref_to_dict(inputs_ref), "source_refs": list(node_ref.source_refs),
        }
        draft = EventDraft(
            event_id=f"ev:node.started:{node_ref.node_id}:{node_ref.visit}", type="node.started",
            payload=payload, actor=self.actor, target_url=node_ref.target_url,
            **{k: v for k, v in _node_envelope(node_ref).items() if k != "target_url"},
        )
        tx = await self.store.begin(node_ref.task_id, fence)
        try:
            await tx.append([draft])
            await tx.commit()
        except BaseException:
            rollback = getattr(tx, "rollback", None)
            if callable(rollback):
                await rollback()
            raise

    async def _ensure_limited(self, node_ref: NodeRef, fence: WriteFence, *, used: int, limit: int,
                              reason_code: str = "model_round_budget", view: TaskView | None = None) -> NodeOutcome:
        if view is not None:
            frontier = existing_node_frontier(view, node_id=node_ref.node_id, visit=node_ref.visit)
            if frontier is not None:
                return outcome_from_frontier(frontier, task_id=node_ref.task_id, model_rounds=used)
        draft = make_node_limited_draft(
            node_id=node_ref.node_id, branch_id=node_ref.branch_id, visit=node_ref.visit,
            role=node_ref.role, stage=node_ref.stage, owner_scope=node_ref.owner_scope,
            target_url=node_ref.target_url, reason_code=reason_code, used=used, limit=limit,
            open_items=(), actor=self.actor,
        )
        tx = await self.store.begin(node_ref.task_id, fence)
        try:
            await tx.append([draft])
            await tx.commit()
        except BaseException:
            rollback = getattr(tx, "rollback", None)
            if callable(rollback):
                await rollback()
            raise
        return NodeOutcome(task_id=node_ref.task_id, node_id=node_ref.node_id, visit=node_ref.visit,
                           status="limited", reason_code=reason_code, model_rounds=used)

    async def _context_frame(self, node_ref: NodeRef, fence: WriteFence, view: TaskView, rounds_used: int) -> ContextFrame:
        request = ContextRequest(
            task_id=node_ref.task_id, node_id=node_ref.node_id, branch_id=node_ref.branch_id,
            visit=node_ref.visit, role=node_ref.role, stage=node_ref.stage, owner_scope=node_ref.owner_scope,
            target_url=node_ref.target_url,
            claim_generation=fence.generation if fence.kind == "claim" else None,
            node_ref=node_ref, view=view, facts={"round": rounds_used + 1, "model_rounds_used": rounds_used},
        )
        frame = await self.context.build(request)
        if not isinstance(frame, ContextFrame):
            raise ContextIntegrityError("ContextPort 必须返回 ContextFrame")
        messages: list[ProjectedMessage] = []
        for message in frame.messages:
            if not isinstance(message, ProjectedMessage):
                raise ContextIntegrityError("ContextFrame.messages 必须是 ProjectedMessage")
            if message.role not in ("system", "user", "assistant", "tool"):
                raise ContextIntegrityError("ProjectedMessage.role 非法")
            if message.role == "system" and message.runtime_reference:
                raise ContextIntegrityError("system 消息不能是 runtime_reference")
            messages.append(message)
        new_messages: list[EventDraft] = []
        for draft in frame.new_messages:
            if not isinstance(draft, EventDraft):
                raise ContextIntegrityError("ContextFrame.new_messages 必须是 EventDraft")
            if draft.type not in ("message.instruction", "message.reference"):
                raise ContextIntegrityError("上下文只能新增 message.instruction/message.reference 事件")
            new_messages.append(draft)
        return ContextFrame(
            messages=tuple(messages), new_messages=tuple(new_messages),
            system_prompt=frame.system_prompt, system_digest=frame.system_digest,
            tool_schema_digest=frame.tool_schema_digest, binding=dict(frame.binding),
            bind_digest=frame.bind_digest, estimated_input_tokens=frame.estimated_input_tokens,
            max_output_tokens=frame.max_output_tokens, request_id=frame.request_id,
            purpose=frame.purpose or "node_round",
            obligation_proofs=tuple(getattr(frame, "obligation_proofs", ()) or ()),
        )

    async def _contract_node_ref(self, node_ref: NodeRef) -> NodeRef:
        if self.catalog is None:
            return node_ref
        effective = enforce_node_contract_tools(
            self.catalog, node_type=node_ref.node_type, requested=node_ref.allowed_tools,
        )
        if effective == node_ref.allowed_tools:
            return node_ref
        return replace(node_ref, allowed_tools=effective)

    async def _drive(self, node_ref: NodeRef, fence: WriteFence) -> NodeOutcome:
        if fence.kind != "claim":
            raise RecoveryError("NodeSession.run/resume 需要 claim 栅栏")
        node_ref = await self._contract_node_ref(node_ref)
        view = await self.store.load(node_ref.task_id)
        existing = self._existing_finished(view, node_ref)
        if existing is not None:
            return existing
        frontier = existing_node_frontier(view, node_id=node_ref.node_id, visit=node_ref.visit)
        if frontier is not None:
            return outcome_from_frontier(frontier, task_id=node_ref.task_id,
                                         model_rounds=self._rounds_used(view, node_ref))
        await self._ensure_node_started(node_ref, fence, view)
        if node_ref.branch_id is None:
            raise RecoveryError("NodeSession 需要 branch_id")
        tool_specs = tuple(self.tools.tool_specs(node_ref))
        tool_names = [spec.name for spec in tool_specs]
        if len(tool_names) != len(set(tool_names)):
            raise ContextIntegrityError("ToolPort 返回了重复工具名")
        while True:
            view = await self.store.load(node_ref.task_id)
            stopped_or_finished = self._existing_finished(view, node_ref)
            if stopped_or_finished is not None:
                return stopped_or_finished
            rounds_used = self._rounds_used(view, node_ref)
            if node_ref.max_model_rounds is not None and rounds_used >= node_ref.max_model_rounds:
                return await self._ensure_limited(node_ref, fence, used=rounds_used,
                                                  limit=node_ref.max_model_rounds, view=view)
            frame = await self._context_frame(node_ref, fence, view, rounds_used)
            system_text = frame.system_prompt if frame.system_prompt is not None else ""
            if type(system_text) is not str:
                raise ContextIntegrityError("system_prompt 必须是字符串")
            system_digest = digest_bytes(system_text.encode("utf-8"))
            if frame.system_digest is not None and frame.system_digest != system_digest:
                raise ContextIntegrityError("system_digest 与重建的 system 内容不一致")
            binding = normalize_json(frame.binding)
            if not isinstance(binding, dict):
                raise ContextIntegrityError("ContextFrame.binding 必须是 JSON 对象")
            bind_digest = digest_json(binding)
            if frame.bind_digest is not None and frame.bind_digest != bind_digest:
                raise ContextIntegrityError("bind_digest 与 binding 不一致")
            tool_schema_digest = frame.tool_schema_digest or digest_json([
                {"name": spec.name, "description": spec.description, "parameters": dict(spec.parameters)}
                for spec in tool_specs
            ])
            message_ids_list: list[str] = []
            for message in frame.messages:
                if message.role == "system":
                    continue
                if message.message_id not in message_ids_list:
                    message_ids_list.append(message.message_id)
            for draft in frame.new_messages:
                payload_message_id = draft.payload.get("message_id")
                if isinstance(payload_message_id, str) and payload_message_id not in message_ids_list:
                    message_ids_list.append(payload_message_id)
            seq_values = [message.source_seq for message in frame.messages
                          if isinstance(message.source_seq, int) and message.source_seq > 0]
            seq_range: dict[str, JsonValue] | None = (
                {"from": min(seq_values), "to": max(seq_values)} if seq_values else None
            )
            context_digest = digest_json({
                "system_digest": system_digest, "tool_schema_digest": tool_schema_digest,
                "messages": [{"id": message.message_id, "role": message.role,
                              "digest": message.content_ref.digest if message.content_ref is not None else None,
                              "runtime_reference": message.runtime_reference,
                              "is_model_reply": message.is_model_reply} for message in frame.messages],
            })
            policy_context_request = replace(
                ContextRequest(
                    task_id=node_ref.task_id, node_id=node_ref.node_id, branch_id=node_ref.branch_id,
                    visit=node_ref.visit, role=node_ref.role, stage=node_ref.stage,
                    owner_scope=node_ref.owner_scope, target_url=node_ref.target_url,
                    claim_generation=fence.generation if fence.kind == "claim" else None,
                    node_ref=node_ref, view=view,
                    facts={"round": rounds_used + 1, "model_rounds_used": rounds_used},
                ),
                system_digest=system_digest, message_ids=tuple(message_ids_list),
                tool_schema_digest=tool_schema_digest, context_digest=context_digest,
            )
            request_id = frame.request_id or f"req:{node_ref.task_id}:{node_ref.node_id}:v{node_ref.visit}:r{rounds_used + 1}"
            purpose = frame.purpose or "node_round"
            message_ids = tuple(message_ids_list)

            async def on_context_allow(tx: TaskTransaction, decision_id: str, result: PolicyResult,
                                       obligation_ids: tuple[str, ...]) -> None:
                if frame.new_messages:
                    await tx.append(frame.new_messages)
                requested_payload: dict[str, JsonValue] = {
                    "request_id": request_id, "node_id": node_ref.node_id, "branch_id": node_ref.branch_id,
                    "visit": node_ref.visit, "purpose": purpose,
                    "message_ids": list(message_ids),
                    "system_digest": system_digest, "tool_schema_digest": tool_schema_digest,
                    "binding": dict(binding), "bind_digest": bind_digest,
                    "estimated_input_tokens": frame.estimated_input_tokens,
                    "max_output_tokens": frame.max_output_tokens,
                }
                if seq_range is not None:
                    requested_payload["seq_range"] = dict(seq_range)
                await tx.append([EventDraft(
                    event_id=f"ev:model.requested:{request_id}", type="model.requested",
                    payload=requested_payload,
                    actor={"kind": "runtime", "id": "node-session"},
                    **{k: v for k, v in _node_envelope(node_ref).items()},
                )])

            async def on_context_deny(tx: TaskTransaction, decision_id: str, result: PolicyResult,
                                      obligation_ids: tuple[str, ...]) -> None:
                await tx.append([make_node_frontier_draft(
                    node_id=node_ref.node_id, branch_id=node_ref.branch_id, visit=node_ref.visit,
                    role=node_ref.role, stage=node_ref.stage, owner_scope=node_ref.owner_scope,
                    target_url=node_ref.target_url, status="denied",
                    reason_code=result.reason_code or "context_denied", decision_id=decision_id,
                    frontier="context_deny", actor=self.actor,
                )])

            message_commit = await self.committer.commit(
                task_id=node_ref.task_id, fence=fence, hook="context", request=policy_context_request,
                subject_ref=request_id, input_digest=context_digest,
                on_allow=on_context_allow, on_deny=on_context_deny, view=view, actor=self.actor,
                branch_id=node_ref.branch_id, target_url=node_ref.target_url,
            )
            if message_commit.decision is Decision.DENY:
                return NodeOutcome(
                    task_id=node_ref.task_id, node_id=node_ref.node_id, visit=node_ref.visit,
                    status="denied", reason_code=message_commit.result.reason_code or "context_denied",
                    decision_id=message_commit.decision_id, model_rounds=rounds_used,
                )
            model_request = ModelRequest(
                request_id=request_id, task_id=node_ref.task_id, node_id=node_ref.node_id,
                branch_id=node_ref.branch_id, visit=node_ref.visit, purpose=purpose,
                messages=frame.messages, tools=tool_specs, system_prompt=frame.system_prompt,
                system_digest=system_digest, tool_schema_digest=tool_schema_digest,
                binding=binding, bind_digest=bind_digest,
                estimated_input_tokens=frame.estimated_input_tokens,
                max_output_tokens=frame.max_output_tokens, round=rounds_used + 1,
            )
            try:
                response = await self.model.complete(model_request)
            except Exception as exc:
                error_message = sanitize_error_message(f"{type(exc).__name__}: {exc}")
                failed_draft = EventDraft(
                    event_id=f"ev:model.failed:{request_id}:1", type="model.failed",
                    payload={"request_id": request_id, "error_class": type(exc).__name__,
                             "retryable": False, "attempt": 1, "terminal": True,
                             "error_ref": None, "error_message": error_message},
                    actor={"kind": "runtime", "id": "node-session"},
                    **{k: v for k, v in _node_envelope(node_ref).items()},
                )
                frontier_draft = make_node_frontier_draft(
                    node_id=node_ref.node_id, branch_id=node_ref.branch_id, visit=node_ref.visit,
                    role=node_ref.role, stage=node_ref.stage, owner_scope=node_ref.owner_scope,
                    target_url=node_ref.target_url, status="failed", reason_code="model_failed",
                    decision_id=message_commit.decision_id, frontier="model_failed",
                    resume_ref=request_id, actor=self.actor,
                    extra_payload={"error_class": type(exc).__name__},
                )
                tx_fail = await self.store.begin(node_ref.task_id, fence)
                try:
                    await tx_fail.append([failed_draft, frontier_draft])
                    await tx_fail.commit()
                except BaseException:
                    rollback = getattr(tx_fail, "rollback", None)
                    if callable(rollback):
                        await rollback()
                    raise
                return NodeOutcome(
                    task_id=node_ref.task_id, node_id=node_ref.node_id, visit=node_ref.visit,
                    status="failed", reason_code="model_failed", decision_id=message_commit.decision_id,
                    model_rounds=rounds_used,
                )
            if not isinstance(response, ModelResponse):
                raise ContextIntegrityError("ModelPort 必须返回 ModelResponse")
            if type(response.content) is not str:
                raise ContextIntegrityError("ModelResponse.content 必须是字符串")
            view_after_model = await self.store.load(node_ref.task_id)
            finished_after_model = self._existing_finished(view_after_model, node_ref)
            if finished_after_model is not None:
                return finished_after_model
            raw_calls = response.tool_calls
            if not isinstance(raw_calls, (tuple, list)):
                raise ContextIntegrityError("ModelResponse.tool_calls 必须是序列")
            tool_calls = tuple(raw_calls)
            content_ref = await self.store.put_content(response.content.encode("utf-8"), encoding="utf-8",
                                                      media_type="text/plain; charset=utf-8")
            message_id = response.message_id or f"msg:{request_id}:assistant"
            turn_id = f"turn:{node_ref.node_id}:{node_ref.visit}:{rounds_used + 1}"
            usage_source = response.usage if isinstance(response.usage, Mapping) else {}
            usage: dict[str, JsonValue] = {
                "prompt_tokens": usage_source.get("prompt_tokens"),
                "completion_tokens": usage_source.get("completion_tokens"),
                "total_tokens": usage_source.get("total_tokens"),
                "model": str(usage_source.get("model") or binding.get("model") or "unknown"),
            }
            responded_payload: dict[str, JsonValue] = {
                "request_id": request_id, "message_id": message_id, "role": "assistant",
                "runtime_reference": False, "content_ref": content_ref_to_dict(content_ref),
                "tool_calls": [], "finish_reason": response.finish_reason or "stop", "usage": usage,
                "provider_response_id": response.provider_response_id,
            }
            call_drafts: list[EventDraft] = []
            tool_calls_built: list[ToolCall] = []
            tool_calls_payload: list[JsonValue] = []
            for index, item in enumerate(tool_calls):
                if not isinstance(item, ModelToolCall):
                    raise ContextIntegrityError("ModelResponse.tool_calls 项必须是 ModelToolCall")
                if type(item.name) is not str or not item.name:
                    raise ContextIntegrityError("原生工具调用缺少 name")
                args_normalized = normalize_json(item.arguments)
                if not isinstance(args_normalized, dict):
                    raise ContextIntegrityError("工具调用参数必须是 JSON 对象")
                raw_bytes = canonical_json_bytes(args_normalized)
                raw_ref = await self.store.put_content(raw_bytes, encoding="utf-8", media_type="application/json")
                call_id = f"call:{request_id}:{index}"
                position = item.position if isinstance(item.position, int) and item.position >= 0 else index
                tool_calls_payload.append({
                    "call_id": call_id, "native_call_id": item.native_call_id, "name": item.name,
                    "arguments_ref": content_ref_to_dict(raw_ref), "arguments_digest": raw_ref.digest,
                })
                call_drafts.append(EventDraft(
                    event_id=f"ev:tool.call:{call_id}", type="tool.call",
                    payload={
                        "call_id": call_id, "native_call_id": item.native_call_id, "node_id": node_ref.node_id,
                        "branch_id": node_ref.branch_id, "visit": node_ref.visit, "turn_id": turn_id,
                        "request_id": request_id, "assistant_message_id": message_id,
                        "tool_name": item.name, "raw_arguments_ref": content_ref_to_dict(raw_ref),
                        "raw_arguments_digest": raw_ref.digest,
                    },
                    actor={"kind": "model", "id": message_id, "node_id": node_ref.node_id},
                    **{k: v for k, v in _node_envelope(node_ref).items()},
                ))
                tool_calls_built.append(ToolCall(
                    call_id=call_id, native_call_id=item.native_call_id, name=item.name,
                    raw_arguments_ref=raw_ref, raw_arguments_digest=raw_ref.digest,
                    raw_arguments=args_normalized, position=position,
                ))
            responded_payload["tool_calls"] = tool_calls_payload
            responded_draft = EventDraft(
                event_id=f"ev:model.responded:{request_id}", type="model.responded",
                payload=responded_payload,
                actor={"kind": "model", "id": message_id, "node_id": node_ref.node_id},
                **{k: v for k, v in _node_envelope(node_ref).items()},
            )
            tx_model = await self.store.begin(node_ref.task_id, fence)
            try:
                await tx_model.append([responded_draft] + call_drafts)
                await tx_model.commit()
            except BaseException:
                rollback = getattr(tx_model, "rollback", None)
                if callable(rollback):
                    await rollback()
                raise
            if not tool_calls_built:
                view_before_result = await self.store.load(node_ref.task_id)
                finished_before_result = self._existing_finished(view_before_result, node_ref)
                if finished_before_result is not None:
                    return finished_before_result
                node_result_request = NodeResultRequest(
                    task_id=node_ref.task_id, branch_id=node_ref.branch_id, node_id=node_ref.node_id,
                    visit=node_ref.visit, node_type=node_ref.node_type, role=node_ref.role,
                    stage=node_ref.stage, owner_scope=node_ref.owner_scope, outcome="completed",
                    target_url=node_ref.target_url, result_ref=content_ref,
                    result_digest=content_ref.digest, completion_ref=content_ref,
                    open_items=(), proof_refs=(), subject=dict(node_ref.subject),
                    facts={"model_rounds": rounds_used + 1},
                    claim_generation=fence.generation if fence.kind == "claim" else None,
                    obligation_proofs=tuple(getattr(frame, "obligation_proofs", ()) or ()),
                )
                result_input_digest = digest_json({"node_id": node_ref.node_id, "visit": node_ref.visit,
                                                   "result_digest": content_ref.digest, "outcome": "completed"})
                result_commit = await commit_node_result(
                    self.committer, self.store, fence=fence, request=node_result_request,
                    subject_ref=f"node_result:{node_ref.node_id}:{node_ref.visit}",
                    input_digest=result_input_digest, actor=self.actor, view=None,
                    frontier_kind="node_result_deny", frontier_status="denied",
                    completion_scope="node",
                )
                if result_commit.decision is Decision.ALLOW:
                    return NodeOutcome(
                        task_id=node_ref.task_id, node_id=node_ref.node_id, visit=node_ref.visit,
                        status="completed", result_ref=content_ref, result_digest=content_ref.digest,
                        completion_ref=content_ref, open_items=(),
                        obligation_ids=result_commit.obligation_ids,
                        satisfied_obligation_ids=result_commit.satisfied_obligation_ids,
                        decision_id=result_commit.decision_id, model_rounds=rounds_used + 1,
                    )
                return NodeOutcome(
                    task_id=node_ref.task_id, node_id=node_ref.node_id, visit=node_ref.visit,
                    status="denied", reason_code=result_commit.result.reason_code or "policy_denied",
                    decision_id=result_commit.decision_id, model_rounds=rounds_used + 1,
                )
            for tool_call in tool_calls_built:
                invocation = ToolInvocationContext(
                    task_id=node_ref.task_id, node_id=node_ref.node_id, branch_id=node_ref.branch_id,
                    visit=node_ref.visit, role=node_ref.role, stage=node_ref.stage,
                    owner_scope=node_ref.owner_scope, target_url=node_ref.target_url,
                    claim_generation=fence.generation if fence.kind == "claim" else 0,
                    fence=fence, request_id=request_id, assistant_message_id=message_id,
                    turn_id=turn_id, actor={"kind": "model", "id": message_id, "node_id": node_ref.node_id},
                    allowed_tools=node_ref.allowed_tools,
                )
                claim_binding = NodeClaimBinding.from_tool_invocation(invocation)
                with node_claim_scope(claim_binding):
                    result = await self.tools.invoke(tool_call, invocation)
                if not isinstance(result, ToolExecutionResult):
                    raise ContextIntegrityError("ToolPort.invoke 必须返回 ToolExecutionResult")
            # 工具批次和收据完成后继续下一轮；预算检查在循环顶部（不伪造完成）

    async def run(self, node_ref: NodeRef, fence: WriteFence) -> NodeOutcome:
        return await self._drive(node_ref, fence)

    async def resume(self, node_ref: NodeRef, fence: WriteFence) -> NodeOutcome:
        if fence.kind != "claim":
            raise RecoveryError("NodeSession.resume 需要 claim 栅栏")
        view = await self.store.load(node_ref.task_id)
        finished = self._existing_finished(view, node_ref)
        if finished is not None:
            return finished
        frontier = existing_node_frontier(view, node_id=node_ref.node_id, visit=node_ref.visit)
        if frontier is not None:
            states_pre = _collect_call_states(view)
            node_call_pre: set[str] = set()
            for event in self._node_events(view, node_ref):
                if event.type == "tool.call" and isinstance(event.payload.get("call_id"), str):
                    node_call_pre.add(str(event.payload.get("call_id")))
            pending_pre = [call_id for call_id in node_call_pre
                           if states_pre.get(call_id) is not None
                           and states_pre[call_id].result is None
                           and states_pre[call_id].started is None
                           and states_pre[call_id].admitted is None
                           and states_pre[call_id].finalized is None]
            if pending_pre:
                self._verify_pending_frontier(view, node_ref, states_pre, pending_pre)
            return outcome_from_frontier(frontier, task_id=node_ref.task_id,
                                         model_rounds=self._rounds_used(view, node_ref))
        await self.recover(node_ref.task_id, fence)
        view = await self.store.load(node_ref.task_id)
        states = _collect_call_states(view)
        node_events = self._node_events(view, node_ref)
        node_call_ids: set[str] = set()
        for event in node_events:
            if event.type == "tool.call":
                call_id = event.payload.get("call_id")
                if isinstance(call_id, str):
                    node_call_ids.add(call_id)
        # 1) admitted_not_started：核验后最多启动一次（若 ToolPort 支持）
        for call_id in node_call_ids:
            state = states.get(call_id)
            if state is None or state.result is not None or state.started is not None:
                continue
            if state.admitted is not None and state.finalized is not None:
                if not hasattr(self.tools, "resume_admitted"):
                    raise RecoveryError("ToolPort 不支持 resume_admitted，拒绝重发 admitted_not_started")
                call_event = state.call
                assert call_event is not None
                raw_ref = content_ref_from_dict(call_event.payload["raw_arguments_ref"])
                raw_bytes = await self.store.get_content(raw_ref)
                raw_args = normalize_json(json.loads(raw_bytes.decode("utf-8")))
                if not isinstance(raw_args, dict):
                    raw_args = {}
                call = ToolCall(call_id=call_id, native_call_id=call_event.payload.get("native_call_id"),
                                name=str(call_event.payload["tool_name"]), raw_arguments_ref=raw_ref,
                                raw_arguments_digest=str(call_event.payload["raw_arguments_digest"]),
                                raw_arguments=raw_args, position=0)
                invocation = ToolInvocationContext(
                    task_id=node_ref.task_id, node_id=node_ref.node_id, branch_id=node_ref.branch_id,
                    visit=node_ref.visit, role=node_ref.role, stage=node_ref.stage,
                    owner_scope=node_ref.owner_scope, target_url=node_ref.target_url,
                    claim_generation=fence.generation if fence.kind == "claim" else 0,
                    fence=fence, request_id=str(call_event.payload["request_id"]),
                    assistant_message_id=str(call_event.payload["assistant_message_id"]),
                    turn_id=str(call_event.payload["turn_id"]),
                    actor={"kind": "recovery", "id": "node-session"}, allowed_tools=node_ref.allowed_tools,
                )
                resume_fn = getattr(self.tools, "resume_admitted")
                await resume_fn(call_id, invocation)
        # 2) pending 未准入批次：仅精确前沿/完整历史/零准入零效果才首次授权执行
        view = await self.store.load(node_ref.task_id)
        states = _collect_call_states(view)
        pending_ids = [call_id for call_id in node_call_ids
                       if states.get(call_id) is not None
                       and states[call_id].result is None and states[call_id].started is None
                       and states[call_id].admitted is None and states[call_id].finalized is None]
        if pending_ids:
            self._verify_pending_frontier(view, node_ref, states, pending_ids)
            pending_states = [states[call_id] for call_id in pending_ids]
            group_request = str(pending_states[0].call.payload["request_id"])
            group_assistant = str(pending_states[0].call.payload["assistant_message_id"])
            group_turn = str(pending_states[0].call.payload["turn_id"])
            for index, state in enumerate(pending_states):
                call_event = state.call
                assert call_event is not None
                raw_ref = content_ref_from_dict(call_event.payload["raw_arguments_ref"])
                raw_bytes = await self.store.get_content(raw_ref)
                raw_args = normalize_json(json.loads(raw_bytes.decode("utf-8")))
                if not isinstance(raw_args, dict):
                    raw_args = {}
                call = ToolCall(call_id=str(call_event.payload["call_id"]),
                                native_call_id=call_event.payload.get("native_call_id"),
                                name=str(call_event.payload["tool_name"]), raw_arguments_ref=raw_ref,
                                raw_arguments_digest=str(call_event.payload["raw_arguments_digest"]),
                                raw_arguments=raw_args, position=index)
                invocation = ToolInvocationContext(
                    task_id=node_ref.task_id, node_id=node_ref.node_id, branch_id=node_ref.branch_id,
                    visit=node_ref.visit, role=node_ref.role, stage=node_ref.stage,
                    owner_scope=node_ref.owner_scope, target_url=node_ref.target_url,
                    claim_generation=fence.generation if fence.kind == "claim" else 0,
                    fence=fence, request_id=group_request, assistant_message_id=group_assistant,
                    turn_id=group_turn, actor={"kind": "recovery", "id": "node-session"},
                    allowed_tools=node_ref.allowed_tools,
                )
                claim_binding = NodeClaimBinding.from_tool_invocation(invocation)
                with node_claim_scope(claim_binding):
                    result = await self.tools.invoke(call, invocation)
                if not isinstance(result, ToolExecutionResult):
                    raise RecoveryError("ToolPort.invoke 必须返回 ToolExecutionResult")
        return await self._drive(node_ref, fence)

    @staticmethod
    def _verify_pending_frontier(view: TaskView, node_ref: NodeRef, states: Mapping[str, _CallState],
                                 pending_ids: Sequence[str]) -> None:
        if not pending_ids:
            return
        first_call = states[pending_ids[0]].call
        assert first_call is not None
        request_id = str(first_call.payload.get("request_id"))
        assistant_message_id = str(first_call.payload.get("assistant_message_id"))
        responded = [event for event in view.history
                     if event.type == "model.responded"
                     and event.payload.get("request_id") == request_id
                     and event.payload.get("message_id") == assistant_message_id]
        if len(responded) != 1:
            raise RecoveryError("pending 批次没有唯一对应的 model.responded")
        native_call_ids = {str(item.get("call_id")) for item in responded[0].payload.get("tool_calls") or []
                           if isinstance(item, Mapping)}
        if native_call_ids != set(pending_ids):
            raise RecoveryError("pending 批次与原 assistant tool_calls 不完整匹配")
        batch_commit = first_call.commit_id
        batch_seqs = [event.seq for event in view.history
                      if event.commit_id == batch_commit
                      and event.type in ("model.responded", "tool.call")]
        if not batch_seqs:
            raise RecoveryError("pending 批次缺少规范提交组")
        max_batch_seq = max(batch_seqs)
        for event in view.history:
            if event.seq <= max_batch_seq:
                continue
            event_node = event.payload.get("node_id") if isinstance(event.payload.get("node_id"), str) else event.node_id
            event_visit = event.payload.get("visit") if isinstance(event.payload.get("visit"), int) else event.visit
            if event_node == node_ref.node_id and event_visit == node_ref.visit:
                raise RecoveryError("pending 批次之后存在后续节点事件，无法证明精确前沿")
        requested = [event for event in view.history
                     if event.type == "model.requested" and event.payload.get("request_id") == request_id]
        if len(requested) != 1 or requested[0].seq >= max_batch_seq:
            raise RecoveryError("pending 批次缺少完整 model.requested 历史")


__all__ = [
    "BoundToolCall", "ContextFrame", "ContextPort", "GuardedToolPort", "ModelPort", "ModelRequest",
    "ModelResponse", "ModelToolCall", "NodeContext", "NodeSession", "RuntimeNodeSession", "ToolBinder",
    "ToolCall", "ToolExecutionResult", "ToolExecutor", "ToolInvocationContext", "ToolPort", "ToolSpec",
    "ToolTransportResult", "recover_task",
]
