"""统一辅助模型调用 helper：purpose 绑定、H-CONTEXT、规范 model 事件/usage 与结果原子提交。"""
from __future__ import annotations

import json
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from typing import Any

from .contracts import (
    CommittedEvent, ContentRef, EventDraft, JsonValue, NodeRef, ProjectedMessage, TaskView, WriteFence,
    canonical_json_bytes, content_ref_from_dict, content_ref_to_dict, digest_bytes, digest_json, normalize_json,
)
from .errors import (
    ContextIntegrityError, IdempotencyConflictError, RecoveryError,
)
from .events import (
    MESSAGE_INSTRUCTION_SOURCES, MESSAGE_REFERENCE_KINDS, MODEL_PURPOSES,
)
from .guard import PolicyCommitResult, PolicyCommitter
from .policy import (
    ContextRequest, Decision, HostPolicy, NodeCatalog, PolicyResult, sanitize_error_message,
)
from .session import ModelRequest, ModelResponse, ModelToolCall, ToolSpec
from .task_store import TaskStore, TaskTransaction

AUXILIARY_MODEL_PURPOSES: frozenset[str] = frozenset(MODEL_PURPOSES - {"node_round"})

_DEFAULT_REFERENCE_KINDS: dict[str, str] = {
    "control": "orchestration_facts",
    "review": "review_facts",
    "admission": "admission_material",
    "summary": "summary_input",
    "compression": "compression_input",
    "title": "plugin_context",
    "assistant": "plugin_context",
    "orchestration": "orchestration_facts",
}


@dataclass(frozen=True)
class ModelCallSite:
    """辅助模型调用所在的规范节点/分支身份；事件信封与 H-CONTEXT 都绑定到该身份。"""

    task_id: str
    node_id: str
    branch_id: str
    visit: int
    role: str
    stage: str
    owner_scope: str
    target_url: str | None = None
    actor: Mapping[str, JsonValue] = field(default_factory=lambda: {"kind": "runtime", "id": "auxiliary-model"})
    node_ref: NodeRef | None = None

    def __post_init__(self) -> None:
        if type(self.task_id) is not str or not self.task_id:
            raise ContextIntegrityError("ModelCallSite.task_id 不能为空")
        if type(self.node_id) is not str or not self.node_id:
            raise ContextIntegrityError("ModelCallSite.node_id 不能为空")
        if type(self.branch_id) is not str or not self.branch_id:
            raise ContextIntegrityError("ModelCallSite.branch_id 不能为空")
        if type(self.visit) is not int or self.visit < 1:
            raise ContextIntegrityError("ModelCallSite.visit 必须是 >=1 的整数")
        for field_name in ("role", "stage", "owner_scope"):
            value = getattr(self, field_name)
            if type(value) is not str or not value:
                raise ContextIntegrityError(f"ModelCallSite.{field_name} 不能为空")
        if self.owner_scope not in ("target", "task"):
            raise ContextIntegrityError("ModelCallSite.owner_scope 只能是 target/task")
        if self.owner_scope == "target" and (type(self.target_url) is not str or not self.target_url):
            raise ContextIntegrityError("target 域辅助模型调用需要精确 target_url")
        if self.owner_scope == "task" and self.target_url is not None:
            raise ContextIntegrityError("task 域辅助模型调用 target_url 必须为空")
        if not isinstance(self.actor, Mapping):
            raise ContextIntegrityError("ModelCallSite.actor 必须是映射")

    @classmethod
    def from_node_ref(cls, node_ref: NodeRef, *, actor: Mapping[str, JsonValue] | None = None) -> "ModelCallSite":
        if type(node_ref.branch_id) is not str or not node_ref.branch_id:
            raise ContextIntegrityError("NodeRef 需要非空 branch_id")
        return cls(
            task_id=node_ref.task_id, node_id=node_ref.node_id, branch_id=node_ref.branch_id,
            visit=node_ref.visit, role=node_ref.role, stage=node_ref.stage,
            owner_scope=node_ref.owner_scope, target_url=node_ref.target_url,
            actor=actor if actor is not None else {"kind": "runtime", "id": "auxiliary-model"},
            node_ref=node_ref,
        )

    def envelope(self) -> dict[str, Any]:
        return {
            "branch_id": self.branch_id, "node_id": self.node_id, "visit": self.visit,
            "role": self.role, "stage": self.stage, "owner_scope": self.owner_scope,
            "target_url": self.target_url,
        }


@dataclass(frozen=True)
class AuxiliaryModelFailure:
    request_id: str
    error_class: str
    retryable: bool
    attempt: int
    terminal: bool
    error_message: str
    error_ref: ContentRef | None = None


@dataclass(frozen=True)
class AuxiliaryModelOutcome:
    ok: bool
    status: str
    purpose: str
    request_id: str
    message_id: str
    response: ModelResponse | None = None
    raw_text: str = ""
    content_ref: ContentRef | None = None
    usage: Mapping[str, JsonValue] | None = None
    failure: AuxiliaryModelFailure | None = None
    decision_id: str | None = None
    reason_code: str = ""
    request_commit_id: str | None = None
    outcome_commit_id: str | None = None
    replayed: bool = False


def _context_decision_id(view: TaskView, request_id: str) -> str | None:
    for event in view.history:
        if (event.type == "policy.decision"
                and event.payload.get("hook") == "context"
                and event.payload.get("decision") == "allow"
                and event.payload.get("subject_ref") == request_id):
            decision_id = event.payload.get("decision_id")
            if type(decision_id) is str and decision_id:
                return decision_id
    return None


def _site_actor(site: ModelCallSite, default_actor: Mapping[str, JsonValue]) -> dict[str, JsonValue]:
    raw = normalize_json(site.actor if site.actor else default_actor)
    if not isinstance(raw, dict):
        raise ContextIntegrityError("actor 必须是 JSON 对象")
    return raw


class AuxiliaryModelCaller:
    """辅助模型调用统一入口：control/admission/summary 等 purpose 不得污染 node_round 模型历史。"""

    def __init__(self, store: TaskStore, policy: HostPolicy | PolicyCommitter, model: Any, *,
                 catalog: NodeCatalog | None = None, timeout: float = 5.0,
                 policy_version: str = "agent-core/hard-policy-v1",
                 actor: Mapping[str, JsonValue] | None = None) -> None:
        self.store = store
        self.model = model
        if isinstance(policy, PolicyCommitter):
            self.committer = policy
        else:
            self.committer = PolicyCommitter(store, policy, catalog=catalog, timeout=timeout,
                                             policy_version=policy_version, actor=actor)
        self.actor: dict[str, JsonValue] = (dict(actor) if actor is not None
                                            else {"kind": "runtime", "id": "auxiliary-model"})

    @staticmethod
    def _normalize_caller_drafts(drafts: Sequence[EventDraft], *, purpose: str,
                                 site: ModelCallSite, actor: Mapping[str, JsonValue]) -> tuple[EventDraft, ...]:
        normalized: list[EventDraft] = []
        for draft in drafts:
            if not isinstance(draft, EventDraft):
                raise ContextIntegrityError("new_message_drafts 项必须是 EventDraft")
            if draft.type not in ("message.instruction", "message.reference"):
                raise ContextIntegrityError("辅助上下文只能新增 message.instruction/message.reference")
            payload = dict(normalize_json(draft.payload)) if isinstance(draft.payload, Mapping) else {}
            existing_purpose = payload.get("purpose")
            if existing_purpose is not None and existing_purpose != purpose:
                raise ContextIntegrityError("辅助消息草稿 purpose 与调用 purpose 不一致")
            payload["purpose"] = purpose
            for key, expected in (("node_id", site.node_id), ("branch_id", site.branch_id),
                                  ("visit", site.visit)):
                if key in payload and payload[key] != expected:
                    raise ContextIntegrityError(f"辅助消息草稿 {key} 与调用身份不一致")
            normalized.append(EventDraft(
                event_id=draft.event_id, type=draft.type, payload=payload,
                branch_id=draft.branch_id or site.branch_id, node_id=draft.node_id or site.node_id,
                visit=draft.visit or site.visit, role=draft.role or site.role,
                stage=draft.stage or site.stage, owner_scope=draft.owner_scope or site.owner_scope,
                target_url=draft.target_url if draft.target_url is not None else site.target_url,
                actor=draft.actor if draft.actor else actor, refs=tuple(draft.refs),
            ))
        return tuple(normalized)

    @staticmethod
    def _build_message_drafts(*, messages: Sequence[ProjectedMessage], site: ModelCallSite,
                             purpose: str, request_id: str, decision_id: str, actor: Mapping[str, JsonValue],
                             reference_kind: str | None, instruction_source: str,
                             reference_policy_decision_id: str | None,
                             caller_drafts: Mapping[str, EventDraft]) -> tuple[EventDraft, ...]:
        drafts: list[EventDraft] = []
        for index, message in enumerate(messages):
            if message.role == "system":
                continue
            if message.source_event_id is not None:
                continue
            if message.message_id in caller_drafts:
                drafts.append(caller_drafts[message.message_id])
                continue
            if message.role == "user":
                if message.runtime_reference:
                    raise ContextIntegrityError("user 指令消息不能标记 runtime_reference")
                if message.content_ref is None:
                    raise ContextIntegrityError("user 指令消息缺少 content_ref")
                source = message.kind if message.kind in MESSAGE_INSTRUCTION_SOURCES else instruction_source
                if source not in MESSAGE_INSTRUCTION_SOURCES:
                    raise ContextIntegrityError(f"未知 instruction source: {source!r}")
                payload: dict[str, JsonValue] = {
                    "message_id": message.message_id, "node_id": site.node_id,
                    "branch_id": site.branch_id, "visit": site.visit, "role": "user",
                    "content_ref": content_ref_to_dict(message.content_ref), "source": source,
                    "source_event_id": None, "request_id": request_id, "purpose": purpose,
                }
                drafts.append(EventDraft(
                    event_id=f"ev:aux:{request_id}:msg:{index}", type="message.instruction",
                    payload=payload, actor=actor, **site.envelope(),
                ))
            elif message.role == "assistant" and message.runtime_reference:
                if message.is_model_reply:
                    raise ContextIntegrityError("辅助调用不能包含未提交 model_reply")
                kind = message.kind or reference_kind or _DEFAULT_REFERENCE_KINDS.get(purpose, "plugin_context")
                if kind not in MESSAGE_REFERENCE_KINDS:
                    raise ContextIntegrityError(f"未知 message.reference kind: {kind!r}")
                policy_decision_id = reference_policy_decision_id or decision_id
                if type(policy_decision_id) is not str or not policy_decision_id:
                    raise ContextIntegrityError("辅助参考缺少 policy_decision_id")
                if message.content_ref is None:
                    raise ContextIntegrityError("辅助参考消息缺少 content_ref")
                ref_payload: dict[str, JsonValue] = {
                    "message_id": message.message_id, "node_id": site.node_id,
                    "branch_id": site.branch_id, "visit": site.visit, "role": "assistant",
                    "runtime_reference": True, "kind": kind,
                    "content_ref": content_ref_to_dict(message.content_ref),
                    "source_refs": [], "policy_decision_id": policy_decision_id, "purpose": purpose,
                }
                drafts.append(EventDraft(
                    event_id=f"ev:aux:{request_id}:msg:{index}", type="message.reference",
                    payload=ref_payload, actor=actor, **site.envelope(),
                ))
            else:
                raise ContextIntegrityError("辅助调用消息必须已提交或为可生成草稿的 user/reference 消息")
        return tuple(drafts)

    @staticmethod
    def _failure_from_event(event: CommittedEvent) -> AuxiliaryModelFailure:
        payload = event.payload
        ref_value = payload.get("error_ref")
        error_ref = content_ref_from_dict(ref_value) if ref_value is not None else None
        return AuxiliaryModelFailure(
            request_id=str(payload.get("request_id")), error_class=str(payload.get("error_class")),
            retryable=bool(payload.get("retryable")), attempt=int(payload.get("attempt") or 1),
            terminal=bool(payload.get("terminal")),
            error_message=str(payload.get("error_message") or ""), error_ref=error_ref,
        )

    async def _reconstruct_response(self, event: CommittedEvent) -> ModelResponse:
        payload = event.payload
        content_ref = content_ref_from_dict(payload["content_ref"])
        raw = (await self.store.get_content(content_ref)).decode("utf-8")
        calls: list[ModelToolCall] = []
        raw_calls = payload.get("tool_calls")
        if isinstance(raw_calls, list):
            for index, item in enumerate(raw_calls):
                if not isinstance(item, Mapping):
                    continue
                args_ref = content_ref_from_dict(item["arguments_ref"])
                args_data = await self.store.get_content(args_ref)
                parsed = normalize_json(json.loads(args_data.decode("utf-8")))
                arguments: dict[str, JsonValue] = parsed if isinstance(parsed, dict) else {}
                calls.append(ModelToolCall(
                    native_call_id=item.get("native_call_id") if isinstance(item.get("native_call_id"), str) else None,
                    name=str(item.get("name")), arguments=arguments, position=index,
                ))
        return ModelResponse(
            content=raw, tool_calls=tuple(calls),
            finish_reason=str(payload.get("finish_reason") or "stop"),
            usage=dict(payload.get("usage") or {}) if isinstance(payload.get("usage"), Mapping) else {},
            provider_response_id=(payload.get("provider_response_id")
                                  if isinstance(payload.get("provider_response_id"), str) else None),
            message_id=str(payload.get("message_id")),
        )

    async def call(
        self, *, site: ModelCallSite, fence: WriteFence, purpose: str,
        request_id: str | None = None, messages: Sequence[ProjectedMessage],
        system_prompt: str, binding: Mapping[str, JsonValue],
        tools: Sequence[ToolSpec] = (), new_message_drafts: Sequence[EventDraft] = (),
        reference_kind: str | None = None, instruction_source: str = "runtime_instruction",
        reference_policy_decision_id: str | None = None,
        estimated_input_tokens: int | None = None, max_output_tokens: int | None = None,
        system_digest: str | None = None, tool_schema_digest: str | None = None,
        bind_digest: str | None = None, context_facts: Mapping[str, JsonValue] | None = None,
        retryable: bool | None = None, terminal: bool | None = None,
        on_outcome: Callable[[TaskTransaction, AuxiliaryModelOutcome], Awaitable[None]] | None = None,
    ) -> AuxiliaryModelOutcome:
        if not isinstance(site, ModelCallSite):
            raise ContextIntegrityError("call 需要 ModelCallSite")
        if fence.kind != "claim" or fence.task_id != site.task_id:
            raise RecoveryError("辅助模型调用需要当前任务 claim 栅栏")
        if purpose not in AUXILIARY_MODEL_PURPOSES:
            raise ContextIntegrityError(f"非辅助模型 purpose: {purpose!r}")
        if type(system_prompt) is not str:
            raise ContextIntegrityError("system_prompt 必须是字符串")
        if instruction_source not in MESSAGE_INSTRUCTION_SOURCES:
            raise ContextIntegrityError(f"未知 instruction_source: {instruction_source!r}")
        if request_id is not None and (type(request_id) is not str or not request_id):
            raise ContextIntegrityError("request_id 必须是非空字符串")
        normalized_messages = tuple(messages)
        for message in normalized_messages:
            if not isinstance(message, ProjectedMessage):
                raise ContextIntegrityError("messages 项必须是 ProjectedMessage")
        if len([m for m in normalized_messages if m.role != "system"]) != len({m.message_id for m in normalized_messages if m.role != "system"}):
            raise ContextIntegrityError("辅助调用消息 message_id 重复")
        actor = _site_actor(site, self.actor)
        expected_system_digest = digest_bytes(system_prompt.encode("utf-8"))
        if system_digest is not None and system_digest != expected_system_digest:
            raise ContextIntegrityError("system_digest 与 system_prompt 不一致")
        normalized_binding = normalize_json(binding)
        if not isinstance(normalized_binding, dict):
            raise ContextIntegrityError("binding 必须是 JSON 对象")
        expected_bind_digest = digest_json(normalized_binding)
        if bind_digest is not None and bind_digest != expected_bind_digest:
            raise ContextIntegrityError("bind_digest 与 binding 不一致")
        normalized_tools = tuple(tools)
        tool_names = [tool.name for tool in normalized_tools]
        if len(tool_names) != len(set(tool_names)):
            raise ContextIntegrityError("辅助调用工具名重复")
        for tool in normalized_tools:
            if not isinstance(tool, ToolSpec):
                raise ContextIntegrityError("tools 项必须是 ToolSpec")
        expected_tool_digest = digest_json([
            {"name": tool.name, "description": tool.description, "parameters": dict(tool.parameters)}
            for tool in normalized_tools
        ])
        if tool_schema_digest is not None and tool_schema_digest != expected_tool_digest:
            raise ContextIntegrityError("tool_schema_digest 与 tools 不一致")
        caller_drafts = self._normalize_caller_drafts(new_message_drafts, purpose=purpose, site=site,
                                                     actor=actor)
        message_ids_list: list[str] = []
        for message in normalized_messages:
            if message.role == "system":
                continue
            if message.message_id not in message_ids_list:
                message_ids_list.append(message.message_id)
        caller_by_message = {str(draft.payload.get("message_id")): draft for draft in caller_drafts}
        unknown_draft_ids = set(caller_by_message) - set(message_ids_list)
        if unknown_draft_ids:
            raise ContextIntegrityError(f"new_message_drafts 引用了请求外的消息: {sorted(unknown_draft_ids)}")
        if request_id is None:
            seed = digest_json({
                "purpose": purpose, "site": {"task_id": site.task_id, "node_id": site.node_id,
                                        "branch_id": site.branch_id, "visit": site.visit},
                "system_digest": expected_system_digest, "tool_schema_digest": expected_tool_digest,
                "bind_digest": expected_bind_digest,
                "messages": [{"id": message.message_id, "role": message.role,
                              "digest": message.content_ref.digest if message.content_ref is not None else None}
                             for message in normalized_messages if message.role != "system"],
            })
            request_id = f"aux:{purpose}:{site.task_id}:{site.node_id}:v{site.visit}:{seed.split(':')[1][:16]}"
        view = await self.store.load(site.task_id)
        committed_message_ids: set[str] = set()
        for event in view.history:
            if event.type in ("message.instruction", "message.reference", "model.responded"):
                mid = event.payload.get("message_id")
                if isinstance(mid, str):
                    committed_message_ids.add(mid)
        for message in normalized_messages:
            if message.role == "system":
                continue
            if message.source_event_id is not None and message.message_id not in committed_message_ids:
                raise ContextIntegrityError(f"引用了未提交消息: {message.message_id}")
        context_digest = digest_json({
            "purpose": purpose, "request_id": request_id, "system_digest": expected_system_digest,
            "tool_schema_digest": expected_tool_digest, "bind_digest": expected_bind_digest,
            "messages": [{"id": message.message_id, "role": message.role,
                          "digest": message.content_ref.digest if message.content_ref is not None else None,
                          "runtime_reference": message.runtime_reference,
                          "is_model_reply": message.is_model_reply}
                         for message in normalized_messages if message.role != "system"],
        })
        existing_request = next(
            (event for event in view.history
             if event.type == "model.requested" and event.payload.get("request_id") == request_id), None)
        decision_id: str | None = None
        request_commit_id: str | None = None
        next_attempt = 1
        if existing_request is not None:
            existing_payload = existing_request.payload
            for key, expected in (("purpose", purpose), ("node_id", site.node_id),
                                  ("branch_id", site.branch_id), ("visit", site.visit),
                                  ("system_digest", expected_system_digest),
                                  ("tool_schema_digest", expected_tool_digest),
                                  ("bind_digest", expected_bind_digest)):
                if existing_payload.get(key) != expected:
                    raise IdempotencyConflictError(f"同一 request_id 的 model.requested 冲突: {key}")
            existing_ids = existing_payload.get("message_ids")
            if existing_ids != message_ids_list:
                raise IdempotencyConflictError("同一 request_id 的 model.requested 消息集冲突")
            decision_id = _context_decision_id(view, request_id)
            request_commit_id = existing_request.commit_id
            existing_responded = next(
                (event for event in view.history
                 if event.type == "model.responded" and event.payload.get("request_id") == request_id), None)
            if existing_responded is not None:
                if decision_id is None:
                    raise RecoveryError("已提交 model.responded 缺少 H-CONTEXT allow 决定")
                response = await self._reconstruct_response(existing_responded)
                usage = response.usage
                content_ref = content_ref_from_dict(existing_responded.payload["content_ref"])
                return AuxiliaryModelOutcome(
                    ok=True, status="completed", purpose=purpose, request_id=request_id,
                    message_id=str(existing_responded.payload.get("message_id")), response=response,
                    raw_text=response.content, content_ref=content_ref, usage=usage,
                    decision_id=decision_id, request_commit_id=request_commit_id,
                    outcome_commit_id=existing_responded.commit_id, replayed=True,
                )
            failed_events = [event for event in view.history
                             if event.type == "model.failed" and event.payload.get("request_id") == request_id]
            terminal_failures = [event for event in failed_events if event.payload.get("terminal") is True]
            if terminal_failures:
                last_failed = terminal_failures[-1]
                failure = self._failure_from_event(last_failed)
                if decision_id is None:
                    raise RecoveryError("已提交 model.failed 缺少 H-CONTEXT allow 决定")
                return AuxiliaryModelOutcome(
                    ok=False, status="failed", purpose=purpose, request_id=request_id, message_id="",
                    failure=failure, decision_id=decision_id, reason_code="model_failed",
                    request_commit_id=request_commit_id, outcome_commit_id=last_failed.commit_id,
                    replayed=True,
                )
            next_attempt = max([int(event.payload.get("attempt") or 0) for event in failed_events] + [0]) + 1
            if decision_id is None:
                raise RecoveryError("可恢复的 model.requested 缺少 H-CONTEXT allow 决定")
        else:
            context_request = ContextRequest(
                task_id=site.task_id, node_id=site.node_id, branch_id=site.branch_id, visit=site.visit,
                role=site.role, stage=site.stage, owner_scope=site.owner_scope,
                target_url=site.target_url, claim_generation=fence.generation,
                system_digest=expected_system_digest, message_ids=tuple(message_ids_list),
                tool_schema_digest=expected_tool_digest, context_digest=context_digest,
                node_ref=site.node_ref, view=view, purpose=purpose, request_id=request_id,
                facts={**(dict(context_facts or {})), "purpose": purpose, "request_id": request_id},
            )

            async def on_context_allow(tx: TaskTransaction, context_decision_id: str, result: PolicyResult,
                                       obligation_ids: tuple[str, ...]) -> None:
                drafts = self._build_message_drafts(
                    messages=normalized_messages, site=site, purpose=purpose, request_id=request_id,
                    decision_id=context_decision_id, actor=actor, reference_kind=reference_kind,
                    instruction_source=instruction_source,
                    reference_policy_decision_id=reference_policy_decision_id,
                    caller_drafts=caller_by_message,
                )
                if drafts:
                    await tx.append(drafts)
                requested_payload: dict[str, JsonValue] = {
                    "request_id": request_id, "node_id": site.node_id, "branch_id": site.branch_id,
                    "visit": site.visit, "purpose": purpose, "message_ids": message_ids_list,
                    "system_digest": expected_system_digest, "tool_schema_digest": expected_tool_digest,
                    "binding": normalized_binding, "bind_digest": expected_bind_digest,
                    "estimated_input_tokens": estimated_input_tokens,
                    "max_output_tokens": max_output_tokens,
                }
                await tx.append([EventDraft(
                    event_id=f"ev:model.requested:{request_id}", type="model.requested",
                    payload=requested_payload, actor=actor, **site.envelope(),
                )])

            context_commit = await self.committer.commit(
                task_id=site.task_id, fence=fence, hook="context", request=context_request,
                subject_ref=request_id, input_digest=context_digest,
                on_allow=on_context_allow, view=view, actor=actor,
                branch_id=site.branch_id, target_url=site.target_url,
            )
            if context_commit.decision is Decision.DENY:
                return AuxiliaryModelOutcome(
                    ok=False, status="denied", purpose=purpose, request_id=request_id, message_id="",
                    decision_id=context_commit.decision_id,
                    reason_code=context_commit.result.reason_code or "context_denied",
                    request_commit_id=None,
                )
            decision_id = context_commit.decision_id
            request_commit_id = context_commit.commit_id

        model_request = ModelRequest(
            request_id=request_id, task_id=site.task_id, node_id=site.node_id,
            branch_id=site.branch_id, visit=site.visit, purpose=purpose,
            messages=normalized_messages, tools=normalized_tools, system_prompt=system_prompt,
            system_digest=expected_system_digest, tool_schema_digest=expected_tool_digest,
            binding=normalized_binding, bind_digest=expected_bind_digest,
            estimated_input_tokens=estimated_input_tokens, max_output_tokens=max_output_tokens, round=1,
        )

        async def _commit_outcome(drafts: Sequence[EventDraft], outcome: AuxiliaryModelOutcome) -> AuxiliaryModelOutcome:
            tx_outcome = await self.store.begin(site.task_id, fence)
            try:
                if drafts:
                    await tx_outcome.append(drafts)
                if on_outcome is not None:
                    await on_outcome(tx_outcome, outcome)
                result = await tx_outcome.commit()
            except BaseException:
                rollback = getattr(tx_outcome, "rollback", None)
                if callable(rollback):
                    await rollback()
                raise
            commit_id = result.get("commit_id") if isinstance(result, Mapping) else None
            return replace(outcome, outcome_commit_id=str(commit_id) if commit_id is not None else None)

        try:
            response = await self.model.complete(model_request)
        except Exception as exc:
            error_class = type(exc).__name__
            inferred_retryable = getattr(exc, "retryable", None)
            inferred_terminal = getattr(exc, "terminal", None)
            error_retryable = (retryable if isinstance(retryable, bool) else
                               inferred_retryable if isinstance(inferred_retryable, bool) else False)
            error_terminal = (terminal if isinstance(terminal, bool) else
                              inferred_terminal if isinstance(inferred_terminal, bool) else True)
            raw_error_attempt = getattr(exc, "attempt", None)
            error_attempt = (raw_error_attempt if isinstance(raw_error_attempt, int) and not isinstance(raw_error_attempt, bool)
                             and raw_error_attempt >= 1 else next_attempt)
            error_message = sanitize_error_message(f"{error_class}: {exc}", limit=1000) or error_class
            failure = AuxiliaryModelFailure(
                request_id=request_id, error_class=error_class, retryable=error_retryable,
                attempt=error_attempt, terminal=error_terminal, error_message=error_message,
            )
            failed_draft = EventDraft(
                event_id=f"ev:model.failed:{request_id}:{error_attempt}", type="model.failed",
                payload={"request_id": request_id, "error_class": error_class,
                         "retryable": error_retryable, "attempt": error_attempt,
                         "terminal": error_terminal, "error_ref": None, "error_message": error_message},
                actor=actor, **site.envelope(),
            )
            outcome = AuxiliaryModelOutcome(
                ok=False, status="failed", purpose=purpose, request_id=request_id, message_id="",
                failure=failure, decision_id=decision_id, reason_code="model_failed",
                request_commit_id=request_commit_id,
            )
            return await _commit_outcome([failed_draft], outcome)

        if not isinstance(response, ModelResponse):
            raise ContextIntegrityError("ModelPort 必须返回 ModelResponse")
        if type(response.content) is not str:
            raise ContextIntegrityError("ModelResponse.content 必须是字符串")
        raw_calls = response.tool_calls
        if not isinstance(raw_calls, (tuple, list)):
            raise ContextIntegrityError("ModelResponse.tool_calls 必须是序列")
        content_ref = await self.store.put_content(response.content.encode("utf-8"), encoding="utf-8",
                                                  media_type="text/plain; charset=utf-8")
        message_id = response.message_id or f"msg:{request_id}:reply"
        turn_id = f"aux:{purpose}:{request_id}"
        usage_source = response.usage if isinstance(response.usage, Mapping) else {}
        usage: dict[str, JsonValue] = {
            "prompt_tokens": usage_source.get("prompt_tokens"),
            "completion_tokens": usage_source.get("completion_tokens"),
            "total_tokens": usage_source.get("total_tokens"),
            "model": str(usage_source.get("model") or normalized_binding.get("model") or "unknown"),
        }
        tool_calls_payload: list[JsonValue] = []
        call_drafts: list[EventDraft] = []
        for index, item in enumerate(raw_calls):
            if not isinstance(item, ModelToolCall):
                raise ContextIntegrityError("ModelResponse.tool_calls 项必须是 ModelToolCall")
            if type(item.name) is not str or not item.name:
                raise ContextIntegrityError("辅助模型工具调用缺少 name")
            args_normalized = normalize_json(item.arguments)
            if not isinstance(args_normalized, dict):
                raise ContextIntegrityError("辅助模型工具调用参数必须是 JSON 对象")
            raw_ref = await self.store.put_content(canonical_json_bytes(args_normalized), encoding="utf-8",
                                                  media_type="application/json")
            call_id = f"call:{request_id}:{index}"
            tool_calls_payload.append({
                "call_id": call_id, "native_call_id": item.native_call_id, "name": item.name,
                "arguments_ref": content_ref_to_dict(raw_ref), "arguments_digest": raw_ref.digest,
            })
            call_drafts.append(EventDraft(
                event_id=f"ev:tool.call:{call_id}", type="tool.call",
                payload={"call_id": call_id, "native_call_id": item.native_call_id,
                         "node_id": site.node_id, "branch_id": site.branch_id, "visit": site.visit,
                         "turn_id": turn_id, "request_id": request_id,
                         "assistant_message_id": message_id, "tool_name": item.name,
                         "raw_arguments_ref": content_ref_to_dict(raw_ref),
                         "raw_arguments_digest": raw_ref.digest},
                actor={"kind": "model", "id": message_id, "node_id": site.node_id},
                **site.envelope(),
            ))
        responded_payload: dict[str, JsonValue] = {
            "request_id": request_id, "message_id": message_id, "role": "assistant",
            "runtime_reference": False, "content_ref": content_ref_to_dict(content_ref),
            "tool_calls": tool_calls_payload, "finish_reason": response.finish_reason or "stop",
            "usage": usage, "provider_response_id": response.provider_response_id,
        }
        responded_draft = EventDraft(
            event_id=f"ev:model.responded:{request_id}", type="model.responded",
            payload=responded_payload,
            actor={"kind": "model", "id": message_id, "node_id": site.node_id},
            **site.envelope(),
        )
        outcome = AuxiliaryModelOutcome(
            ok=True, status="completed", purpose=purpose, request_id=request_id,
            message_id=message_id, response=response, raw_text=response.content,
            content_ref=content_ref, usage=usage, decision_id=decision_id,
            request_commit_id=request_commit_id,
        )
        return await _commit_outcome([responded_draft] + call_drafts, outcome)


__all__ = [
    "AUXILIARY_MODEL_PURPOSES", "AuxiliaryModelCaller", "AuxiliaryModelFailure",
    "AuxiliaryModelOutcome", "ModelCallSite",
]
