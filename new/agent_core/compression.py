"""上下文压缩通用内核：trigger/预算预留/摘要调用/覆盖校验/原子提交 context.compressed。"""
from __future__ import annotations

import inspect
from collections.abc import Awaitable, Callable, Mapping, Sequence, Set as AbstractSet
from dataclasses import dataclass
from typing import Any, Protocol

from .auxiliary import AuxiliaryModelCaller, AuxiliaryModelOutcome, ModelCallSite
from .contracts import (
    ContentRef, EventDraft, JsonValue, NodeRef, ProjectedMessage, TaskView, WriteFence,
    content_ref_from_dict, content_ref_to_dict, digest_json, normalize_json,
)
from .errors import CompressionError
from .events import build_default_event_registry
from .guard import PolicyCommitter
from .policy import ContextRequest, Decision, PolicyResult
from .projections import EventMessageProjector
from .session import ToolSpec
from .task_store import TaskStore, TaskTransaction

TokenCounter = Callable[[str], int]


def default_token_counter(text: str) -> int:
    """零依赖通用回退估算（按字符数）；产品适配应注入自身 tokenizer 计数。"""
    return len(text)


@dataclass(frozen=True)
class ContextBudget:
    """上下文预算：预留输出/safety 后的输入预算与压缩触发阈值（通用、非产品提示词）。"""

    context_window: int
    max_output_tokens: int
    safety_margin_tokens: int = 0
    trigger_ratio: float = 0.8

    def __post_init__(self) -> None:
        for name in ("context_window", "max_output_tokens", "safety_margin_tokens"):
            value = getattr(self, name)
            if type(value) is not int or isinstance(value, bool) or value < 0:
                raise CompressionError(f"ContextBudget.{name} 必须是非负整数")
        if self.context_window <= 0:
            raise CompressionError("ContextBudget.context_window 必须为正数")
        if self.max_output_tokens + self.safety_margin_tokens >= self.context_window:
            raise CompressionError("输出预留与 safety margin 必须小于上下文窗口")
        if type(self.trigger_ratio) is not float or not (0.0 < self.trigger_ratio <= 1.0):
            raise CompressionError("ContextBudget.trigger_ratio 必须在 (0, 1] 内")

    @property
    def available_input_tokens(self) -> int:
        return self.context_window - self.max_output_tokens - self.safety_margin_tokens

    @property
    def trigger_tokens(self) -> int:
        return max(1, int(self.available_input_tokens * self.trigger_ratio))

    def should_compress(self, estimated_input_tokens: int) -> bool:
        _require_token_count(estimated_input_tokens, name="estimated_input_tokens")
        return estimated_input_tokens >= self.trigger_tokens

    def fits(self, estimated_input_tokens: int) -> bool:
        _require_token_count(estimated_input_tokens, name="estimated_input_tokens")
        return estimated_input_tokens <= self.available_input_tokens

    def reserve(self, estimated_input_tokens: int, *, max_output_tokens: int | None = None) -> "BudgetReservation":
        _require_token_count(estimated_input_tokens, name="estimated_input_tokens")
        output = self.max_output_tokens if max_output_tokens is None else max_output_tokens
        if type(output) is not int or isinstance(output, bool) or output < 0:
            raise CompressionError("max_output_tokens 必须是非负整数")
        if output > self.max_output_tokens:
            raise CompressionError("请求的输出预留超过预算上限")
        available = self.context_window - output - self.safety_margin_tokens
        if available <= 0:
            raise CompressionError("预算预留后没有可用输入空间")
        trigger = max(1, int(available * self.trigger_ratio))
        return BudgetReservation(
            context_window=self.context_window, max_output_tokens=output,
            safety_margin_tokens=self.safety_margin_tokens,
            estimated_input_tokens=estimated_input_tokens,
            available_input_tokens=available, trigger_tokens=trigger,
        )


def _require_token_count(value: Any, *, name: str) -> int:
    if type(value) is not int or isinstance(value, bool) or value < 0:
        raise CompressionError(f"{name} 必须是非负整数")
    return value


@dataclass(frozen=True)
class BudgetReservation:
    context_window: int
    max_output_tokens: int
    safety_margin_tokens: int
    estimated_input_tokens: int
    available_input_tokens: int
    trigger_tokens: int

    @property
    def within_budget(self) -> bool:
        return self.estimated_input_tokens <= self.available_input_tokens

    @property
    def out_of_budget(self) -> bool:
        return not self.within_budget

    @property
    def should_compress(self) -> bool:
        return self.estimated_input_tokens >= self.trigger_tokens


@dataclass(frozen=True)
class CompressionProtectionRequest:
    view: TaskView
    node_id: str
    branch_id: str
    visit: int
    messages: tuple[ProjectedMessage, ...]


class CompressionProtection(Protocol):
    """插件业务保护：返回当前上下文里必须保留、不得被覆盖的消息 ID。"""

    def protected_message_ids(self, request: CompressionProtectionRequest) -> AbstractSet[str] | Sequence[str]: ...


@dataclass(frozen=True)
class CompressionPlan:
    compression_id: str
    task_id: str
    node_id: str
    branch_id: str
    visit: int
    role: str
    stage: str
    owner_scope: str
    target_url: str | None
    method: str
    covered_message_ids: tuple[str, ...]
    covered_digests: tuple[str, ...]
    seq_from: int
    seq_to: int
    preserved_message_ids: tuple[str, ...]
    summary_ref: ContentRef
    summary_digest: str
    tokens_before: int
    tokens_after: int


@dataclass(frozen=True)
class CompressionCommitResult:
    compression_id: str
    committed: bool
    event_id: str | None = None
    commit_id: str | None = None
    seqs: tuple[int, ...] = ()
    policy_decision_id: str | None = None
    reason_code: str = ""
    draft: EventDraft | None = None


@dataclass(frozen=True)
class CompressionWorkflowResult:
    summary: AuxiliaryModelOutcome
    plan: CompressionPlan | None = None
    commit: CompressionCommitResult | None = None


class CompressionKernel:
    """通用压缩内核：不写死产品提示词；业务保护/摘要提示与 tokenizer 由插件注入。"""

    def __init__(self, store: TaskStore, *, committer: PolicyCommitter | None = None,
                 projector: EventMessageProjector | None = None,
                 token_counter: TokenCounter | None = None,
                 protection: CompressionProtection | Callable[[CompressionProtectionRequest], AbstractSet[str]] | None = None,
                 actor: Mapping[str, JsonValue] | None = None) -> None:
        self.store = store
        self.committer = committer
        self.projector = projector or EventMessageProjector()
        self.token_counter: TokenCounter = token_counter or default_token_counter
        self.protection = protection
        self.actor: dict[str, JsonValue] = (dict(actor) if actor is not None
                                            else {"kind": "runtime", "id": "compression-kernel"})

    async def effective_messages(self, view: TaskView, node_id: str, visit: int) -> tuple[ProjectedMessage, ...]:
        return tuple(self.projector.project(view, node_id=node_id, visit=visit))

    async def _content_text(self, ref: ContentRef) -> str:
        data = await self.store.get_content(ref)
        try:
            return data.decode("utf-8")
        except UnicodeDecodeError:
            return data.decode("utf-8", errors="replace")

    async def estimate_tokens(self, messages: Sequence[ProjectedMessage]) -> int:
        total = 0
        for message in messages:
            if message.content_ref is None:
                continue
            text = await self._content_text(message.content_ref)
            value = self.token_counter(text)
            if type(value) is not int or isinstance(value, bool) or value < 0:
                raise CompressionError("token_counter 必须返回非负整数")
            total += value
        return total

    async def _protected_ids(self, *, view: TaskView, node_ref: NodeRef,
                             messages: tuple[ProjectedMessage, ...],
                             explicit: Sequence[str] | None) -> set[str]:
        by_id = {message.message_id: message for message in messages}
        protected = set(explicit or ())
        for item in protected:
            if type(item) is not str or not item:
                raise CompressionError("protected_message_ids 必须是非空字符串")
        if self.protection is not None:
            request = CompressionProtectionRequest(
                view=view, node_id=node_ref.node_id, branch_id=node_ref.branch_id or "",
                visit=node_ref.visit, messages=messages,
            )
            method = getattr(self.protection, "protected_message_ids", None)
            if callable(method):
                raw = method(request)
            elif callable(self.protection):
                raw = self.protection(request)
            else:
                raise CompressionError("protection 必须提供 protected_message_ids 或可调用")
            if inspect.isawaitable(raw):
                raw = await raw
            if isinstance(raw, (str, bytes, bytearray)) or not isinstance(raw, (set, frozenset, list, tuple)):
                raise CompressionError("protection 必须返回消息 ID 集合/序列")
            for item in raw:
                if type(item) is not str or not item:
                    raise CompressionError("protection 返回了非法消息 ID")
                protected.add(item)
        missing = sorted(item for item in protected if item not in by_id)
        if missing:
            raise CompressionError(f"保护/保留引用了不存在的消息: {missing}")
        return protected

    async def _prepare_coverage(self, *, view: TaskView, node_ref: NodeRef,
                               covered_message_ids: Sequence[str],
                               preserved_message_ids: Sequence[str],
                               protected_message_ids: Sequence[str] | None,
                               ) -> tuple[tuple[ProjectedMessage, ...], dict[str, ProjectedMessage],
                                          tuple[str, ...], tuple[str, ...], int, int, tuple[str, ...], int]:
        if type(node_ref.branch_id) is not str or not node_ref.branch_id:
            raise CompressionError("压缩计划需要非空 branch_id")
        messages = await self.effective_messages(view, node_ref.node_id, node_ref.visit)
        by_id: dict[str, ProjectedMessage] = {}
        for message in messages:
            if message.message_id in by_id:
                raise CompressionError(f"上下文中消息 ID 重复: {message.message_id}")
            by_id[message.message_id] = message
        covered_list: list[str] = []
        for item in covered_message_ids:
            if type(item) is not str or not item:
                raise CompressionError("covered_message_ids 必须是非空字符串")
            if item in covered_list:
                raise CompressionError(f"covered_message_ids 重复: {item}")
            covered_list.append(item)
        if not covered_list:
            raise CompressionError("covered_message_ids 不能为空")
        covered_set = set(covered_list)
        protected = await self._protected_ids(view=view, node_ref=node_ref, messages=messages,
                                              explicit=protected_message_ids)
        protected_covered = sorted(protected & covered_set)
        if protected_covered:
            raise CompressionError(f"覆盖了插件保护的保留消息: {protected_covered}")
        preserved: set[str] = set(protected)
        for item in preserved_message_ids:
            if type(item) is not str or not item:
                raise CompressionError("preserved_message_ids 必须是非空字符串")
            if item not in by_id:
                raise CompressionError(f"保留消息不存在: {item}")
            preserved.add(item)
        if preserved & covered_set:
            raise CompressionError("preserved_message_ids 与 covered_message_ids 冲突")
        missing_covered = [item for item in covered_list if item not in by_id]
        if missing_covered:
            raise CompressionError(f"覆盖消息不存在: {missing_covered}")
        covered_digests: list[str] = []
        seq_values: list[int] = []
        for item in covered_list:
            message = by_id[item]
            if message.role == "system":
                raise CompressionError("不得覆盖 system 消息")
            if message.content_ref is None:
                raise CompressionError(f"覆盖消息缺少 content_ref: {item}")
            covered_digests.append(message.content_ref.digest)
            if type(message.source_seq) is not int or message.source_seq < 1:
                raise CompressionError(f"覆盖消息缺少事件 seq: {item}")
            seq_values.append(message.source_seq)
        preserved_ordered = tuple(message.message_id for message in messages
                                  if message.message_id in preserved)
        tokens_before = await self.estimate_tokens(messages)
        return (messages, by_id, tuple(covered_list), tuple(covered_digests), min(seq_values), max(seq_values),
                preserved_ordered, tokens_before)

    async def build_plan(self, *, node_ref: NodeRef, covered_message_ids: Sequence[str],
                         summary_ref: ContentRef, summary_digest: str | None = None,
                         method: str = "summary", preserved_message_ids: Sequence[str] = (),
                         protected_message_ids: Sequence[str] | None = None,
                         compression_id: str | None = None, view: TaskView | None = None,
                         tokens_before: int | None = None, tokens_after: int | None = None) -> CompressionPlan:
        if not isinstance(summary_ref, ContentRef):
            raise CompressionError("summary_ref 必须是 ContentRef")
        if method not in ("summary", "trim", "overlay"):
            raise CompressionError(f"非法压缩方法: {method!r}")
        current_view = view if view is not None else await self.store.load(node_ref.task_id)
        await self.store.get_content(summary_ref)
        expected_summary_digest = summary_digest if summary_digest is not None else summary_ref.digest
        if expected_summary_digest != summary_ref.digest:
            raise CompressionError("summary_digest 与 summary_ref 摘要不一致")
        (messages, _by_id, covered_ids, covered_digests, seq_from, seq_to,
         preserved_ids, estimated_before) = await self._prepare_coverage(
            view=current_view, node_ref=node_ref, covered_message_ids=covered_message_ids,
            preserved_message_ids=preserved_message_ids, protected_message_ids=protected_message_ids,
        )
        before = _require_token_count(estimated_before if tokens_before is None else tokens_before,
                                      name="tokens_before")
        if tokens_after is None:
            remaining = [message for message in messages if message.message_id not in set(covered_ids)]
            summary_text = await self._content_text(summary_ref)
            summary_tokens = self.token_counter(summary_text)
            if type(summary_tokens) is not int or isinstance(summary_tokens, bool) or summary_tokens < 0:
                raise CompressionError("token_counter 必须返回非负整数")
            after = await self.estimate_tokens(remaining) + summary_tokens
        else:
            after = _require_token_count(tokens_after, name="tokens_after")
        if compression_id is None:
            seed = digest_json({"task_id": node_ref.task_id, "node_id": node_ref.node_id,
                                "visit": node_ref.visit, "covered": list(covered_ids),
                                "summary_digest": summary_ref.digest})
            compression_id = f"comp:{node_ref.node_id}:{node_ref.visit}:{seed.split(':', 1)[1][:16]}"
        if type(compression_id) is not str or not compression_id:
            raise CompressionError("compression_id 不能为空")
        return CompressionPlan(
            compression_id=compression_id, task_id=node_ref.task_id, node_id=node_ref.node_id,
            branch_id=str(node_ref.branch_id), visit=node_ref.visit, role=node_ref.role,
            stage=node_ref.stage, owner_scope=node_ref.owner_scope, target_url=node_ref.target_url,
            method=method, covered_message_ids=covered_ids, covered_digests=covered_digests,
            seq_from=seq_from, seq_to=seq_to, preserved_message_ids=preserved_ids,
            summary_ref=summary_ref, summary_digest=expected_summary_digest,
            tokens_before=before, tokens_after=after,
        )

    def build_draft(self, plan: CompressionPlan, *, policy_decision_id: str | None = None) -> EventDraft:
        payload: dict[str, JsonValue] = {
            "compression_id": plan.compression_id, "node_id": plan.node_id,
            "branch_id": plan.branch_id, "visit": plan.visit,
            "covered_message_ids": list(plan.covered_message_ids),
            "covered_seq_range": {"from": plan.seq_from, "to": plan.seq_to},
            "covered_digests": list(plan.covered_digests),
            "summary_ref": content_ref_to_dict(plan.summary_ref),
            "summary_digest": plan.summary_digest, "method": plan.method,
            "preserved_message_ids": list(plan.preserved_message_ids),
            "tokens_before": plan.tokens_before, "tokens_after": plan.tokens_after,
            "policy_decision_id": policy_decision_id,
        }
        return EventDraft(
            event_id=f"ev:context.compressed:{plan.compression_id}", type="context.compressed",
            payload=payload, branch_id=plan.branch_id, node_id=plan.node_id, visit=plan.visit,
            role=plan.role, stage=plan.stage, owner_scope=plan.owner_scope,
            target_url=plan.target_url, actor=self.actor,
        )

    async def validate_draft(self, draft: EventDraft, *, view: TaskView | None = None,
                             node_ref: NodeRef | None = None) -> None:
        if not isinstance(draft, EventDraft) or draft.type != "context.compressed":
            raise CompressionError("需要 context.compressed 草稿")
        violations = build_default_event_registry().validate(draft)
        if violations:
            raise CompressionError(f"context.compressed 非法: {', '.join(violations)}")
        payload = draft.payload
        if node_ref is not None:
            task_id = node_ref.task_id
        elif view is not None:
            task_id = view.task_id
        else:
            raise CompressionError("validate_draft 需要 view 或 node_ref 确定任务")
        node_id = str(payload.get("node_id"))
        branch_id = str(payload.get("branch_id"))
        visit = int(payload.get("visit"))
        role = draft.role or (node_ref.role if node_ref is not None else "")
        stage = draft.stage or (node_ref.stage if node_ref is not None else "")
        owner_scope = draft.owner_scope or (node_ref.owner_scope if node_ref is not None else "")
        target_url = draft.target_url if node_ref is None else node_ref.target_url
        current_view = view if view is not None else await self.store.load(task_id)
        synthetic = NodeRef(
            task_id=task_id, node_id=node_id, branch_id=branch_id, visit=visit, node_type="",
            role=role, stage=stage, owner_scope=owner_scope, target_url=target_url,
        )
        summary_ref = content_ref_from_dict(payload.get("summary_ref"))
        covered = payload.get("covered_message_ids")
        preserved = payload.get("preserved_message_ids")
        digests = payload.get("covered_digests")
        seq_range = payload.get("covered_seq_range")
        if not isinstance(covered, list) or not isinstance(preserved, list) or not isinstance(digests, list):
            raise CompressionError("context.compressed 覆盖字段类型非法")
        if not isinstance(seq_range, Mapping):
            raise CompressionError("covered_seq_range 非法")
        (_messages, by_id, _covered_ids, expected_digests, expected_from, expected_to,
         expected_preserved, _before) = await self._prepare_coverage(
            view=current_view, node_ref=synthetic, covered_message_ids=covered,
            preserved_message_ids=preserved, protected_message_ids=None,
        )
        if digests != list(expected_digests):
            raise CompressionError("covered_digests 与当前上下文消息摘要不符")
        if preserved != list(expected_preserved):
            raise CompressionError("preserved_message_ids 与保护/存在消息不一致")
        if seq_range.get("from") != expected_from or seq_range.get("to") != expected_to:
            raise CompressionError("covered_seq_range 与覆盖消息来源序不符")
        if payload.get("summary_digest") != summary_ref.digest:
            raise CompressionError("summary_digest 与 summary_ref 不一致")
        await self.store.get_content(summary_ref)
        if payload.get("method") not in ("summary", "trim", "overlay"):
            raise CompressionError("非法压缩方法")
        for key in ("tokens_before", "tokens_after"):
            _require_token_count(payload.get(key), name=key)
        if not isinstance(payload.get("compression_id"), str) or not payload.get("compression_id"):
            raise CompressionError("compression_id 不能为空")

    async def commit_draft(self, draft: EventDraft, fence: WriteFence, *, view: TaskView | None = None,
                           node_ref: NodeRef | None = None) -> CompressionCommitResult:
        task_id = node_ref.task_id if node_ref is not None else None
        if task_id is None:
            payload = draft.payload if isinstance(draft, EventDraft) else {}
            payload_task = payload.get("task_id")
            if isinstance(payload_task, str) and payload_task:
                task_id = payload_task
            elif view is not None:
                task_id = view.task_id
            else:
                raise CompressionError("commit_draft 需要 view 或 node_ref 确定 task_id")
        current_view = view if view is not None else await self.store.load(task_id)
        await self.validate_draft(draft, view=current_view, node_ref=node_ref)
        tx = await self.store.begin(task_id, fence)
        try:
            committed = await tx.append([draft])
            result = await tx.commit()
        except BaseException:
            rollback = getattr(tx, "rollback", None)
            if callable(rollback):
                await rollback()
            raise
        seqs = result.get("seqs") if isinstance(result, Mapping) else []
        return CompressionCommitResult(
            compression_id=str(draft.payload.get("compression_id")), committed=True,
            event_id=draft.event_id, commit_id=str(result.get("commit_id")) if isinstance(result, Mapping) else None,
            seqs=tuple(int(item) for item in (seqs or [])), draft=draft,
        )

    async def commit_plan(self, plan: CompressionPlan, fence: WriteFence, *, view: TaskView | None = None,
                          via_policy: bool = True) -> CompressionCommitResult:
        current_view = view if view is not None else await self.store.load(plan.task_id)
        plain_draft = self.build_draft(plan)
        node_ref = NodeRef(
            task_id=plan.task_id, node_id=plan.node_id, branch_id=plan.branch_id, visit=plan.visit,
            node_type="", role=plan.role, stage=plan.stage, owner_scope=plan.owner_scope,
            target_url=plan.target_url,
        )
        await self.validate_draft(plain_draft, view=current_view, node_ref=node_ref)
        if self.committer is not None and via_policy:
            context_digest = digest_json(dict(plain_draft.payload))
            context_request = ContextRequest(
                task_id=plan.task_id, node_id=plan.node_id, branch_id=plan.branch_id,
                visit=plan.visit, role=plan.role, stage=plan.stage, owner_scope=plan.owner_scope,
                target_url=plan.target_url, claim_generation=fence.generation if fence.kind == "claim" else None,
                system_digest="", tool_schema_digest="", context_digest=context_digest,
                node_ref=node_ref, view=current_view, purpose="compression", request_id=plan.compression_id,
                facts={"operation": "context.compression", "compression_id": plan.compression_id,
                       "covered_message_ids": list(plan.covered_message_ids),
                       "preserved_message_ids": list(plan.preserved_message_ids),
                       "summary_digest": plan.summary_digest, "method": plan.method,
                       "tokens_before": plan.tokens_before, "tokens_after": plan.tokens_after},
            )
            holder: dict[str, EventDraft] = {}

            async def on_allow(tx: TaskTransaction, decision_id: str, result: PolicyResult,
                               obligation_ids: tuple[str, ...]) -> None:
                draft = self.build_draft(plan, policy_decision_id=decision_id)
                holder["draft"] = draft
                await tx.append([draft])

            commit = await self.committer.commit(
                task_id=plan.task_id, fence=fence, hook="context", request=context_request,
                subject_ref=plan.compression_id, input_digest=context_digest,
                on_allow=on_allow, view=current_view, actor=self.actor,
                branch_id=plan.branch_id, target_url=plan.target_url,
            )
            if commit.decision is Decision.DENY:
                return CompressionCommitResult(
                    compression_id=plan.compression_id, committed=False,
                    policy_decision_id=commit.decision_id,
                    reason_code=commit.result.reason_code or "context_denied",
                )
            draft = holder.get("draft") or self.build_draft(plan, policy_decision_id=commit.decision_id)
            return CompressionCommitResult(
                compression_id=plan.compression_id, committed=True, event_id=draft.event_id,
                commit_id=commit.commit_id, seqs=commit.seqs,
                policy_decision_id=commit.decision_id, draft=draft,
            )
        tx = await self.store.begin(plan.task_id, fence)
        try:
            await tx.append([plain_draft])
            result = await tx.commit()
        except BaseException:
            rollback = getattr(tx, "rollback", None)
            if callable(rollback):
                await rollback()
            raise
        seqs = result.get("seqs") if isinstance(result, Mapping) else []
        return CompressionCommitResult(
            compression_id=plan.compression_id, committed=True, event_id=plain_draft.event_id,
            commit_id=str(result.get("commit_id")) if isinstance(result, Mapping) else None,
            seqs=tuple(int(item) for item in (seqs or [])), draft=plain_draft,
        )

    async def summarize_and_commit(
        self, *, caller: AuxiliaryModelCaller, fence: WriteFence, node_ref: NodeRef,
        request_id: str, covered_message_ids: Sequence[str], summary_system_prompt: str,
        summary_messages: Sequence[ProjectedMessage], binding: Mapping[str, JsonValue],
        purpose: str = "summary", method: str = "summary",
        preserved_message_ids: Sequence[str] = (), protected_message_ids: Sequence[str] | None = None,
        summary_reference_kind: str | None = None,
        summary_instruction_source: str = "runtime_instruction",
        summary_tools: Sequence[ToolSpec] = (), estimated_input_tokens: int | None = None,
        max_output_tokens: int | None = None, compression_id: str | None = None,
        via_policy: bool = True,
        on_summary_outcome: Callable[[TaskTransaction, AuxiliaryModelOutcome], Awaitable[None]] | None = None,
    ) -> CompressionWorkflowResult:
        if purpose not in ("summary", "compression") and purpose not in ("control", "admission", "review"):
            raise CompressionError(f"压缩摘要用途非法: {purpose!r}")
        if type(node_ref.branch_id) is not str or not node_ref.branch_id:
            raise CompressionError("压缩需要非空 branch_id")
        view_before = await self.store.load(node_ref.task_id)
        await self._prepare_coverage(
            view=view_before, node_ref=node_ref, covered_message_ids=covered_message_ids,
            preserved_message_ids=preserved_message_ids, protected_message_ids=protected_message_ids,
        )
        site = ModelCallSite.from_node_ref(node_ref, actor=self.actor)
        outcome = await caller.call(
            site=site, fence=fence, purpose=purpose, request_id=request_id,
            messages=summary_messages, system_prompt=summary_system_prompt, binding=binding,
            tools=summary_tools, reference_kind=summary_reference_kind,
            instruction_source=summary_instruction_source,
            estimated_input_tokens=estimated_input_tokens, max_output_tokens=max_output_tokens,
            on_outcome=on_summary_outcome,
        )
        if outcome.status != "completed":
            return CompressionWorkflowResult(summary=outcome, plan=None, commit=None)
        summary_text = outcome.raw_text.strip()
        if not summary_text:
            raise CompressionError("摘要模型返回空正文")
        summary_ref = await self.store.put_content(summary_text.encode("utf-8"), encoding="utf-8",
                                                   media_type="text/plain; charset=utf-8")
        view_after = await self.store.load(node_ref.task_id)
        plan = await self.build_plan(
            node_ref=node_ref, covered_message_ids=covered_message_ids, summary_ref=summary_ref,
            method=method, preserved_message_ids=preserved_message_ids,
            protected_message_ids=protected_message_ids, compression_id=compression_id,
            view=view_after,
        )
        commit = await self.commit_plan(plan, fence, view=view_after, via_policy=via_policy)
        return CompressionWorkflowResult(summary=outcome, plan=plan, commit=commit)


__all__ = [
    "BudgetReservation", "CompressionCommitResult", "CompressionError", "CompressionKernel",
    "CompressionPlan", "CompressionProtection", "CompressionProtectionRequest",
    "CompressionWorkflowResult", "ContextBudget", "TokenCounter", "default_token_counter",
]
