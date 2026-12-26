"""claim 绑定只读内容页、原生查询与 agent-scope 精确节点绑定。

- 绑定字段：task/target/branch/node/visit/claim_generation（可选 claim_token）。
- 所有读取先按当前真实 TaskStore claim 与 node.started claim_generation 验真，失租/漂移/不存在 fail-closed。
- 内容分页使用规范 JSON 哈希（64 位 sha256 hex）与字符偏移，不落第二份正文。
"""
from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping, Sequence
from contextlib import contextmanager
from contextvars import ContextVar, Token
from dataclasses import dataclass, field
from typing import Any

from .contracts import (
    ClaimLease, CommittedEvent, ContentRef, JsonValue, ProjectedMessage, TaskView,
    content_ref_from_dict, content_ref_to_dict, digest_bytes, normalize_json,
)
from .errors import ClaimBindingError
from .events import build_default_event_registry
from .obligations import ObligationLedger
from .projections import EventMessageProjector
from .task_store import TaskStore

NODE_RECORD_KINDS = ("source_result", "primary_history", "obligations")
NODE_RECORD_PAGE_DEFAULT_CHARS = 2000
NODE_RECORD_PAGE_MAX_CHARS = 8000
_HASH_RE = re.compile(r"^[0-9a-f]{64}$")


@dataclass(frozen=True)
class NodeClaimBinding:
    """精确当前执行 claim 绑定；claim_token 仅进程内保存且不进入 repr/日志。"""

    task_id: str
    target_url: str | None
    node_id: str
    visit: int
    claim_generation: int
    branch_id: str | None = None
    claim_token: str | None = field(default=None, repr=False, compare=False)
    role: str = ""
    stage: str = ""
    owner_scope: str = ""
    subject: Mapping[str, Any] = field(default_factory=dict)
    call_id: str | None = None

    @classmethod
    def from_tool_invocation(cls, ctx: Any) -> "NodeClaimBinding":
        fence = getattr(ctx, "fence", None)
        generation = getattr(ctx, "claim_generation", None)
        if fence is None or getattr(fence, "kind", None) != "claim":
            raise ClaimBindingError("工具调用缺少当前 claim 栅栏", reason_code="claim_binding_missing")
        if getattr(fence, "generation", None) != generation:
            raise ClaimBindingError("工具调用栅栏代次与当前 claim 不一致", reason_code="claim_generation_mismatch")
        if not getattr(fence, "task_id", None) or fence.task_id != getattr(ctx, "task_id", None):
            raise ClaimBindingError("工具调用 fence 任务不一致", reason_code="claim_binding_mismatch")
        return cls(
            task_id=str(getattr(ctx, "task_id", "") or ""),
            target_url=str(getattr(ctx, "target_url", "") or "") or None,
            node_id=str(getattr(ctx, "node_id", "") or ""),
            branch_id=(str(getattr(ctx, "branch_id", "") or "") or None),
            visit=int(getattr(ctx, "visit", 0) or 0),
            claim_generation=int(generation or 0),
            claim_token=str(getattr(fence, "claim_token", "") or "") or None,
            role=str(getattr(ctx, "role", "") or ""),
            stage=str(getattr(ctx, "stage", "") or ""),
            owner_scope=str(getattr(ctx, "owner_scope", "") or ""),
            subject={},
        )

    @classmethod
    def from_tool_check_context(cls, ctx: Any) -> "NodeClaimBinding":
        return cls(
            task_id=str(getattr(ctx, "task_id", "") or ""),
            target_url=str(getattr(ctx, "target_url", "") or "") or None,
            node_id=str(getattr(ctx, "node_id", "") or ""),
            branch_id=(str(getattr(ctx, "branch_id", "") or "") or None),
            visit=int(getattr(ctx, "visit", 0) or 0),
            claim_generation=int(getattr(ctx, "claim_generation", 0) or 0),
            claim_token=None,
            role=str(getattr(ctx, "role", "") or ""),
            stage=str(getattr(ctx, "stage", "") or ""),
            owner_scope=str(getattr(ctx, "owner_scope", "") or ""),
            subject=dict(getattr(ctx, "subject", {}) or {}),
            call_id=(str(getattr(ctx, "call_id", "") or "") or None),
        )

    def public_dict(self) -> dict[str, Any]:
        return {
            "task_id": self.task_id, "target_url": self.target_url,
            "node_id": self.node_id, "branch_id": self.branch_id,
            "visit": self.visit, "claim_generation": self.claim_generation,
            "role": self.role, "stage": self.stage, "owner_scope": self.owner_scope,
            "call_id": self.call_id,
        }


ClaimBinding = NodeClaimBinding


@dataclass(frozen=True)
class ResolvedNodeClaim:
    store: TaskStore
    binding: NodeClaimBinding
    view: TaskView
    state: Any
    node: Any
    branch: Any
    claim: ClaimLease
    node_started_event: CommittedEvent

    @property
    def task_id(self) -> str:
        return self.binding.task_id

    @property
    def target_url(self) -> str | None:
        return self.binding.target_url

    @property
    def node_id(self) -> str:
        return self.node.node_id

    @property
    def branch_id(self) -> str:
        return self.node.branch_id

    @property
    def visit(self) -> int:
        return self.node.visit

    @property
    def claim_generation(self) -> int:
        return self.binding.claim_generation


_CURRENT_BINDING: ContextVar[NodeClaimBinding | None] = ContextVar("agent_core_node_claim_binding", default=None)


def current_node_claim_binding() -> NodeClaimBinding | None:
    return _CURRENT_BINDING.get()


def bind_node_claim(binding: NodeClaimBinding) -> Token[NodeClaimBinding | None]:
    return _CURRENT_BINDING.set(binding)


def reset_node_claim(token: Token[NodeClaimBinding | None]) -> None:
    _CURRENT_BINDING.reset(token)


@contextmanager
def node_claim_scope(binding: NodeClaimBinding):
    token = bind_node_claim(binding)
    try:
        yield binding
    finally:
        reset_node_claim(token)


def _frozen_targets(view: TaskView) -> tuple[str, ...]:
    for event in view.history:
        if event.type == "task.created":
            values = event.payload.get("target_urls")
            if isinstance(values, (list, tuple)):
                return tuple(str(item) for item in values if isinstance(item, str) and item)
    return ()


async def resolve_node_claim(store: TaskStore, binding: NodeClaimBinding) -> ResolvedNodeClaim:
    if not isinstance(binding, NodeClaimBinding):
        raise ClaimBindingError("需要 NodeClaimBinding", reason_code="claim_binding_invalid")
    if type(binding.task_id) is not str or not binding.task_id:
        raise ClaimBindingError("claim 绑定缺少 task_id", reason_code="claim_binding_invalid")
    if type(binding.node_id) is not str or not binding.node_id:
        raise ClaimBindingError("claim 绑定缺少 node_id", reason_code="claim_binding_invalid")
    if type(binding.visit) is not int or binding.visit < 1:
        raise ClaimBindingError("claim 绑定 visit 非法", reason_code="claim_binding_invalid")
    if type(binding.claim_generation) is not int or binding.claim_generation < 1:
        raise ClaimBindingError("claim 绑定 generation 非法", reason_code="claim_binding_invalid")
    if binding.target_url is not None and (type(binding.target_url) is not str or not binding.target_url):
        raise ClaimBindingError("claim 绑定 target_url 非法", reason_code="claim_binding_invalid")
    view = await store.load(binding.task_id)
    claim = view.claim
    if claim is None:
        raise ClaimBindingError("当前任务没有活跃执行 claim", reason_code="claim_inactive")
    if claim.generation != binding.claim_generation:
        raise ClaimBindingError(
            f"claim generation 漂移: 当前 {claim.generation}, 绑定 {binding.claim_generation}",
            reason_code="claim_generation_mismatch",
        )
    if binding.claim_token is not None:
        if not binding.claim_token:
            raise ClaimBindingError("claim 绑定令牌为空", reason_code="claim_token_mismatch")
        if digest_bytes(binding.claim_token.encode("utf-8")) != claim.token_digest:
            raise ClaimBindingError("claim 令牌与当前租约不匹配", reason_code="claim_token_mismatch")
    from .arrange.state import ArrangementState
    state = ArrangementState.from_view(view)
    node = state.nodes.get(binding.node_id)
    if node is None:
        raise ClaimBindingError(f"节点不存在: {binding.node_id}", reason_code="node_missing")
    branch = state.branches.get(node.branch_id)
    if branch is None:
        raise ClaimBindingError(f"节点分支不存在: {node.branch_id}", reason_code="branch_missing")
    if binding.branch_id is not None and binding.branch_id != node.branch_id:
        raise ClaimBindingError("claim 绑定的 branch_id 与节点不一致", reason_code="binding_drift")
    if binding.target_url is not None:
        if binding.target_url not in _frozen_targets(view):
            raise ClaimBindingError("claim 绑定目标不在任务冻结目标内", reason_code="target_not_frozen")
        if node.target_url != binding.target_url:
            raise ClaimBindingError("claim 绑定目标与节点目标不一致", reason_code="binding_drift")
        if branch.target_url != binding.target_url:
            raise ClaimBindingError("claim 绑定目标与分支目标不一致", reason_code="binding_drift")
    elif node.target_url is not None or node.owner_scope != "task":
        raise ClaimBindingError("target 域节点需要精确 target_url 绑定", reason_code="binding_drift")
    if node.visit != binding.visit:
        raise ClaimBindingError(
            f"节点 visit 漂移: 当前 {node.visit}, 绑定 {binding.visit}", reason_code="binding_drift",
        )
    if node.status == "forked":
        raise ClaimBindingError("节点已分叉，绑定前沿漂移", reason_code="binding_drift")
    if binding.role and node.role != binding.role:
        raise ClaimBindingError("claim 绑定角色与节点不一致", reason_code="binding_drift")
    if binding.stage and node.stage != binding.stage:
        raise ClaimBindingError("claim 绑定阶段与节点不一致", reason_code="binding_drift")
    if binding.owner_scope and node.owner_scope != binding.owner_scope:
        raise ClaimBindingError("claim 绑定 owner_scope 与节点不一致", reason_code="binding_drift")
    started_event = None
    for event in view.history:
        if event.type != "node.started":
            continue
        event_node = event.payload.get("node_id") if isinstance(event.payload.get("node_id"), str) else event.node_id
        event_visit = event.payload.get("visit") if isinstance(event.payload.get("visit"), int) else event.visit
        if event_node == binding.node_id and event_visit == binding.visit:
            started_event = event
    if started_event is None:
        raise ClaimBindingError("claim 绑定的节点 visit 未真实 started", reason_code="binding_not_started")
    if started_event.claim_generation != binding.claim_generation:
        raise ClaimBindingError(
            f"node.started claim_generation 漂移: {started_event.claim_generation} != {binding.claim_generation}",
            reason_code="binding_drift",
        )
    if node.status == "finished" and node.outcome == "stopped":
        raise ClaimBindingError("节点已停止，不能读取为当前执行", reason_code="binding_node_stopped")
    return ResolvedNodeClaim(
        store=store, binding=binding, view=view, state=state, node=node, branch=branch,
        claim=claim, node_started_event=started_event,
    )


def match_current_node_claim(
    *, task_id: str | None = None, target_url: str | None = None,
    node_id: str | None = None, visit: int | None = None,
    claim_generation: int | None = None,
) -> NodeClaimBinding:
    """同步校验当前工具上下文的精确节点绑定字段（不做存储 I/O）。"""
    binding = current_node_claim_binding()
    if binding is None:
        raise ClaimBindingError("当前工具上下文没有精确节点 claim 绑定", reason_code="claim_binding_missing")
    if task_id is not None and task_id != binding.task_id:
        raise ClaimBindingError("查询任务身份与当前 claim 绑定不一致", reason_code="binding_drift")
    if target_url is not None and target_url != (binding.target_url or ""):
        raise ClaimBindingError("查询目标身份与当前 claim 绑定不一致", reason_code="binding_drift")
    if node_id is not None and node_id != binding.node_id:
        raise ClaimBindingError("查询节点身份与当前 claim 绑定不一致", reason_code="binding_drift")
    if visit is not None and visit != binding.visit:
        raise ClaimBindingError("查询 visit 与当前 claim 绑定不一致", reason_code="binding_drift")
    if claim_generation is not None and claim_generation != binding.claim_generation:
        raise ClaimBindingError("查询 claim generation 与当前绑定不一致", reason_code="binding_drift")
    return binding


async def require_current_node_claim(
    store: TaskStore, *, task_id: str | None = None,
    target_url: str | None = None, node_id: str | None = None,
    visit: int | None = None, claim_generation: int | None = None,
) -> ResolvedNodeClaim:
    binding = match_current_node_claim(
        task_id=task_id, target_url=target_url, node_id=node_id, visit=visit,
        claim_generation=claim_generation,
    )
    return await resolve_node_claim(store, binding)


def canonical_record_json(value: Any) -> str:
    try:
        normalized = normalize_json(value)
    except ValueError as exc:
        raise ClaimBindingError(str(exc), reason_code="record_not_canonical_json") from None
    return json.dumps(normalized, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def reference_hash(value: Any) -> str:
    text = canonical_record_json(value)
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def page_canonical_record(
    value: Any, *, record_kind: str, record_id: str = "", expected_hash: str,
    offset: int = 0, max_chars: int = NODE_RECORD_PAGE_DEFAULT_CHARS,
    node_id: str = "", visit: int = 0, claim_generation: int = 0,
) -> dict[str, Any]:
    if type(record_kind) is not str or not record_kind:
        raise ClaimBindingError("record_kind 必须是非空字符串", reason_code="record_kind_invalid")
    if type(offset) is not int or offset < 0:
        raise ClaimBindingError("offset 必须是非负整数", reason_code="record_page_invalid")
    if type(max_chars) is not int or not 1 <= max_chars <= NODE_RECORD_PAGE_MAX_CHARS:
        raise ClaimBindingError(
            f"max_chars 必须在 1..{NODE_RECORD_PAGE_MAX_CHARS}", reason_code="record_page_invalid",
        )
    if type(expected_hash) is not str or not _HASH_RE.match(expected_hash):
        raise ClaimBindingError("expected_hash 必须是 64 位小写 sha256 hex", reason_code="record_hash_invalid")
    text = canonical_record_json(value)
    digest = hashlib.sha256(text.encode("utf-8")).hexdigest()
    if expected_hash != digest:
        raise ClaimBindingError("参考记录哈希不匹配，重新读取当前规范记录", reason_code="record_hash_mismatch")
    if offset > len(text):
        raise ClaimBindingError("offset 超出规范记录完整长度", reason_code="record_page_invalid")
    end = min(offset + max_chars, len(text))
    has_more = end < len(text)
    return {
        "record_kind": record_kind, "record_id": record_id,
        "node_id": node_id, "visit": visit, "claim_generation": claim_generation,
        "source_hash": digest, "content_hash": digest,
        "offset": offset, "content": text[offset:end], "total_chars": len(text),
        "next_offset": end if has_more else None, "has_more": has_more,
    }


async def _read_text_ref(store: TaskStore, ref: ContentRef) -> str:
    raw = await store.get_content(ref)
    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError:
        return raw.decode("utf-8", errors="replace")


async def _source_result_value(resolved: ResolvedNodeClaim) -> tuple[Any, str]:
    node = resolved.node
    finished = next(
        (event for event in reversed(resolved.view.history)
         if event.type == "node.finished" and event.payload.get("node_id") == node.node_id
         and event.payload.get("visit") == node.visit),
        None,
    )
    if finished is None:
        raise ClaimBindingError("节点尚未封存 source_result", reason_code="source_result_unavailable")
    outcome = str(finished.payload.get("outcome") or "")
    if outcome not in ("completed", "no_model_completed"):
        raise ClaimBindingError(
            f"节点结果不是成功完成（{outcome or 'unknown'}），没有可读 source_result",
            reason_code="source_result_unavailable",
        )
    if finished.claim_generation != resolved.binding.claim_generation:
        raise ClaimBindingError("node.finished claim_generation 漂移", reason_code="binding_drift")
    raw_ref = finished.payload.get("result_ref")
    if not isinstance(raw_ref, Mapping):
        raise ClaimBindingError("节点结果缺少 result_ref", reason_code="source_result_unavailable")
    ref = content_ref_from_dict(raw_ref)
    text = await _read_text_ref(resolved.store, ref)
    try:
        parsed = json.loads(text)
    except json.JSONDecodeError:
        parsed = text
    try:
        value = normalize_json(parsed)
    except ValueError:
        value = text
    return value, node.node_id


def _primary_source(state: Any, node: Any) -> tuple[str, int] | None:
    events = state.events() if hasattr(state, "events") else ()
    for event in events:
        if event.type != "node.forked":
            continue
        children = event.payload.get("child_node_ids")
        if isinstance(children, (list, tuple)) and node.node_id in [str(item) for item in children]:
            source_id = event.payload.get("node_id") if isinstance(event.payload.get("node_id"), str) else event.node_id
            source_visit = event.payload.get("visit") if isinstance(event.payload.get("visit"), int) else event.visit
            if isinstance(source_id, str) and source_id and isinstance(source_visit, int) and source_visit >= 1:
                return source_id, source_visit
    parent_id = node.parent_node_id
    if isinstance(parent_id, str) and parent_id:
        parent = state.nodes.get(parent_id)
        if parent_id == node.node_id:
            return parent_id, max(1, node.visit - 1)
        if parent is not None:
            return parent_id, parent.visit
    return None


def _message_json(message: ProjectedMessage, content: str | None) -> dict[str, Any]:
    result: dict[str, Any] = {
        "role": message.role, "message_id": message.message_id,
        "content": content if content is not None else "",
        "is_model_reply": message.is_model_reply,
        "runtime_reference": message.runtime_reference,
        "kind": message.kind, "tool_call_id": message.tool_call_id,
        "native_call_id": message.native_call_id,
        "tool_calls": [dict(item) for item in message.tool_calls],
        "source_event_id": message.source_event_id, "source_seq": message.source_seq,
        "tool_state": message.tool_state, "success": message.success,
        "compression_overlay": message.compression_overlay,
        "content_ref": content_ref_to_dict(message.content_ref) if message.content_ref is not None else None,
    }
    return result


async def _primary_history_value(resolved: ResolvedNodeClaim) -> tuple[Any, str]:
    source = _primary_source(resolved.state, resolved.node)
    if source is None:
        raise ClaimBindingError("当前节点没有主来源历史", reason_code="primary_history_unavailable")
    source_id, source_visit = source
    authorized_refs = set(resolved.node.source_refs or ())
    if f"node:{source_id}" not in authorized_refs:
        raise ClaimBindingError("主来源不在当前节点授权 source_refs 内", reason_code="source_not_authorized")
    if source_id != resolved.node.node_id:
        source_node = resolved.state.nodes.get(source_id)
        if source_node is None:
            raise ClaimBindingError("主来源节点不存在", reason_code="primary_history_unavailable")
        if source_node.target_url != resolved.node.target_url:
            raise ClaimBindingError("主来源目标与当前节点不一致", reason_code="source_not_authorized")
        source_stage = source_node.stage
        source_branch = source_node.branch_id
    else:
        if source_visit >= resolved.node.visit:
            raise ClaimBindingError("主来源 visit 不是前序", reason_code="primary_history_unavailable")
        source_stage = resolved.node.stage
        source_branch = resolved.node.branch_id
    if source_visit < 1 or source_visit >= resolved.node.visit and source_id == resolved.node.node_id:
        raise ClaimBindingError("主来源 visit 非法", reason_code="primary_history_unavailable")
    projector = EventMessageProjector(build_default_event_registry())
    try:
        projected = projector.project(resolved.view, node_id=source_id, visit=source_visit)
    except Exception as exc:
        raise ClaimBindingError(f"主来源历史投影失败: {exc}", reason_code="primary_history_invalid") from None
    messages: list[dict[str, Any]] = []
    for message in projected:
        content = None
        if message.content_ref is not None:
            content = await _read_text_ref(resolved.store, message.content_ref)
        messages.append(_message_json(message, content))
    record = {
        "record_type": "primary_history",
        "semantics": "reference_only_not_executable",
        "source": {
            "task_id": resolved.binding.task_id, "target_url": resolved.node.target_url,
            "investigation_node_id": source_id, "node_id": source_id, "visit": source_visit,
            "stage": source_stage, "branch_id": source_branch,
        },
        "node_id": resolved.node.node_id, "visit": resolved.node.visit,
        "messages": messages,
        "source_refs": list(resolved.node.source_refs or ()),
    }
    return record, f"primary_history:{source_id}:v{source_visit}"


def _obligation_json(record: Any) -> dict[str, Any]:
    return {
        "obligation_id": record.obligation_id, "kind": record.kind, "dedup_key": record.dedup_key,
        "status": record.status, "node_type": record.node_type, "role": record.role,
        "stage": record.stage, "owner_scope": record.owner_scope, "target_url": record.target_url,
        "subject": dict(record.subject), "source_refs": list(record.source_refs),
        "proof_kind": record.proof_kind, "required_before": record.required_before,
        "decision_id": record.decision_id, "node_id": record.node_id, "branch_id": record.branch_id,
        "inputs_ref": content_ref_to_dict(record.inputs_ref) if record.inputs_ref is not None else None,
        "proof_ref": content_ref_to_dict(record.proof_ref) if record.proof_ref is not None else None,
        "proof_digest": record.proof_digest, "satisfied_at": record.satisfied_at,
    }


def obligations_record(resolved: ResolvedNodeClaim) -> tuple[Any, str]:
    ledger = ObligationLedger(resolved.view)
    node = resolved.node
    authorized_refs = set(node.source_refs or ()) | {f"node:{node.node_id}"}
    visible: list[Any] = []
    for record in ledger.records:
        own = (record.node_id == node.node_id
               or f"node:{node.node_id}" in record.source_refs
               or (bool(node.decision_id) and record.decision_id == node.decision_id))
        related = any(ref in authorized_refs for ref in record.source_refs)
        target_cleanup = (
            record.kind in ("cleanup", "reconcile_cleanup")
            and record.owner_scope == "target" and node.target_url is not None
            and record.target_url == node.target_url
        )
        task_visible = node.owner_scope == "task" and record.owner_scope == "task"
        if own or related or target_cleanup or task_visible:
            visible.append(record)
    visible.sort(key=lambda item: item.obligation_id)
    open_ids = [item.obligation_id for item in visible if item.status != "satisfied"]
    satisfied_ids = [item.obligation_id for item in visible if item.status == "satisfied"]
    record = {
        "record_type": "obligations",
        "load_status": "loaded",
        "node_id": node.node_id, "visit": node.visit, "target_url": node.target_url,
        "claim_generation": resolved.binding.claim_generation,
        "open_obligation_ids": open_ids, "satisfied_obligation_ids": satisfied_ids,
        "obligations": [_obligation_json(item) for item in visible],
        "coverage": {
            "scope": "exact_node_target_and_task_obligations",
            "proves_target_cleanup": False,
        },
        "note": "当前规范义务只读投影，不是目标清理完成证明；引用不授予执行权限。",
    }
    return record, "obligations"


async def read_node_record(
    store: TaskStore, binding: NodeClaimBinding, *, record_kind: str,
) -> tuple[ResolvedNodeClaim, Any, str]:
    resolved = await resolve_node_claim(store, binding)
    if record_kind == "source_result":
        value, record_id = await _source_result_value(resolved)
        return resolved, value, record_id
    if record_kind == "primary_history":
        value, record_id = await _primary_history_value(resolved)
        return resolved, value, record_id
    if record_kind == "obligations":
        value, record_id = obligations_record(resolved)
        return resolved, value, record_id
    raise ClaimBindingError(f"不支持的规范记录种类: {record_kind}", reason_code="record_kind_unsupported")


async def read_node_record_page(
    store: TaskStore, binding: NodeClaimBinding, record_kind: str = "",
    expected_hash: str = "", *, record_id: str = "", offset: int = 0,
    max_chars: int = NODE_RECORD_PAGE_DEFAULT_CHARS,
) -> dict[str, Any]:
    resolved, value, resolved_record_id = await read_node_record(
        store, binding, record_kind=record_kind,
    )
    if record_id and record_id != resolved_record_id:
        raise ClaimBindingError("record_id 与当前规范记录不一致", reason_code="record_id_mismatch")
    return page_canonical_record(
        value, record_kind=record_kind, record_id=resolved_record_id, expected_hash=expected_hash,
        offset=offset, max_chars=max_chars, node_id=resolved.node.node_id,
        visit=resolved.node.visit, claim_generation=resolved.binding.claim_generation,
    )


async def read_bound_canonical_page(
    store: TaskStore, binding: NodeClaimBinding, value: Any, *, record_kind: str,
    expected_hash: str, record_id: str = "", offset: int = 0,
    max_chars: int = NODE_RECORD_PAGE_DEFAULT_CHARS,
) -> dict[str, Any]:
    """先验真 claim 绑定，再对调用方提供的规范记录做哈希分页（供 t33 observation/finding 页复用）。"""
    resolved = await resolve_node_claim(store, binding)
    return page_canonical_record(
        value, record_kind=record_kind, record_id=record_id, expected_hash=expected_hash,
        offset=offset, max_chars=max_chars, node_id=resolved.node.node_id,
        visit=resolved.node.visit, claim_generation=resolved.binding.claim_generation,
    )


__all__ = [
    "ClaimBinding", "NODE_RECORD_KINDS", "NODE_RECORD_PAGE_DEFAULT_CHARS",
    "NODE_RECORD_PAGE_MAX_CHARS", "NodeClaimBinding", "ResolvedNodeClaim",
    "bind_node_claim", "canonical_record_json", "current_node_claim_binding",
    "node_claim_scope", "obligations_record", "page_canonical_record",
    "match_current_node_claim", "read_bound_canonical_page", "read_node_record",
    "read_node_record_page", "reference_hash", "require_current_node_claim",
    "reset_node_claim", "resolve_node_claim",
]
