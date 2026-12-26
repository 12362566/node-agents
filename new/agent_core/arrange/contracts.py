"""TreeArrange + AutoNode 编排契约：分支/选择/结果数据类与编排错误。"""
from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Literal

from ..contracts import ContentRef, JsonValue, NodeRef, normalize_json
from ..errors import AgentCoreError

ROOT_BRANCH_ID = "root"
ROOT_NODE_ID = "root"
ARRANGE_SNAPSHOT_SCHEMA = "agent-core/arrange-state-v1"

BRANCH_KINDS = ("target", "review", "cleanup", "finalization")
ALLOWED_STAGES = frozenset({
    "recon", "fingerprint", "middleware", "fuzzing", "exploitation", "chain_review",
    "cleanup", "verification", "business_logic", "authentication", "join", "finalization",
})
ALLOWED_OWNER_SCOPES = ("target", "task")
CONTROL_KINDS = ("pause", "resume", "stop", "continue", "deepen", "wake", "close_target", "operator_message")
CONTROL_SCOPES = ("task", "branch", "node", "subtree", "target")
DECISION_KINDS = ("create_node", "continue", "wake", "join", "renew", "split", "branch", "subagent", "wait", "finish")
_DECISION_ALIASES = {
    "create": "create_node",
    "create_node": "create_node",
    "continue": "continue",
    "wake": "wake",
    "join": "join",
    "renew": "renew",
    "split": "split",
    "branch": "branch",
    "subagent": "subagent",
    "wait": "wait",
    "finish": "finish",
}


class ArrangementError(AgentCoreError):
    """编排结构化错误；reason_code 给出机器可判断的拒绝/阻塞原因。"""

    def __init__(self, message: str, *, reason_code: str = "arrangement_error") -> None:
        super().__init__(message)
        self.reason_code = reason_code


class DecisionError(ArrangementError, ValueError):
    """模型 next_node 选择结构/内容不合法（可纠正）。"""

    def __init__(self, message: str, *, reason_code: str = "invalid_decision") -> None:
        ArrangementError.__init__(self, message, reason_code=reason_code)


class PolicyRejectedError(ArrangementError):
    """硬性策略钩子拒绝（结构化反馈给调用方/模型，不产生受控动作）。"""

    def __init__(self, *, hook: str, reason_code: str, message: str = "", decision_id: str = "",
                 obligation_ids: tuple[str, ...] = ()) -> None:
        detail = f"硬策略钩子 {hook} 拒绝: {reason_code}" + (f" ({message})" if message else "")
        super().__init__(detail, reason_code=reason_code or "policy_denied")
        self.hook = hook
        self.message_detail = message
        self.decision_id = decision_id
        self.obligation_ids = obligation_ids


@dataclass(frozen=True)
class BranchRef:
    task_id: str
    branch_id: str
    kind: str
    node_id: str
    node_type: str
    role: str
    stage: str
    owner_scope: str
    target_url: str | None = None
    subject: Mapping[str, JsonValue] = field(default_factory=dict)
    inputs_ref: ContentRef | None = None
    decision_id: str = ""
    obligation_ids: tuple[str, ...] = ()
    replayed: bool = False


@dataclass(frozen=True)
class DecisionDraft:
    """AutoNode `next_node` 的单个选择；整批经 H-NEXT 原子校验后再逐个 H-DISPATCH。"""

    kind: str
    operation_id: str = ""
    node_type: str = ""
    role: str = ""
    stage: str = ""
    owner_scope: str = ""
    target_url: str | None = None
    subject: Mapping[str, JsonValue] = field(default_factory=dict)
    inputs_ref: ContentRef | None = None
    source_refs: tuple[str, ...] = ()
    source_node_ids: tuple[str, ...] = ()
    parent_node_id: str | None = None
    children: tuple["DecisionDraft", ...] = ()
    join: "DecisionDraft | None" = None
    rounds: int | None = None
    until: str | None = None
    waiting_on: tuple[str, ...] = ()
    reason: str = ""

    @property
    def canonical_kind(self) -> str:
        return _DECISION_ALIASES.get(self.kind, self.kind)


def normalize_decision(value: DecisionDraft | Mapping[str, Any]) -> DecisionDraft:
    """把模型/调用方给出的映射或草稿规范化为 DecisionDraft；字段类型不合法即拒绝。"""
    if isinstance(value, DecisionDraft):
        raw_kind = value.kind
    elif isinstance(value, Mapping):
        raw_kind = value.get("kind")
    else:
        raise DecisionError("选择必须是 DecisionDraft 或映射")
    if type(raw_kind) is not str or raw_kind not in _DECISION_ALIASES:
        raise DecisionError("kind 不在允许的选择种类内")
    if isinstance(value, DecisionDraft):
        source: Mapping[str, Any] = {
            "operation_id": value.operation_id, "node_type": value.node_type, "role": value.role,
            "stage": value.stage, "owner_scope": value.owner_scope, "target_url": value.target_url,
            "subject": value.subject, "inputs_ref": value.inputs_ref, "source_refs": value.source_refs,
            "source_node_ids": value.source_node_ids, "parent_node_id": value.parent_node_id,
            "children": value.children, "join": value.join, "rounds": value.rounds,
            "until": value.until, "waiting_on": value.waiting_on, "reason": value.reason,
        }
    else:
        source = value
    def _str(name: str, *, required: bool = False) -> str:
        item = source.get(name, "")
        if item is None:
            if required:
                raise DecisionError(f"{name} 必填")
            return ""
        if type(item) is not str:
            raise DecisionError(f"{name} 必须是字符串")
        if required and not item:
            raise DecisionError(f"{name} 必填")
        return item
    def _opt_str(name: str) -> str | None:
        item = source.get(name)
        if item is None:
            return None
        if type(item) is not str:
            raise DecisionError(f"{name} 必须是字符串或 null")
        return item
    def _str_tuple(name: str) -> tuple[str, ...]:
        item = source.get(name, ())
        if item is None:
            return ()
        if not isinstance(item, (list, tuple)) or any(type(part) is not str or not part for part in item):
            raise DecisionError(f"{name} 必须是非空字符串序列")
        return tuple(item)
    subject = source.get("subject", {})
    if subject is None:
        subject = {}
    if not isinstance(subject, Mapping):
        raise DecisionError("subject 必须是 JSON 对象")
    try:
        normalized_subject = normalize_json(dict(subject))
    except ValueError as exc:
        raise DecisionError(f"subject 非法: {exc}") from None
    assert isinstance(normalized_subject, dict)
    inputs_ref = source.get("inputs_ref")
    if inputs_ref is not None and not isinstance(inputs_ref, ContentRef):
        raise DecisionError("inputs_ref 必须是 ContentRef 或 null")
    children_value = source.get("children", ())
    if children_value is None:
        children_value = ()
    if not isinstance(children_value, (list, tuple)):
        raise DecisionError("children 必须是选择序列")
    children = tuple(normalize_decision(child) for child in children_value)
    join_value = source.get("join")
    join = normalize_decision(join_value) if join_value is not None else None
    rounds = source.get("rounds")
    if rounds is not None and (type(rounds) is not int or rounds <= 0):
        raise DecisionError("rounds 必须是正整数")
    return DecisionDraft(
        kind=_DECISION_ALIASES[raw_kind],
        operation_id=_str("operation_id"),
        node_type=_str("node_type"),
        role=_str("role"),
        stage=_str("stage"),
        owner_scope=_str("owner_scope"),
        target_url=_opt_str("target_url"),
        subject=normalized_subject,
        inputs_ref=inputs_ref,
        source_refs=_str_tuple("source_refs"),
        source_node_ids=_str_tuple("source_node_ids"),
        parent_node_id=_opt_str("parent_node_id"),
        children=children,
        join=join,
        rounds=rounds,
        until=_opt_str("until"),
        waiting_on=_str_tuple("waiting_on"),
        reason=_str("reason"),
    )


@dataclass(frozen=True)
class RejectedDecision:
    index: int
    kind: str
    reason_code: str
    message: str = ""


@dataclass(frozen=True)
class NextOutcome:
    task_id: str
    branch_id: str
    orchestrator_node_id: str
    accepted: int
    rejected: tuple[RejectedDecision, ...] = ()
    decision_id: str = ""
    policy_decision: str = "deny"
    created_node_ids: tuple[str, ...] = ()
    forked_node_ids: tuple[str, ...] = ()
    obligation_ids: tuple[str, ...] = ()
    commit_id: str = ""
    replayed: bool = False


@dataclass(frozen=True)
class BranchOutcome:
    branch_id: str
    outcome: str
    decision_id: str = ""
    reason_code: str = ""
    result_ref: ContentRef | None = None
    delivery_ref: ContentRef | None = None
    obligations_satisfied: tuple[str, ...] = ()
    open_obligation_ids: tuple[str, ...] = ()
    replayed: bool = False


@dataclass(frozen=True)
class WaitOutcome:
    scope: str
    ready: bool
    waiting_on: tuple[str, ...] = ()
    waiting_event_id: str = ""


@dataclass(frozen=True)
class DeliveryRef:
    task_id: str
    delivery_ref: ContentRef
    result_digest: str
    source_branch_ids: tuple[str, ...]
    source_node_ids: tuple[str, ...]
    decision_id: str = ""
    replayed: bool = False


@dataclass(frozen=True)
class TaskOutcome:
    task_id: str
    status: str
    decision_id: str = ""
    reason_code: str = ""
    deliveries: tuple[ContentRef, ...] = ()
    horizon_ref: str = ""
    open_obligation_ids: tuple[str, ...] = ()
    replayed: bool = False


@dataclass(frozen=True)
class NodeResultOutcome:
    node_id: str
    visit: int
    status: str
    decision_id: str = ""
    reason_code: str = ""
    result_ref: ContentRef | None = None
    result_digest: str | None = None
    completion_ref: ContentRef | None = None
    obligation_ids: tuple[str, ...] = ()
    open_items: tuple[str, ...] = ()
    replayed: bool = False


@dataclass(frozen=True)
class ObligationSatisfaction:
    obligation_id: str
    satisfied: bool
    decision_id: str = ""
    reason_code: str = ""
    proof_ref: ContentRef | None = None
    obligation_ids: tuple[str, ...] = ()
    replayed: bool = False


@dataclass(frozen=True)
class ControlRequestRecord:
    request_id: str
    kind: str
    scope: str
    scope_refs: tuple[str, ...] = ()
    stage: str | None = None
    event_id: str = ""
    replayed: bool = False
    visit: int | None = None
    branch_id: str | None = None
    target_url: str | None = None


@dataclass(frozen=True)
class ControlOutcome:
    request_id: str
    kind: str
    result: str
    reason_code: str
    decision_id: str = ""
    obligation_ids: tuple[str, ...] = ()
    replayed: bool = False
    visit: int | None = None
    message_id: str | None = None
    message_event_id: str | None = None


@dataclass(frozen=True)
class ArrangementRecovery:
    task_id: str
    last_seq: int
    snapshot_seq: int
    branches: tuple[Mapping[str, JsonValue], ...]
    nodes: tuple[Mapping[str, JsonValue], ...]
    paused: bool
    stopped: bool
    closed_targets: tuple[str, ...]
    open_obligation_ids: tuple[str, ...]
    pending_obligation_nodes: tuple[NodeRef, ...]
    delivery: Mapping[str, JsonValue] | None
    task_status: str
    terminal: bool


__all__ = [
    "ALLOWED_OWNER_SCOPES", "ALLOWED_STAGES", "ARRANGE_SNAPSHOT_SCHEMA", "ArrangementError",
    "ArrangementRecovery", "BRANCH_KINDS", "BranchOutcome", "BranchRef", "CONTROL_KINDS",
    "CONTROL_SCOPES", "ControlOutcome", "ControlRequestRecord", "DECISION_KINDS", "DecisionDraft",
    "DecisionError", "DeliveryRef", "NextOutcome", "NodeResultOutcome", "ObligationSatisfaction",
    "PolicyRejectedError", "ROOT_BRANCH_ID", "ROOT_NODE_ID", "RejectedDecision", "TaskOutcome",
    "WaitOutcome", "normalize_decision",
]
