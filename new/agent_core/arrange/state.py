"""编排状态：只从规范事件日志重建分支/节点/交付/控制/义务，不保存对话或第二账本。"""
from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field

from ..component_state import state_index
from ..contracts import (
    CommittedEvent, ContentRef, JsonValue, TaskView, content_ref_from_dict, content_ref_to_dict,
    digest_json, normalize_json, validate_snapshot_state,
)
from ..errors import SnapshotValidationError
from ..obligations import ObligationLedger, ObligationRecord
from .contracts import (
    ALLOWED_OWNER_SCOPES, ARRANGE_SNAPSHOT_SCHEMA, ArrangementError, BRANCH_KINDS, CONTROL_KINDS,
    ROOT_BRANCH_ID, ROOT_NODE_ID,
)

ACTIVE_NODE_STATUSES = frozenset({"created", "started", "paused", "limited"})
NODE_STATUSES = ACTIVE_NODE_STATUSES | frozenset({"forked", "finished"})
NODE_OUTCOMES = frozenset({"completed", "aborted", "limited", "stopped", "no_model_completed"})
BRANCH_OUTCOMES = frozenset({"completed", "blocked", "failed", "stopped"})


def _ref_or_none(value: object) -> ContentRef | None:
    if value is None:
        return None
    try:
        return content_ref_from_dict(value)
    except ValueError as exc:
        raise ArrangementError(f"事件 ContentRef 非法: {exc}", reason_code="state_invalid") from None


def _ref_dict(ref: ContentRef | None) -> dict[str, JsonValue] | None:
    return content_ref_to_dict(ref) if ref is not None else None


@dataclass
class ControlRequestInfo:
    request_id: str
    kind: str
    scope: str
    scope_refs: tuple[str, ...]
    stage: str | None
    requested_seq: int
    actor: Mapping[str, JsonValue] = field(default_factory=dict)
    payload_ref: ContentRef | None = None
    resume_policy: str | None = None
    applied: str | None = None
    applied_reason: str = ""
    applied_decision_id: str = ""
    visit: int | None = None
    branch_id: str | None = None
    target_url: str | None = None
    message_id: str | None = None
    content_ref: ContentRef | None = None


@dataclass
class ControlState:
    paused: bool = False
    paused_refs: set[str] = field(default_factory=set)
    stopped: bool = False
    stopped_refs: set[str] = field(default_factory=set)
    closed_targets: set[str] = field(default_factory=set)
    applied_request_ids: list[str] = field(default_factory=list)
    node_stops: dict[tuple[str, int], str] = field(default_factory=dict)


@dataclass
class NodeRecord:
    node_id: str
    branch_id: str
    parent_node_id: str | None
    node_type: str
    role: str
    stage: str
    owner_scope: str
    target_url: str | None
    subject: Mapping[str, JsonValue]
    inputs_ref: ContentRef | None
    source_refs: tuple[str, ...]
    visit: int = 1
    status: str = "created"
    outcome: str | None = None
    result_ref: ContentRef | None = None
    result_digest: str | None = None
    completion_ref: ContentRef | None = None
    open_items: tuple[str, ...] = ()
    obligation_ids: tuple[str, ...] = ()
    decision_id: str = ""
    forked_kind: str | None = None
    forked_children: tuple[str, ...] = ()
    renew_rounds: int = 0
    obligation_id: str | None = None
    materialized: bool = True

    @property
    def active(self) -> bool:
        return self.status in ACTIVE_NODE_STATUSES

    def summary(self) -> dict[str, JsonValue]:
        return {
            "node_id": self.node_id, "branch_id": self.branch_id, "parent_node_id": self.parent_node_id,
            "node_type": self.node_type, "role": self.role, "stage": self.stage,
            "owner_scope": self.owner_scope, "target_url": self.target_url, "visit": self.visit,
            "status": self.status, "outcome": self.outcome, "result_digest": self.result_digest,
            "obligation_id": self.obligation_id, "materialized": self.materialized,
            "forked_kind": self.forked_kind, "open_items": list(self.open_items),
            "obligation_ids": list(self.obligation_ids),
        }


@dataclass
class BranchRecord:
    branch_id: str
    parent_branch_id: str | None
    kind: str
    node_id: str
    node_type: str
    role: str
    stage: str
    owner_scope: str
    target_url: str | None
    subject: Mapping[str, JsonValue]
    inputs_ref: ContentRef | None
    source_refs: tuple[str, ...]
    status: str = "spawned"
    waiting_until: str | None = None
    waiting_on: tuple[str, ...] = ()
    outcome: str | None = None
    result_ref: ContentRef | None = None
    delivery_ref: ContentRef | None = None
    decision_id: str = ""
    obligation_id: str | None = None

    @property
    def finished(self) -> bool:
        return self.status == "finished"

    def summary(self) -> dict[str, JsonValue]:
        return {
            "branch_id": self.branch_id, "parent_branch_id": self.parent_branch_id, "kind": self.kind,
            "node_id": self.node_id, "node_type": self.node_type, "role": self.role,
            "stage": self.stage, "owner_scope": self.owner_scope, "target_url": self.target_url,
            "status": self.status, "outcome": self.outcome,
            "result_ref": _ref_dict(self.result_ref), "delivery_ref": _ref_dict(self.delivery_ref),
            "obligation_id": self.obligation_id, "source_refs": list(self.source_refs),
            "waiting_until": self.waiting_until, "waiting_on": list(self.waiting_on),
        }


@dataclass
class DeliveryRecord:
    branch_id: str
    source_branch_ids: tuple[str, ...]
    source_node_ids: tuple[str, ...]
    delivery_ref: ContentRef
    result_digest: str
    decision_id: str
    operation_id: str = ""


class ArrangementState:
    """从规范事件重建的编排只读状态；每次操作后由事件日志重新推导。"""

    def __init__(self, task_id: str, events: Sequence[CommittedEvent] = ()) -> None:
        self.task_id = task_id
        self.root_node_id = ROOT_NODE_ID
        self.branches: dict[str, BranchRecord] = {}
        self.nodes: dict[str, NodeRecord] = {}
        self.delivery: DeliveryRecord | None = None
        self.task_status = "pending"
        self.task_terminal = False
        self.task_outcome: str | None = None
        self.task_deliveries: tuple[ContentRef, ...] = ()
        self.task_horizon_ref = ""
        self.root_waiting_until: str | None = None
        self.root_waiting_on: tuple[str, ...] = ()
        self.controls = ControlState()
        self.control_requests: dict[str, ControlRequestInfo] = {}
        self.ledger = ObligationLedger()
        self._events: list[CommittedEvent] = []
        self._metadata_cache: dict[str, dict[str, JsonValue]] | None = None
        for event in events:
            self.apply(event)
        self._finalize()

    @classmethod
    def from_events(cls, events: Sequence[CommittedEvent], *, task_id: str | None = None) -> "ArrangementState":
        ordered = tuple(events)
        derived_task = task_id
        if derived_task is None and ordered:
            derived_task = ordered[0].task_id
        return cls(derived_task or "", ordered)

    @classmethod
    def from_view(cls, view: TaskView) -> "ArrangementState":
        state = cls(view.task_id, view.history)
        snapshot = view.snapshot
        if snapshot is not None:
            raw = normalize_json(dict(snapshot.state))
            if isinstance(raw, dict) and raw.get("schema") == ARRANGE_SNAPSHOT_SCHEMA:
                state_index(raw)
                raw.pop("component_states", None)
                prefix = tuple(event for event in view.history if event.seq <= snapshot.snapshot_seq)
                expected = arrangement_snapshot_state(cls(view.task_id, prefix))
                if digest_json(raw) != digest_json(expected):
                    raise SnapshotValidationError("快照状态与事件日志重建状态不一致")
        return state

    def _finalize(self) -> None:
        self.ledger = ObligationLedger.from_events(tuple(self._events))
        for record in self.ledger.records:
            if record.node_id is None:
                continue
            node = self.nodes.get(record.node_id)
            if node is None:
                if record.status == "declared":
                    continue
                satisfied = record.status == "satisfied"
                self.nodes[record.node_id] = NodeRecord(
                    node_id=record.node_id, branch_id=record.branch_id or ROOT_BRANCH_ID,
                    parent_node_id=None, node_type=record.node_type, role=record.role, stage=record.stage,
                    owner_scope=record.owner_scope, target_url=record.target_url, subject=dict(record.subject),
                    inputs_ref=record.inputs_ref, source_refs=tuple(record.source_refs), visit=1,
                    status="finished" if satisfied else "created", outcome="completed" if satisfied else None,
                    result_ref=record.proof_ref if satisfied else None,
                    result_digest=record.proof_digest if satisfied else None,
                    obligation_id=record.obligation_id, materialized=False,
                )
                continue
            if node.obligation_id is None:
                node.obligation_id = record.obligation_id
            if not node.materialized:
                if not node.subject:
                    node.subject = dict(record.subject)
                if node.inputs_ref is None:
                    node.inputs_ref = record.inputs_ref
                if not node.source_refs:
                    node.source_refs = tuple(record.source_refs)
                if not node.node_type:
                    node.node_type = record.node_type
                if not node.role:
                    node.role = record.role
                if not node.stage:
                    node.stage = record.stage
                if not node.owner_scope:
                    node.owner_scope = record.owner_scope
                if node.target_url is None:
                    node.target_url = record.target_url
                if node.branch_id == ROOT_BRANCH_ID and record.branch_id:
                    node.branch_id = record.branch_id
            if record.status == "satisfied" and node.status in ACTIVE_NODE_STATUSES:
                node.status = "finished"
                node.outcome = node.outcome or "completed"
                node.result_ref = node.result_ref or record.proof_ref
                node.result_digest = node.result_digest or record.proof_digest

    # ------------------------------------------------------------------ apply
    def apply(self, event: CommittedEvent) -> None:
        self._events.append(event)
        self._metadata_cache = None
        handler = getattr(self, "_apply_" + event.type.replace(".", "_"), None)
        if handler is not None:
            handler(event)

    def _fail(self, message: str) -> None:
        raise ArrangementError(message, reason_code="state_invalid")

    def _require_node(self, node_id: str) -> NodeRecord:
        node = self.nodes.get(node_id)
        if node is None:
            self._fail(f"未知节点: {node_id}")
        assert node is not None
        return node

    def _placeholder_node(self, event: CommittedEvent, payload: Mapping[str, JsonValue]) -> NodeRecord:
        node_id = str(payload.get("node_id") or event.node_id)
        if not node_id:
            self._fail("节点事件缺少 node_id")
        branch_value = payload.get("branch_id")
        branch_id = str(branch_value) if isinstance(branch_value, str) and branch_value else (event.branch_id or ROOT_BRANCH_ID)
        node_type = str(payload.get("node_type") or "")
        subject_value = payload.get("subject")
        subject = normalize_json(dict(subject_value)) if isinstance(subject_value, Mapping) else {}
        assert isinstance(subject, dict)
        inputs_ref = _ref_or_none(payload.get("inputs_ref")) if payload.get("inputs_ref") is not None else None
        source_refs_value = payload.get("source_refs")
        source_refs = tuple(str(item) for item in source_refs_value) if isinstance(source_refs_value, (list, tuple)) else ()
        node = NodeRecord(
            node_id=node_id, branch_id=branch_id, parent_node_id=payload.get("parent_node_id") if isinstance(payload.get("parent_node_id"), str) else None,
            node_type=node_type, role=event.role or "", stage=event.stage or "",
            owner_scope=event.owner_scope or "task", target_url=event.target_url,
            subject=subject, inputs_ref=inputs_ref, source_refs=source_refs, visit=event.visit or 1,
            decision_id=str(payload.get("decision_id") or ""), materialized=False,
        )
        self.nodes[node_id] = node
        return node

    def _apply_node_created(self, event: CommittedEvent) -> None:
        payload = event.payload
        node_id = str(payload.get("node_id") or "")
        if not node_id:
            self._fail("node.created 缺少 node_id")
        if node_id in self.nodes:
            existing = self.nodes[node_id]
            if existing.materialized:
                self._fail(f"节点重复创建: {node_id}")
            self.nodes.pop(node_id)
        branch_id = str(payload.get("branch_id") or "")
        if not branch_id:
            self._fail("node.created 缺少 branch_id")
        subject_value = payload.get("subject")
        if not isinstance(subject_value, Mapping):
            self._fail("node.created subject 必须是对象")
        inputs_ref = _ref_or_none(payload.get("inputs_ref"))
        if inputs_ref is None:
            self._fail("node.created 缺少 inputs_ref")
        source_refs_value = payload.get("source_refs")
        if not isinstance(source_refs_value, (list, tuple)):
            self._fail("node.created source_refs 必须是列表")
        parent_value = payload.get("parent_node_id")
        subject = normalize_json(dict(subject_value))
        assert isinstance(subject, dict)
        self.nodes[node_id] = NodeRecord(
            node_id=node_id, branch_id=branch_id,
            parent_node_id=parent_value if isinstance(parent_value, str) else None,
            node_type=str(payload.get("node_type") or ""), role=str(payload.get("role") or ""),
            stage=str(payload.get("stage") or ""), owner_scope=str(payload.get("owner_scope") or ""),
            target_url=payload.get("target_url") if isinstance(payload.get("target_url"), str) else None,
            subject=subject, inputs_ref=inputs_ref,
            source_refs=tuple(str(item) for item in source_refs_value), visit=1, status="created",
            decision_id=str(payload.get("decision_id") or ""), materialized=True,
        )

    def _apply_node_started(self, event: CommittedEvent) -> None:
        payload = event.payload
        node_id = str(payload.get("node_id") or event.node_id or "")
        node = self.nodes.get(node_id)
        if node is None:
            node = self._placeholder_node(event, payload)
        for name in ("node_type", "role", "stage", "owner_scope"):
            incoming = str(payload.get(name) or getattr(event, name) or "")
            current = getattr(node, name)
            if incoming and current and incoming != current:
                self._fail(f"节点身份不可改写: {node_id}.{name} {current!r} -> {incoming!r}")
            if incoming and not current:
                setattr(node, name, incoming)
        visit = payload.get("visit")
        if type(visit) is not int or visit < 1:
            self._fail("node.started visit 非法")
        if visit < node.visit:
            self._fail(f"node.started visit 回退: {node_id} {node.visit} -> {visit}")
        node.visit = visit
        node.status = "started"
        renew_value = payload.get("renew_rounds")
        if type(renew_value) is int and renew_value > 0:
            node.renew_rounds = renew_value

    def _apply_node_paused(self, event: CommittedEvent) -> None:
        node = self._require_node(str(event.payload.get("node_id") or event.node_id or ""))
        visit = event.payload.get("visit")
        if type(visit) is int and visit >= node.visit:
            node.visit = visit
        node.status = "paused"

    def _apply_node_limited(self, event: CommittedEvent) -> None:
        node = self._require_node(str(event.payload.get("node_id") or event.node_id or ""))
        visit = event.payload.get("visit")
        if type(visit) is int and visit >= node.visit:
            node.visit = visit
        node.status = "limited"

    def _apply_node_forked(self, event: CommittedEvent) -> None:
        payload = event.payload
        source_id = str(payload.get("node_id") or event.node_id or "")
        source = self._require_node(source_id)
        kind = str(payload.get("kind") or "")
        children_value = payload.get("child_node_ids")
        children = tuple(str(item) for item in children_value) if isinstance(children_value, (list, tuple)) else ()
        source.forked_kind = kind
        source.forked_children = children
        if kind in ("branch", "split", "continuation") and source.status in ACTIVE_NODE_STATUSES:
            source.status = "forked"

    def _apply_node_finished(self, event: CommittedEvent) -> None:
        payload = event.payload
        node_id = str(payload.get("node_id") or event.node_id or "")
        outcome = str(payload.get("outcome") or "")
        if outcome not in NODE_OUTCOMES:
            self._fail(f"node.finished outcome 非法: {outcome}")
        visit = payload.get("visit")
        if type(visit) is not int or visit < 1:
            self._fail("node.finished visit 非法")
        node = self.nodes.get(node_id)
        if node is None:
            node = self._placeholder_node(event, payload)
        if node.status == "finished":
            if node.visit == visit and node.outcome == outcome and node.result_digest == payload.get("result_digest"):
                return
            self._fail(f"节点重复终态/终态冲突: {node_id}")
        if node.status == "forked":
            self._fail(f"已分叉节点不能再 finished: {node_id}")
        if visit < node.visit:
            self._fail(f"node.finished visit 回退: {node_id} {node.visit} -> {visit}")
        node.visit = visit
        node.status = "finished"
        node.outcome = outcome
        node.result_ref = _ref_or_none(payload.get("result_ref"))
        digest_value = payload.get("result_digest")
        node.result_digest = digest_value if isinstance(digest_value, str) and digest_value else None
        node.completion_ref = _ref_or_none(payload.get("completion_ref"))
        open_items_value = payload.get("open_items")
        node.open_items = tuple(str(item) for item in open_items_value) if isinstance(open_items_value, (list, tuple)) else ()
        obligation_ids_value = payload.get("obligation_ids")
        node.obligation_ids = tuple(str(item) for item in obligation_ids_value) if isinstance(obligation_ids_value, (list, tuple)) else ()
        node.decision_id = str(payload.get("decision_id") or "")
        if not node.materialized:
            branch_value = payload.get("branch_id")
            if not node.branch_id and isinstance(branch_value, str):
                node.branch_id = branch_value

    def _apply_branch_spawned(self, event: CommittedEvent) -> None:
        payload = event.payload
        branch_id = str(payload.get("branch_id") or "")
        if not branch_id:
            self._fail("branch.spawned 缺少 branch_id")
        if branch_id in self.branches:
            self._fail(f"分支重复创建: {branch_id}")
        kind = str(payload.get("kind") or "")
        if kind not in BRANCH_KINDS:
            self._fail(f"branch.spawned kind 非法: {kind}")
        inputs_ref = _ref_or_none(payload.get("inputs_ref"))
        if inputs_ref is None:
            self._fail("branch.spawned 缺少 inputs_ref")
        subject_value = payload.get("subject")
        if not isinstance(subject_value, Mapping):
            self._fail("branch.spawned subject 必须是对象")
        source_refs_value = payload.get("source_refs")
        if not isinstance(source_refs_value, (list, tuple)):
            self._fail("branch.spawned source_refs 必须是列表")
        subject = normalize_json(dict(subject_value))
        assert isinstance(subject, dict)
        parent_value = payload.get("parent_branch_id")
        target_value = payload.get("target_url")
        self.branches[branch_id] = BranchRecord(
            branch_id=branch_id,
            parent_branch_id=parent_value if isinstance(parent_value, str) else None,
            kind=kind, node_id=str(payload.get("node_id") or ""),
            node_type=str(payload.get("node_type") or ""), role=str(payload.get("role") or ""),
            stage=str(payload.get("stage") or ""), owner_scope=str(payload.get("owner_scope") or ""),
            target_url=target_value if isinstance(target_value, str) else None, subject=subject,
            inputs_ref=inputs_ref, source_refs=tuple(str(item) for item in source_refs_value),
            decision_id=str(payload.get("decision_id") or ""),
            obligation_id=str(payload["obligation_id"]) if isinstance(payload.get("obligation_id"), str) and payload.get("obligation_id") else None,
        )

    def _apply_branch_waiting(self, event: CommittedEvent) -> None:
        payload = event.payload
        branch_id = str(payload.get("branch_id") or event.branch_id or "")
        until = str(payload.get("until") or "")
        waiting_value = payload.get("waiting_on")
        waiting_on = tuple(str(item) for item in waiting_value) if isinstance(waiting_value, (list, tuple)) else ()
        reason = str(payload.get("reason") or "")
        if branch_id == ROOT_BRANCH_ID:
            self.root_waiting_until = until
            self.root_waiting_on = waiting_on
            return
        branch = self.branches.get(branch_id)
        if branch is None:
            self._fail(f"branch.waiting 未知分支: {branch_id}")
        assert branch is not None
        if branch.finished:
            self._fail(f"已结束分支不能等待: {branch_id}")
        branch.status = "waiting"
        branch.waiting_until = until
        branch.waiting_on = waiting_on

    def _apply_branch_finished(self, event: CommittedEvent) -> None:
        payload = event.payload
        branch_id = str(payload.get("branch_id") or "")
        branch = self.branches.get(branch_id)
        if branch is None:
            self._fail(f"branch.finished 未知分支: {branch_id}")
        assert branch is not None
        outcome = str(payload.get("outcome") or "")
        if outcome not in BRANCH_OUTCOMES:
            self._fail(f"branch.finished outcome 非法: {outcome}")
        if branch.finished:
            self._fail(f"分支重复 finished: {branch_id}")
        branch.status = "finished"
        branch.outcome = outcome
        branch.waiting_until = None
        branch.waiting_on = ()
        branch.result_ref = _ref_or_none(payload.get("result_ref"))
        branch.delivery_ref = _ref_or_none(payload.get("delivery_ref"))
        branch.decision_id = str(payload.get("decision_id") or "")

    def _apply_branch_delivery_selected(self, event: CommittedEvent) -> None:
        payload = event.payload
        if self.delivery is not None:
            self._fail("任务交付已选择，不能重复选择")
        branch_value = payload.get("branch_id")
        sources_value = payload.get("source_branch_ids")
        nodes_value = payload.get("source_node_ids")
        delivery_ref = _ref_or_none(payload.get("delivery_ref"))
        if delivery_ref is None:
            self._fail("branch.delivery_selected 缺少 delivery_ref")
        self.delivery = DeliveryRecord(
            branch_id=str(branch_value) if isinstance(branch_value, str) and branch_value else ROOT_BRANCH_ID,
            source_branch_ids=tuple(str(item) for item in sources_value) if isinstance(sources_value, (list, tuple)) else (),
            source_node_ids=tuple(str(item) for item in nodes_value) if isinstance(nodes_value, (list, tuple)) else (),
            delivery_ref=delivery_ref, result_digest=str(payload.get("result_digest") or ""),
            decision_id=str(payload.get("decision_id") or ""),
            operation_id=str(payload.get("operation_id") or ""),
        )

    def _apply_task_state_changed(self, event: CommittedEvent) -> None:
        payload = event.payload
        self.task_status = str(payload.get("status") or self.task_status)
        self.task_terminal = bool(payload.get("terminal"))

    def _apply_task_finished(self, event: CommittedEvent) -> None:
        payload = event.payload
        self.task_status = str(payload.get("status") or self.task_status)
        self.task_terminal = True
        self.task_outcome = self.task_status
        deliveries_value = payload.get("deliveries")
        refs: list[ContentRef] = []
        if isinstance(deliveries_value, (list, tuple)):
            for item in deliveries_value:
                ref = _ref_or_none(item)
                if ref is not None:
                    refs.append(ref)
        self.task_deliveries = tuple(refs)
        horizon_value = payload.get("horizon_ref")
        self.task_horizon_ref = horizon_value if isinstance(horizon_value, str) else ""

    def _apply_control_requested(self, event: CommittedEvent) -> None:
        payload = event.payload
        request_id = str(payload.get("request_id") or "")
        if not request_id:
            self._fail("control.requested 缺少 request_id")
        if request_id in self.control_requests:
            self._fail(f"control.requested 重复 request_id: {request_id}")
        kind = str(payload.get("kind") or "")
        scope = str(payload.get("scope") or "")
        if kind not in CONTROL_KINDS or scope not in ("task", "branch", "node", "subtree", "target"):
            self._fail("control.requested kind/scope 非法")
        refs_value = payload.get("scope_refs")
        refs = tuple(str(item) for item in refs_value) if isinstance(refs_value, (list, tuple)) else ()
        actor_value = payload.get("actor")
        actor = normalize_json(dict(actor_value)) if isinstance(actor_value, Mapping) else {}
        assert isinstance(actor, dict)
        visit_value = payload.get("visit")
        self.control_requests[request_id] = ControlRequestInfo(
            request_id=request_id, kind=kind, scope=scope, scope_refs=refs,
            stage=payload.get("stage") if isinstance(payload.get("stage"), str) else None,
            requested_seq=event.seq, actor=actor, payload_ref=_ref_or_none(payload.get("payload_ref")),
            resume_policy=payload.get("resume_policy") if isinstance(payload.get("resume_policy"), str) else None,
            visit=visit_value if type(visit_value) is int and visit_value >= 1 else None,
            branch_id=payload.get("branch_id") if isinstance(payload.get("branch_id"), str) else None,
            target_url=payload.get("target_url") if isinstance(payload.get("target_url"), str) else None,
            message_id=payload.get("message_id") if isinstance(payload.get("message_id"), str) else None,
            content_ref=_ref_or_none(payload.get("content_ref")),
        )

    def _apply_control_applied(self, event: CommittedEvent) -> None:
        payload = event.payload
        request_id = str(payload.get("request_id") or "")
        info = self.control_requests.get(request_id)
        if info is None:
            self._fail(f"control.applied 引用未知请求: {request_id}")
        assert info is not None
        result = str(payload.get("result") or "")
        if result not in ("applied", "rejected", "noop"):
            self._fail("control.applied result 非法")
        if info.applied is not None:
            if info.applied == result and info.applied_reason == str(payload.get("reason_code") or ""):
                return
            self._fail(f"控制请求重复结算且结果冲突: {request_id}")
        info.applied = result
        info.applied_reason = str(payload.get("reason_code") or "")
        info.applied_decision_id = str(payload.get("decision_id") or "")
        if result != "applied":
            return
        self.controls.applied_request_ids.append(request_id)
        refs = info.scope_refs
        kind = info.kind
        if kind == "pause":
            if info.scope == "task":
                self.controls.paused = True
            else:
                self.controls.paused_refs.update(refs)
        elif kind == "resume":
            if info.scope == "task":
                self.controls.paused = False
                self.controls.paused_refs.clear()
            else:
                self.controls.paused_refs.difference_update(refs)
        elif kind == "stop":
            if info.scope in ("task", "subtree"):
                self.controls.stopped = True
            elif info.scope == "node":
                node_id = refs[-1] if refs else ""
                if node_id and info.visit is not None:
                    self.controls.node_stops[(node_id, info.visit)] = request_id
            else:
                self.controls.stopped_refs.update(refs)
        elif kind == "close_target":
            self.controls.closed_targets.update(refs)

    # ------------------------------------------------------------------ queries
    def node_stop_request(self, node_id: str, visit: int) -> str | None:
        return self.controls.node_stops.get((node_id, visit))

    def node_is_stopped(self, node_id: str, visit: int) -> bool:
        if (node_id, visit) in self.controls.node_stops:
            return True
        node = self.nodes.get(node_id)
        return (node is not None and node.visit == visit and node.status == "finished"
                and node.outcome == "stopped")

    def block_reason(self, *, branch_id: str | None = None, target_url: str | None = None,
                     node_id: str | None = None, visit: int | None = None) -> str | None:
        if self.task_terminal:
            return "task_finished"
        controls = self.controls
        if controls.stopped or (branch_id is not None and branch_id in controls.stopped_refs) or (
                target_url is not None and target_url in controls.stopped_refs):
            return "task_stopped" if controls.stopped else "branch_stopped"
        if controls.paused or (branch_id is not None and branch_id in controls.paused_refs) or (
                target_url is not None and target_url in controls.paused_refs):
            return "task_paused" if controls.paused else "branch_paused"
        if node_id is not None and visit is not None and self.node_is_stopped(node_id, visit):
            return "node_stopped"
        if target_url is not None and target_url in controls.closed_targets:
            return "target_closed"
        return None

    def require_branch(self, branch_id: str) -> BranchRecord:
        branch = self.branches.get(branch_id)
        if branch is None:
            raise ArrangementError(f"未知分支: {branch_id}", reason_code="unknown_branch")
        return branch

    def require_node(self, node_id: str) -> NodeRecord:
        node = self.nodes.get(node_id)
        if node is None:
            raise ArrangementError(f"未知节点: {node_id}", reason_code="unknown_node")
        return node

    def events(self) -> tuple[CommittedEvent, ...]:
        return tuple(self._events)

    # ---------------------------------------------- node metadata/source queries
    def node_visits(self, node_id: str) -> tuple[int, ...]:
        """该节点在规范事件日志中出现过的全部 visit 集合（升序只读）。"""
        visits: set[int] = set()
        for event in self._events:
            payload = event.payload if isinstance(event.payload, Mapping) else {}
            payload_node = payload.get("node_id")
            node = payload_node if isinstance(payload_node, str) and payload_node else event.node_id
            payload_visit = payload.get("visit")
            visit = payload_visit if type(payload_visit) is int else event.visit
            if node == node_id and type(visit) is int and visit >= 1:
                visits.add(visit)
        return tuple(sorted(visits))

    def node_visit_set(self, node_id: str) -> frozenset[int]:
        return frozenset(self.node_visits(node_id))

    def _build_node_metadata(self) -> dict[str, dict[str, JsonValue]]:
        if self._metadata_cache is not None:
            return self._metadata_cache
        metadata: dict[str, dict[str, JsonValue]] = {}

        def ensure(node_id: str, seq: int) -> dict[str, JsonValue]:
            meta = metadata.get(node_id)
            if meta is None:
                meta = {
                    "node_id": node_id, "branch_id": "", "node_type": "", "role": "",
                    "stage": "", "owner_scope": "", "target_url": None, "parent_node_id": None,
                    "subject": {}, "inputs_ref": None, "source_refs": [], "created_seq": seq,
                }
                metadata[node_id] = meta
            else:
                created = meta.get("created_seq")
                if type(created) is int and seq < created:
                    meta["created_seq"] = seq
            return meta

        for event in self._events:
            payload = event.payload if isinstance(event.payload, Mapping) else {}
            if event.type in ("node.created", "branch.spawned", "node.started", "node.paused",
                              "node.limited", "node.finished"):
                node_id_value = payload.get("node_id")
                node_id = node_id_value if isinstance(node_id_value, str) and node_id_value else event.node_id
                if not isinstance(node_id, str) or not node_id:
                    continue
                meta = ensure(node_id, event.seq)
                for key, fallback in (("branch_id", event.branch_id), ("node_type", None),
                                      ("role", event.role), ("stage", event.stage),
                                      ("owner_scope", event.owner_scope)):
                    value = payload.get(key)
                    if value is None and fallback is not None:
                        value = fallback
                    if value is not None and meta.get(key) in ("", None):
                        meta[key] = str(value)
                if "target_url" in payload:
                    target_value = payload.get("target_url")
                    meta["target_url"] = target_value if isinstance(target_value, str) else None
                elif meta.get("target_url") is None and event.target_url is not None:
                    meta["target_url"] = event.target_url
                subject_value = payload.get("subject")
                if isinstance(subject_value, Mapping) and not meta.get("subject"):
                    normalized_subject = normalize_json(dict(subject_value))
                    meta["subject"] = normalized_subject if isinstance(normalized_subject, dict) else {}
                inputs_value = payload.get("inputs_ref")
                if inputs_value is not None and meta.get("inputs_ref") is None:
                    normalized_ref = normalize_json(inputs_value)
                    meta["inputs_ref"] = normalized_ref if isinstance(normalized_ref, dict) else None
                refs_value = payload.get("source_refs")
                if isinstance(refs_value, list) and all(isinstance(item, str) for item in refs_value):
                    if not meta.get("source_refs"):
                        meta["source_refs"] = list(refs_value)
                parent = payload.get("parent_node_id")
                if isinstance(parent, str) and parent and not meta.get("parent_node_id"):
                    meta["parent_node_id"] = parent
            elif event.type == "node.forked":
                source_value = payload.get("node_id")
                source = source_value if isinstance(source_value, str) and source_value else event.node_id
                children = payload.get("child_node_ids")
                if isinstance(source, str) and source and isinstance(children, list):
                    for child in children:
                        if isinstance(child, str) and child:
                            meta = ensure(child, event.seq)
                            if not meta.get("parent_node_id"):
                                meta["parent_node_id"] = source
            elif event.type == "join.committed":
                node_value = payload.get("node_id")
                node_id = node_value if isinstance(node_value, str) and node_value else event.node_id
                sources = payload.get("source_node_ids")
                if (isinstance(node_id, str) and node_id and isinstance(sources, list) and sources
                        and isinstance(sources[0], str) and sources[0]):
                    meta = ensure(node_id, event.seq)
                    if not meta.get("parent_node_id"):
                        meta["parent_node_id"] = sources[0]
        for node in self.nodes.values():
            meta = metadata.get(node.node_id)
            if meta is None:
                meta = ensure(node.node_id, 0)
            for key, value in (("branch_id", node.branch_id), ("node_type", node.node_type),
                               ("role", node.role), ("stage", node.stage),
                               ("owner_scope", node.owner_scope), ("target_url", node.target_url),
                               ("parent_node_id", node.parent_node_id)):
                if value not in (None, "") and meta.get(key) in (None, ""):
                    meta[key] = value
            if node.subject and not meta.get("subject"):
                meta["subject"] = dict(node.subject)
            if node.inputs_ref is not None and meta.get("inputs_ref") is None:
                meta["inputs_ref"] = content_ref_to_dict(node.inputs_ref)
            if node.source_refs and not meta.get("source_refs"):
                meta["source_refs"] = list(node.source_refs)
        for node_id in metadata:
            metadata[node_id]["visits"] = list(self.node_visits(node_id))
        self._metadata_cache = metadata
        return metadata

    def node_parent_id(self, node_id: str) -> str | None:
        meta = self._build_node_metadata().get(node_id)
        if meta is None:
            if self.node_visits(node_id):
                return None
            raise ArrangementError(f"未知节点: {node_id}", reason_code="unknown_node")
        parent = meta.get("parent_node_id")
        return parent if isinstance(parent, str) and parent else None

    def node_ancestors(self, node_id: str) -> tuple[str, ...]:
        """祖先链只读查询（直接父节点 -> 根；无环；只返回元数据中已存在的已知祖先）。"""
        metadata = self._build_node_metadata()
        if node_id not in metadata and not self.node_visits(node_id):
            raise ArrangementError(f"未知节点: {node_id}", reason_code="unknown_node")
        chain: list[str] = []
        seen = {node_id}
        current = metadata.get(node_id, {}).get("parent_node_id")
        while isinstance(current, str) and current and current in metadata and current not in seen:
            chain.append(current)
            seen.add(current)
            next_parent = metadata[current].get("parent_node_id")
            current = next_parent if isinstance(next_parent, str) else None
        return tuple(chain)

    def node_metadata_map(self) -> dict[str, dict[str, JsonValue]]:
        result: dict[str, dict[str, JsonValue]] = {}
        for node_id, meta in self._build_node_metadata().items():
            normalized = normalize_json(dict(meta))
            if isinstance(normalized, dict):
                normalized["ancestors"] = list(self.node_ancestors(node_id))
                result[node_id] = normalized
        return result

    def node_metadata(self, node_id: str) -> dict[str, JsonValue]:
        if type(node_id) is not str or not node_id:
            raise ArrangementError("节点 ID 不能为空", reason_code="unknown_node")
        metadata = self._build_node_metadata()
        meta = metadata.get(node_id)
        if meta is None:
            visits = self.node_visits(node_id)
            if not visits:
                raise ArrangementError(f"未知节点: {node_id}", reason_code="unknown_node")
            meta = {
                "node_id": node_id, "branch_id": "", "node_type": "", "role": "", "stage": "",
                "owner_scope": "", "target_url": None, "parent_node_id": None, "subject": {},
                "inputs_ref": None, "source_refs": [], "created_seq": 0, "visits": list(visits),
            }
        normalized = normalize_json(dict(meta))
        assert isinstance(normalized, dict)
        normalized["ancestors"] = list(self.node_ancestors(node_id))
        return normalized

    def direct_branches(self) -> tuple[BranchRecord, ...]:
        return tuple(branch for branch in self.branches.values() if branch.parent_branch_id is None)

    def open_direct_branches(self) -> tuple[BranchRecord, ...]:
        return tuple(branch for branch in self.direct_branches() if not branch.finished)

    def branch_nodes(self, branch_id: str) -> tuple[NodeRecord, ...]:
        return tuple(node for node in self.nodes.values() if node.branch_id == branch_id)

    def active_materialized_nodes(self, branch_id: str) -> tuple[NodeRecord, ...]:
        return tuple(node for node in self.nodes.values()
                     if node.branch_id == branch_id and node.materialized and node.active)

    def open_obligation_ids(self) -> tuple[str, ...]:
        return self.ledger.open_ids()

    def delivery_summary(self) -> dict[str, JsonValue] | None:
        if self.delivery is None:
            return None
        return {
            "branch_id": self.delivery.branch_id,
            "source_branch_ids": list(self.delivery.source_branch_ids),
            "source_node_ids": list(self.delivery.source_node_ids),
            "delivery_ref": content_ref_to_dict(self.delivery.delivery_ref),
            "result_digest": self.delivery.result_digest,
            "decision_id": self.delivery.decision_id,
        }


def arrangement_snapshot_state(state: ArrangementState) -> dict[str, JsonValue]:
    """构造快照状态（只含状态/游标/引用；可通过 validate_snapshot_state）。"""
    branches: list[JsonValue] = []
    for branch in sorted(state.branches.values(), key=lambda item: item.branch_id):
        branches.append({
            "branch_id": branch.branch_id, "parent_branch_id": branch.parent_branch_id,
            "kind": branch.kind, "node_id": branch.node_id, "node_type": branch.node_type,
            "role": branch.role, "stage": branch.stage, "owner_scope": branch.owner_scope,
            "target_url": branch.target_url, "status": branch.status,
            "waiting_until": branch.waiting_until, "waiting_on": list(branch.waiting_on),
            "outcome": branch.outcome, "result_ref": _ref_dict(branch.result_ref),
            "delivery_ref": _ref_dict(branch.delivery_ref), "decision_id": branch.decision_id,
            "obligation_id": branch.obligation_id, "source_refs": list(branch.source_refs),
        })
    nodes: list[JsonValue] = []
    for node in sorted(state.nodes.values(), key=lambda item: item.node_id):
        nodes.append({
            "node_id": node.node_id, "branch_id": node.branch_id,
            "parent_node_id": node.parent_node_id, "node_type": node.node_type,
            "role": node.role, "stage": node.stage, "owner_scope": node.owner_scope,
            "target_url": node.target_url, "visit": node.visit, "status": node.status,
            "outcome": node.outcome, "result_ref": _ref_dict(node.result_ref),
            "result_digest": node.result_digest, "completion_ref": _ref_dict(node.completion_ref),
            "open_items": list(node.open_items), "obligation_ids": list(node.obligation_ids),
            "decision_id": node.decision_id, "forked_kind": node.forked_kind,
            "renew_rounds": node.renew_rounds, "obligation_id": node.obligation_id,
            "materialized": node.materialized,
        })
    satisfies = sorted(record.obligation_id for record in state.ledger.records if record.status == "satisfied")
    snapshot: dict[str, JsonValue] = {
        "schema": ARRANGE_SNAPSHOT_SCHEMA,
        "root_node_id": state.root_node_id,
        "task_status": state.task_status,
        "task_terminal": state.task_terminal,
        "task_outcome": state.task_outcome,
        "controls": {
            "paused": state.controls.paused,
            "paused_refs": sorted(state.controls.paused_refs),
            "stopped": state.controls.stopped,
            "stopped_refs": sorted(state.controls.stopped_refs),
            "closed_targets": sorted(state.controls.closed_targets),
            "stopped_nodes": [
                {"node_id": node_id, "visit": visit, "request_id": request_id}
                for (node_id, visit), request_id in sorted(state.controls.node_stops.items())
            ],
        },
        "root_waiting_until": state.root_waiting_until,
        "root_waiting_on": list(state.root_waiting_on),
        "branches": branches,
        "nodes": nodes,
        "delivery": state.delivery_summary(),
        "open_obligation_ids": sorted(state.ledger.open_ids()),
        "satisfied_obligation_ids": satisfies,
    }
    validate_snapshot_state(snapshot)
    return snapshot


__all__ = [
    "ACTIVE_NODE_STATUSES", "ArrangementState", "BRANCH_OUTCOMES", "BranchRecord",
    "ControlRequestInfo", "ControlState", "DeliveryRecord", "NODE_OUTCOMES", "NodeRecord",
    "arrangement_snapshot_state",
]
