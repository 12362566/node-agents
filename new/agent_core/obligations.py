"""强制义务账本：从规范事件重建、同 dedup_key 去重、同任务强制排入与完成前门禁。"""
from __future__ import annotations

import hashlib
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from typing import Any

from .contracts import (
    CommittedEvent, ContentRef, EventDraft, JsonValue, TaskView, content_ref_from_dict,
    content_ref_to_dict, digest_json, normalize_json, utc_now_iso,
)
from .errors import ObligationConflictError
from .policy import ObligationProofBinding, ObligationRequest, sanitize_error_message
from .task_store import TaskStore

SCOPE_RANK = {"node": 0, "branch": 1, "task": 2}
BEFORE_RANK = {"node_complete": 0, "branch_complete": 1, "task_complete": 2}


@dataclass(frozen=True)
class ObligationRecord:
    obligation_id: str
    kind: str
    dedup_key: str
    node_type: str
    role: str
    stage: str
    owner_scope: str
    target_url: str | None
    subject: Mapping[str, JsonValue]
    inputs_ref: ContentRef | None
    source_refs: tuple[str, ...]
    proof_kind: str
    required_before: str
    decision_id: str
    status: str = "declared"
    node_id: str | None = None
    branch_id: str | None = None
    proof_ref: ContentRef | None = None
    proof_digest: str | None = None
    satisfied_at: str | None = None


def _signature(kind: str, node_type: str, role: str, stage: str, owner_scope: str, target_url: str | None,
               subject: Mapping[str, JsonValue], inputs_ref: ContentRef | None, source_refs: tuple[str, ...],
               proof_kind: str, required_before: str) -> str:
    return digest_json({
        "kind": kind, "node_type": node_type, "role": role, "stage": stage, "owner_scope": owner_scope,
        "target_url": target_url, "subject": dict(subject),
        "inputs_ref": inputs_ref.as_dict() if inputs_ref is not None else None,
        "source_refs": list(source_refs), "proof_kind": proof_kind, "required_before": required_before,
    })


def _record_signature(record: ObligationRecord) -> str:
    return _signature(record.kind, record.node_type, record.role, record.stage, record.owner_scope,
                      record.target_url, record.subject, record.inputs_ref, record.source_refs,
                      record.proof_kind, record.required_before)


def obligation_id_for(task_id: str, dedup_key: str) -> str:
    return "ob-" + hashlib.sha256(f"{task_id}:{dedup_key}".encode("utf-8")).hexdigest()[:16]


class ObligationLedger:
    """任务义务只读重建 + 声明规划；唯一未终态实例按 dedup_key 去重。"""

    def __init__(self, view: TaskView | None = None, *, events: Sequence[CommittedEvent] | None = None) -> None:
        source: Sequence[CommittedEvent]
        if events is not None:
            source = events
        elif view is not None:
            source = view.history
        else:
            source = ()
        self._records: list[ObligationRecord] = []
        self._by_id: dict[str, ObligationRecord] = {}
        self._by_dedup: dict[str, ObligationRecord] = {}
        for event in source:
            if event.type == "obligation.declared":
                self._apply_declared(event)
            elif event.type == "obligation.scheduled":
                self._apply_scheduled(event)
            elif event.type == "obligation.satisfied":
                self._apply_satisfied(event)

    @classmethod
    def from_events(cls, events: Sequence[CommittedEvent]) -> "ObligationLedger":
        return cls(events=events)

    @property
    def records(self) -> tuple[ObligationRecord, ...]:
        return tuple(self._records)

    @property
    def by_id(self) -> Mapping[str, ObligationRecord]:
        return dict(self._by_id)

    @property
    def by_dedup_key(self) -> Mapping[str, ObligationRecord]:
        return dict(self._by_dedup)

    def _add(self, record: ObligationRecord) -> None:
        self._records.append(record)
        self._by_id[record.obligation_id] = record
        self._by_dedup[record.dedup_key] = record

    def _update(self, record: ObligationRecord) -> None:
        for index, existing in enumerate(self._records):
            if existing.obligation_id == record.obligation_id:
                self._records[index] = record
                self._by_id[record.obligation_id] = record
                self._by_dedup[record.dedup_key] = record
                return
        raise ObligationConflictError(f"未知义务: {record.obligation_id}")

    def _apply_declared(self, event: CommittedEvent) -> None:
        payload = event.payload
        obligation_id = str(payload.get("obligation_id"))
        if obligation_id in self._by_id:
            raise ObligationConflictError(f"义务重复声明: {obligation_id}")
        inputs_ref_value = payload.get("inputs_ref")
        inputs_ref = content_ref_from_dict(inputs_ref_value) if inputs_ref_value is not None else None
        target_url_value = payload.get("target_url")
        record = ObligationRecord(
            obligation_id=obligation_id,
            kind=str(payload.get("kind")),
            dedup_key=str(payload.get("dedup_key")),
            node_type=str(payload.get("node_type")),
            role=str(payload.get("role")),
            stage=str(payload.get("stage")),
            owner_scope=str(payload.get("owner_scope")),
            target_url=str(target_url_value) if target_url_value is not None else None,
            subject=dict(payload.get("subject") or {}),
            inputs_ref=inputs_ref,
            source_refs=tuple(str(item) for item in payload.get("source_refs") or []),
            proof_kind=str(payload.get("proof_kind")),
            required_before=str(payload.get("required_before")),
            decision_id=str(payload.get("decision_id")),
            status="declared",
        )
        existing = self._by_dedup.get(record.dedup_key)
        if existing is not None:
            if _record_signature(existing) != _record_signature(record):
                raise ObligationConflictError(f"dedup_key 义务语义冲突: {record.dedup_key}")
            raise ObligationConflictError(f"dedup_key 已有义务实例: {record.dedup_key}")
        self._add(record)

    def _apply_scheduled(self, event: CommittedEvent) -> None:
        payload = event.payload
        obligation_id = str(payload.get("obligation_id"))
        record = self._by_id.get(obligation_id)
        if record is None:
            raise ObligationConflictError(f"scheduled 引用未知义务: {obligation_id}")
        node_id = str(payload.get("node_id"))
        branch_id = str(payload.get("branch_id"))
        if record.status == "declared":
            self._update(replace(record, status="scheduled", node_id=node_id, branch_id=branch_id))
        elif record.node_id != node_id or record.branch_id != branch_id:
            raise ObligationConflictError(f"义务调度冲突: {obligation_id}")

    def _apply_satisfied(self, event: CommittedEvent) -> None:
        payload = event.payload
        obligation_id = str(payload.get("obligation_id"))
        record = self._by_id.get(obligation_id)
        if record is None:
            raise ObligationConflictError(f"satisfied 引用未知义务: {obligation_id}")
        proof_ref = content_ref_from_dict(payload.get("proof_ref"))
        proof_digest = str(payload.get("proof_digest"))
        node_id = str(payload.get("node_id"))
        satisfied_at = str(payload.get("satisfied_at"))
        if record.status == "satisfied":
            if record.proof_digest != proof_digest:
                raise ObligationConflictError(f"义务重复满足但证明冲突: {obligation_id}")
            return
        self._update(replace(record, status="satisfied", node_id=node_id, proof_ref=proof_ref,
                             proof_digest=proof_digest, satisfied_at=satisfied_at))

    def open_records(self, required_before: str | None = None) -> tuple[ObligationRecord, ...]:
        records = [record for record in self._records if record.status != "satisfied"]
        if required_before is not None:
            records = [record for record in records if record.required_before == required_before]
        return tuple(records)

    def open_ids(self, required_before: str | None = None) -> tuple[str, ...]:
        return tuple(record.obligation_id for record in self.open_records(required_before))

    def blocking_open(self, scope: str) -> tuple[ObligationRecord, ...]:
        if scope not in SCOPE_RANK:
            raise ValueError(f"未知完成范围: {scope}")
        scope_rank = SCOPE_RANK[scope]
        return tuple(record for record in self.open_records()
                     if BEFORE_RANK.get(record.required_before, 2) <= scope_rank)

    def plan_declarations(self, requests: Sequence[ObligationRequest], *, task_id: str, decision_id: str,
                          branch_id: str | None, actor: Mapping[str, JsonValue]) -> tuple[tuple[str, ...], tuple[EventDraft, ...]]:
        normalized_actor = normalize_json(actor)
        if not isinstance(normalized_actor, dict):
            raise ObligationConflictError("actor 必须是 JSON 对象")
        ids: list[str] = []
        drafts: list[EventDraft] = []
        for request in requests:
            normalized_subject = normalize_json(request.subject)
            if not isinstance(normalized_subject, dict):
                raise ObligationConflictError("obligation subject 必须是 JSON 对象")
            signature = _signature(request.kind, request.node_type, request.role, request.stage,
                                   request.owner_scope, request.target_url, normalized_subject,
                                   request.inputs_ref, request.source_refs, request.proof_kind,
                                   request.required_before)
            existing = self._by_dedup.get(request.dedup_key)
            if existing is not None:
                if _record_signature(existing) != signature:
                    raise ObligationConflictError(f"dedup_key 义务语义冲突: {request.dedup_key}")
                ids.append(existing.obligation_id)
                continue
            obligation_id = obligation_id_for(task_id, request.dedup_key)
            node_id = f"node:{obligation_id}"
            branch = branch_id or "root"
            payload_declared: dict[str, JsonValue] = {
                "obligation_id": obligation_id,
                "kind": request.kind,
                "dedup_key": request.dedup_key,
                "node_type": request.node_type,
                "role": request.role,
                "stage": request.stage,
                "owner_scope": request.owner_scope,
                "target_url": request.target_url,
                "subject": normalized_subject,
                "inputs_ref": content_ref_to_dict(request.inputs_ref) if request.inputs_ref is not None else None,
                "source_refs": list(request.source_refs),
                "proof_kind": request.proof_kind,
                "required_before": request.required_before,
                "decision_id": decision_id,
            }
            drafts.append(EventDraft(
                event_id=f"obligation:{obligation_id}:declared",
                type="obligation.declared",
                payload=payload_declared,
                branch_id=branch,
                role=request.role,
                stage=request.stage,
                owner_scope=request.owner_scope,
                target_url=request.target_url,
                actor=normalized_actor,
            ))
            drafts.append(EventDraft(
                event_id=f"obligation:{obligation_id}:scheduled",
                type="obligation.scheduled",
                payload={"obligation_id": obligation_id, "node_id": node_id, "branch_id": branch,
                         "decision_id": decision_id},
                branch_id=branch,
                node_id=node_id,
                role=request.role,
                stage=request.stage,
                owner_scope=request.owner_scope,
                target_url=request.target_url,
                actor=normalized_actor,
            ))
            record = ObligationRecord(
                obligation_id=obligation_id, kind=request.kind, dedup_key=request.dedup_key,
                node_type=request.node_type, role=request.role, stage=request.stage,
                owner_scope=request.owner_scope, target_url=request.target_url, subject=normalized_subject,
                inputs_ref=request.inputs_ref, source_refs=tuple(request.source_refs),
                proof_kind=request.proof_kind, required_before=request.required_before,
                decision_id=decision_id, status="scheduled", node_id=node_id, branch_id=branch,
            )
            self._add(record)
            ids.append(obligation_id)
        return tuple(ids), tuple(drafts)


async def build_satisfaction_draft(store: TaskStore, view: TaskView, *, obligation_id: str, node_id: str,
                                   proof_ref: ContentRef, proof_digest: str, decision_id: str,
                                   actor: Mapping[str, JsonValue] | None = None,
                                   satisfied_at: str | None = None) -> EventDraft:
    """构造 obligation.satisfied 事件；证明原文必须真实存在且摘要匹配才可满足。"""
    ledger = ObligationLedger(view)
    record = ledger.by_id.get(obligation_id)
    if record is None:
        raise ObligationConflictError(f"未知义务: {obligation_id}")
    if record.status == "satisfied":
        raise ObligationConflictError(f"义务已满足: {obligation_id}")
    if not isinstance(proof_ref, ContentRef):
        raise ObligationConflictError("proof_ref 必须是 ContentRef")
    if proof_digest != proof_ref.digest:
        raise ObligationConflictError("proof_digest 与 proof_ref 摘要不一致")
    await store.get_content(proof_ref)
    normalized_actor = normalize_json(actor or {"kind": "runtime", "id": "agent-core"})
    if not isinstance(normalized_actor, dict):
        raise ObligationConflictError("actor 必须是 JSON 对象")
    payload: dict[str, JsonValue] = {
        "obligation_id": obligation_id,
        "node_id": node_id,
        "proof_ref": content_ref_to_dict(proof_ref),
        "proof_digest": proof_digest,
        "decision_id": decision_id,
        "satisfied_at": satisfied_at or utc_now_iso(),
    }
    return EventDraft(
        event_id=f"obligation:{obligation_id}:satisfied",
        type="obligation.satisfied",
        payload=payload,
        branch_id=record.branch_id,
        node_id=node_id,
        role=record.role,
        stage=record.stage,
        owner_scope=record.owner_scope,
        target_url=record.target_url,
        actor=normalized_actor,
    )



async def validate_obligation_proof_bindings(store: TaskStore, view: TaskView,
                                             bindings: Sequence[ObligationProofBinding], *,
                                             node_id: str | None = None) -> tuple[ObligationRecord, ...]:
    """按义务 id/kind/规范 subject 精确校验绑定，并验证证明 ContentRef 原文真实存在。"""
    if not isinstance(bindings, (tuple, list)):
        raise ObligationConflictError("obligation_proofs 必须是序列")
    ledger = ObligationLedger(view)
    seen: set[str] = set()
    records: list[ObligationRecord] = []
    for binding in bindings:
        if not isinstance(binding, ObligationProofBinding):
            raise ObligationConflictError("obligation_proofs 项必须是 ObligationProofBinding")
        if not isinstance(binding.obligation_id, str) or not binding.obligation_id:
            raise ObligationConflictError("证明绑定缺少 obligation_id")
        if binding.obligation_id in seen:
            raise ObligationConflictError(f"证明绑定重复: {binding.obligation_id}")
        seen.add(binding.obligation_id)
        record = ledger.by_id.get(binding.obligation_id)
        if record is None:
            raise ObligationConflictError(f"证明绑定引用未知义务: {binding.obligation_id}")
        if record.status == "satisfied":
            raise ObligationConflictError(f"义务已满足: {binding.obligation_id}")
        if record.kind != binding.kind:
            raise ObligationConflictError(f"证明绑定 kind 与义务不一致: {binding.obligation_id}")
        try:
            normalized_subject = normalize_json(dict(binding.subject))
        except Exception as exc:
            raise ObligationConflictError(f"证明绑定 subject 非法: {exc}") from None
        if digest_json(normalized_subject) != digest_json(normalize_json(record.subject)):
            raise ObligationConflictError(f"证明绑定 subject 与义务不一致: {binding.obligation_id}")
        if not isinstance(binding.proof_ref, ContentRef):
            raise ObligationConflictError("证明绑定 proof_ref 必须是 ContentRef")
        raw = await store.get_content(binding.proof_ref)
        if raw is None:
            raise ObligationConflictError(f"证明原文缺失: {binding.obligation_id}")
        if node_id is not None and not node_id:
            raise ObligationConflictError("证明绑定缺少证明节点身份")
        records.append(record)
    return tuple(records)


async def build_obligation_proof_drafts(
        store: TaskStore, view: TaskView, bindings: Sequence[ObligationProofBinding], *,
        node_id: str, decision_id: str, actor: Mapping[str, JsonValue] | None = None,
) -> tuple[EventDraft, ...]:
    drafts: list[EventDraft] = []
    for binding in bindings:
        drafts.append(await build_satisfaction_draft(
            store, view, obligation_id=binding.obligation_id, node_id=node_id,
            proof_ref=binding.proof_ref, proof_digest=binding.proof_ref.digest,
            decision_id=decision_id, actor=actor,
        ))
    return tuple(drafts)


__all__ = [
    "BEFORE_RANK", "ObligationLedger", "ObligationRecord", "SCOPE_RANK",
    "build_obligation_proof_drafts", "build_satisfaction_draft", "obligation_id_for",
    "validate_obligation_proof_bindings",
]
