"""统一节点结果提交与可恢复前沿：H-RESULT allow/finished、deny/frontier 同事务。"""
from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from typing import Any

from .contracts import (
    ContentRef, EventDraft, JsonValue, NodeFrontierReport, NodeOutcome, TaskView, WriteFence,
    content_ref_to_dict, normalize_json,
)
from .errors import ObligationConflictError
from .guard import PolicyCommitResult, PolicyCommitter
from .policy import NodeResultRequest, PolicyResult
from .task_store import TaskStore, TaskTransaction


def _envelope(*, node_id: str, branch_id: str | None, visit: int, role: str, stage: str,
              owner_scope: str, target_url: str | None) -> dict[str, Any]:
    return {
        "branch_id": branch_id, "node_id": node_id, "visit": visit, "role": role,
        "stage": stage, "owner_scope": owner_scope, "target_url": target_url,
    }


def make_node_finished_draft(
    request: NodeResultRequest, *, decision_id: str, obligation_ids: tuple[str, ...],
    actor: Mapping[str, JsonValue], event_id: str | None = None,
    extra_payload: Mapping[str, JsonValue] | None = None,
) -> EventDraft:
    payload: dict[str, JsonValue] = {
        "node_id": request.node_id, "branch_id": request.branch_id or "root",
        "visit": request.visit, "node_type": request.node_type, "outcome": request.outcome,
        "result_ref": content_ref_to_dict(request.result_ref) if request.result_ref is not None else None,
        "result_digest": request.result_digest,
        "completion_ref": content_ref_to_dict(request.completion_ref) if request.completion_ref is not None else None,
        "decision_id": decision_id,
        "open_items": [str(item) for item in request.open_items],
        "obligation_ids": list(obligation_ids),
    }
    if extra_payload:
        payload.update(dict(extra_payload))
    return EventDraft(
        event_id=event_id or f"ev:node.finished:{request.node_id}:{request.visit}",
        type="node.finished", payload=payload, actor=dict(actor),
        **_envelope(node_id=request.node_id, branch_id=request.branch_id or "root",
                    visit=request.visit, role=request.role, stage=request.stage,
                    owner_scope=request.owner_scope, target_url=request.target_url),
    )


def make_node_frontier_draft(
    *, node_id: str, branch_id: str | None, visit: int, role: str, stage: str,
    owner_scope: str, target_url: str | None, status: str, reason_code: str,
    decision_id: str = "", frontier: str = "node_result_deny", actor: Mapping[str, JsonValue],
    resume_policy: str = "operator_only", resume_ref: str | None = None,
    extra_payload: Mapping[str, JsonValue] | None = None,
) -> EventDraft:
    """非终态可恢复前沿：node.paused（禁止自动重试，保留精确拒绝/失败原因与决定）。"""
    payload: dict[str, JsonValue] = {
        "node_id": node_id, "branch_id": branch_id or "root", "visit": visit,
        "reason_code": reason_code, "resume_policy": resume_policy,
        "resume_ref": resume_ref or decision_id or frontier,
        "frontier": frontier, "status": status,
    }
    if decision_id:
        payload["decision_id"] = decision_id
    if extra_payload:
        payload.update(dict(extra_payload))
    return EventDraft(
        event_id=f"ev:node.frontier:{node_id}:{visit}:{frontier}",
        type="node.paused", payload=payload, actor=dict(actor),
        **_envelope(node_id=node_id, branch_id=branch_id or "root", visit=visit,
                    role=role, stage=stage, owner_scope=owner_scope, target_url=target_url),
    )


def make_node_limited_draft(
    *, node_id: str, branch_id: str | None, visit: int, role: str, stage: str,
    owner_scope: str, target_url: str | None, reason_code: str, used: int, limit: int,
    open_items: tuple[str, ...], actor: Mapping[str, JsonValue],
    decision_id: str = "",
) -> EventDraft:
    payload: dict[str, JsonValue] = {
        "node_id": node_id, "branch_id": branch_id or "root", "visit": visit,
        "reason_code": reason_code, "used": used, "limit": limit,
        "open_items": [str(item) for item in open_items], "frontier": "limited",
        "status": "limited",
    }
    if decision_id:
        payload["decision_id"] = decision_id
    return EventDraft(
        event_id=f"ev:node.limited:{node_id}:{visit}:{used}", type="node.limited",
        payload=payload, actor=dict(actor),
        **_envelope(node_id=node_id, branch_id=branch_id or "root", visit=visit,
                    role=role, stage=stage, owner_scope=owner_scope, target_url=target_url),
    )


def _report_from_event(event: Any, *, kind: str) -> NodeFrontierReport:
    payload = event.payload
    node_id = str(payload.get("node_id") or event.node_id or "")
    visit_value = payload.get("visit")
    visit = int(visit_value) if isinstance(visit_value, int) else int(event.visit or 1)
    branch_id = str(payload.get("branch_id") or event.branch_id or "root")
    decision_id = str(payload.get("decision_id") or payload.get("resume_ref") or "")
    if kind == "limited":
        status = "limited"
        frontier = str(payload.get("frontier") or "limited")
        resume_policy = str(payload.get("resume_policy") or "operator_only")
    else:
        frontier = str(payload.get("frontier") or "")
        status = str(payload.get("status") or ("denied" if frontier else "paused"))
        resume_policy = str(payload.get("resume_policy") or "operator_only")
    return NodeFrontierReport(
        node_id=node_id, branch_id=branch_id, visit=visit, kind=kind,
        reason_code=str(payload.get("reason_code") or ""), status=status,
        resume_policy=resume_policy, decision_id=decision_id, frontier=frontier,
    )


def existing_node_frontier(view: TaskView, *, node_id: str, visit: int) -> NodeFrontierReport | None:
    for event in reversed(view.history):
        if event.type not in ("node.started", "node.finished", "node.paused", "node.limited",
                              "node.created"):
            continue
        payload = event.payload
        event_node = payload.get("node_id") if isinstance(payload.get("node_id"), str) else event.node_id
        if event_node != node_id:
            continue
        event_visit = payload.get("visit") if isinstance(payload.get("visit"), int) else event.visit
        if event.type == "node.finished":
            return None
        if event.type == "node.started":
            if event_visit is None or int(event_visit) >= visit:
                return None
            continue
        if event.type == "node.created":
            continue
        if event_visit != visit:
            continue
        if event.type == "node.limited":
            return _report_from_event(event, kind="limited")
        if event.type == "node.paused":
            return _report_from_event(event, kind="paused")
    return None


def node_frontiers_from_view(view: TaskView) -> tuple[NodeFrontierReport, ...]:
    active: dict[str, NodeFrontierReport] = {}
    order: list[str] = []
    for event in view.history:
        payload = event.payload
        if event.type not in ("node.started", "node.finished", "node.paused", "node.limited"):
            continue
        node_id = str(payload.get("node_id") or event.node_id or "")
        if not node_id:
            continue
        if event.type == "node.started":
            if node_id in active:
                active.pop(node_id, None)
                order = [item for item in order if item != node_id]
            continue
        if event.type == "node.finished":
            active.pop(node_id, None)
            order = [item for item in order if item != node_id]
            continue
        kind = "limited" if event.type == "node.limited" else "paused"
        report = _report_from_event(event, kind=kind)
        active[node_id] = report
        if node_id not in order:
            order.append(node_id)
    return tuple(active[node_id] for node_id in order)


def outcome_from_frontier(frontier: NodeFrontierReport, *, task_id: str,
                          model_rounds: int = 0) -> NodeOutcome:
    return NodeOutcome(
        task_id=task_id, node_id=frontier.node_id, visit=frontier.visit,
        status=frontier.status or ("limited" if frontier.kind == "limited" else "paused"),
        reason_code=frontier.reason_code,
        decision_id=frontier.decision_id or None, model_rounds=model_rounds,
    )


async def commit_node_result(
    committer: PolicyCommitter, store: TaskStore, *, fence: WriteFence,
    request: NodeResultRequest, subject_ref: str, input_digest: str,
    actor: Mapping[str, JsonValue], view: TaskView | None = None,
    extra_on_allow: Callable[[TaskTransaction, str, PolicyResult, tuple[str, ...]],
                             Awaitable[None]] | None = None,
    extra_on_deny: Callable[[TaskTransaction, str, PolicyResult, tuple[str, ...]],
                            Awaitable[None]] | None = None,
    frontier_kind: str = "node_result_deny", frontier_status: str = "denied",
    frontier_extra: Mapping[str, JsonValue] | None = None,
    completion_scope: str | None = None,
    obligation_branch_id: str | None = None,
) -> PolicyCommitResult:
    async def on_allow(tx: TaskTransaction, decision_id: str, result: PolicyResult,
                       obligation_ids: tuple[str, ...]) -> None:
        if extra_on_allow is not None:
            await extra_on_allow(tx, decision_id, result, obligation_ids)
        await tx.append([make_node_finished_draft(
            request, decision_id=decision_id, obligation_ids=obligation_ids, actor=actor,
        )])

    async def on_deny(tx: TaskTransaction, decision_id: str, result: PolicyResult,
                      obligation_ids: tuple[str, ...]) -> None:
        if extra_on_deny is not None:
            await extra_on_deny(tx, decision_id, result, obligation_ids)
        await tx.append([make_node_frontier_draft(
            node_id=request.node_id, branch_id=request.branch_id, visit=request.visit,
            role=request.role, stage=request.stage, owner_scope=request.owner_scope,
            target_url=request.target_url, status=frontier_status,
            reason_code=result.reason_code or "policy_denied", decision_id=decision_id,
            frontier=frontier_kind, actor=actor, extra_payload=frontier_extra,
        )])

    return await committer.commit(
        task_id=request.task_id, fence=fence, hook="node_result",
        request=request, subject_ref=subject_ref, input_digest=input_digest,
        on_allow=on_allow, on_deny=on_deny, view=view, actor=actor,
        branch_id=request.branch_id, target_url=request.target_url,
        completion_scope=completion_scope, obligation_branch_id=obligation_branch_id,
    )


__all__ = [
    "commit_node_result", "existing_node_frontier", "make_node_finished_draft",
    "make_node_frontier_draft", "make_node_limited_draft", "node_frontiers_from_view",
    "outcome_from_frontier",
]
