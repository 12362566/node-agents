"""AutoNode：目标分支内的局部节点选择/后继/汇合/收尾，全部经 H-NEXT/H-DISPATCH/H-RESULT/H-COMPLETE。"""
from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from ..contracts import (
    CommittedEvent, ContentRef, EventDraft, JsonValue, NodeRef, TaskView, WriteFence,
    content_ref_from_dict, content_ref_to_dict, digest_json, normalize_json,
)
from ..errors import ContentIntegrityError, EventConflictError, IdempotencyConflictError, ObligationConflictError
from ..node_result import commit_node_result, existing_node_frontier, outcome_from_frontier
from ..obligations import ObligationLedger, ObligationRecord
from ..policy import (
    CompletionRequest, Decision, DispatchRequest, NextNodeRequest, NodeCatalog, NodeResultRequest,
    PolicyResult, sanitize_error_message,
)
from .contracts import (
    ALLOWED_OWNER_SCOPES, ALLOWED_STAGES, ArrangementError, BranchOutcome, BranchRef, DecisionDraft,
    DecisionError, NextOutcome, NodeResultOutcome, RejectedDecision, normalize_decision,
)
from .policy_batch import ArrangementPolicy, HookEvaluation, denied_evaluation, plan_obligations
from .runtime import TaskRuntime
from .state import ACTIVE_NODE_STATUSES, ArrangementState, BranchRecord, NODE_OUTCOMES, NodeRecord


def catalog_allows(catalog: NodeCatalog | None, *, node_type: str, role: str, stage: str,
                   owner_scope: str, target_url: str | None) -> bool:
    if catalog is None:
        return False
    checker = getattr(catalog, "allows_node", None)
    if callable(checker):
        try:
            return bool(checker(node_type=node_type, role=role, stage=stage, owner_scope=owner_scope,
                                target_url=target_url))
        except TypeError:
            pass
    checker = getattr(catalog, "allows_obligation", None)
    if callable(checker):
        return bool(checker(node_type=node_type, role=role, stage=stage, owner_scope=owner_scope,
                            target_url=target_url))
    return False


def decision_payload(draft: DecisionDraft) -> dict[str, JsonValue]:
    payload: dict[str, JsonValue] = {"kind": draft.canonical_kind}
    if draft.operation_id:
        payload["operation_id"] = draft.operation_id
    for name in ("node_type", "role", "stage", "owner_scope"):
        value = getattr(draft, name)
        if value:
            payload[name] = value
    if draft.target_url is not None:
        payload["target_url"] = draft.target_url
    if draft.subject:
        normalized_subject = normalize_json(dict(draft.subject))
        if isinstance(normalized_subject, dict) and normalized_subject:
            payload["subject"] = normalized_subject
    if draft.inputs_ref is not None:
        payload["inputs_ref"] = content_ref_to_dict(draft.inputs_ref)
    if draft.source_refs:
        payload["source_refs"] = list(draft.source_refs)
    if draft.source_node_ids:
        payload["source_node_ids"] = list(draft.source_node_ids)
    if draft.parent_node_id is not None:
        payload["parent_node_id"] = draft.parent_node_id
    if draft.children:
        payload["children"] = [decision_payload(child) for child in draft.children]
    if draft.join is not None:
        payload["join"] = decision_payload(draft.join)
    if draft.rounds is not None:
        payload["rounds"] = draft.rounds
    if draft.until is not None:
        payload["until"] = draft.until
    if draft.waiting_on:
        payload["waiting_on"] = list(draft.waiting_on)
    if draft.reason:
        payload["reason"] = draft.reason
    normalized = normalize_json(payload)
    assert isinstance(normalized, dict)
    return normalized


@dataclass(frozen=True)
class _NodePlan:
    node_id: str
    branch_id: str
    parent_node_id: str | None
    node_type: str
    role: str
    stage: str
    owner_scope: str
    target_url: str | None
    subject: Mapping[str, JsonValue]
    inputs_ref: ContentRef
    source_refs: tuple[str, ...]
    operation: str
    kind: str


@dataclass(frozen=True)
class _DispatchSpec:
    index: int
    kind: str
    node_type: str
    role: str
    stage: str
    owner_scope: str
    target_url: str | None
    subject: Mapping[str, JsonValue]
    inputs_ref: ContentRef | None
    source_refs: tuple[str, ...]
    operation_id: str
    node_id: str


@dataclass(frozen=True)
class _ForkPlan:
    source_node_id: str
    branch_id: str
    visit: int
    kind: str
    child_node_ids: tuple[str, ...]
    role: str
    stage: str
    owner_scope: str
    target_url: str | None


@dataclass(frozen=True)
class _StartPlan:
    node_id: str
    branch_id: str
    visit: int
    node_type: str
    role: str
    stage: str
    owner_scope: str
    target_url: str | None
    subject: Mapping[str, JsonValue]
    inputs_ref: ContentRef
    source_refs: tuple[str, ...]
    renew_rounds: int = 0


@dataclass(frozen=True)
class _WaitPlan:
    branch_id: str
    node_id: str
    until: str
    waiting_on: tuple[str, ...]
    reason: str


@dataclass(frozen=True)
class _DecisionPlan:
    index: int
    draft: DecisionDraft
    operation_id: str
    nodes: tuple[_NodePlan, ...] = ()
    dispatches: tuple[_DispatchSpec, ...] = ()
    forks: tuple[_ForkPlan, ...] = ()
    starts: tuple[_StartPlan, ...] = ()
    wait: _WaitPlan | None = None


class _PlanFailure(Exception):
    def __init__(self, *, index: int, kind: str, reason_code: str, message: str) -> None:
        super().__init__(message)
        self.index = index
        self.kind = kind
        self.reason_code = reason_code
        self.message = message


class AutoNode:
    """目标分支内的自适应节点选择器：与 TreeArrange 共用同一 TaskRuntime/TaskStore/事件日志。"""

    def __init__(self, runtime: TaskRuntime, *, fence: WriteFence | None = None,
                 actor: Mapping[str, JsonValue] | None = None) -> None:
        if runtime.catalog is None:
            raise ArrangementError("AutoNode 需要插件节点目录 catalog", reason_code="node_catalog_required")
        if fence is not None and fence.task_id != runtime.task_id:
            raise ValueError("fence.task_id 与 TaskRuntime 任务不一致")
        self.runtime = runtime
        self._fence = fence
        self._actor: dict[str, JsonValue] | None = dict(actor) if actor is not None else None
        self.obligation_materializer: Any = None

    @property
    def fence(self) -> WriteFence | None:
        return self._fence if self._fence is not None else self.runtime.fence

    @property
    def actor(self) -> Mapping[str, JsonValue]:
        return self._actor if self._actor is not None else self.runtime.actor

    def _require_fence(self) -> WriteFence:
        fence = self.fence
        if fence is None or fence.kind != "claim" or fence.task_id != self.runtime.task_id:
            raise ArrangementError("编排写需要当前任务的 claim WriteFence", reason_code="claim_fence_required")
        return fence

    @staticmethod
    def _branch_id(branch: BranchRef | str) -> str:
        return branch.branch_id if isinstance(branch, BranchRef) else branch

    # ------------------------------------------------------------- public API
    async def pending_obligations(self, branch_id: str | None = None) -> tuple[NodeRef, ...]:
        _, state = await self.runtime.load_state()
        nodes = self.runtime.pending_obligation_nodes(state)
        if branch_id is None:
            return nodes
        return tuple(node for node in nodes if node.branch_id == branch_id)

    async def open_obligations(self) -> tuple[ObligationRecord, ...]:
        _, state = await self.runtime.load_state()
        return self.runtime.open_obligations(state)

    async def choose_next(
        self, branch: BranchRef | str, decisions: Sequence[DecisionDraft | Mapping[str, Any]], *,
        orchestrator_node_id: str | None = None, decisions_ref: ContentRef | None = None,
    ) -> NextOutcome:
        """整批选择：H-NEXT 原子校验 → 每个成员 H-DISPATCH → 同一事务提交事件/义务。"""
        branch_id_value = self._branch_id(branch)
        raw_items: tuple[Any, ...] = tuple(decisions) if isinstance(decisions, (list, tuple)) else ()
        finish_follow_up: tuple[str, str] | None = None
        async with self.runtime.write_lock:
            fence = self._require_fence()
            view, state = await self.runtime.load_state()
            branch_record = state.require_branch(branch_id_value)
            if branch_record.kind != "target":
                raise ArrangementError("AutoNode 仅管理目标分支", reason_code="branch_kind_invalid")
            orch_id = orchestrator_node_id or branch_record.node_id
            if not raw_items:
                if branch_record.finished:
                    raise ArrangementError(f"分支已结束: {branch_id_value}", reason_code="branch_finished")
                self.runtime.guard_mutation(state, branch_id=branch_id_value, target_url=branch_record.target_url)
                committed = await self._commit_structural_rejection(
                    fence=fence, branch_id=branch_id_value, orchestrator_node_id=orch_id,
                    index=0, kind="batch", reason_code="invalid_decision",
                    message="decisions 必须是非空选择序列", decisions_digest=digest_json([]),
                )
                return NextOutcome(
                    task_id=self.runtime.task_id, branch_id=branch_id_value,
                    orchestrator_node_id=orch_id, accepted=0,
                    rejected=(RejectedDecision(0, "batch", "invalid_decision", "decisions 必须是非空选择序列"),),
                    commit_id=committed.commit_id,
                )
            normalized: list[DecisionDraft] = []
            for index, raw in enumerate(raw_items):
                try:
                    normalized.append(normalize_decision(raw))
                except DecisionError as exc:
                    label = raw.get("kind") if isinstance(raw, Mapping) and isinstance(raw.get("kind"), str) else "invalid"
                    message = str(exc)
                    if branch_record.finished:
                        raise ArrangementError(f"分支已结束: {branch_id_value}", reason_code="branch_finished") from None
                    self.runtime.guard_mutation(state, branch_id=branch_id_value, target_url=branch_record.target_url)
                    committed = await self._commit_structural_rejection(
                        fence=fence, branch_id=branch_id_value, orchestrator_node_id=orch_id,
                        index=index, kind=label, reason_code=exc.reason_code, message=message,
                        decisions_digest=digest_json([],),
                    )
                    return NextOutcome(
                        task_id=self.runtime.task_id, branch_id=branch_id_value,
                        orchestrator_node_id=orch_id, accepted=0,
                        rejected=(RejectedDecision(index, label, exc.reason_code, message),),
                        commit_id=committed.commit_id,
                    )
            drafts = tuple(normalized)
            kinds = [draft.canonical_kind for draft in drafts]
            payloads = [decision_payload(draft) for draft in drafts]
            decisions_digest = digest_json(payloads)
            existing = self._find_selected_event(view, branch_id_value, orch_id, decisions_digest)
            if existing is not None and "finish" not in kinds:
                return self._outcome_from_selected(existing, branch_id=branch_id_value, orchestrator_node_id=orch_id)
            if branch_record.finished:
                if existing is not None and "finish" in kinds:
                    finished_event = next(
                        (event for event in view.history
                         if event.type == "branch.finished" and event.payload.get("branch_id") == branch_id_value),
                        None,
                    )
                    if finished_event is not None and str(finished_event.payload.get("outcome")) == "completed":
                        return NextOutcome(
                            task_id=self.runtime.task_id, branch_id=branch_id_value,
                            orchestrator_node_id=orch_id, accepted=1, rejected=(),
                            decision_id=str(finished_event.payload.get("decision_id") or ""),
                            policy_decision="allow",
                            obligation_ids=tuple(str(item) for item in finished_event.payload.get("obligations_satisfied") or []),
                            commit_id=finished_event.commit_id, replayed=True,
                        )
                raise ArrangementError(f"分支已结束: {branch_id_value}", reason_code="branch_finished")
            self.runtime.guard_mutation(state, branch_id=branch_id_value, target_url=branch_record.target_url)
            if "finish" in kinds:
                if len(drafts) != 1:
                    index = kinds.index("finish")
                    message = "finish 选择必须单独提交，由 H-COMPLETE 收口门控"
                    committed = await self._commit_structural_rejection(
                        fence=fence, branch_id=branch_id_value, orchestrator_node_id=orch_id,
                        index=index, kind="finish", reason_code="finish_must_be_alone",
                        message=message, decisions_digest=decisions_digest,
                        decisions_ref=decisions_ref,
                    )
                    return NextOutcome(
                        task_id=self.runtime.task_id, branch_id=branch_id_value,
                        orchestrator_node_id=orch_id, accepted=0,
                        rejected=(RejectedDecision(index, "finish", "finish_must_be_alone", message),),
                        commit_id=committed.commit_id,
                    )
                if existing is None:
                    rejected = await self._commit_finish_selection(
                        fence=fence, view=view, state=state, branch_record=branch_record,
                        draft=drafts[0], payload=payloads[0], decisions_digest=decisions_digest,
                        decisions_ref=decisions_ref, orch_id=orch_id,
                    )
                    if rejected is not None:
                        return rejected
                finish_follow_up = (branch_id_value, orch_id)
            else:
                return await self._choose_next_locked(
                    fence=fence, view=view, state=state, branch_record=branch_record,
                    drafts=drafts, payloads=payloads, decisions_digest=decisions_digest,
                    decisions_ref=decisions_ref, orch_id=orch_id,
                )
        assert finish_follow_up is not None
        branch_id_value, orch_id = finish_follow_up
        branch_outcome = await self.finish_branch(branch_id_value)
        completed = branch_outcome.outcome == "completed"
        rejected = () if completed else (RejectedDecision(0, "finish", branch_outcome.reason_code or "denied"),)
        return NextOutcome(
            task_id=self.runtime.task_id, branch_id=branch_id_value, orchestrator_node_id=orch_id,
            accepted=1 if completed else 0, rejected=rejected,
            decision_id=branch_outcome.decision_id,
            policy_decision="allow" if completed else "deny",
            obligation_ids=branch_outcome.obligations_satisfied,
            replayed=False,
        )

    async def finish_branch(self, branch: BranchRef | str, *, outcome: str = "completed",
                            result_ref: ContentRef | None = None,
                            delivery_ref: ContentRef | None = None,
                            reasons: Sequence[str] = (), operation_id: str | None = None) -> BranchOutcome:
        """分支收尾：必须先满足 required_before<=branch_complete 的全部义务并经 H-COMPLETE。"""
        if outcome not in ("completed", "blocked", "failed", "stopped"):
            raise ArrangementError(f"非法分支结果: {outcome}", reason_code="invalid_outcome")
        branch_id_value = self._branch_id(branch)
        async with self.runtime.write_lock:
            fence = self._require_fence()
            view, state = await self.runtime.load_state()
            record = state.require_branch(branch_id_value)
            existing = next(
                (event for event in view.history
                 if event.type == "branch.finished" and event.payload.get("branch_id") == branch_id_value),
                None,
            )
            if existing is not None:
                payload = existing.payload
                if str(payload.get("outcome")) != outcome:
                    raise ArrangementError("分支已收尾且结果冲突", reason_code="branch_already_finished")
                return BranchOutcome(
                    branch_id=branch_id_value, outcome=outcome,
                    decision_id=str(payload.get("decision_id") or ""),
                    result_ref=content_ref_from_dict(payload["result_ref"]) if payload.get("result_ref") is not None else None,
                    delivery_ref=content_ref_from_dict(payload["delivery_ref"]) if payload.get("delivery_ref") is not None else None,
                    obligations_satisfied=tuple(str(item) for item in payload.get("obligations_satisfied") or []),
                    open_obligation_ids=state.open_obligation_ids(), replayed=True,
                )
            self.runtime.guard_mutation(state, branch_id=branch_id_value, target_url=record.target_url)
            active = state.active_materialized_nodes(branch_id_value)
            if active and outcome == "completed":
                message = "分支仍有未完成节点: " + ", ".join(sorted(node.node_id for node in active))
                committed = await self._commit_structural_rejection(
                    fence=fence, branch_id=branch_id_value, orchestrator_node_id=record.node_id,
                    index=0, kind="finish", reason_code="branch_nodes_open", message=message,
                    decisions_digest=digest_json({"branch_id": branch_id_value, "outcome": outcome}),
                )
                return BranchOutcome(
                    branch_id=branch_id_value, outcome="denied", reason_code="branch_nodes_open",
                    open_obligation_ids=state.open_obligation_ids(),
                    decision_id="",
                )
            for ref in (result_ref, delivery_ref):
                if ref is not None:
                    await self.runtime.task_store.get_content(ref)
            ledger = state.ledger
            blocking = ledger.blocking_open("branch")
            open_ids = tuple(record_.obligation_id for record_ in blocking)
            resolved_result = result_ref or record.result_ref
            if resolved_result is None:
                for node in reversed(tuple(state.nodes.values())):
                    if node.branch_id == branch_id_value and node.status == "finished" and node.result_ref is not None:
                        resolved_result = node.result_ref
                        break
            resolved_delivery = delivery_ref or record.delivery_ref or resolved_result
            request = CompletionRequest(
                task_id=self.runtime.task_id, scope="branch", scope_id=branch_id_value,
                desired_outcome=outcome, node_id=record.node_id, visit=None,
                open_obligation_ids=open_ids, proof_refs=tuple(reasons), horizon_ref=None,
                claim_generation=fence.generation,
                facts={"branch_id": branch_id_value, "branch_kind": record.kind,
                       "target_url": record.target_url, "action": "finish_branch"},
            )
            input_digest = digest_json({
                "scope": "branch", "scope_id": branch_id_value, "desired_outcome": outcome,
                "open_obligation_ids": list(open_ids), "result_digest":
                resolved_result.digest if resolved_result is not None else None,
            })
            holder: dict[str, Any] = {}

            async def on_allow(tx: Any, decision_id: str, result: PolicyResult,
                               obligation_ids: tuple[str, ...]) -> None:
                satisfied_ids = tuple(record_.obligation_id for record_ in ledger.records if record_.status == "satisfied")
                await tx.append([EventDraft(
                    event_id=f"ev:branch.finished:{branch_id_value}", type="branch.finished",
                    payload={
                        "branch_id": branch_id_value, "node_id": record.node_id, "outcome": outcome,
                        "result_ref": content_ref_to_dict(resolved_result) if resolved_result is not None else None,
                        "delivery_ref": content_ref_to_dict(resolved_delivery) if resolved_delivery is not None else None,
                        "decision_id": decision_id, "obligations_satisfied": list(satisfied_ids),
                    },
                    branch_id=branch_id_value, node_id=record.node_id,
                    role=record.role, stage=record.stage, owner_scope=record.owner_scope,
                    target_url=record.target_url, actor=dict(self.actor),
                )])
                holder["result_ref"] = resolved_result
                holder["delivery_ref"] = resolved_delivery
                holder["satisfied"] = satisfied_ids

            async def on_deny(tx: Any, decision_id: str, result: PolicyResult,
                              obligation_ids: tuple[str, ...]) -> None:
                await tx.append([self._rejection_draft(
                    branch_id=branch_id_value, orchestrator_node_id=record.node_id,
                    index=0, kind="finish", reason_code=result.reason_code or "denied",
                    message=result.message or result.reason_code or "denied",
                    decisions_digest=digest_json({"action": "finish_branch", "branch_id": branch_id_value}),
                    decision_id=decision_id, target_url=record.target_url,
                )])

            commit = await self.runtime.committer.commit(
                task_id=self.runtime.task_id, fence=fence, hook="completion", request=request,
                subject_ref=f"completion:branch:{branch_id_value}", input_digest=input_digest,
                on_allow=on_allow, on_deny=on_deny, view=view, actor=dict(self.actor),
                branch_id=branch_id_value, target_url=record.target_url,
                obligation_branch_id=branch_id_value,
            )
            materialize_ids: tuple[str, ...] = ()
            if commit.decision is Decision.ALLOW:
                branch_result = BranchOutcome(
                    branch_id=branch_id_value, outcome=outcome, decision_id=commit.decision_id,
                    result_ref=holder.get("result_ref"), delivery_ref=holder.get("delivery_ref"),
                    obligations_satisfied=tuple(holder.get("satisfied") or ()),
                    open_obligation_ids=tuple(dict.fromkeys((*state.open_obligation_ids(), *commit.obligation_ids))),
                    replayed=False,
                )
            else:
                branch_result = BranchOutcome(
                    branch_id=branch_id_value, outcome="denied", decision_id=commit.decision_id,
                    reason_code=commit.result.reason_code or "denied",
                    open_obligation_ids=tuple(dict.fromkeys((*state.open_obligation_ids(), *commit.obligation_ids))),
                    replayed=False,
                )
                materialize_ids = tuple(commit.obligation_ids)
        if materialize_ids and callable(self.obligation_materializer):
            try:
                await self.obligation_materializer(materialize_ids)
            except Exception:
                pass
        return branch_result

    async def record_node_result(
        self, branch: BranchRef | str, node_id: str, visit: int | None = None, *,
        outcome: str, result_ref: ContentRef | None = None, result_digest: str | None = None,
        completion_ref: ContentRef | None = None, open_items: Sequence[str] = (),
        proof_refs: Sequence[str] = (), facts: Mapping[str, JsonValue] | None = None,
        obligation_proofs: Sequence[Any] = (),
        operation_id: str | None = None,
    ) -> NodeResultOutcome:
        """经 H-RESULT 封存节点结果并提交 node.finished（拒绝时不提交结果/不标完成）。"""
        branch_id_value = self._branch_id(branch)
        if outcome not in NODE_OUTCOMES:
            raise ArrangementError(f"非法节点结果: {outcome}", reason_code="invalid_outcome")
        for ref in (result_ref, completion_ref):
            if ref is not None:
                await self.runtime.task_store.get_content(ref)
        if result_ref is not None:
            if result_digest is None:
                result_digest = result_ref.digest
            elif result_digest != result_ref.digest:
                raise ArrangementError("result_digest 与 result_ref 摘要不一致", reason_code="result_digest_mismatch")
        async with self.runtime.write_lock:
            fence = self._require_fence()
            view, state = await self.runtime.load_state()
            branch_record = state.require_branch(branch_id_value)
            node = state.require_node(node_id)
            if node.branch_id != branch_id_value:
                raise ArrangementError(f"节点不属于分支 {branch_id_value}: {node_id}", reason_code="node_branch_mismatch")
            resolved_visit = visit if visit is not None else node.visit
            if type(resolved_visit) is not int or resolved_visit < 1:
                raise ArrangementError("visit 必须是正整数", reason_code="invalid_visit")
            frontier = existing_node_frontier(view, node_id=node_id, visit=resolved_visit)
            if frontier is not None:
                return NodeResultOutcome(
                    node_id=node_id, visit=resolved_visit,
                    status=frontier.status or "denied", decision_id=frontier.decision_id,
                    reason_code=frontier.reason_code, replayed=True,
                )
            existing = next(
                (event for event in view.history
                 if event.type == "node.finished" and event.payload.get("node_id") == node_id
                 and event.payload.get("visit") == resolved_visit),
                None,
            )
            if existing is not None:
                payload = existing.payload
                if str(payload.get("outcome")) == "stopped":
                    return NodeResultOutcome(
                        node_id=node_id, visit=resolved_visit, status="stopped",
                        decision_id=str(payload.get("decision_id") or ""),
                        reason_code="node_stopped", replayed=True,
                    )
                if str(payload.get("outcome")) != outcome:
                    raise EventConflictError(f"node.finished 结果冲突: {node_id}@{resolved_visit}")
                if result_digest is not None and payload.get("result_digest") != result_digest:
                    raise EventConflictError(f"node.finished 结果摘要冲突: {node_id}@{resolved_visit}")
                return NodeResultOutcome(
                    node_id=node_id, visit=resolved_visit, status=outcome or "completed",
                    decision_id=str(payload.get("decision_id") or ""),
                    result_ref=content_ref_from_dict(payload["result_ref"]) if payload.get("result_ref") is not None else None,
                    result_digest=payload.get("result_digest") if isinstance(payload.get("result_digest"), str) else None,
                    completion_ref=content_ref_from_dict(payload["completion_ref"]) if payload.get("completion_ref") is not None else None,
                    obligation_ids=tuple(str(item) for item in payload.get("obligation_ids") or []),
                    open_items=tuple(str(item) for item in payload.get("open_items") or []),
                    replayed=True,
                )
            if node.status == "finished":
                if node.outcome == "stopped":
                    return NodeResultOutcome(
                        node_id=node_id, visit=resolved_visit, status="stopped",
                        decision_id=node.decision_id, reason_code="node_stopped", replayed=True,
                    )
                raise ArrangementError(f"节点已结束: {node_id}", reason_code="node_finished")
            if node.status == "forked":
                raise ArrangementError(f"节点已分叉: {node_id}", reason_code="node_forked")
            if resolved_visit < node.visit:
                raise ArrangementError("node.finished visit 回退", reason_code="invalid_visit")
            self.runtime.guard_mutation(state, branch_id=branch_id_value, target_url=branch_record.target_url)
            request = NodeResultRequest(
                task_id=self.runtime.task_id, branch_id=branch_id_value, node_id=node_id,
                visit=resolved_visit, node_type=node.node_type, role=node.role, stage=node.stage,
                owner_scope=node.owner_scope, outcome=outcome, target_url=node.target_url,
                result_ref=result_ref, result_digest=result_digest, completion_ref=completion_ref,
                open_items=tuple(str(item) for item in open_items),
                proof_refs=tuple(str(item) for item in proof_refs),
                subject=dict(node.subject), facts=dict(facts or {}),
                claim_generation=fence.generation,
                obligation_proofs=tuple(obligation_proofs),
            )
            input_digest = digest_json({
                "node_id": node_id, "visit": resolved_visit, "outcome": outcome,
                "result_digest": result_digest, "open_items": list(open_items),
            })

            frontier_extra: dict[str, JsonValue] = {"requested_outcome": outcome}
            if result_digest:
                frontier_extra["result_digest"] = result_digest
            frontier_extra["open_items"] = [str(item) for item in open_items]
            commit = await commit_node_result(
                self.runtime.committer, self.runtime.task_store, fence=fence, request=request,
                subject_ref=f"node_result:{node_id}:{resolved_visit}", input_digest=input_digest,
                actor=dict(self.actor), view=view,
                frontier_kind="node_result_deny", frontier_status="denied",
                frontier_extra=frontier_extra,
                obligation_branch_id=branch_id_value,
            )
            if commit.decision is Decision.ALLOW:
                status = "completed" if outcome == "no_model_completed" else outcome
                return NodeResultOutcome(
                    node_id=node_id, visit=resolved_visit, status=status,
                    decision_id=commit.decision_id, result_ref=result_ref,
                    result_digest=result_digest, completion_ref=completion_ref,
                    obligation_ids=commit.obligation_ids,
                    open_items=tuple(str(item) for item in open_items), replayed=False,
                )
            return NodeResultOutcome(
                node_id=node_id, visit=resolved_visit, status="denied",
                decision_id=commit.decision_id,
                reason_code=commit.result.reason_code or "denied",
                obligation_ids=commit.obligation_ids, replayed=False,
            )

    async def commit_join(
        self, branch: BranchRef | str, join_node_id: str, *,
        source_node_ids: Sequence[str], required_fact_refs: Sequence[ContentRef],
        delivered_fact_digests: Sequence[str], input_ref: ContentRef, round_count: int,
        result_ref: ContentRef | None = None, result_digest: str | None = None,
        completion_ref: ContentRef | None = None, operation_id: str | None = None,
    ) -> NodeResultOutcome:
        """Join 提交：H-RESULT 验真必需事实/两轮衔接后同事务追加 join.committed + node.finished。"""
        branch_id_value = self._branch_id(branch)
        if type(round_count) is not int or round_count < 2:
            raise ArrangementError("join 需要至少两轮真实衔接", reason_code="join_rounds_insufficient")
        sources = tuple(source_node_ids)
        if len(sources) != 2 or sources[0] == sources[1] or any(type(item) is not str or not item for item in sources):
            raise ArrangementError("join 需要两个不同来源节点", reason_code="join_sources_invalid")
        fact_refs = tuple(required_fact_refs)
        if any(not isinstance(ref, ContentRef) for ref in fact_refs):
            raise ArrangementError("required_fact_refs 必须是 ContentRef 序列", reason_code="join_facts_invalid")
        delivered = tuple(delivered_fact_digests)
        if any(type(item) is not str or not item for item in delivered):
            raise ArrangementError("delivered_fact_digests 必须是摘要字符串序列", reason_code="join_facts_invalid")
        for ref in fact_refs:
            await self.runtime.task_store.get_content(ref)
            if ref.digest not in delivered:
                raise ArrangementError(f"必需事实未交付: {ref.digest}", reason_code="join_fact_missing")
        if not isinstance(input_ref, ContentRef):
            raise ArrangementError("input_ref 必须是 ContentRef", reason_code="join_input_invalid")
        await self.runtime.task_store.get_content(input_ref)
        resolved_result = result_ref or input_ref
        await self.runtime.task_store.get_content(resolved_result)
        resolved_completion = completion_ref or resolved_result
        await self.runtime.task_store.get_content(resolved_completion)
        if result_digest is None:
            result_digest = resolved_result.digest
        elif result_digest != resolved_result.digest:
            raise ArrangementError("result_digest 与 result_ref 摘要不一致", reason_code="result_digest_mismatch")
        async with self.runtime.write_lock:
            fence = self._require_fence()
            view, state = await self.runtime.load_state()
            branch_record = state.require_branch(branch_id_value)
            join_node = state.require_node(join_node_id)
            if join_node.branch_id != branch_id_value:
                raise ArrangementError("join 节点不属于该分支", reason_code="node_branch_mismatch")
            visit = join_node.visit
            existing = next(
                (event for event in view.history
                 if event.type == "node.finished" and event.payload.get("node_id") == join_node_id
                 and event.payload.get("visit") == visit),
                None,
            )
            existing_join = next(
                (event for event in view.history
                 if event.type == "join.committed" and event.payload.get("node_id") == join_node_id
                 and event.payload.get("visit") == visit),
                None,
            )
            proof_only = False
            if existing_join is not None:
                if existing is None:
                    raise ArrangementError("join.committed 存在但节点终态缺失", reason_code="state_invalid")
                payload = existing.payload
                if str(payload.get("outcome")) != "completed":
                    raise EventConflictError(f"join node.finished 冲突: {join_node_id}@{visit}")
                prior = existing_join.payload
                if (int(prior.get("round_count") or 0) != round_count
                        or tuple(str(item) for item in prior.get("delivered_fact_digests") or []) != delivered):
                    raise EventConflictError(f"join.committed 身份冲突: {join_node_id}@{visit}")
                return NodeResultOutcome(
                    node_id=join_node_id, visit=visit, status="completed",
                    decision_id=str(prior.get("decision_id") or payload.get("decision_id") or ""),
                    result_ref=content_ref_from_dict(payload["result_ref"]) if payload.get("result_ref") is not None else None,
                    result_digest=payload.get("result_digest") if isinstance(payload.get("result_digest"), str) else None,
                    completion_ref=content_ref_from_dict(payload["completion_ref"]) if payload.get("completion_ref") is not None else None,
                    obligation_ids=tuple(str(item) for item in payload.get("obligation_ids") or []),
                    replayed=True,
                )
            if existing is not None:
                payload = existing.payload
                if str(payload.get("outcome")) != "completed":
                    raise EventConflictError(f"join node.finished 冲突: {join_node_id}@{visit}")
                proof_only = True
                resolved_result = (content_ref_from_dict(payload["result_ref"])
                                   if payload.get("result_ref") is not None else resolved_result)
                if isinstance(payload.get("result_digest"), str) and payload.get("result_digest"):
                    result_digest = str(payload.get("result_digest"))
                resolved_completion = (content_ref_from_dict(payload["completion_ref"])
                                       if payload.get("completion_ref") is not None else resolved_completion)
            elif join_node.status == "finished":
                raise ArrangementError("join 节点已结束", reason_code="node_finished")
            if join_node.parent_node_id != sources[0]:
                raise ArrangementError("join 主来源必须是父节点", reason_code="join_primary_invalid")
            for source_id in sources:
                if f"node:{source_id}" not in join_node.source_refs:
                    raise ArrangementError(f"join 未显式声明来源: {source_id}", reason_code="join_source_not_declared")
                source = state.nodes.get(source_id)
                if source is None or source.branch_id != branch_id_value:
                    raise ArrangementError(f"join 来源不存在于分支: {source_id}", reason_code="join_source_missing")
                assert source is not None
                if source.status != "finished" or source.outcome not in ("completed", "no_model_completed"):
                    raise ArrangementError(f"join 来源未完成: {source_id}", reason_code="join_source_not_finished")
            self.runtime.guard_mutation(state, branch_id=branch_id_value, target_url=branch_record.target_url)
            request = NodeResultRequest(
                task_id=self.runtime.task_id, branch_id=branch_id_value, node_id=join_node_id,
                visit=visit, node_type=join_node.node_type, role=join_node.role, stage=join_node.stage,
                owner_scope=join_node.owner_scope, outcome="completed", target_url=join_node.target_url,
                result_ref=resolved_result, result_digest=result_digest,
                completion_ref=resolved_completion, subject=dict(join_node.subject),
                facts={
                    "join": True, "source_node_ids": list(sources),
                    "required_fact_digests": [ref.digest for ref in fact_refs],
                    "delivered_fact_digests": list(delivered),
                    "input_digest": input_ref.digest, "round_count": round_count,
                },
                claim_generation=fence.generation,
            )
            fact_ref_dicts: list[JsonValue] = [content_ref_to_dict(ref) for ref in fact_refs]
            input_digest = digest_json({
                "join_node_id": join_node_id, "visit": visit, "source_node_ids": list(sources),
                "required_fact_digests": [ref.digest for ref in fact_refs],
                "delivered_fact_digests": list(delivered), "input_digest": input_ref.digest,
                "round_count": round_count,
            })

            async def on_allow(tx: Any, decision_id: str, result: PolicyResult,
                               obligation_ids: tuple[str, ...]) -> None:
                join_draft = EventDraft(
                    event_id=f"ev:join.committed:{join_node_id}:{visit}", type="join.committed",
                    payload={
                        "node_id": join_node_id, "branch_id": branch_id_value, "visit": visit,
                        "source_node_ids": list(sources), "required_fact_refs": fact_ref_dicts,
                        "delivered_fact_digests": list(delivered),
                        "input_digest": input_ref.digest, "round_count": round_count,
                        "decision_id": decision_id,
                    },
                    branch_id=branch_id_value, node_id=join_node_id, visit=visit,
                    role=join_node.role, stage=join_node.stage, owner_scope=join_node.owner_scope,
                    target_url=join_node.target_url, actor=dict(self.actor),
                )
                events = [join_draft]
                if not proof_only:
                    events.append(EventDraft(
                        event_id=f"ev:node.finished:{join_node_id}:{visit}", type="node.finished",
                        payload={
                            "node_id": join_node_id, "branch_id": branch_id_value, "visit": visit,
                            "node_type": join_node.node_type, "outcome": "completed",
                            "result_ref": content_ref_to_dict(resolved_result),
                            "result_digest": result_digest,
                            "completion_ref": content_ref_to_dict(resolved_completion),
                            "decision_id": decision_id, "open_items": [],
                            "obligation_ids": list(obligation_ids),
                        },
                        branch_id=branch_id_value, node_id=join_node_id, visit=visit,
                        role=join_node.role, stage=join_node.stage, owner_scope=join_node.owner_scope,
                        target_url=join_node.target_url, actor=dict(self.actor),
                    ))
                await tx.append(events)

            commit = await self.runtime.committer.commit(
                task_id=self.runtime.task_id, fence=fence, hook="node_result", request=request,
                subject_ref=f"join:{join_node_id}:{visit}", input_digest=input_digest,
                on_allow=on_allow, view=view, actor=dict(self.actor),
                branch_id=branch_id_value, target_url=join_node.target_url,
                obligation_branch_id=branch_id_value,
            )
            if commit.decision is Decision.ALLOW:
                return NodeResultOutcome(
                    node_id=join_node_id, visit=visit, status="completed",
                    decision_id=commit.decision_id, result_ref=resolved_result,
                    result_digest=result_digest, completion_ref=resolved_completion,
                    obligation_ids=commit.obligation_ids, replayed=False,
                )
            return NodeResultOutcome(
                node_id=join_node_id, visit=visit, status="denied",
                decision_id=commit.decision_id,
                reason_code=commit.result.reason_code or "denied",
                obligation_ids=commit.obligation_ids, replayed=False,
            )

    async def pause_node(self, branch: BranchRef | str, node_id: str, *, reason_code: str = "paused",
                         resume_policy: str = "control_required", resume_ref: str | None = None) -> None:
        """记录节点在安全点暂停（供 AutoNode wake 决策恢复）。"""
        if resume_policy not in ("control_required", "external_wait", "operator_only"):
            raise ArrangementError("resume_policy 非法", reason_code="invalid_resume_policy")
        branch_id_value = self._branch_id(branch)
        async with self.runtime.write_lock:
            fence = self._require_fence()
            view, state = await self.runtime.load_state()
            branch_record = state.require_branch(branch_id_value)
            node = state.require_node(node_id)
            if node.branch_id != branch_id_value:
                raise ArrangementError("节点不属于该分支", reason_code="node_branch_mismatch")
            if node.status not in ACTIVE_NODE_STATUSES:
                raise ArrangementError(f"节点不在活动状态: {node.status}", reason_code="node_not_active")
            self.runtime.guard_mutation(state, branch_id=branch_id_value, target_url=branch_record.target_url)
            await self.runtime.append_events([EventDraft(
                event_id=f"ev:node.paused:{node_id}:{node.visit}", type="node.paused",
                payload={
                    "node_id": node_id, "branch_id": branch_id_value, "visit": node.visit,
                    "reason_code": reason_code, "resume_policy": resume_policy, "resume_ref": resume_ref,
                },
                branch_id=branch_id_value, node_id=node_id, visit=node.visit, role=node.role,
                stage=node.stage, owner_scope=node.owner_scope, target_url=node.target_url,
                actor=dict(self.actor),
            )], fence=fence)

    async def limit_node(self, branch: BranchRef | str, node_id: str, *, reason_code: str = "model_round_budget",
                         used: int, limit: int, open_items: Sequence[str] = ()) -> None:
        """记录节点达本轮预算上限（供 AutoNode renew/split 决策处理）。"""
        if type(used) is not int or used < 0 or type(limit) is not int or limit < 0:
            raise ArrangementError("used/limit 必须是非负整数", reason_code="invalid_limit")
        branch_id_value = self._branch_id(branch)
        async with self.runtime.write_lock:
            fence = self._require_fence()
            view, state = await self.runtime.load_state()
            branch_record = state.require_branch(branch_id_value)
            node = state.require_node(node_id)
            if node.branch_id != branch_id_value:
                raise ArrangementError("节点不属于该分支", reason_code="node_branch_mismatch")
            if node.status not in ACTIVE_NODE_STATUSES:
                raise ArrangementError(f"节点不在活动状态: {node.status}", reason_code="node_not_active")
            self.runtime.guard_mutation(state, branch_id=branch_id_value, target_url=branch_record.target_url)
            await self.runtime.append_events([EventDraft(
                event_id=f"ev:node.limited:{node_id}:{node.visit}", type="node.limited",
                payload={
                    "node_id": node_id, "branch_id": branch_id_value, "visit": node.visit,
                    "reason_code": reason_code, "used": used, "limit": limit,
                    "open_items": [str(item) for item in open_items],
                },
                branch_id=branch_id_value, node_id=node_id, visit=node.visit, role=node.role,
                stage=node.stage, owner_scope=node.owner_scope, target_url=node.target_url,
                actor=dict(self.actor),
            )], fence=fence)

    # ------------------------------------------------------------- internals
    def _find_selected_event(self, view: TaskView, branch_id: str, orchestrator_node_id: str,
                             decisions_digest: str) -> CommittedEvent | None:
        for event in view.history:
            if event.type != "orchestration.selected":
                continue
            payload = event.payload
            if (payload.get("decisions_digest") == decisions_digest
                    and payload.get("branch_id") == branch_id
                    and payload.get("orchestrator_node_id") == orchestrator_node_id):
                return event
        return None

    def _outcome_from_selected(self, event: CommittedEvent, *, branch_id: str,
                               orchestrator_node_id: str) -> NextOutcome:
        payload = event.payload

        def _strings(name: str) -> tuple[str, ...]:
            value = payload.get(name)
            return tuple(str(item) for item in value) if isinstance(value, (list, tuple)) else ()

        return NextOutcome(
            task_id=self.runtime.task_id, branch_id=branch_id,
            orchestrator_node_id=orchestrator_node_id,
            accepted=int(payload.get("accepted_count") or 0), rejected=(),
            decision_id=str(payload.get("policy_decision_id") or ""),
            policy_decision="allow", created_node_ids=_strings("created_node_ids"),
            forked_node_ids=_strings("forked_node_ids"), obligation_ids=_strings("obligation_ids"),
            commit_id=event.commit_id, replayed=True,
        )

    def _rejection_draft(
        self, *, branch_id: str, orchestrator_node_id: str, index: int, kind: str,
        reason_code: str, message: str, decisions_digest: str,
        decision_id: str = "", target_url: str | None = None,
        event_key_extra: str = "",
    ) -> EventDraft:
        clean_message = sanitize_error_message(message) if message else reason_code
        if not clean_message:
            clean_message = reason_code or "rejected"
        payload: dict[str, JsonValue] = {
            "orchestrator_node_id": orchestrator_node_id, "branch_id": branch_id,
            "decision_index": index, "kind": kind, "reason_code": reason_code or "denied",
            "message": clean_message, "bad_decision_ref": None,
            "decisions_digest": decisions_digest,
        }
        if decision_id:
            payload["decision_id"] = decision_id
        event_id = self.runtime.event_seq.stable_event_id(
            "orchestration.rejected", branch_id, decisions_digest, str(index), kind,
            reason_code or "denied", decision_id, event_key_extra,
        )
        return EventDraft(
            event_id=event_id, type="orchestration.rejected", payload=payload,
            branch_id=branch_id, target_url=target_url, actor=dict(self.actor),
        )

    async def _commit_structural_rejection(
        self, *, fence: WriteFence, branch_id: str, orchestrator_node_id: str, index: int,
        kind: str, reason_code: str, message: str, decisions_digest: str,
        decisions_ref: ContentRef | None = None, target_url: str | None = None,
    ) -> CommittedEvent:
        draft = self._rejection_draft(
            branch_id=branch_id, orchestrator_node_id=orchestrator_node_id, index=index,
            kind=kind, reason_code=reason_code, message=message,
            decisions_digest=decisions_digest, target_url=target_url,
            event_key_extra="structural",
        )
        committed = await self.runtime.append_events([draft], fence=fence)
        return committed[0]

    async def _commit_finish_selection(
        self, *, fence: WriteFence, view: TaskView, state: ArrangementState,
        branch_record: BranchRecord, draft: DecisionDraft, payload: dict[str, JsonValue],
        decisions_digest: str, decisions_ref: ContentRef | None, orch_id: str,
    ) -> NextOutcome | None:
        branch_id = branch_record.branch_id
        resolved_ref = decisions_ref
        if resolved_ref is None:
            resolved_ref = await self.runtime.task_store.put_content(
                digest_json(payload).encode("utf-8"), encoding="utf-8", media_type="application/json",
            )
        else:
            await self.runtime.task_store.get_content(resolved_ref)
        request = NextNodeRequest(
            task_id=self.runtime.task_id, orchestrator_node_id=orch_id, branch_id=branch_id,
            decisions=(payload,), decisions_digest=decisions_digest, claim_generation=fence.generation,
        )
        next_eval = await self.runtime.policy.evaluate(
            "next_node", request, subject_ref=f"next_node:{orch_id}:{decisions_digest}",
            input_digest=digest_json({"orchestrator_node_id": orch_id, "branch_id": branch_id,
                                      "decisions_digest": decisions_digest}),
            branch_id=branch_id, target_url=branch_record.target_url, actor=self.actor,
        )
        if next_eval.result.decision is not Decision.ALLOW:
            reason_code = next_eval.result.reason_code or "policy_denied"
            message = next_eval.result.message or reason_code
            deny_obligation_ids: tuple[str, ...] = ()
            deny_obligation_drafts: tuple[EventDraft, ...] = ()
            try:
                ids_by_decision, deny_obligation_drafts = plan_obligations(
                    state.ledger, [next_eval], task_id=self.runtime.task_id, actor=self.actor,
                )
                deny_obligation_ids = ids_by_decision.get(next_eval.decision_id, ())
            except ObligationConflictError as exc:
                next_eval = denied_evaluation(next_eval, "invalid_obligation", str(exc))
                reason_code = next_eval.result.reason_code or "invalid_obligation"
                message = next_eval.result.message or str(exc)
            rejection = self._rejection_draft(
                branch_id=branch_id, orchestrator_node_id=orch_id, index=0, kind="finish",
                reason_code=reason_code, message=message, decisions_digest=decisions_digest,
                decision_id=next_eval.decision_id, target_url=branch_record.target_url,
            )
            committed = await self.runtime.append_events(
                [self.runtime.policy.decision_draft(next_eval, obligation_ids=deny_obligation_ids,
                                                   claim_generation=fence.generation),
                 *deny_obligation_drafts, rejection], fence=fence,
            )
            return NextOutcome(
                task_id=self.runtime.task_id, branch_id=branch_id, orchestrator_node_id=orch_id,
                accepted=0, rejected=(RejectedDecision(0, "finish", reason_code, message),),
                decision_id=next_eval.decision_id, policy_decision="deny",
                obligation_ids=deny_obligation_ids, commit_id=committed[0].commit_id,
            )
        try:
            ids_by_decision, obligation_drafts = plan_obligations(
                state.ledger, [next_eval], task_id=self.runtime.task_id, actor=self.actor,
            )
        except ObligationConflictError as exc:
            denied_eval = denied_evaluation(next_eval, "invalid_obligation", str(exc))
            rejection = self._rejection_draft(
                branch_id=branch_id, orchestrator_node_id=orch_id, index=0, kind="finish",
                reason_code="invalid_obligation", message=str(exc),
                decisions_digest=decisions_digest, decision_id=next_eval.decision_id,                target_url=branch_record.target_url,
            )
            committed = await self.runtime.append_events(
                [self.runtime.policy.decision_draft(denied_eval, obligation_ids=(), claim_generation=fence.generation),
                 rejection], fence=fence,
            )
            return NextOutcome(
                task_id=self.runtime.task_id, branch_id=branch_id, orchestrator_node_id=orch_id,
                accepted=0, rejected=(RejectedDecision(0, "finish", "invalid_obligation", str(exc)),),
                decision_id=next_eval.decision_id, policy_decision="deny", commit_id=committed[0].commit_id,
            )
        obligation_ids = ids_by_decision.get(next_eval.decision_id, ())
        selected_payload: dict[str, JsonValue] = {
            "orchestrator_node_id": orch_id, "branch_id": branch_id,
            "decisions_ref": content_ref_to_dict(resolved_ref), "accepted_count": 1,
            "rejected_count": 0, "policy_decision_id": next_eval.decision_id,
            "decisions_digest": decisions_digest, "created_node_ids": [],
            "forked_node_ids": [], "obligation_ids": list(obligation_ids),
        }
        selected = EventDraft(
            event_id=self.runtime.event_seq.stable_event_id("orchestration.selected", branch_id, decisions_digest),
            type="orchestration.selected", payload=selected_payload, branch_id=branch_id,
            actor=dict(self.actor),
        )
        events = [
            self.runtime.policy.decision_draft(next_eval, obligation_ids=obligation_ids,
                                               claim_generation=fence.generation),
            selected, *obligation_drafts,
        ]
        await self.runtime.append_events(events, fence=fence)
        return None

    async def _choose_next_locked(
        self, *, fence: WriteFence, view: TaskView, state: ArrangementState,
        branch_record: BranchRecord, drafts: tuple[DecisionDraft, ...], payloads: list[dict[str, JsonValue]],
        decisions_digest: str, decisions_ref: ContentRef | None, orch_id: str,
    ) -> NextOutcome:
        branch_id = branch_record.branch_id
        existing = self._find_selected_event(view, branch_id, orch_id, decisions_digest)
        if existing is not None:
            return self._outcome_from_selected(existing, branch_id=branch_id, orchestrator_node_id=orch_id)
        resolved_ref = decisions_ref
        if resolved_ref is None:
            resolved_ref = await self.runtime.task_store.put_content(
                digest_json(payloads).encode("utf-8"), encoding="utf-8", media_type="application/json",
            )
        else:
            await self.runtime.task_store.get_content(resolved_ref)
        task_input_ref = self.runtime.task_input_ref(view)
        try:
            plans = await self._prepare_batch(
                state=state, branch=branch_record, drafts=drafts, decisions_digest=decisions_digest,
                task_input_ref=task_input_ref, orch_id=orch_id,
            )
        except _PlanFailure as failure:
            committed = await self._commit_batch_rejected_locked(
                fence=fence, branch_id=branch_id, orchestrator_node_id=orch_id,
                failure=failure, decisions_digest=decisions_digest,
                decisions_ref=resolved_ref, target_url=branch_record.target_url,
            )
            return NextOutcome(
                task_id=self.runtime.task_id, branch_id=branch_id, orchestrator_node_id=orch_id,
                accepted=0,
                rejected=(RejectedDecision(failure.index, failure.kind, failure.reason_code, failure.message),),
                commit_id=committed,
            )
        next_request = NextNodeRequest(
            task_id=self.runtime.task_id, orchestrator_node_id=orch_id, branch_id=branch_id,
            decisions=tuple(payloads), decisions_digest=decisions_digest,
            claim_generation=fence.generation,
        )
        next_eval = await self.runtime.policy.evaluate(
            "next_node", next_request, subject_ref=f"next_node:{orch_id}:{decisions_digest}",
            input_digest=digest_json({"orchestrator_node_id": orch_id, "branch_id": branch_id,
                                      "decisions_digest": decisions_digest}),
            branch_id=branch_id, target_url=branch_record.target_url, actor=self.actor,
        )
        if next_eval.result.decision is not Decision.ALLOW:
            reason_code = next_eval.result.reason_code or "policy_denied"
            message = next_eval.result.message or reason_code
            deny_obligation_ids: tuple[str, ...] = ()
            deny_obligation_drafts: tuple[EventDraft, ...] = ()
            try:
                ids_by_decision, deny_obligation_drafts = plan_obligations(
                    state.ledger, [next_eval], task_id=self.runtime.task_id, actor=self.actor,
                )
                deny_obligation_ids = ids_by_decision.get(next_eval.decision_id, ())
            except ObligationConflictError as exc:
                next_eval = denied_evaluation(next_eval, "invalid_obligation", str(exc))
                reason_code = next_eval.result.reason_code or "invalid_obligation"
                message = next_eval.result.message or str(exc)
            rejection = self._rejection_draft(
                branch_id=branch_id, orchestrator_node_id=orch_id, index=0, kind="batch",
                reason_code=reason_code, message=message, decisions_digest=decisions_digest,
                decision_id=next_eval.decision_id, target_url=branch_record.target_url,
            )
            committed = await self.runtime.append_events(
                [self.runtime.policy.decision_draft(next_eval, obligation_ids=deny_obligation_ids,
                                                    claim_generation=fence.generation),
                 *deny_obligation_drafts, rejection],
                fence=fence,
            )
            return NextOutcome(
                task_id=self.runtime.task_id, branch_id=branch_id, orchestrator_node_id=orch_id,
                accepted=0, rejected=(RejectedDecision(0, "batch", reason_code, message),),
                decision_id=next_eval.decision_id, policy_decision="deny",
                obligation_ids=deny_obligation_ids, commit_id=committed[0].commit_id,
            )
        dispatch_evals: list[tuple[_DispatchSpec, HookEvaluation]] = []
        denied_spec: _DispatchSpec | None = None
        denied_eval: HookEvaluation | None = None
        for decision_plan in plans:
            for spec in decision_plan.dispatches:
                request = self._dispatch_request(spec, branch_record, fence)
                evaluation = await self.runtime.policy.evaluate(
                    "dispatch", request,
                    subject_ref=f"dispatch:{spec.kind}:{spec.node_id}:{spec.operation_id}",
                    input_digest=self._dispatch_input_digest(request),
                    branch_id=branch_id, target_url=branch_record.target_url, actor=self.actor,
                )
                dispatch_evals.append((spec, evaluation))
                if evaluation.result.decision is not Decision.ALLOW:
                    denied_spec, denied_eval = spec, evaluation
                    break
            if denied_eval is not None:
                break
        if denied_eval is not None and denied_spec is not None:
            reason_code = denied_eval.result.reason_code or "policy_denied"
            message = denied_eval.result.message or reason_code
            denied_kind = drafts[denied_spec.index].canonical_kind
            dispatch_obligation_ids: tuple[str, ...] = ()
            dispatch_obligation_drafts: tuple[EventDraft, ...] = ()
            try:
                ids_by_decision, dispatch_obligation_drafts = plan_obligations(
                    state.ledger, [denied_eval], task_id=self.runtime.task_id, actor=self.actor,
                )
                dispatch_obligation_ids = ids_by_decision.get(denied_eval.decision_id, ())
            except ObligationConflictError as exc:
                denied_eval = denied_evaluation(denied_eval, "invalid_obligation", str(exc))
                reason_code = denied_eval.result.reason_code or "invalid_obligation"
                message = denied_eval.result.message or str(exc)
            rejection = self._rejection_draft(
                branch_id=branch_id, orchestrator_node_id=orch_id, index=denied_spec.index,
                kind=denied_kind, reason_code=reason_code, message=message,
                decisions_digest=decisions_digest, decision_id=denied_eval.decision_id,
                target_url=branch_record.target_url,
            )
            events: list[EventDraft] = [
                self.runtime.policy.decision_draft(next_eval, obligation_ids=(),
                                                   claim_generation=fence.generation),
            ]
            for spec, evaluation in dispatch_evals:
                if evaluation is denied_eval:
                    break
                events.append(self.runtime.policy.decision_draft(
                    evaluation, obligation_ids=(), claim_generation=fence.generation,
                ))
            events.append(self.runtime.policy.decision_draft(
                denied_eval, obligation_ids=dispatch_obligation_ids, claim_generation=fence.generation,
            ))
            events.extend(dispatch_obligation_drafts)
            events.append(rejection)
            committed = await self.runtime.append_events(events, fence=fence)
            return NextOutcome(
                task_id=self.runtime.task_id, branch_id=branch_id, orchestrator_node_id=orch_id,
                accepted=0,
                rejected=(RejectedDecision(denied_spec.index, denied_kind, reason_code, message),),
                decision_id=denied_eval.decision_id, policy_decision="deny",
                obligation_ids=dispatch_obligation_ids, commit_id=committed[0].commit_id,
            )
        evaluations = [next_eval, *[evaluation for _, evaluation in dispatch_evals]]
        try:
            ids_by_decision, obligation_drafts = plan_obligations(
                state.ledger, evaluations, task_id=self.runtime.task_id, actor=self.actor,
            )
        except ObligationConflictError as exc:
            denied_next = denied_evaluation(next_eval, "invalid_obligation", str(exc))
            rejection = self._rejection_draft(
                branch_id=branch_id, orchestrator_node_id=orch_id, index=0, kind="batch",
                reason_code="invalid_obligation", message=str(exc),
                decisions_digest=decisions_digest, decision_id=next_eval.decision_id,
                target_url=branch_record.target_url,
            )
            events = [self.runtime.policy.decision_draft(
                denied_next, obligation_ids=(), claim_generation=fence.generation,
            )]
            for _, evaluation in dispatch_evals:
                events.append(self.runtime.policy.decision_draft(
                    evaluation, obligation_ids=(), claim_generation=fence.generation,
                ))
            events.append(rejection)
            committed_conflict = await self.runtime.append_events(events, fence=fence)
            return NextOutcome(
                task_id=self.runtime.task_id, branch_id=branch_id, orchestrator_node_id=orch_id,
                accepted=0, rejected=(RejectedDecision(0, "batch", "invalid_obligation", str(exc)),),
                decision_id=next_eval.decision_id, policy_decision="deny",
                commit_id=committed_conflict[0].commit_id,
            )
        created_node_ids: list[str] = []
        for decision_plan in plans:
            for node_plan in decision_plan.nodes:
                created_node_ids.append(node_plan.node_id)
        forked_node_ids: list[str] = []
        for decision_plan in plans:
            for fork in decision_plan.forks:
                forked_node_ids.append(fork.source_node_id)
        all_obligation_ids: list[str] = []
        for evaluation in evaluations:
            for obligation_id in ids_by_decision.get(evaluation.decision_id, ()):
                if obligation_id not in all_obligation_ids:
                    all_obligation_ids.append(obligation_id)
        selected_payload = {
            "orchestrator_node_id": orch_id, "branch_id": branch_id,
            "decisions_ref": content_ref_to_dict(resolved_ref),
            "accepted_count": len(drafts), "rejected_count": 0,
            "policy_decision_id": next_eval.decision_id,
            "decisions_digest": decisions_digest,
            "created_node_ids": list(created_node_ids),
            "forked_node_ids": list(forked_node_ids),
            "obligation_ids": list(all_obligation_ids),
        }
        events = [
            self.runtime.policy.decision_draft(next_eval,
                                               obligation_ids=ids_by_decision.get(next_eval.decision_id, ()),
                                               claim_generation=fence.generation),
            EventDraft(
                event_id=self.runtime.event_seq.stable_event_id("orchestration.selected", branch_id, decisions_digest),
                type="orchestration.selected", payload=selected_payload, branch_id=branch_id,
                actor=dict(self.actor),
            ),
        ]
        evals_by_index: dict[int, list[tuple[_DispatchSpec, HookEvaluation]]] = {}
        for spec, evaluation in dispatch_evals:
            evals_by_index.setdefault(spec.index, []).append((spec, evaluation))
        for decision_plan in plans:
            decision_evals = evals_by_index.get(decision_plan.index, [])
            node_by_id = {node_plan.node_id: node_plan for node_plan in decision_plan.nodes}
            for spec, evaluation in decision_evals:
                events.append(self.runtime.policy.decision_draft(
                    evaluation, obligation_ids=ids_by_decision.get(evaluation.decision_id, ()),
                    claim_generation=fence.generation,
                ))
                node_plan = node_by_id.get(spec.node_id)
                if node_plan is not None:
                    events.append(self._node_created_draft(node_plan, evaluation.decision_id))
            if decision_plan.forks:
                fork_decision_id = decision_evals[0][1].decision_id if decision_evals else next_eval.decision_id
                for fork in decision_plan.forks:
                    events.append(self._fork_draft(fork, fork_decision_id))
            for start in decision_plan.starts:
                events.append(self._start_draft(start))
            if decision_plan.wait is not None:
                events.append(self._wait_draft(decision_plan.wait))
        events.extend(obligation_drafts)
        committed = await self.runtime.append_events(events, fence=fence)
        return NextOutcome(
            task_id=self.runtime.task_id, branch_id=branch_id, orchestrator_node_id=orch_id,
            accepted=len(drafts), rejected=(), decision_id=next_eval.decision_id,
            policy_decision="allow", created_node_ids=tuple(created_node_ids),
            forked_node_ids=tuple(forked_node_ids), obligation_ids=tuple(all_obligation_ids),
            commit_id=committed[0].commit_id, replayed=False,
        )

    async def _commit_batch_rejected_locked(
        self, *, fence: WriteFence, branch_id: str, orchestrator_node_id: str, failure: _PlanFailure,
        decisions_digest: str, decisions_ref: ContentRef | None, target_url: str | None,
    ) -> str:
        draft = self._rejection_draft(
            branch_id=branch_id, orchestrator_node_id=orchestrator_node_id, index=failure.index,
            kind=failure.kind, reason_code=failure.reason_code, message=failure.message,
            decisions_digest=decisions_digest, target_url=target_url,
            event_key_extra="plan",
        )
        committed = await self.runtime.append_events([draft], fence=fence)
        return committed[0].commit_id

    def _dispatch_request(self, spec: _DispatchSpec, branch_record: BranchRecord,
                          fence: WriteFence) -> DispatchRequest:
        return DispatchRequest(
            task_id=self.runtime.task_id, branch_id=branch_record.branch_id, kind=spec.kind,
            node_type=spec.node_type, role=spec.role, stage=spec.stage,
            owner_scope=spec.owner_scope, target_url=spec.target_url,
            subject=dict(spec.subject), inputs_ref=spec.inputs_ref,
            source_refs=tuple(spec.source_refs), parent_branch_id=branch_record.parent_branch_id,
            operation_id=spec.operation_id, claim_generation=fence.generation,
        )

    def _dispatch_input_digest(self, request: DispatchRequest) -> str:
        return digest_json({
            "kind": request.kind, "node_type": request.node_type, "role": request.role,
            "stage": request.stage, "owner_scope": request.owner_scope,
            "target_url": request.target_url, "subject": dict(request.subject),
            "inputs_ref": content_ref_to_dict(request.inputs_ref) if request.inputs_ref is not None else None,
            "source_refs": list(request.source_refs), "operation_id": request.operation_id,
        })

    def _node_created_draft(self, plan: _NodePlan, decision_id: str) -> EventDraft:
        subject = normalize_json(dict(plan.subject))
        return EventDraft(
            event_id=f"ev:node.created:{plan.node_id}", type="node.created",
            payload={
                "node_id": plan.node_id, "branch_id": plan.branch_id,
                "parent_node_id": plan.parent_node_id, "node_type": plan.node_type,
                "role": plan.role, "stage": plan.stage, "owner_scope": plan.owner_scope,
                "target_url": plan.target_url, "subject": subject,
                "inputs_ref": content_ref_to_dict(plan.inputs_ref),
                "source_refs": list(plan.source_refs), "decision_id": decision_id,
                "operation": plan.operation,
            },
            branch_id=plan.branch_id, node_id=plan.node_id, visit=1, role=plan.role,
            stage=plan.stage, owner_scope=plan.owner_scope, target_url=plan.target_url,
            actor=dict(self.actor),
        )

    def _fork_draft(self, fork: _ForkPlan, decision_id: str) -> EventDraft:
        return EventDraft(
            event_id=f"ev:node.forked:{fork.source_node_id}:{fork.kind}:{decision_id}",
            type="node.forked",
            payload={
                "node_id": fork.source_node_id, "branch_id": fork.branch_id,
                "visit": fork.visit, "kind": fork.kind,
                "child_node_ids": list(fork.child_node_ids), "decision_id": decision_id,
            },
            branch_id=fork.branch_id, node_id=fork.source_node_id, visit=fork.visit,
            role=fork.role, stage=fork.stage, owner_scope=fork.owner_scope,
            target_url=fork.target_url, actor=dict(self.actor),
        )

    def _start_draft(self, start: _StartPlan) -> EventDraft:
        payload: dict[str, JsonValue] = {
            "node_id": start.node_id, "branch_id": start.branch_id, "visit": start.visit,
            "node_type": start.node_type, "role": start.role, "stage": start.stage,
            "owner_scope": start.owner_scope,
            "subject": normalize_json(dict(start.subject)),
            "inputs_ref": content_ref_to_dict(start.inputs_ref),
            "source_refs": list(start.source_refs),
        }
        if start.renew_rounds:
            payload["renew_rounds"] = start.renew_rounds
        return EventDraft(
            event_id=f"ev:node.started:{start.node_id}:{start.visit}", type="node.started",
            payload=payload, branch_id=start.branch_id, node_id=start.node_id,
            visit=start.visit, role=start.role, stage=start.stage,
            owner_scope=start.owner_scope, target_url=start.target_url, actor=dict(self.actor),
        )

    def _wait_draft(self, wait: _WaitPlan) -> EventDraft:
        return EventDraft(
            event_id=self.runtime.event_seq.stable_event_id(
                "branch.waiting", wait.branch_id, wait.until, list(wait.waiting_on), wait.reason,
            ),
            type="branch.waiting",
            payload={
                "branch_id": wait.branch_id, "node_id": wait.node_id, "until": wait.until,
                "waiting_on": list(wait.waiting_on), "reason": wait.reason,
            },
            branch_id=wait.branch_id, node_id=wait.node_id, actor=dict(self.actor),
        )

    # ----------------------------------------------------- decision preparation
    async def _verify_ref(self, ref: ContentRef) -> None:
        try:
            await self.runtime.task_store.get_content(ref)
        except ContentIntegrityError as exc:
            raise DecisionError(f"内容引用不存在/摘要不符: {exc}", reason_code="input_ref_invalid") from None

    def _resolve_target(self, branch: BranchRecord, owner_scope: str, draft_target: str | None,
                        default_target: str | None = None) -> str | None:
        if owner_scope not in ALLOWED_OWNER_SCOPES:
            raise DecisionError(f"owner_scope 非法: {owner_scope}", reason_code="owner_scope_invalid")
        if owner_scope == "task":
            if draft_target is not None:
                raise DecisionError("task 域节点的 target_url 必须为空", reason_code="target_scope_violation")
            return None
        target = draft_target if draft_target is not None else (default_target or branch.target_url)
        if type(target) is not str or not target:
            raise DecisionError("target 域节点需要精确 target_url", reason_code="target_required")
        if branch.target_url is not None and target != branch.target_url:
            raise DecisionError("节点 target_url 与分支冻结精确目标不一致", reason_code="target_mismatch")
        return target

    def _check_catalog(self, *, node_type: str, role: str, stage: str, owner_scope: str,
                       target_url: str | None) -> None:
        if stage not in ALLOWED_STAGES:
            raise DecisionError(f"stage 非法: {stage}", reason_code="stage_invalid")
        if not node_type or not role:
            raise DecisionError("node_type/role 必填", reason_code="identity_incomplete")
        if not catalog_allows(self.runtime.catalog, node_type=node_type, role=role, stage=stage,
                              owner_scope=owner_scope, target_url=target_url):
            raise DecisionError(
                "节点类型/角色/阶段/owner_scope 不在插件注册目录",
                reason_code="catalog_rejected",
            )

    def _explicit_identity(self, draft: DecisionDraft, branch: BranchRecord) -> tuple[str, str, str, str, str | None]:
        if not draft.node_type or not draft.role or not draft.stage or not draft.owner_scope:
            raise DecisionError("节点选择需要显式 node_type/role/stage/owner_scope", reason_code="identity_incomplete")
        target_url = self._resolve_target(branch, draft.owner_scope, draft.target_url)
        self._check_catalog(node_type=draft.node_type, role=draft.role, stage=draft.stage,
                            owner_scope=draft.owner_scope, target_url=target_url)
        return draft.node_type, draft.role, draft.stage, draft.owner_scope, target_url

    def _new_node_plan(
        self, *, state: ArrangementState, branch: BranchRecord, operation: str, kind: str,
        parent_node_id: str | None, node_type: str, role: str, stage: str, owner_scope: str,
        target_url: str | None, subject: Mapping[str, JsonValue], inputs_ref: ContentRef,
        source_refs: tuple[str, ...],
    ) -> _NodePlan:
        node_id = self.runtime.node_id_for(operation)
        existing = state.nodes.get(node_id)
        if existing is not None and existing.materialized:
            raise DecisionError(f"节点操作身份已存在: {operation}", reason_code="node_operation_conflict")
        return _NodePlan(
            node_id=node_id, branch_id=branch.branch_id, parent_node_id=parent_node_id,
            node_type=node_type, role=role, stage=stage, owner_scope=owner_scope,
            target_url=target_url, subject=dict(subject), inputs_ref=inputs_ref,
            source_refs=source_refs, operation=operation, kind=kind,
        )

    def _dispatch_for_node(self, index: int, plan: _NodePlan, kind: str) -> _DispatchSpec:
        return _DispatchSpec(
            index=index, kind=kind, node_type=plan.node_type, role=plan.role,
            stage=plan.stage, owner_scope=plan.owner_scope, target_url=plan.target_url,
            subject=dict(plan.subject), inputs_ref=plan.inputs_ref,
            source_refs=plan.source_refs, operation_id=plan.operation, node_id=plan.node_id,
        )

    def _source_node(self, state: ArrangementState, branch: BranchRecord, node_id: str,
                     *, label: str = "source") -> NodeRecord:
        node = state.nodes.get(node_id)
        if node is None or node.branch_id != branch.branch_id:
            raise DecisionError(f"{label} 节点不存在于当前分支: {node_id}", reason_code="unknown_source_node")
        assert node is not None
        return node

    async def _prepare_batch(
        self, *, state: ArrangementState, branch: BranchRecord, drafts: tuple[DecisionDraft, ...],
        decisions_digest: str, task_input_ref: ContentRef, orch_id: str,
    ) -> tuple[_DecisionPlan, ...]:
        plans: list[_DecisionPlan] = []
        for index, draft in enumerate(drafts):
            kind = draft.canonical_kind
            operation_id = draft.operation_id or f"next:{decisions_digest[7:23]}:{index}"
            try:
                plan = await self._plan_decision(
                    state=state, branch=branch, index=index, draft=draft,
                    operation_id=operation_id, task_input_ref=task_input_ref, orch_id=orch_id,
                )
            except DecisionError as exc:
                raise _PlanFailure(
                    index=index, kind=kind, reason_code=exc.reason_code, message=str(exc),
                ) from None
            plans.append(plan)
        return tuple(plans)

    async def _plan_decision(
        self, *, state: ArrangementState, branch: BranchRecord, index: int, draft: DecisionDraft,
        operation_id: str, task_input_ref: ContentRef, orch_id: str,
    ) -> _DecisionPlan:
        kind = draft.canonical_kind
        branch_id = branch.branch_id
        if draft.inputs_ref is not None:
            await self._verify_ref(draft.inputs_ref)
        if kind == "create_node":
            if draft.source_node_ids:
                raise DecisionError("create_node 不接受 source_node_ids", reason_code="decision_shape_invalid")
            node_type, role, stage, owner_scope, target_url = self._explicit_identity(draft, branch)
            parent_id = draft.parent_node_id
            parent_refs: tuple[str, ...] = ()
            if parent_id is not None:
                parent = self._source_node(state, branch, parent_id, label="parent")
                parent_refs = (f"node:{parent.node_id}",)
            else:
                # 编排者是派生来源，不因此授予新节点读取其历史的 source_refs。
                initiator = state.nodes.get(orch_id)
                if initiator is not None and initiator.materialized and initiator.branch_id == branch_id:
                    parent_id = initiator.node_id
            inputs_ref = draft.inputs_ref or branch.inputs_ref or task_input_ref
            source_refs = tuple(dict.fromkeys((*parent_refs, *draft.source_refs)))
            node_plan = self._new_node_plan(
                state=state, branch=branch, operation=operation_id, kind=kind,
                parent_node_id=parent_id, node_type=node_type, role=role, stage=stage,
                owner_scope=owner_scope, target_url=target_url, subject=draft.subject,
                inputs_ref=inputs_ref, source_refs=source_refs,
            )
            return _DecisionPlan(
                index=index, draft=draft, operation_id=operation_id, nodes=(node_plan,),
                dispatches=(self._dispatch_for_node(index, node_plan, "create"),),
            )
        if kind == "branch":
            if len(draft.source_node_ids) != 1:
                raise DecisionError("branch 需要一个 source_node_id", reason_code="decision_shape_invalid")
            source = self._source_node(state, branch, draft.source_node_ids[0])
            if source.forked_kind in ("branch", "split"):
                raise DecisionError("节点已分叉，不能重复分叉", reason_code="node_already_forked")
            if not 2 <= len(draft.children) <= 16:
                raise DecisionError("branch 需要 2..16 个子节点", reason_code="branch_size_invalid")
            node_plans: list[_NodePlan] = []
            dispatches: list[_DispatchSpec] = []
            forks: list[_ForkPlan] = []
            signals: set[str] = set()
            seen_operations: set[str] = set()
            for child_index, child in enumerate(draft.children):
                member_kind = child.canonical_kind
                if member_kind not in ("create_node", "continue", "wake", "join"):
                    raise DecisionError(
                        "branch 子选择仅允许 create_node/continue/wake/join",
                        reason_code="decision_shape_invalid",
                    )
                if child.inputs_ref is not None:
                    await self._verify_ref(child.inputs_ref)
                child_op = child.operation_id or f"{operation_id}:child:{child_index}"
                if child_op in seen_operations:
                    raise DecisionError(f"branch 成员操作身份重复: {child_op}", reason_code="duplicate_signal")
                seen_operations.add(child_op)
                if member_kind == "create_node":
                    c_type, c_role, c_stage, c_scope, c_target = self._explicit_identity(child, branch)
                    parent_id = child.parent_node_id if child.parent_node_id is not None else source.node_id
                    if parent_id != source.node_id:
                        raise DecisionError("branch 子节点父节点必须是分叉来源", reason_code="parent_mismatch")
                    inputs_ref = child.inputs_ref or source.inputs_ref or branch.inputs_ref or task_input_ref
                    source_refs = tuple(dict.fromkeys((f"node:{source.node_id}", *child.source_refs)))
                    node_plan = self._new_node_plan(
                        state=state, branch=branch, operation=child_op, kind=kind,
                        parent_node_id=parent_id, node_type=c_type, role=c_role, stage=c_stage,
                        owner_scope=c_scope, target_url=c_target, subject=child.subject,
                        inputs_ref=inputs_ref, source_refs=source_refs,
                    )
                    node_plans.append(node_plan)
                    dispatches.append(self._dispatch_for_node(index, node_plan, "branch"))
                    continue
                if member_kind == "continue":
                    if not child.stage:
                        raise DecisionError("branch continue 成员需要显式 stage", reason_code="stage_required")
                    if child.stage == "cleanup":
                        raise DecisionError("禁止手工派生 cleanup", reason_code="manual_cleanup_forbidden")
                    c_type = child.node_type or source.node_type
                    c_role = child.role or source.role
                    c_scope = child.owner_scope or source.owner_scope
                    c_target = self._resolve_target(branch, c_scope, child.target_url, source.target_url)
                    self._check_catalog(node_type=c_type, role=c_role, stage=child.stage,
                                        owner_scope=c_scope, target_url=c_target)
                    parent_id = child.parent_node_id if child.parent_node_id is not None else source.node_id
                    if parent_id != source.node_id:
                        raise DecisionError("branch continue 父节点必须是分叉来源", reason_code="parent_mismatch")
                    inputs_ref = child.inputs_ref or source.inputs_ref or branch.inputs_ref or task_input_ref
                    source_refs = tuple(dict.fromkeys((f"node:{source.node_id}", *child.source_refs)))
                    node_plan = self._new_node_plan(
                        state=state, branch=branch, operation=child_op, kind=kind,
                        parent_node_id=parent_id, node_type=c_type, role=c_role, stage=child.stage,
                        owner_scope=c_scope, target_url=c_target, subject=child.subject,
                        inputs_ref=inputs_ref, source_refs=source_refs,
                    )
                    node_plans.append(node_plan)
                    dispatches.append(self._dispatch_for_node(index, node_plan, "continue"))
                    continue
                if member_kind == "wake":
                    if len(child.source_node_ids) != 1:
                        raise DecisionError("branch wake 成员需要一个 source_node_id", reason_code="decision_shape_invalid")
                    wake_source = self._source_node(state, branch, child.source_node_ids[0], label="wake source")
                    signal = f"wake:{wake_source.node_id}"
                    if signal in signals:
                        raise DecisionError("branch 包含重复 wake 来源信号", reason_code="duplicate_signal")
                    signals.add(signal)
                    if wake_source.status != "finished" or wake_source.outcome not in (
                            "completed", "no_model_completed", "stopped"):
                        raise DecisionError("branch wake 来源必须已结束", reason_code="source_not_wakeable")
                    if not child.stage:
                        raise DecisionError("branch wake 成员需要显式 stage", reason_code="stage_required")
                    if child.stage == "cleanup":
                        raise DecisionError("禁止手工派生 cleanup", reason_code="manual_cleanup_forbidden")
                    w_type = child.node_type or wake_source.node_type
                    w_role = child.role or wake_source.role
                    w_scope = child.owner_scope or wake_source.owner_scope
                    w_target = self._resolve_target(branch, w_scope, child.target_url, wake_source.target_url)
                    self._check_catalog(node_type=w_type, role=w_role, stage=child.stage,
                                        owner_scope=w_scope, target_url=w_target)
                    parent_id = child.parent_node_id if child.parent_node_id is not None else wake_source.node_id
                    if parent_id != wake_source.node_id:
                        raise DecisionError("branch wake 父节点必须是唤醒来源", reason_code="parent_mismatch")
                    inputs_ref = child.inputs_ref or wake_source.inputs_ref or branch.inputs_ref or task_input_ref
                    source_refs = tuple(dict.fromkeys((f"node:{wake_source.node_id}", *child.source_refs)))
                    node_plan = self._new_node_plan(
                        state=state, branch=branch, operation=child_op, kind=kind,
                        parent_node_id=parent_id, node_type=w_type, role=w_role, stage=child.stage,
                        owner_scope=w_scope, target_url=w_target, subject=child.subject,
                        inputs_ref=inputs_ref, source_refs=source_refs,
                    )
                    node_plans.append(node_plan)
                    dispatches.append(self._dispatch_for_node(index, node_plan, "wake"))
                    forks.append(_ForkPlan(
                        source_node_id=wake_source.node_id, branch_id=branch_id, visit=wake_source.visit,
                        kind="continuation", child_node_ids=(node_plan.node_id,),
                        role=wake_source.role, stage=wake_source.stage,
                        owner_scope=wake_source.owner_scope, target_url=wake_source.target_url,
                    ))
                    continue
                if member_kind == "join":
                    join_sources = tuple(child.source_node_ids)
                    if len(join_sources) != 2 or join_sources[0] == join_sources[1]:
                        raise DecisionError("branch join 成员需要两个不同 source_node_id", reason_code="decision_shape_invalid")
                    signal = "join:" + ":".join(sorted(join_sources))
                    if signal in signals:
                        raise DecisionError("branch 包含重复 join 来源信号", reason_code="duplicate_signal")
                    signals.add(signal)
                    source_records = [
                        self._source_node(state, branch, node_id, label="join source")
                        for node_id in join_sources
                    ]
                    for source_record in source_records:
                        if source_record.status != "finished" or source_record.outcome not in ("completed", "no_model_completed"):
                            raise DecisionError("join 来源必须已成功结束", reason_code="join_source_not_finished")
                    j_type, j_role, j_stage, j_scope, j_target = self._explicit_identity(child, branch)
                    parent_id = join_sources[0] if child.parent_node_id is None else child.parent_node_id
                    if parent_id != join_sources[0]:
                        raise DecisionError("join 主来源（parent）必须是第一个 source_node_id", reason_code="parent_mismatch")
                    inputs_ref = child.inputs_ref or branch.inputs_ref or task_input_ref
                    source_refs = tuple(dict.fromkeys((
                        f"node:{join_sources[0]}", f"node:{join_sources[1]}", *child.source_refs,
                    )))
                    node_plan = self._new_node_plan(
                        state=state, branch=branch, operation=child_op, kind=kind,
                        parent_node_id=parent_id, node_type=j_type, role=j_role, stage=j_stage,
                        owner_scope=j_scope, target_url=j_target, subject=child.subject,
                        inputs_ref=inputs_ref, source_refs=source_refs,
                    )
                    node_plans.append(node_plan)
                    dispatches.append(self._dispatch_for_node(index, node_plan, "join"))
                    primary = source_records[0]
                    forks.append(_ForkPlan(
                        source_node_id=primary.node_id, branch_id=branch_id, visit=primary.visit,
                        kind="join", child_node_ids=(node_plan.node_id,), role=primary.role,
                        stage=primary.stage, owner_scope=primary.owner_scope, target_url=primary.target_url,
                    ))
                    continue
            branch_child_ids = tuple(
                plan.node_id for plan in node_plans
                if plan.parent_node_id == source.node_id
                and not any(fork.source_node_id == source.node_id and fork.kind in ("continuation", "join")
                            and plan.node_id in fork.child_node_ids for fork in forks)
            )
            if branch_child_ids:
                forks.append(_ForkPlan(
                    source_node_id=source.node_id, branch_id=branch_id, visit=source.visit,
                    kind="branch", child_node_ids=branch_child_ids,
                    role=source.role, stage=source.stage, owner_scope=source.owner_scope,
                    target_url=source.target_url,
                ))
            return _DecisionPlan(
                index=index, draft=draft, operation_id=operation_id, nodes=tuple(node_plans),
                dispatches=tuple(dispatches), forks=tuple(forks),
            )
        if kind == "split":
            if len(draft.source_node_ids) != 1:
                raise DecisionError("split 需要一个 source_node_id", reason_code="decision_shape_invalid")
            source = self._source_node(state, branch, draft.source_node_ids[0])
            if source.status not in ("limited", "paused") or source.forked_kind is not None:
                raise DecisionError("split 来源必须处于 paused/limited 且未分叉", reason_code="source_not_splittable")
            if not 2 <= len(draft.children) <= 16:
                raise DecisionError("split 需要 2..16 个子节点", reason_code="split_size_invalid")
            if draft.join is None or draft.join.canonical_kind != "create_node":
                raise DecisionError("split 必须提供汇总 join create_node 选择", reason_code="split_join_required")
            node_plans = []
            dispatches = []
            for child_index, child in enumerate(draft.children):
                if child.canonical_kind != "create_node":
                    raise DecisionError("split 子选择必须是 create_node", reason_code="decision_shape_invalid")
                if child.inputs_ref is not None:
                    await self._verify_ref(child.inputs_ref)
                child_op = child.operation_id or f"{operation_id}:child:{child_index}"
                c_type, c_role, c_stage, c_scope, c_target = self._explicit_identity(child, branch)
                parent_id = child.parent_node_id if child.parent_node_id is not None else source.node_id
                if parent_id != source.node_id:
                    raise DecisionError("split 子节点父节点必须是来源", reason_code="parent_mismatch")
                inputs_ref = child.inputs_ref or source.inputs_ref or branch.inputs_ref or task_input_ref
                source_refs = tuple(dict.fromkeys((f"node:{source.node_id}", *child.source_refs)))
                node_plan = self._new_node_plan(
                    state=state, branch=branch, operation=child_op, kind=kind,
                    parent_node_id=parent_id, node_type=c_type, role=c_role, stage=c_stage,
                    owner_scope=c_scope, target_url=c_target, subject=child.subject,
                    inputs_ref=inputs_ref, source_refs=source_refs,
                )
                node_plans.append(node_plan)
                dispatches.append(self._dispatch_for_node(index, node_plan, "split"))
            join_draft = draft.join
            if join_draft.inputs_ref is not None:
                await self._verify_ref(join_draft.inputs_ref)
            j_type, j_role, j_stage, j_scope, j_target = self._explicit_identity(join_draft, branch)
            join_op = join_draft.operation_id or f"{operation_id}:join"
            child_ids = tuple(plan.node_id for plan in node_plans)
            join_refs = tuple(dict.fromkeys((*[f"node:{child_id}" for child_id in child_ids], *join_draft.source_refs)))
            join_inputs = join_draft.inputs_ref or source.inputs_ref or branch.inputs_ref or task_input_ref
            join_plan = self._new_node_plan(
                state=state, branch=branch, operation=join_op, kind=kind,
                parent_node_id=source.node_id, node_type=j_type, role=j_role, stage=j_stage,
                owner_scope=j_scope, target_url=j_target, subject=join_draft.subject,
                inputs_ref=join_inputs, source_refs=join_refs,
            )
            node_plans.append(join_plan)
            dispatches.append(self._dispatch_for_node(index, join_plan, "split_join"))
            fork = _ForkPlan(
                source_node_id=source.node_id, branch_id=branch_id, visit=source.visit,
                kind="split", child_node_ids=(*child_ids, join_plan.node_id),
                role=source.role, stage=source.stage, owner_scope=source.owner_scope,
                target_url=source.target_url,
            )
            return _DecisionPlan(
                index=index, draft=draft, operation_id=operation_id, nodes=tuple(node_plans),
                dispatches=tuple(dispatches), forks=(fork,),
            )
        if kind == "continue":
            if len(draft.source_node_ids) != 1:
                raise DecisionError("continue 需要一个 source_node_id", reason_code="decision_shape_invalid")
            source = self._source_node(state, branch, draft.source_node_ids[0])
            if source.status != "finished":
                raise DecisionError("continue 来源必须已结束", reason_code="source_not_finished")
            if not draft.stage:
                raise DecisionError("continue 需要显式 stage", reason_code="stage_required")
            node_type = draft.node_type or source.node_type
            role = draft.role or source.role
            owner_scope = draft.owner_scope or source.owner_scope
            target_url = self._resolve_target(branch, owner_scope, draft.target_url, source.target_url)
            self._check_catalog(node_type=node_type, role=role, stage=draft.stage,
                                owner_scope=owner_scope, target_url=target_url)
            inputs_ref = draft.inputs_ref or source.inputs_ref or branch.inputs_ref or task_input_ref
            source_refs = tuple(dict.fromkeys((f"node:{source.node_id}", *draft.source_refs)))
            node_plan = self._new_node_plan(
                state=state, branch=branch, operation=operation_id, kind=kind,
                parent_node_id=source.node_id, node_type=node_type, role=role,
                stage=draft.stage, owner_scope=owner_scope, target_url=target_url,
                subject=draft.subject, inputs_ref=inputs_ref, source_refs=source_refs,
            )
            fork = _ForkPlan(
                source_node_id=source.node_id, branch_id=branch_id, visit=source.visit,
                kind="continuation", child_node_ids=(node_plan.node_id,),
                role=source.role, stage=source.stage, owner_scope=source.owner_scope,
                target_url=source.target_url,
            )
            return _DecisionPlan(
                index=index, draft=draft, operation_id=operation_id, nodes=(node_plan,),
                dispatches=(self._dispatch_for_node(index, node_plan, "continue"),),
                forks=(fork,),
            )
        if kind == "wake":
            if len(draft.source_node_ids) != 1:
                raise DecisionError("wake 需要一个 source_node_id", reason_code="decision_shape_invalid")
            source = self._source_node(state, branch, draft.source_node_ids[0])
            if source.status == "paused":
                if not draft.stage or draft.stage != source.stage:
                    raise DecisionError("wake 恢复暂停节点需要显式 stage 且与冻结类型一致；换类型须新建节点",
                                        reason_code="stage_mismatch")
                if draft.node_type and draft.node_type != source.node_type:
                    raise DecisionError("不得改写节点类型，换类型须新建节点", reason_code="identity_immutable")
                if draft.role and draft.role != source.role:
                    raise DecisionError("不得改写节点角色", reason_code="identity_immutable")
                if draft.owner_scope and draft.owner_scope != source.owner_scope:
                    raise DecisionError("不得改写节点 owner_scope", reason_code="identity_immutable")
                if draft.target_url is not None and draft.target_url != source.target_url:
                    raise DecisionError("不得改写节点目标", reason_code="identity_immutable")
                self._check_catalog(node_type=source.node_type, role=source.role, stage=source.stage,
                                    owner_scope=source.owner_scope, target_url=source.target_url)
                inputs_ref = source.inputs_ref or branch.inputs_ref or task_input_ref
                start = _StartPlan(
                    node_id=source.node_id, branch_id=branch_id, visit=source.visit + 1,
                    node_type=source.node_type, role=source.role, stage=source.stage,
                    owner_scope=source.owner_scope, target_url=source.target_url,
                    subject=source.subject, inputs_ref=inputs_ref, source_refs=source.source_refs,
                    renew_rounds=0,
                )
                spec = _DispatchSpec(
                    index=index, kind="wake", node_type=source.node_type, role=source.role,
                    stage=source.stage, owner_scope=source.owner_scope, target_url=source.target_url,
                    subject=dict(source.subject), inputs_ref=inputs_ref,
                    source_refs=source.source_refs, operation_id=operation_id, node_id=source.node_id,
                )
                return _DecisionPlan(
                    index=index, draft=draft, operation_id=operation_id,
                    dispatches=(spec,), starts=(start,),
                )
            if source.status != "finished" or source.outcome not in (
                    "completed", "no_model_completed", "stopped"):
                raise DecisionError("wake 来源必须已结束（或处于 paused）；仅已结束节点支持派生新业务节点",
                                    reason_code="source_not_wakeable")
            if not draft.stage:
                raise DecisionError("wake 需要显式 stage", reason_code="stage_required")
            if draft.stage == "cleanup":
                raise DecisionError("禁止手工派生 cleanup", reason_code="manual_cleanup_forbidden")
            node_type = draft.node_type or source.node_type
            role = draft.role or source.role
            owner_scope = draft.owner_scope or source.owner_scope
            target_url = self._resolve_target(branch, owner_scope, draft.target_url, source.target_url)
            self._check_catalog(node_type=node_type, role=role, stage=draft.stage,
                                owner_scope=owner_scope, target_url=target_url)
            inputs_ref = draft.inputs_ref or source.inputs_ref or branch.inputs_ref or task_input_ref
            source_refs = tuple(dict.fromkeys((f"node:{source.node_id}", *draft.source_refs)))
            node_plan = self._new_node_plan(
                state=state, branch=branch, operation=operation_id, kind=kind,
                parent_node_id=source.node_id, node_type=node_type, role=role, stage=draft.stage,
                owner_scope=owner_scope, target_url=target_url, subject=draft.subject,
                inputs_ref=inputs_ref, source_refs=source_refs,
            )
            fork = _ForkPlan(
                source_node_id=source.node_id, branch_id=branch_id, visit=source.visit,
                kind="continuation", child_node_ids=(node_plan.node_id,),
                role=source.role, stage=source.stage, owner_scope=source.owner_scope,
                target_url=source.target_url,
            )
            return _DecisionPlan(
                index=index, draft=draft, operation_id=operation_id, nodes=(node_plan,),
                dispatches=(self._dispatch_for_node(index, node_plan, "wake"),),
                forks=(fork,),
            )
        if kind == "renew":
            if len(draft.source_node_ids) != 1:
                raise DecisionError("renew 需要一个 source_node_id", reason_code="decision_shape_invalid")
            source = self._source_node(state, branch, draft.source_node_ids[0])
            if source.status != "limited":
                raise DecisionError("renew 来源必须处于 limited", reason_code="source_not_limited")
            if draft.rounds is None:
                raise DecisionError("renew 需要正整数 rounds", reason_code="rounds_required")
            if draft.stage and draft.stage != source.stage:
                raise DecisionError("renew 不得改换冻结阶段", reason_code="stage_mismatch")
            if draft.node_type and draft.node_type != source.node_type:
                raise DecisionError("不得改写节点类型，换类型须新建节点", reason_code="identity_immutable")
            if draft.role and draft.role != source.role:
                raise DecisionError("不得改写节点角色", reason_code="identity_immutable")
            if draft.owner_scope and draft.owner_scope != source.owner_scope:
                raise DecisionError("不得改写节点 owner_scope", reason_code="identity_immutable")
            if draft.target_url is not None and draft.target_url != source.target_url:
                raise DecisionError("不得改写节点目标", reason_code="identity_immutable")
            self._check_catalog(node_type=source.node_type, role=source.role, stage=source.stage,
                                owner_scope=source.owner_scope, target_url=source.target_url)
            inputs_ref = source.inputs_ref or branch.inputs_ref or task_input_ref
            start = _StartPlan(
                node_id=source.node_id, branch_id=branch_id, visit=source.visit + 1,
                node_type=source.node_type, role=source.role, stage=source.stage,
                owner_scope=source.owner_scope, target_url=source.target_url,
                subject=source.subject, inputs_ref=inputs_ref, source_refs=source.source_refs,
                renew_rounds=draft.rounds,
            )
            spec = _DispatchSpec(
                index=index, kind="renew", node_type=source.node_type, role=source.role,
                stage=source.stage, owner_scope=source.owner_scope, target_url=source.target_url,
                subject=dict(source.subject), inputs_ref=inputs_ref,
                source_refs=source.source_refs, operation_id=operation_id, node_id=source.node_id,
            )
            return _DecisionPlan(
                index=index, draft=draft, operation_id=operation_id,
                dispatches=(spec,), starts=(start,),
            )
        if kind == "join":
            sources = tuple(draft.source_node_ids)
            if len(sources) != 2 or sources[0] == sources[1]:
                raise DecisionError("join 需要两个不同 source_node_id", reason_code="decision_shape_invalid")
            source_records = [self._source_node(state, branch, node_id, label="join source") for node_id in sources]
            for source in source_records:
                if source.status != "finished" or source.outcome not in ("completed", "no_model_completed"):
                    raise DecisionError("join 来源必须已成功结束", reason_code="join_source_not_finished")
            node_type, role, stage, owner_scope, target_url = self._explicit_identity(draft, branch)
            parent_id = sources[0] if draft.parent_node_id is None else draft.parent_node_id
            if parent_id != sources[0]:
                raise DecisionError("join 主来源（parent）必须是第一个 source_node_id", reason_code="parent_mismatch")
            inputs_ref = draft.inputs_ref or branch.inputs_ref or task_input_ref
            source_refs = tuple(dict.fromkeys((f"node:{sources[0]}", f"node:{sources[1]}", *draft.source_refs)))
            node_plan = self._new_node_plan(
                state=state, branch=branch, operation=operation_id, kind=kind,
                parent_node_id=parent_id, node_type=node_type, role=role, stage=stage,
                owner_scope=owner_scope, target_url=target_url, subject=draft.subject,
                inputs_ref=inputs_ref, source_refs=source_refs,
            )
            primary = source_records[0]
            fork = _ForkPlan(
                source_node_id=primary.node_id, branch_id=branch_id, visit=primary.visit,
                kind="join", child_node_ids=(node_plan.node_id,), role=primary.role,
                stage=primary.stage, owner_scope=primary.owner_scope, target_url=primary.target_url,
            )
            return _DecisionPlan(
                index=index, draft=draft, operation_id=operation_id, nodes=(node_plan,),
                dispatches=(self._dispatch_for_node(index, node_plan, "join"),), forks=(fork,),
            )
        if kind == "subagent":
            if len(draft.source_node_ids) != 1:
                raise DecisionError("subagent 需要一个 source_node_id", reason_code="decision_shape_invalid")
            parent = self._source_node(state, branch, draft.source_node_ids[0], label="parent")
            if parent.status not in ("created", "started", "paused", "limited"):
                raise DecisionError("subagent 父节点必须处于活动状态", reason_code="source_not_active")
            node_type, role, stage, owner_scope, target_url = self._explicit_identity(draft, branch)
            parent_id = draft.parent_node_id if draft.parent_node_id is not None else parent.node_id
            if parent_id != parent.node_id:
                raise DecisionError("subagent 父节点必须是 source_node_id", reason_code="parent_mismatch")
            inputs_ref = draft.inputs_ref or parent.inputs_ref or branch.inputs_ref or task_input_ref
            source_refs = tuple(dict.fromkeys((f"node:{parent.node_id}", *draft.source_refs)))
            node_plan = self._new_node_plan(
                state=state, branch=branch, operation=operation_id, kind=kind,
                parent_node_id=parent_id, node_type=node_type, role=role, stage=stage,
                owner_scope=owner_scope, target_url=target_url, subject=draft.subject,
                inputs_ref=inputs_ref, source_refs=source_refs,
            )
            fork = _ForkPlan(
                source_node_id=parent.node_id, branch_id=branch_id, visit=parent.visit,
                kind="subagent", child_node_ids=(node_plan.node_id,),
                role=parent.role, stage=parent.stage, owner_scope=parent.owner_scope,
                target_url=parent.target_url,
            )
            return _DecisionPlan(
                index=index, draft=draft, operation_id=operation_id, nodes=(node_plan,),
                dispatches=(self._dispatch_for_node(index, node_plan, "subagent"),), forks=(fork,),
            )
        if kind == "wait":
            until = draft.until or "children"
            if until not in ("children", "event", "external"):
                raise DecisionError(f"wait until 非法: {until}", reason_code="wait_invalid")
            default_waiting = tuple(node.node_id for node in state.branch_nodes(branch_id) if node.active)
            waiting_on = draft.waiting_on or default_waiting
            wait = _WaitPlan(
                branch_id=branch_id, node_id=orch_id, until=until,
                waiting_on=tuple(waiting_on), reason=draft.reason or "wait",
            )
            return _DecisionPlan(index=index, draft=draft, operation_id=operation_id, wait=wait)
        raise DecisionError(f"不支持的选择种类: {kind}", reason_code="decision_kind_invalid")


__all__ = ["AutoNode", "catalog_allows", "decision_payload"]
