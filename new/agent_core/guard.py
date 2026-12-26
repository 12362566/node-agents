"""硬性策略提交器：钩子裁决、拒绝/允许事件与受控动作同一 TaskStore 事务原子提交。"""
from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from typing import Any
from uuid import uuid4

from .contracts import EventDraft, JsonValue, TaskView, WriteFence, normalize_json
from .errors import ObligationConflictError
from .obligations import (
    SCOPE_RANK, ObligationLedger, build_obligation_proof_drafts, validate_obligation_proof_bindings,
)
from .policy import (
    HOOK_METHODS, CompletionRequest, Decision, HostPolicy, NodeCatalog, PolicyEngine, PolicyResult,
    sanitize_error_message,
)
from .task_store import TaskStore, TaskTransaction

AllowCallback = Callable[[TaskTransaction, str, PolicyResult, tuple[str, ...]], Awaitable[None]]
DenyCallback = Callable[[TaskTransaction, str, PolicyResult, tuple[str, ...]], Awaitable[None]]


@dataclass(frozen=True)
class PolicyCommitResult:
    decision: Decision
    result: PolicyResult
    decision_id: str
    obligation_ids: tuple[str, ...]
    commit_id: str
    seqs: tuple[int, ...]
    satisfied_obligation_ids: tuple[str, ...] = ()


class PolicyCommitter:
    """在 TaskStore 事务内调用硬策略钩子，并原子提交 policy.decision/义务/受控动作。"""

    def __init__(self, store: TaskStore, policy: HostPolicy | PolicyEngine, *, catalog: NodeCatalog | None = None,
                 timeout: float = 5.0, policy_version: str = "agent-core/hard-policy-v1",
                 actor: Mapping[str, JsonValue] | None = None) -> None:
        self.store = store
        if isinstance(policy, PolicyEngine):
            self.engine = policy
        else:
            self.engine = PolicyEngine(policy, catalog=catalog, timeout=timeout, policy_version=policy_version)
        self.actor: dict[str, JsonValue] = dict(actor) if actor is not None else {"kind": "runtime", "id": "agent-core"}

    async def commit(
        self, *,
        task_id: str,
        fence: WriteFence,
        hook: str,
        request: Any,
        subject_ref: str,
        input_digest: str,
        on_allow: AllowCallback | None = None,
        on_deny: DenyCallback | None = None,
        view: TaskView | None = None,
        actor: Mapping[str, JsonValue] | None = None,
        branch_id: str | None = None,
        target_url: str | None = None,
        events_before_decision: tuple[EventDraft, ...] = (),
        completion_scope: str | None = None,
        extra_policy_fields: Mapping[str, JsonValue] | None = None,
        obligation_branch_id: str | None = None,
    ) -> PolicyCommitResult:
        if hook not in HOOK_METHODS:
            raise ValueError(f"未知硬策略钩子: {hook}")
        current_view = view
        if current_view is None:
            current_view = await self.store.load(task_id)
        tx = await self.store.begin(task_id, fence)
        try:
            result = await self.engine.invoke(hook, request)
            decision_id = "dec:" + uuid4().hex
            planned_ids: tuple[str, ...] = ()
            planned_drafts: tuple[EventDraft, ...] = ()
            proof_bindings: tuple[Any, ...] = ()
            satisfied_ids: tuple[str, ...] = ()
            actor_value = normalize_json(actor if actor is not None else self.actor)
            if not isinstance(actor_value, dict):
                raise ValueError("actor 必须是 JSON 对象")
            ledger = ObligationLedger(current_view)
            if hook == "node_result" and result.decision is Decision.ALLOW:
                raw_bindings = getattr(request, "obligation_proofs", ())
                if raw_bindings:
                    try:
                        proof_bindings = tuple(raw_bindings)
                        await validate_obligation_proof_bindings(
                            self.store, current_view, proof_bindings,
                            node_id=str(getattr(request, "node_id", "") or "") or None,
                        )
                    except Exception as exc:
                        result = PolicyResult(
                            decision=Decision.DENY, reason_code="invalid_obligation_proof",
                            message=sanitize_error_message(str(exc)), facts=dict(result.facts),
                        )
                        proof_bindings = ()
            if result.obligations:
                try:
                    planned_ids, planned_drafts = ledger.plan_declarations(
                        result.obligations, task_id=task_id, decision_id=decision_id,
                        branch_id=obligation_branch_id or branch_id, actor=actor_value,
                    )
                except ObligationConflictError as exc:
                    result = PolicyResult(decision=Decision.DENY, reason_code="invalid_obligation",
                                          message=sanitize_error_message(str(exc)), facts=dict(result.facts))
                    planned_ids = ()
                    planned_drafts = ()
                    proof_bindings = ()
            scope = completion_scope
            if scope is None and hook == "completion" and isinstance(request, CompletionRequest):
                scope = request.scope
            if scope is None and hook == "node_result":
                outcome = getattr(request, "outcome", None)
                if outcome in ("completed", "no_model_completed"):
                    scope = "node"
            bound_ids = {str(getattr(item, "obligation_id", "")) for item in proof_bindings}
            noncompleted_completion = (
                hook == "completion" and isinstance(request, CompletionRequest)
                and getattr(request, "desired_outcome", "completed") in ("blocked", "failed", "stopped")
            )
            if result.decision is Decision.ALLOW and scope in SCOPE_RANK and not noncompleted_completion:
                blocking = [item for item in ledger.blocking_open(scope)
                            if item.obligation_id not in bound_ids]
                if blocking:
                    result = PolicyResult(
                        decision=Decision.DENY, reason_code="obligations_open",
                        message="存在未满足的强制义务: " + ", ".join(item.obligation_id for item in blocking),
                        facts=dict(result.facts),
                    )
                    proof_bindings = ()
            extra: dict[str, JsonValue] = dict(extra_policy_fields or {})
            if hook == "tool_final_args":
                final_digest = getattr(request, "final_arguments_digest", None)
                identity_digest = getattr(request, "effect_identity_digest", None)
                if type(final_digest) is not str or type(identity_digest) is not str:
                    raise ValueError("tool_final_args 请求缺少最终参数/效果身份摘要")
                extra.setdefault("final_arguments_digest", final_digest)
                extra.setdefault("effect_identity_digest", identity_digest)
            payload: dict[str, JsonValue] = {
                "decision_id": decision_id,
                "hook": hook,
                "decision": result.decision.value,
                "reason_code": result.reason_code or ("allowed" if result.decision is Decision.ALLOW else "denied"),
                "message": result.message if result.message else None,
                "subject_ref": subject_ref,
                "input_digest": input_digest,
                "policy_version": self.engine.policy_version,
                "obligation_ids": list(planned_ids),
                "claim_generation": fence.generation if fence.kind == "claim" else None,
            }
            payload.update(extra)
            decision_draft = EventDraft(
                event_id=f"policy:{decision_id}", type="policy.decision", payload=payload,
                branch_id=branch_id, target_url=target_url, actor=actor_value,
                refs=(subject_ref,) if subject_ref else (),
            )
            if events_before_decision:
                await tx.append(events_before_decision)
            await tx.append([decision_draft])
            if result.decision is Decision.ALLOW:
                if on_allow is not None:
                    await on_allow(tx, decision_id, result, planned_ids)
            else:
                if on_deny is not None:
                    await on_deny(tx, decision_id, result, planned_ids)
            if planned_drafts:
                await tx.append(planned_drafts)
            if result.decision is Decision.ALLOW and proof_bindings:
                satisfaction_drafts = await build_obligation_proof_drafts(
                    self.store, current_view, proof_bindings,
                    node_id=str(getattr(request, "node_id", "") or ""),
                    decision_id=decision_id, actor=actor_value,
                )
                await tx.append(list(satisfaction_drafts))
                satisfied_ids = tuple(str(getattr(item, "obligation_id", "")) for item in proof_bindings)
            commit_result = await tx.commit()
        except BaseException:
            rollback = getattr(tx, "rollback", None)
            if callable(rollback):
                await rollback()
            raise
        seqs_value = commit_result.get("seqs", []) if isinstance(commit_result, Mapping) else []
        commit_id_value = commit_result.get("commit_id", "") if isinstance(commit_result, Mapping) else ""
        return PolicyCommitResult(
            decision=result.decision, result=result, decision_id=decision_id,
            obligation_ids=planned_ids, commit_id=str(commit_id_value),
            seqs=tuple(int(item) for item in seqs_value),  # type: ignore[arg-type]
            satisfied_obligation_ids=satisfied_ids,
        )


__all__ = ["AllowCallback", "DenyCallback", "PolicyCommitResult", "PolicyCommitter"]
