"""编排侧硬策略调用辅助：与 PolicyCommitter 一致的 policy.decision 事件与义务规划，用于多钩子原子批。"""
from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from typing import Any
from uuid import uuid4

from ..contracts import EventDraft, JsonValue, normalize_json
from ..obligations import ObligationLedger
from ..policy import Decision, PolicyEngine, PolicyResult, sanitize_error_message


@dataclass(frozen=True)
class HookEvaluation:
    hook: str
    decision_id: str
    request: Any
    result: PolicyResult
    subject_ref: str
    input_digest: str
    branch_id: str | None
    target_url: str | None
    actor: Mapping[str, JsonValue]


def denied_evaluation(evaluation: HookEvaluation, reason_code: str, message: str = "") -> HookEvaluation:
    result = PolicyResult(
        decision=Decision.DENY, reason_code=reason_code,
        message=sanitize_error_message(message or evaluation.result.message),
        facts=dict(evaluation.result.facts),
    )
    return replace(evaluation, result=result)


class ArrangementPolicy:
    """在事务提交前调用 PolicyEngine（fail-closed），并生成同语义 policy.decision 草稿。"""

    def __init__(self, engine: PolicyEngine, actor: Mapping[str, JsonValue]) -> None:
        self.engine = engine
        self.actor: dict[str, JsonValue] = dict(actor)

    async def evaluate(
        self, hook: str, request: Any, *, subject_ref: str, input_digest: str,
        branch_id: str | None = None, target_url: str | None = None,
        actor: Mapping[str, JsonValue] | None = None,
    ) -> HookEvaluation:
        decision_id = "dec:" + uuid4().hex
        resolved_actor = dict(actor) if actor is not None else dict(self.actor)
        result = await self.engine.invoke(hook, request)
        return HookEvaluation(
            hook=hook, decision_id=decision_id, request=request, result=result,
            subject_ref=subject_ref, input_digest=input_digest, branch_id=branch_id,
            target_url=target_url, actor=resolved_actor,
        )

    def decision_draft(
        self, evaluation: HookEvaluation, *, obligation_ids: tuple[str, ...] = (),
        extra_fields: Mapping[str, JsonValue] | None = None,
        claim_generation: int | None = None,
    ) -> EventDraft:
        result = evaluation.result
        payload: dict[str, JsonValue] = {
            "decision_id": evaluation.decision_id,
            "hook": evaluation.hook,
            "decision": result.decision.value,
            "reason_code": result.reason_code or ("allowed" if result.decision is Decision.ALLOW else "denied"),
            "message": result.message if result.message else None,
            "subject_ref": evaluation.subject_ref,
            "input_digest": evaluation.input_digest,
            "policy_version": self.engine.policy_version,
            "obligation_ids": list(obligation_ids),
            "claim_generation": claim_generation,
        }
        if extra_fields:
            normalized_extra = normalize_json(dict(extra_fields))
            assert isinstance(normalized_extra, dict)
            payload.update(normalized_extra)
        return EventDraft(
            event_id=f"policy:{evaluation.decision_id}",
            type="policy.decision",
            payload=payload,
            branch_id=evaluation.branch_id,
            target_url=evaluation.target_url,
            actor=dict(evaluation.actor),
            refs=(evaluation.subject_ref,) if evaluation.subject_ref else (),
        )


def plan_obligations(
    ledger: ObligationLedger, evaluations: Sequence[HookEvaluation], *,
    task_id: str, actor: Mapping[str, JsonValue],
) -> tuple[dict[str, tuple[str, ...]], list[EventDraft]]:
    """为一批 allow 的钩子结果规划义务声明/排入草稿；同 dedup_key 语义冲突抛出 ObligationConflictError。"""
    ids_by_decision: dict[str, tuple[str, ...]] = {}
    drafts: list[EventDraft] = []
    for evaluation in evaluations:
        if not evaluation.result.obligations:
            continue
        ids, planned = ledger.plan_declarations(
            evaluation.result.obligations, task_id=task_id,
            decision_id=evaluation.decision_id,
            branch_id=evaluation.branch_id,
            actor=dict(actor),
        )
        ids_by_decision[evaluation.decision_id] = ids
        drafts.extend(planned)
    return ids_by_decision, drafts


__all__ = ["ArrangementPolicy", "HookEvaluation", "denied_evaluation", "plan_obligations"]
