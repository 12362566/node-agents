"""审查记录与台账：理由、问题依据、最新结论与跨记录检查，全部离线。"""
from __future__ import annotations

from datetime import UTC, datetime
from uuid import UUID, uuid4

import pytest

from agent_ext.evidence.types import EvidenceRecord, Provenance, ProvenanceKind, Sensitivity
from agent_ext.review.ledger import ReviewLedger, validate_review
from agent_ext.review.roles import data_quality_reviewer, reviewer
from agent_ext.review.types import ReviewDecision, ReviewRecord, ReviewerKind


def _evidence(captured_at: datetime | None = None) -> EvidenceRecord:
    moment = captured_at if captured_at is not None else datetime(2026, 12, 14, 10, 0, tzinfo=UTC)
    return EvidenceRecord(
        evidence_id=uuid4(),
        task_id=uuid4(),
        title="示例证据",
        summary="摘要",
        provenance=Provenance(ProvenanceKind.MANUAL_ENTRY, "manual-1", moment, "analyst"),
        sensitivity=Sensitivity.PUBLIC,
    )


def _review(
    evidence_id: UUID,
    *,
    decision: ReviewDecision = ReviewDecision.ACCEPTED,
    decided_at: datetime | None = None,
    rationale: str = "已经核对来源和摘要",
    finding_refs: tuple[str, ...] = (),
    reviewer: str = "analyst",
    reviewer_kind: ReviewerKind = ReviewerKind.HUMAN,
) -> ReviewRecord:
    moment = decided_at if decided_at is not None else datetime(2026, 12, 14, 10, 0, tzinfo=UTC)
    return ReviewRecord(
        review_id=uuid4(),
        evidence_id=evidence_id,
        reviewer=reviewer,
        reviewer_kind=reviewer_kind,
        decision=decision,
        decided_at=moment,
        rationale=rationale,
        finding_refs=finding_refs,
    )


def test_validate_review_requires_rationale() -> None:
    record = _review(uuid4(), rationale="")
    issues = validate_review(record)
    assert [(issue.code, issue.review_id) for issue in issues] == [("rationale_missing", record.review_id)]
    assert issues[0].message == "审查结论缺少审查理由"
    assert validate_review(_review(uuid4())) == []


def test_negative_decisions_require_finding_refs() -> None:
    for decision in (ReviewDecision.CHANGES_REQUESTED, ReviewDecision.REJECTED):
        issues = validate_review(_review(uuid4(), decision=decision))
        assert [issue.code for issue in issues] == ["finding_refs_missing"]
    assert validate_review(_review(uuid4(), decision=ReviewDecision.CHANGES_REQUESTED, finding_refs=("F-1",))) == []
    assert validate_review(_review(uuid4(), decision=ReviewDecision.ACCEPTED)) == []


def test_ledger_latest_picks_unique_newest_record() -> None:
    evidence_id = uuid4()
    early = _review(evidence_id, decided_at=datetime(2026, 12, 14, 10, 0, tzinfo=UTC))
    late = _review(
        evidence_id,
        decision=ReviewDecision.CHANGES_REQUESTED,
        decided_at=datetime(2026, 12, 14, 11, 0, tzinfo=UTC),
        finding_refs=("F-2",),
    )
    ledger = ReviewLedger([late, early])
    assert ledger.latest(evidence_id) is late
    assert ledger.for_evidence(evidence_id) == (late, early)
    assert ledger.issues() == []


def test_ledger_latest_is_none_when_newest_time_ties() -> None:
    evidence_id = uuid4()
    moment = datetime(2026, 12, 14, 10, 0, tzinfo=UTC)
    first = _review(evidence_id, decided_at=moment)
    second = _review(evidence_id, decided_at=moment)
    ledger = ReviewLedger([first, second])
    assert ledger.latest(evidence_id) is None
    assert [issue.code for issue in ledger.issues()] == ["latest_ambiguous"]


def test_ledger_reports_missing_review_and_review_before_capture() -> None:
    unreviewed = _evidence()
    reviewed = _evidence(captured_at=datetime(2026, 12, 14, 11, 0, tzinfo=UTC))
    early = _review(reviewed.evidence_id, decided_at=datetime(2026, 12, 14, 9, 0, tzinfo=UTC))
    ledger = ReviewLedger([early])
    issues = ledger.issues({unreviewed.evidence_id: unreviewed, reviewed.evidence_id: reviewed})
    assert [issue.code for issue in issues] == ["review_missing", "review_before_capture"]
    assert issues[0].evidence_id == unreviewed.evidence_id
    assert issues[1].review_id == early.review_id


def test_review_roles_declare_prompt_only() -> None:
    assert reviewer.plugins is None and reviewer.skills == ()
    assert data_quality_reviewer.plugins is None and data_quality_reviewer.skills == ()
    assert reviewer.prompt is not None and "不执行任何操作" in reviewer.prompt
    assert data_quality_reviewer.prompt is not None and "不执行任何操作" in data_quality_reviewer.prompt
    assert reviewer().plugin_classes() == []
    assert data_quality_reviewer().plugin_classes() == []


def test_construction_rejects_naive_time_and_out_of_range_values() -> None:
    with pytest.raises(ValueError, match="reviewer"):
        _review(uuid4(), reviewer="")
    with pytest.raises(ValueError, match="decided_at"):
        _review(uuid4(), decided_at=datetime(2026, 12, 14, 10, 0))
    with pytest.raises(ValueError, match="finding_refs"):
        _review(uuid4(), decision=ReviewDecision.CHANGES_REQUESTED, finding_refs=("",))
    with pytest.raises(ValueError, match="rationale"):
        _review(uuid4(), rationale="x" * 2001)
    with pytest.raises(TypeError, match="decision"):
        _review(uuid4(), decision="accepted")  # pyright: ignore[reportArgumentType]

