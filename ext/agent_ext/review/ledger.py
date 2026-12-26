"""审查台账：只读地保存审查记录，查询最新结论与跨记录问题。"""
from __future__ import annotations

from collections.abc import Iterable, Mapping
from uuid import UUID

from agent_ext.evidence.types import EvidenceRecord
from agent_ext.review.types import ReviewDecision, ReviewIssue, ReviewRecord

#: 必须记录问题依据的结论。
_NEGATIVE_DECISIONS = (ReviewDecision.CHANGES_REQUESTED, ReviewDecision.REJECTED)


def validate_review(record: ReviewRecord) -> list[ReviewIssue]:
    """检查一条审查记录自身是否完整；按固定顺序返回问题。"""
    issues: list[ReviewIssue] = []
    if not record.rationale.strip():
        issues.append(
            ReviewIssue(
                "rationale_missing",
                "审查结论缺少审查理由",
                evidence_id=record.evidence_id,
                review_id=record.review_id,
            ),
        )
    if record.decision in _NEGATIVE_DECISIONS and not record.finding_refs:
        issues.append(
            ReviewIssue(
                "finding_refs_missing",
                "需要修改或拒绝的结论必须记录问题依据",
                evidence_id=record.evidence_id,
                review_id=record.review_id,
            ),
        )
    return issues


class ReviewLedger:
    """按证据查询审查记录。不排序写入、不保存到磁盘、不触发任何动作。"""

    def __init__(self, reviews: Iterable[ReviewRecord]) -> None:
        self._reviews = tuple(reviews)

    def for_evidence(self, evidence_id: UUID) -> tuple[ReviewRecord, ...]:
        """某条证据的全部审查记录，保持传入顺序。"""
        return tuple(record for record in self._reviews if record.evidence_id == evidence_id)

    def latest(self, evidence_id: UUID) -> ReviewRecord | None:
        """最新时间唯一时返回该记录；没有记录或同一时间并列时返回 None。"""
        records = self.for_evidence(evidence_id)
        if not records:
            return None
        newest = max(record.decided_at for record in records)
        winners = [record for record in records if record.decided_at == newest]
        return winners[0] if len(winners) == 1 else None

    def issues(self, evidence: Mapping[UUID, EvidenceRecord] | None = None) -> list[ReviewIssue]:
        """跨记录检查：缺失审查、审查早于记录、最新结论并列。"""
        issues: list[ReviewIssue] = []
        if evidence is not None:
            for evidence_id in sorted(evidence, key=str):
                if not self.for_evidence(evidence_id):
                    issues.append(ReviewIssue("review_missing", "证据没有审查记录", evidence_id=evidence_id))
            for record in self._reviews:
                item = evidence.get(record.evidence_id)
                if item is not None and record.decided_at < item.provenance.captured_at:
                    issues.append(
                        ReviewIssue(
                            "review_before_capture",
                            "审查时间早于证据记录时间",
                            evidence_id=record.evidence_id,
                            review_id=record.review_id,
                        ),
                    )
        evidence_ids = sorted({record.evidence_id for record in self._reviews}, key=str)
        for evidence_id in evidence_ids:
            records = self.for_evidence(evidence_id)
            newest = max(record.decided_at for record in records)
            if sum(1 for record in records if record.decided_at == newest) > 1:
                issues.append(
                    ReviewIssue(
                        "latest_ambiguous",
                        "同一证据在同一时间有多条审查，最新结论无法确定",
                        evidence_id=evidence_id,
                    ),
                )
        return issues
