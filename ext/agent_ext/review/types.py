"""审查记录的数据类型；只描述人工或规则检查的结论，不执行动作。"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from uuid import UUID

from agent_ext._checks import require_aware_time, require_text, require_uuid

#: 审查人的最大长度。
MAX_REVIEWER = 128
#: 审查理由的最大长度。
MAX_RATIONALE = 2000
#: 单条问题依据的最大长度。
MAX_FINDING_REF = 512


class ReviewDecision(StrEnum):
    """审查结论：接受、要求修改、拒绝。"""

    ACCEPTED = "accepted"
    CHANGES_REQUESTED = "changes_requested"
    REJECTED = "rejected"


class ReviewerKind(StrEnum):
    """审查的来源：人工，或离线规则检查。"""

    HUMAN = "human"
    RULE_CHECK = "rule_check"


@dataclass(frozen=True)
class ReviewRecord:
    """一次审查的记录；不触发任何动作，也不改变证据本身。"""

    review_id: UUID
    evidence_id: UUID
    reviewer: str
    reviewer_kind: ReviewerKind
    decision: ReviewDecision
    decided_at: datetime
    rationale: str = ""
    finding_refs: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        require_uuid(self.review_id, "review_id")
        require_uuid(self.evidence_id, "evidence_id")
        require_text(self.reviewer, "reviewer", MAX_REVIEWER)
        if not isinstance(self.reviewer_kind, ReviewerKind):
            raise TypeError("reviewer_kind 必须是 ReviewerKind")
        if not isinstance(self.decision, ReviewDecision):
            raise TypeError("decision 必须是 ReviewDecision")
        require_aware_time(self.decided_at, "decided_at")
        require_text(self.rationale, "rationale", MAX_RATIONALE, allow_empty=True)
        if not isinstance(self.finding_refs, tuple):
            raise TypeError("finding_refs 必须是元组")
        for reference in self.finding_refs:
            require_text(reference, "finding_refs", MAX_FINDING_REF)


@dataclass(frozen=True)
class ReviewIssue:
    """一条审查记录或台账的问题；只描述原因，不回显记录内容。"""

    code: str
    message: str
    evidence_id: UUID | None = None
    review_id: UUID | None = None
