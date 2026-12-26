"""证据数据：记录类型、构造校验与离线检查。"""
from agent_ext.evidence.types import (
    MAX_LOCATOR,
    MAX_OBSERVER,
    MAX_STAGE_LABEL,
    MAX_SUMMARY,
    MAX_TITLE,
    EvidenceIssue,
    EvidenceRecord,
    Provenance,
    ProvenanceKind,
    Sensitivity,
)
from agent_ext.evidence.validate import compute_digest, digest_matches, validate_evidence

__all__ = [
    "MAX_LOCATOR",
    "MAX_OBSERVER",
    "MAX_STAGE_LABEL",
    "MAX_SUMMARY",
    "MAX_TITLE",
    "EvidenceIssue",
    "EvidenceRecord",
    "Provenance",
    "ProvenanceKind",
    "Sensitivity",
    "compute_digest",
    "digest_matches",
    "validate_evidence",
]
