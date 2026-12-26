"""证据记录：构造校验、来源与敏感级别检查、摘要核对，全部离线。"""
from __future__ import annotations

import hashlib
from dataclasses import FrozenInstanceError, replace
from datetime import UTC, datetime
from uuid import uuid4

import pytest

from agent_ext.evidence.types import EvidenceRecord, Provenance, ProvenanceKind, Sensitivity
from agent_ext.evidence.validate import compute_digest, digest_matches, validate_evidence


def _provenance(kind: ProvenanceKind = ProvenanceKind.MANUAL_ENTRY, locator: str = "manual-1") -> Provenance:
    return Provenance(kind, locator, datetime(2026, 12, 14, 9, 30, tzinfo=UTC), "analyst")


def _record(
    *,
    summary: str = "摘要",
    kind: ProvenanceKind = ProvenanceKind.MANUAL_ENTRY,
    sensitivity: Sensitivity = Sensitivity.PUBLIC,
    contains_personal_data: bool = False,
    content_digest: str | None = None,
) -> EvidenceRecord:
    return EvidenceRecord(
        evidence_id=uuid4(),
        task_id=uuid4(),
        title="示例证据",
        summary=summary,
        provenance=_provenance(kind),
        sensitivity=sensitivity,
        contains_personal_data=contains_personal_data,
        content_digest=content_digest,
    )


def test_manual_record_has_no_issues() -> None:
    assert validate_evidence(_record()) == []


def test_personal_data_must_be_restricted() -> None:
    issues = validate_evidence(_record(contains_personal_data=True))
    assert [(issue.field, issue.code, issue.message) for issue in issues] == [
        ("sensitivity", "personal_data_unmarked", "含个人数据的证据没有标为受限级别"),
    ]
    assert validate_evidence(_record(contains_personal_data=True, sensitivity=Sensitivity.RESTRICTED)) == []


def test_artifact_and_imported_records_need_digest() -> None:
    for kind in (ProvenanceKind.PROVIDED_ARTIFACT, ProvenanceKind.IMPORTED_RECORD):
        issues = validate_evidence(_record(kind=kind))
        assert [(issue.field, issue.code) for issue in issues] == [("content_digest", "digest_required")]
        assert validate_evidence(_record(kind=kind, content_digest=compute_digest(b"abc"))) == []


def test_empty_summary_is_reported_without_repeating_content() -> None:
    secret = "不应出现在问题里"
    issues = validate_evidence(_record(summary="   "))
    assert [(issue.field, issue.code, issue.message) for issue in issues] == [
        ("summary", "summary_empty", "证据摘要为空"),
    ]
    assert secret not in issues[0].message


def test_multiple_issues_keep_declared_order() -> None:
    issues = validate_evidence(
        _record(summary=" ", kind=ProvenanceKind.PROVIDED_ARTIFACT, contains_personal_data=True),
    )
    assert [issue.code for issue in issues] == ["summary_empty", "personal_data_unmarked", "digest_required"]


def test_digest_helpers_use_sha256_of_provided_bytes() -> None:
    assert compute_digest(b"abc") == hashlib.sha256(b"abc").hexdigest()
    record = _record(kind=ProvenanceKind.PROVIDED_ARTIFACT, content_digest=compute_digest(b"abc"))
    assert digest_matches(record, b"abc") is True
    assert digest_matches(record, b"abd") is False
    assert digest_matches(_record(), b"abc") is False
    with pytest.raises(TypeError, match="bytes"):
        compute_digest("abc")  # pyright: ignore[reportArgumentType]


def test_construction_rejects_naive_time_and_out_of_range_values() -> None:
    with pytest.raises(ValueError, match="provenance.locator"):
        Provenance(ProvenanceKind.MANUAL_ENTRY, "", datetime(2026, 12, 14, tzinfo=UTC), "analyst")
    with pytest.raises(ValueError, match="provenance.captured_at"):
        Provenance(ProvenanceKind.MANUAL_ENTRY, "manual-1", datetime(2026, 12, 14), "analyst")
    with pytest.raises(ValueError, match="content_digest"):
        replace(_record(), content_digest="ABC")
    with pytest.raises(ValueError, match="title"):
        replace(_record(), title="")
    with pytest.raises(ValueError, match="stage_label"):
        replace(_record(), stage_label="x" * 65)
    with pytest.raises(TypeError, match="contains_personal_data"):
        replace(_record(), contains_personal_data="yes")


def test_record_is_frozen_and_keeps_reviewed_fields() -> None:
    record = _record(contains_personal_data=True, sensitivity=Sensitivity.RESTRICTED)
    assert record.contains_personal_data is True and record.sensitivity is Sensitivity.RESTRICTED
    with pytest.raises(FrozenInstanceError):
        record.title = "改写"  # pyright: ignore[reportAttributeAccessIssue]

