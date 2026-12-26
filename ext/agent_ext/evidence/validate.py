"""证据记录的离线校验与摘要核对；不做 I/O，也不判断业务结论。"""
from __future__ import annotations

import hashlib
import hmac

from agent_ext.evidence.types import EvidenceIssue, EvidenceRecord, ProvenanceKind, Sensitivity

#: 这类来源的证据必须登记内容摘要。
_DIGEST_REQUIRED_KINDS = (ProvenanceKind.PROVIDED_ARTIFACT, ProvenanceKind.IMPORTED_RECORD)


def validate_evidence(record: EvidenceRecord) -> list[EvidenceIssue]:
    """检查一条记录的数据质量，按固定顺序返回问题；没有问题时空列表。"""
    issues: list[EvidenceIssue] = []
    if not record.summary.strip():
        issues.append(EvidenceIssue("summary", "summary_empty", "证据摘要为空"))
    if record.contains_personal_data and record.sensitivity is not Sensitivity.RESTRICTED:
        issues.append(
            EvidenceIssue("sensitivity", "personal_data_unmarked", "含个人数据的证据没有标为受限级别"),
        )
    if record.provenance.kind in _DIGEST_REQUIRED_KINDS and record.content_digest is None:
        issues.append(EvidenceIssue("content_digest", "digest_required", "这类来源的证据必须登记内容摘要"))
    return issues


def compute_digest(content: bytes) -> str:
    """计算已提供内容的 SHA-256 摘要；content 必须是 bytes。"""
    if not isinstance(content, bytes):
        raise TypeError("证据内容必须是 bytes")
    return hashlib.sha256(content).hexdigest()


def digest_matches(record: EvidenceRecord, content: bytes) -> bool:
    """记录没有摘要或字节不匹配时返回 False。"""
    if record.content_digest is None:
        return False
    return hmac.compare_digest(record.content_digest, compute_digest(content))
