"""证据记录的数据类型；构造时只检查类型与格式，不做业务判定。"""
from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from uuid import UUID

from agent_ext._checks import require_aware_time, require_text, require_uuid

#: 来源定位的最大长度。
MAX_LOCATOR = 512
#: 记录人的最大长度。
MAX_OBSERVER = 128
#: 标题的最大长度。
MAX_TITLE = 200
#: 摘要的最大长度。
MAX_SUMMARY = 2000
#: 人工阶段标注的最大长度。标注只用于归档，不参与节点或执行选择。
MAX_STAGE_LABEL = 64

_DIGEST = re.compile(r"[0-9a-f]{64}")


class ProvenanceKind(StrEnum):
    """证据是怎么来的：人工录入、提供的文件、导入的记录。"""

    MANUAL_ENTRY = "manual_entry"
    PROVIDED_ARTIFACT = "provided_artifact"
    IMPORTED_RECORD = "imported_record"


class Sensitivity(StrEnum):
    """证据的敏感级别；含个人数据的记录必须标为受限。"""

    PUBLIC = "public"
    INTERNAL = "internal"
    RESTRICTED = "restricted"


@dataclass(frozen=True)
class Provenance:
    """一条证据的来源：怎么获得、从哪里获得、什么时候、由谁记录。"""

    kind: ProvenanceKind
    locator: str
    captured_at: datetime
    observer: str

    def __post_init__(self) -> None:
        if not isinstance(self.kind, ProvenanceKind):
            raise TypeError("provenance.kind 必须是 ProvenanceKind")
        require_text(self.locator, "provenance.locator", MAX_LOCATOR)
        require_aware_time(self.captured_at, "provenance.captured_at")
        require_text(self.observer, "provenance.observer", MAX_OBSERVER)


@dataclass(frozen=True)
class EvidenceRecord:
    """一条已经提供的证据记录；不表示任何结论，也不触发任何动作。"""

    evidence_id: UUID
    task_id: UUID
    title: str
    summary: str
    provenance: Provenance
    sensitivity: Sensitivity
    stage_label: str = ""
    contains_personal_data: bool = False
    content_digest: str | None = None

    def __post_init__(self) -> None:
        require_uuid(self.evidence_id, "evidence_id")
        require_uuid(self.task_id, "task_id")
        require_text(self.title, "title", MAX_TITLE)
        require_text(self.summary, "summary", MAX_SUMMARY, allow_empty=True)
        if not isinstance(self.provenance, Provenance):
            raise TypeError("provenance 必须是 Provenance")
        if not isinstance(self.sensitivity, Sensitivity):
            raise TypeError("sensitivity 必须是 Sensitivity")
        require_text(self.stage_label, "stage_label", MAX_STAGE_LABEL, allow_empty=True)
        if not isinstance(self.contains_personal_data, bool):
            raise TypeError("contains_personal_data 必须是 bool")
        if self.content_digest is not None:
            if not isinstance(self.content_digest, str):
                raise TypeError("content_digest 必须是字符串或 None")
            if _DIGEST.fullmatch(self.content_digest) is None:
                raise ValueError("content_digest 必须是 64 位小写十六进制")


@dataclass(frozen=True)
class EvidenceIssue:
    """一条离线校验发现的问题；只描述字段和原因，不回显字段值。"""

    field: str
    code: str
    message: str
