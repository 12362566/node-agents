"""四个只读数据门控：只检查已经提供的数据映射，不抛异常、不驱动执行。"""
from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from agent.arrange.gates import GateCondition, GateSource, GateWatch, HintMode, event
from agent_ext.events import EVIDENCE_RECORDED, EVIDENCE_REVIEWED

#: 必须记录问题依据的结论。
#: 与审查记录使用同一组取值，避免两处各写一份。
_NEGATIVE_DECISIONS = ("changes_requested", "rejected")


def _present(value: object) -> bool:
    if value is None:
        return False
    return bool(str(value).strip())


def _payload_mapping(source: GateSource) -> Mapping[str, Any] | None:
    payload = source.payload
    if not isinstance(payload, Mapping):
        return None
    return payload


def _record_mapping(source: GateSource) -> Mapping[str, Any] | None:
    payload = _payload_mapping(source)
    if payload is None:
        return None
    record = payload.get("record")
    return record if isinstance(record, Mapping) else None


def _review_mapping(source: GateSource) -> Mapping[str, Any] | None:
    payload = _payload_mapping(source)
    if payload is None:
        return None
    review = payload.get("review")
    return review if isinstance(review, Mapping) else None


class ProvenanceMissing(GateCondition):
    """证据缺少来源定位、记录时间或记录人。"""

    hint_mode = HintMode.MOUNT

    def watch(self) -> Sequence[GateWatch]:
        return [event(EVIDENCE_RECORDED)]

    def check(self, source: GateSource) -> bool:
        record = _record_mapping(source)
        if record is None:
            return True
        provenance = record.get("provenance")
        if not isinstance(provenance, Mapping):
            return True
        return not all(_present(provenance.get(key)) for key in ("locator", "captured_at", "observer"))

    def reason(self, source: GateSource) -> str:
        return "证据缺少完整的来源记录"

    def prompt(self, source: GateSource) -> str:
        return "这条证据的来源不完整。请补充来源定位、记录时间和记录人后重新提交；在此之前不要把这条证据当作结论依据。"


class PersonalDataUnmarked(GateCondition):
    """含个人数据的记录没有标为受限级别。"""

    hint_mode = HintMode.MOUNT

    def watch(self) -> Sequence[GateWatch]:
        return [event(EVIDENCE_RECORDED)]

    def check(self, source: GateSource) -> bool:
        record = _record_mapping(source)
        if record is None:
            return False
        return record.get("contains_personal_data") is True and record.get("sensitivity") != "restricted"

    def reason(self, source: GateSource) -> str:
        return "含个人数据的证据没有标为受限级别"

    def prompt(self, source: GateSource) -> str:
        return "这条证据包含个人数据，必须标为受限级别；在对外说明中只保留必要的字段，不展开具体内容。"


class DigestMismatch(GateCondition):
    """记录声明的摘要与实际内容不一致。"""

    hint_mode = HintMode.IO

    def watch(self) -> Sequence[GateWatch]:
        return [event(EVIDENCE_RECORDED)]

    def check(self, source: GateSource) -> bool:
        payload = _payload_mapping(source)
        return payload is not None and payload.get("digest_status") == "mismatch"

    def reason(self, source: GateSource) -> str:
        return "证据内容与登记的摘要不一致"

    def prompt(self, source: GateSource) -> str:
        return "证据内容与登记的摘要不一致，请重新核对提供的数据后再提交。"


class ReviewFindingsMissing(GateCondition):
    """需要修改或拒绝的审查结论没有记录问题依据。"""

    hint_mode = HintMode.MOUNT

    def watch(self) -> Sequence[GateWatch]:
        return [event(EVIDENCE_REVIEWED)]

    def check(self, source: GateSource) -> bool:
        review = _review_mapping(source)
        if review is None:
            return True
        if review.get("decision") not in _NEGATIVE_DECISIONS:
            return False
        return not review.get("finding_refs")

    def reason(self, source: GateSource) -> str:
        return "审查结论缺少问题依据"

    def prompt(self, source: GateSource) -> str:
        return "这次审查给出了需要修改或拒绝的结论，但没有记录问题依据；请补充具体问题后再提交结论。"
