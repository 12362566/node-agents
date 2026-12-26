"""数据门控：只返回问题记录，不发布事件、不产生意见。"""
from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime
from uuid import uuid4

from agent.arrange.gate_conditions import GateRegistry
from agent.arrange.gates import GateNotice, GateSource, HintMode, SourceKind
from agent.role.registry import RoleRegistry
from events import EventContracts, EventType, Verdict
from agent_ext.events import EVIDENCE_RECORDED, EVIDENCE_REVIEWED
from agent_ext.gates.data_gates import (
    DigestMismatch,
    PersonalDataUnmarked,
    ProvenanceMissing,
    ReviewFindingsMissing,
)
from agent_ext.gates.evaluate import evaluate
from agent_ext.registration import register_contracts, register_gates, register_roles


def _source(event_type: EventType, payload: Mapping[str, object]) -> GateSource:
    return GateSource(
        SourceKind.EVENT,
        event_type,
        uuid4(),
        None,
        payload,
        datetime(2026, 12, 14, 10, 0, tzinfo=UTC),
    )


def _record_payload(**overrides: object) -> dict[str, object]:
    record: dict[str, object] = {
        "title": "示例证据",
        "provenance": {
            "kind": "manual_entry",
            "locator": "manual-1",
            "captured_at": "2026-12-14T09:30:00+00:00",
            "observer": "analyst",
        },
        "sensitivity": "public",
        "contains_personal_data": False,
    }
    record.update(overrides)
    return record


def test_missing_provenance_returns_notice_only() -> None:
    registry = GateRegistry()
    registry.register(ProvenanceMissing())
    source = _source(EVIDENCE_RECORDED, {"record": {"title": "示例证据"}, "digest_status": "unchecked"})
    notices = evaluate(registry, source)
    assert isinstance(notices, tuple) and len(notices) == 1
    notice = notices[0]
    assert isinstance(notice, GateNotice)
    assert notice.condition == "ProvenanceMissing"
    assert notice.reason == "证据缺少完整的来源记录"
    assert notice.hint_mode is HintMode.MOUNT
    assert notice.source is source and notice.prompt
    assert not isinstance(notices, Verdict)


def test_valid_record_triggers_nothing() -> None:
    registry = GateRegistry()
    registry.register(ProvenanceMissing())
    registry.register(PersonalDataUnmarked())
    source = _source(EVIDENCE_RECORDED, {"record": _record_payload(), "digest_status": "match"})
    assert evaluate(registry, source) == ()


def test_personal_data_gate_requires_restricted_marking() -> None:
    registry = GateRegistry()
    registry.register(PersonalDataUnmarked())
    unmarked = _source(
        EVIDENCE_RECORDED,
        {"record": _record_payload(contains_personal_data=True, sensitivity="public")},
    )
    notices = evaluate(registry, unmarked)
    assert [notice.condition for notice in notices] == ["PersonalDataUnmarked"]
    assert notices[0].reason == "含个人数据的证据没有标为受限级别"
    marked = _source(
        EVIDENCE_RECORDED,
        {"record": _record_payload(contains_personal_data=True, sensitivity="restricted")},
    )
    assert evaluate(registry, marked) == ()


def test_digest_mismatch_gate_only_reads_declared_status() -> None:
    registry = GateRegistry()
    registry.register(DigestMismatch())
    mismatch = _source(EVIDENCE_RECORDED, {"record": _record_payload(), "digest_status": "mismatch"})
    notices = evaluate(registry, mismatch)
    assert [notice.condition for notice in notices] == ["DigestMismatch"]
    assert notices[0].reason == "证据内容与登记的摘要不一致"
    assert evaluate(registry, _source(EVIDENCE_RECORDED, {"record": _record_payload(), "digest_status": "match"})) == ()


def test_review_findings_gate_requires_refs_for_negative_decision() -> None:
    registry = GateRegistry()
    registry.register(ReviewFindingsMissing())
    rejected = {"review": {"decision": "rejected", "finding_refs": []}}
    notices = evaluate(registry, _source(EVIDENCE_REVIEWED, rejected))
    assert [notice.condition for notice in notices] == ["ReviewFindingsMissing"]
    assert notices[0].reason == "审查结论缺少问题依据"
    assert evaluate(registry, _source(EVIDENCE_REVIEWED, {"review": {"decision": "rejected", "finding_refs": ["F-1"]}})) == ()
    assert evaluate(registry, _source(EVIDENCE_REVIEWED, {"review": {"decision": "accepted", "finding_refs": []}})) == ()


def test_malformed_payload_is_treated_as_problem() -> None:
    registry = GateRegistry()
    registry.register(ProvenanceMissing())
    assert len(evaluate(registry, _source(EVIDENCE_RECORDED, {}))) == 1
    review_gate = GateRegistry()
    review_gate.register(ReviewFindingsMissing())
    assert len(evaluate(review_gate, _source(EVIDENCE_REVIEWED, {}))) == 1


def test_registration_registers_contracts_roles_and_gates() -> None:
    contracts = EventContracts()
    assert register_contracts(contracts) is None
    assert contracts.get(EVIDENCE_RECORDED).required_fields == (
        "task_id",
        "evidence_id",
        "record",
        "digest_status",
    )
    role_registry = RoleRegistry(lambda plugin_cls: False)
    assert register_roles(role_registry) == ["data_quality_reviewer", "reviewer"]
    assert role_registry.get("reviewer").prompt is not None
    gate_registry = GateRegistry()
    assert register_gates(gate_registry) == [
        "DigestMismatch",
        "PersonalDataUnmarked",
        "ProvenanceMissing",
        "ReviewFindingsMissing",
    ]
    assert len(gate_registry.matching(_source(EVIDENCE_RECORDED, {"record": _record_payload()})) ) == 3
    assert len(gate_registry.matching(_source(EVIDENCE_REVIEWED, {"review": {}}))) == 1

