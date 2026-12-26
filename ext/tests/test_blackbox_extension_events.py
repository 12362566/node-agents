"""扩展事件契约：登记自定义类型并按声明顺序报告缺失字段。"""
from __future__ import annotations

from uuid import uuid4

import pytest

from events import Event, EventContracts
from agent_ext.events import EVIDENCE_RECORDED, EVIDENCE_REVIEWED, EXTENSION_CONTRACTS, register_contracts


def test_register_contracts_reports_missing_fields_in_declared_order() -> None:
    contracts = EventContracts()
    register_contracts(contracts)
    event = Event(EVIDENCE_RECORDED, data={"task_id": uuid4()})
    assert contracts.validate(event) == ["evidence_id", "record", "digest_status"]
    complete = Event(
        EVIDENCE_RECORDED,
        data={"task_id": uuid4(), "evidence_id": uuid4(), "record": {}, "digest_status": "unchecked"},
    )
    assert contracts.validate(complete) == []
    review = Event(EVIDENCE_REVIEWED, data={"task_id": uuid4(), "evidence_id": uuid4()})
    assert contracts.validate(review) == ["review"]
    assert contracts.get(EVIDENCE_RECORDED).required_fields == (
        "task_id",
        "evidence_id",
        "record",
        "digest_status",
    )
    assert EVIDENCE_RECORDED in contracts.types() and EVIDENCE_REVIEWED in contracts.types()


def test_non_mapping_data_reports_all_required_fields() -> None:
    contracts = EventContracts()
    register_contracts(contracts)
    assert contracts.validate(Event(EVIDENCE_RECORDED, data=None)) == [
        "task_id",
        "evidence_id",
        "record",
        "digest_status",
    ]


def test_register_contracts_is_not_silently_idempotent() -> None:
    contracts = EventContracts()
    register_contracts(contracts)
    with pytest.raises(ValueError) as error:
        register_contracts(contracts)
    assert "evidence.recorded" in str(error.value)


def test_extension_contracts_cover_both_event_types_once() -> None:
    assert [contract.type for contract in EXTENSION_CONTRACTS] == [EVIDENCE_RECORDED, EVIDENCE_REVIEWED]

