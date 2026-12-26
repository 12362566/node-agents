"""事件类型与回调动作的公开对象合同。"""

from datetime import UTC, datetime
from typing import Any
from uuid import uuid4

import pytest

from events import Event, EventBus, EventContract, EventContracts, EventType, EventTypes, Verdict, merge_verdicts


def test_event_actions_ignore_strings_but_keep_valid_verdicts() -> None:
    assert merge_verdicts(["pause", "abort", Verdict.PAUSE.value, None]) is Verdict.CONTINUE
    assert merge_verdicts(["abort", Verdict.PAUSE]) is Verdict.PAUSE
    assert merge_verdicts([Verdict.PAUSE, Verdict.ABORT]) is Verdict.ABORT


def test_event_and_contract_reject_string_types() -> None:
    raw: Any = "notes.ready"
    with pytest.raises(TypeError, match="EventType"):
        Event(raw)
    with pytest.raises(TypeError, match="EventType"):
        EventContract(raw)
    with pytest.raises(TypeError, match="EventType"):
        EventContracts().get(raw)


@pytest.mark.parametrize("selection", ["notes.ready", "", ["notes.ready"]])
def test_bus_rejects_strings_in_subscription(selection: Any) -> None:
    bus = EventBus()

    def on_event(event: Event) -> None:
        return None

    with pytest.raises(TypeError, match="EventType"):
        bus.subscribe(on_event, selection)


def test_contract_registry_keeps_builtin_and_custom_type_objects() -> None:
    from events import EventType, EventTypes
    from llm.usage import UsageRecorder

    registry = EventContracts()
    builtin = EventTypes.LLM_USAGE
    assert Event(builtin).type is builtin
    assert UsageRecorder.EVENT_TYPE is builtin
    assert registry.get(builtin).type is builtin
    assert all(isinstance(entry, EventType) for entry in registry.types())

    custom = EventType("notes.ready")
    contract = EventContract(custom, ("text",))
    registry.register(contract)
    assert registry.get(EventType("notes.ready")) is contract
    with pytest.raises(ValueError):
        registry.register(EventContract(EventType("notes.ready")))


def test_gate_event_sources_reject_strings_but_keep_tool_names() -> None:
    from agent.arrange.gates import GateSource, SourceKind, event, tool
    from events import EventTypes

    raw: Any = "notes.ready"
    with pytest.raises(TypeError, match="EventType"):
        event(raw)
    with pytest.raises(TypeError, match="EventType"):
        GateSource(SourceKind.EVENT, raw, uuid4(), None, {}, datetime.now(UTC))
    assert tool("read_note").name == "read_note"

    event_type = EventTypes.NODE_FINISHED
    assert event(event_type).name is event_type
    assert GateSource(SourceKind.EVENT, event_type, uuid4(), None, {}, datetime.now(UTC)).name is event_type


def test_event_validation_checks_key_presence_in_contract_order() -> None:
    event_type = EventType("notes.ready")
    contracts = EventContracts((EventContract(event_type, ("title", "count", "visible", "error", "author")),))
    payload = {"count": 0, "visible": False, "error": None}
    assert contracts.validate(Event(event_type, payload)) == ["title", "author"]
    assert contracts.validate(Event(event_type, payload | {"title": "Note", "author": ""})) == []


@pytest.mark.parametrize("payload", [None, "task_id node_id", ["task_id", "node_id"]])
def test_event_validation_does_not_use_non_mapping_payload_or_envelope_ids(payload: object) -> None:
    event = Event(EventTypes.NODE_STARTED, payload, task_id=uuid4(), node_id=uuid4())
    assert EventContracts().validate(event) == ["task_id", "node_id"]


def test_event_validation_accepts_empty_contract_and_rejects_unknown_type() -> None:
    registered = EventType("notes.changed")
    contracts = EventContracts((EventContract(registered),))
    assert contracts.validate(Event(registered)) == []
    with pytest.raises(KeyError):
        contracts.validate(Event(EventType("notes.unknown")))


def test_node_paused_is_a_registered_event_data_contract() -> None:
    event_type = EventTypes.NODE_PAUSED
    contracts = EventContracts()
    assert event_type.name == "node.paused"
    assert contracts.get(event_type).required_fields == ("task_id", "node_id")
    assert contracts.validate(Event(event_type, {"task_id": uuid4(), "node_id": uuid4()})) == []

#: 模型调用事件必须携带的字段。订阅者只靠这些字段区分成功、失败与重试。
_LLM_COMMON = ("task_id", "request_id", "attempt")
_LLM_FINISHED_EXTRA = ("status", "error_type", "error_message", "status_code", "will_retry", "backoff_seconds")


def test_llm_events_require_request_id_attempt_and_outcome_fields() -> None:
    # 契约与实际载荷一致：发布时缺任何一个字段都会被总线拒绝。
    contracts = EventContracts()
    assert contracts.get(EventTypes.LLM_STARTED).required_fields == (
        "task_id", "request_id", "attempt", "max_attempts",
    )
    assert contracts.get(EventTypes.LLM_FINISHED).required_fields == _LLM_COMMON + _LLM_FINISHED_EXTRA
    assert contracts.get(EventTypes.LLM_USAGE).required_fields == _LLM_COMMON + (
        "prompt_tokens", "completion_tokens", "total_tokens",
    )
    for event_type in (EventTypes.LLM_STARTED, EventTypes.LLM_FINISHED, EventTypes.LLM_USAGE):
        bus = EventBus(contracts)
        with pytest.raises(ValueError, match="request_id"):
            bus.publish(Event(event_type, {"task_id": uuid4()}))


def test_llm_delta_contracts_require_correlation_node_and_text() -> None:
    bus = EventBus()
    for kind, name in ((EventTypes.LLM_REASONING_DELTA, "llm.reasoning.delta"),
                       (EventTypes.LLM_CONTENT_DELTA, "llm.content.delta")):
        assert kind.name == name
        data = {"task_id": uuid4(), "request_id": "r", "attempt": 1, "node_id": None, "delta": "片段"}
        assert bus.publish(Event(kind, data)) is Verdict.CONTINUE
        for missing in data:
            with pytest.raises(ValueError, match=missing):
                bus.publish(Event(kind, {key: value for key, value in data.items() if key != missing}))


def test_llm_finished_contract_rejects_payload_without_outcome() -> None:
    # 只带 task_id/request_id/attempt 的 finished 就是本次要消灭的形状：订阅者无从判断成败。
    contracts = EventContracts()
    partial = {"task_id": uuid4(), "request_id": "r", "attempt": 1}
    assert contracts.validate(Event(EventTypes.LLM_FINISHED, partial)) == list(_LLM_FINISHED_EXTRA)
    for status in ("succeeded", "failed"):
        complete = partial | {
            "status": status, "error_type": "", "error_message": "", "status_code": None,
            "will_retry": False, "backoff_seconds": None,
        }
        assert contracts.validate(Event(EventTypes.LLM_FINISHED, complete)) == []
