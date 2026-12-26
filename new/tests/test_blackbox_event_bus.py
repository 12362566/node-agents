"""事件总线：订阅、派发顺序、等待意见、错误记录与数据校验。"""
from __future__ import annotations

from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest

from events import Event, EventBus, EventType, EventTypes, Verdict


def test_subscribe_requires_registered_type_and_returns_handler() -> None:
    bus = EventBus()

    def handler(event: Event) -> None:
        return None

    assert bus.subscribe(handler, EventTypes.NODE_STARTED) is handler
    with pytest.raises(KeyError):
        bus.subscribe(handler, EventType("notes.unknown"))


def test_priority_then_registration_order() -> None:
    bus = EventBus()
    seen: list[str] = []

    def low_first(event: Event) -> None:
        seen.append("low-1")

    def high(event: Event) -> None:
        seen.append("high")

    def low_second(event: Event) -> None:
        seen.append("low-2")

    bus.subscribe(low_first, EventTypes.NODE_STARTED)
    bus.subscribe(high, EventTypes.NODE_STARTED, priority=10)
    bus.subscribe(low_second, EventTypes.NODE_STARTED)
    bus.publish(Event(EventTypes.NODE_STARTED, {"task_id": uuid4(), "node_id": uuid4()}))
    assert seen == ["high", "low-1", "low-2"]


def test_only_waiting_handlers_contribute_verdicts() -> None:
    bus = EventBus()
    payload = {"task_id": uuid4(), "node_id": uuid4(), "condition": "c", "reason": "r", "source": {}}

    def not_waiting(event: Event) -> Verdict:
        return Verdict.ABORT

    def waiting(event: Event) -> Verdict:
        return Verdict.PAUSE

    bus.subscribe(not_waiting, EventTypes.GATE_TRIGGERED)
    bus.subscribe(waiting, EventTypes.GATE_TRIGGERED, wait=True)
    assert bus.publish(Event(EventTypes.GATE_TRIGGERED, payload)) is Verdict.PAUSE

    strict = EventBus()

    def pause(event: Event) -> Verdict:
        return Verdict.PAUSE

    def abort(event: Event) -> Verdict:
        return Verdict.ABORT

    strict.subscribe(pause, EventTypes.GATE_TRIGGERED, wait=True)
    strict.subscribe(abort, EventTypes.GATE_TRIGGERED, wait=True)
    assert strict.publish(Event(EventTypes.GATE_TRIGGERED, payload)) is Verdict.ABORT


def test_handler_errors_are_recorded_and_processing_continues() -> None:
    bus = EventBus()
    called: list[str] = []

    def boom(event: Event) -> None:
        raise RuntimeError("boom")

    def after(event: Event) -> None:
        called.append("after")

    bus.subscribe(boom, EventTypes.NODE_STARTED)
    bus.subscribe(after, EventTypes.NODE_STARTED)
    assert bus.publish(Event(EventTypes.NODE_STARTED, {"task_id": uuid4(), "node_id": uuid4()})) is Verdict.CONTINUE
    assert called == ["after"]
    errors = bus.take_errors()
    assert len(errors) == 1 and isinstance(errors[0][1], RuntimeError)
    assert bus.take_errors() == []


def test_publish_rejects_missing_contract_fields() -> None:
    bus = EventBus()
    with pytest.raises(ValueError) as error:
        bus.publish(Event(EventTypes.NODE_STARTED, {}))
    message = str(error.value)
    assert "node.started" in message and "task_id" in message and "node_id" in message


def test_handlers_for_unsubscribe_and_has_waiters() -> None:
    bus = EventBus()

    def first(event: Event) -> None:
        return None

    def second(event: Event) -> None:
        return None

    bus.subscribe(first, EventTypes.LLM_FINISHED)
    bus.subscribe(second, EventTypes.LLM_FINISHED, wait=True)
    event = Event(EventTypes.LLM_FINISHED, {"task_id": uuid4()})
    assert bus.handlers_for(event) == [first, second]
    assert bus.has_waiters(event) is True
    bus.unsubscribe(second)
    assert bus.handlers_for(event) == [first] and bus.has_waiters(event) is False
    bus.unsubscribe(second)


def test_event_repr_names_type_without_data() -> None:
    task_id, node_id = uuid4(), uuid4()
    text = repr(Event(EventTypes.GATE_TRIGGERED, {"secret": "do-not-show"}, task_id=task_id, node_id=node_id))
    assert "gate.triggered" in text and str(task_id) in text and "do-not-show" not in text


def test_agent_event_adapter_passes_type_and_data(tmp_path: Path) -> None:
    from agent.agent import Agent
    from fixtures.node_examples import TextNode
    from config import Config
    from llm import LLMClient, Model
    from llm.tools.registry import ToolRegistry

    agent = Agent(
        llm=LLMClient(Model("example-model", "http://example.invalid/v1")),
        tools=ToolRegistry(),
        first_node=TextNode,
        save_dir=tmp_path,
        config=Config(),
    )
    seen: list[tuple[EventType, Any]] = []

    @agent.event(type=[EventTypes.NODE_FINISHED, EventTypes.LLM_FINISHED], wait=True)
    def on_node(event_type: EventType, data: Any) -> Verdict:
        seen.append((event_type, data))
        return Verdict.PAUSE

    result = agent.bus.publish(
        Event(EventTypes.NODE_FINISHED, {"task_id": uuid4(), "node_id": uuid4(), "status": "finished"}),
    )
    assert result is Verdict.PAUSE
    assert seen[0][0] is EventTypes.NODE_FINISHED
    raw: Any = ["node.finished"]
    with pytest.raises(TypeError, match="EventType"):
        agent.event(type=raw)
