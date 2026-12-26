"""门控注册表：登记、按来源匹配与列出，不接入事件派发或工具拦截。"""
from __future__ import annotations

from datetime import UTC, datetime
from collections.abc import Mapping
from typing import Any
from uuid import uuid4

import pytest

from agent.arrange.gate_conditions import GateRegistry
from agent.arrange.gates import GateCondition, GateSource, SourceKind, event, tool
from events import EventType, EventTypes


class WatchesEvent(GateCondition):
    def watch(self):
        return [event(EventTypes.GATE_TRIGGERED)]

    def check(self, source: GateSource) -> bool:
        return True

    def reason(self, source: GateSource) -> str:
        return "示例原因"

    def prompt(self, source: GateSource) -> str:
        return "示例提示"


class WatchesTool(GateCondition):
    def watch(self):
        return [tool("example_tool")]

    def check(self, source: GateSource) -> bool:
        return True

    def reason(self, source: GateSource) -> str:
        return "示例原因"

    def prompt(self, source: GateSource) -> str:
        return "示例提示"


def _source(kind: SourceKind, name: EventType | str) -> GateSource:
    payload: Mapping[str, Any] = {}
    return GateSource(kind, name, uuid4(), None, payload, datetime(2026, 12, 14, tzinfo=UTC))


def test_registry_matches_only_declared_sources() -> None:
    registry = GateRegistry()
    event_condition = WatchesEvent()
    tool_condition = WatchesTool()
    assert registry.register(event_condition) is event_condition
    assert registry.register(tool_condition) is tool_condition
    assert registry.matching(_source(SourceKind.EVENT, EventTypes.GATE_TRIGGERED)) == [event_condition]
    assert registry.matching(_source(SourceKind.TOOL, "example_tool")) == [tool_condition]
    assert registry.matching(_source(SourceKind.TOOL, "other_tool")) == []
    assert registry.names() == ["WatchesEvent", "WatchesTool"]


def test_registry_keeps_registration_order_for_same_source() -> None:
    class Second(GateCondition):
        def watch(self):
            return [event(EventTypes.GATE_TRIGGERED)]

        def check(self, source: GateSource) -> bool:
            return True

        def reason(self, source: GateSource) -> str:
            return "原因"

        def prompt(self, source: GateSource) -> str:
            return "提示"

    registry = GateRegistry()
    first = WatchesEvent()
    second = Second()
    registry.register(first)
    registry.register(second)
    assert registry.matching(_source(SourceKind.EVENT, EventTypes.GATE_TRIGGERED)) == [first, second]


def test_registry_rejects_duplicate_names_and_non_conditions() -> None:
    registry = GateRegistry()
    registry.register(WatchesEvent())
    with pytest.raises(ValueError) as error:
        registry.register(WatchesEvent())
    assert "WatchesEvent" in str(error.value)
    with pytest.raises(TypeError):
        registry.register(object())  # pyright: ignore[reportArgumentType]
