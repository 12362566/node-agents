"""门控条件与触发信息：只声明判断、提示和事件依据的合同。"""
from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Any
from uuid import UUID

from agent.arrange.views import NodeView
from events.envelope import EventType, require_event_type


class SourceKind(StrEnum):
    EVENT = "event"
    TOOL = "tool"


class HintMode(StrEnum):
    MOUNT = "mount"
    IO = "io"
    BOTH = "both"


def _validate_source_name(kind: SourceKind, name: EventType | str) -> None:
    if kind == SourceKind.EVENT:
        require_event_type(name)
    elif kind == SourceKind.TOOL and not isinstance(name, str):
        raise TypeError("原生工具的名称必须是字符串")


@dataclass(frozen=True)
class GateWatch:
    kind: SourceKind
    name: EventType | str

    def __post_init__(self) -> None:
        _validate_source_name(self.kind, self.name)


def event(event_type: EventType) -> GateWatch:
    """声明监听一个事件，不订阅或执行处理函数。"""
    return GateWatch(SourceKind.EVENT, event_type)


def tool(name: str) -> GateWatch:
    """声明监听一个原生工具，不把插件方法变成原生工具。"""
    return GateWatch(SourceKind.TOOL, name)


@dataclass(frozen=True)
class GateSource:
    """门控的判断依据，不包含运行控制动作。"""

    kind: SourceKind
    name: EventType | str
    task_id: UUID
    node_id: UUID | None
    payload: Mapping[str, Any]
    time: datetime
    node: NodeView | None = None

    def __post_init__(self) -> None:
        _validate_source_name(self.kind, self.name)

@dataclass(frozen=True)
class GateNotice:
    """事件发出的门控问题记录，库不另建业务持久化。"""

    condition: str
    reason: str
    source: GateSource
    prompt: str
    hint_mode: HintMode


class GateCondition(ABC):
    """用户继承并提供判断规则；条件本身不决定暂停或终止。"""

    hint_mode: HintMode = HintMode.MOUNT

    @abstractmethod
    def watch(self) -> Sequence[GateWatch]:
        """用 EventType 对象声明事件，用名称字符串声明原生工具。"""
        raise NotImplementedError

    @abstractmethod
    def check(self, source: GateSource) -> bool:
        raise NotImplementedError

    @abstractmethod
    def reason(self, source: GateSource) -> str:
        """明确说明出现了什么问题。"""
        raise NotImplementedError

    @abstractmethod
    def prompt(self, source: GateSource) -> str:
        """返回提供给 AI 的提示；放挂载区还是 IO 由 hint_mode 决定。"""
        raise NotImplementedError
