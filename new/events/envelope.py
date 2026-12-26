"""事件：库向外部通知"发生了什么"的方式

一个事件只说明发生了什么。发布这个事件时是否等待处理函数，不由事件决定，
而由处理函数在订阅时决定：订阅时可以选择让库等待它执行完，也可以选择不等待。
"""
import enum
import time
import uuid
from collections.abc import Iterable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from agent.arrange.views import NodeView


@dataclass(frozen=True)
class EventType:
    """由名称标识的事件类型对象；名称本身不能代替这个对象。"""

    name: str

    def __post_init__(self) -> None:
        if not isinstance(self.name, str):
            raise TypeError("事件类型的名称必须是字符串")
        if not self.name:
            raise ValueError("事件类型的名称不能为空")


def require_event_type(value: object) -> EventType:
    """校验外部传入的类型；不把字符串转换成事件类型。"""
    if not isinstance(value, EventType):
        raise TypeError("事件类型必须是 EventType 对象")
    return value


class Verdict(enum.Enum):
    """处理函数返回的意见。

    处理函数不直接执行暂停、终止这类动作，只返回意见，动作由库里统一执行。
    库只收集要求等待的处理函数返回的 Verdict 对象，不认它的字符串值。
    """

    #: 没有问题，继续运行。
    CONTINUE = "continue"
    #: 暂停当前节点。
    PAUSE = "pause"
    #: 终止当前节点。
    ABORT = "abort"


#: 意见从宽到严的顺序。几个处理函数的意见不一致时，按最严格的那个执行。
VERDICT_STRICTNESS: tuple[Verdict, ...] = (Verdict.CONTINUE, Verdict.PAUSE, Verdict.ABORT)


def merge_verdicts(verdicts: Iterable[object]) -> Verdict:
    """把几个处理函数的意见合并成一个，取其中最严格的。

    跳过所有非 Verdict 返回值（包括字符串和 None）；没有有效意见时继续运行。
    """
    valid = (value for value in verdicts if isinstance(value, Verdict))
    return max(valid, key=VERDICT_STRICTNESS.index, default=Verdict.CONTINUE)


class Event:
    """一个事件。"""

    def __init__(self, type: EventType, data: Any = None,
                 task_id: uuid.UUID | None = None, node_id: uuid.UUID | None = None):
        self._type = require_event_type(type)
        #: 事件携带的数据。
        self.data = data
        #: 事件发生的时间，单位是秒。
        self.time: float = time.time()
        #: 所属的任务。与任务无关时为 None。
        self.task_id = task_id
        #: 所属的节点。与节点无关时为 None。
        self.node_id = node_id
        #: 绑定任务的总线在派发前填入快照。任务级和无关联的外部事件为空。
        self.node: NodeView | None = None

    @property
    def type(self) -> EventType:
        """事件的类型对象；读取字符串名称时使用 type.name。"""
        return self._type

    def __repr__(self) -> str:
        return f"Event(type={self._type.name!r}, task_id={self.task_id!r}, node_id={self.node_id!r})"
