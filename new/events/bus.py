"""事件总线：发布事件，并调用订阅了它的处理函数

一个事件可以有多个处理函数。它们按优先级从高到低执行，优先级相同时按注册的先后顺序执行。
一个处理函数出错时，记录异常并继续执行其他处理函数。

发布一个事件时是否等待处理函数，由处理函数在订阅时决定，不由事件的类型决定。
"""
import logging
from collections.abc import Callable, Sequence
from typing import TYPE_CHECKING, Protocol
from uuid import UUID
from weakref import WeakValueDictionary

from events.contracts import EventContracts
from events.envelope import Event, EventType, Verdict, merge_verdicts, require_event_type

if TYPE_CHECKING:
    from agent.arrange.views import NodeView


class _NodeDirectory(Protocol):
    task_id: UUID

    def node_view(self, node_id: UUID) -> "NodeView | None": ...

#: 处理函数的类型。它接收一个事件，可以返回一个意见。
Handler = Callable[[Event], Verdict | None]

logger = logging.getLogger(__name__)


def validate_event_types(event_type: object) -> None:
    """订阅只接受一个 EventType、一组 EventType，或表示全部的 None。"""
    if event_type is None or isinstance(event_type, EventType):
        return
    if isinstance(event_type, Sequence) and not isinstance(event_type, (str, bytes, bytearray)):
        for item in event_type:
            require_event_type(item)
        return
    raise TypeError("订阅类型必须是 EventType 对象或其序列")


def _matches(event_type: EventType | Sequence[EventType], actual: EventType) -> bool:
    if isinstance(event_type, EventType):
        return event_type == actual
    return any(item == actual for item in event_type)


class _Subscription:
    """一次订阅的记录。"""

    def __init__(self, handler: Handler, event_type: EventType | Sequence[EventType] | None, priority: int, wait: bool):
        self.handler = handler
        # 为 None 表示订阅全部事件。
        self.event_type = event_type
        self.priority = priority
        # 发布事件时，是否等待这个处理函数执行完。
        self.wait = wait
        # 注册的先后顺序，用来确定优先级相同时的执行顺序。
        self.order = 0


class EventBus:
    """发布事件，并把事件交给订阅它的处理函数。"""

    def __init__(self, contracts: EventContracts | None = None):
        self.contracts = contracts or EventContracts()
        self._subscriptions: list[_Subscription] = []
        self._next_order = 0
        self._directories: WeakValueDictionary[UUID, _NodeDirectory] = WeakValueDictionary()
        # 处理函数出错时记录下来的异常。
        self.errors: list[tuple[Handler, BaseException]] = []

    def bind_nodes(self, directory: _NodeDirectory) -> None:
        """总线可跨任务复用，但不能持有任务生命周期或跨任务匹配节点。"""
        self._directories[directory.task_id] = directory

    def _matching(self, event_type: EventType) -> list[_Subscription]:
        matched = [
            subscription
            for subscription in self._subscriptions
            if subscription.event_type is None or _matches(subscription.event_type, event_type)
        ]
        return sorted(matched, key=lambda entry: (-entry.priority, entry.order))

    def subscribe(self, handler: Handler, event_type: EventType | Sequence[EventType] | None = None, priority: int = 0,
                  wait: bool = False) -> Handler:
        """登记一个处理函数，返回这个处理函数，因此可以直接当作装饰器使用。

        event_type 可以是一个 EventType 对象或一组 EventType 对象，不接受字符串。
        不指定时订阅全部事件。
        priority 是优先级，数值越大越先执行。
        wait 表示发布事件时是否等待这个处理函数执行完，默认不等待。
        只采用要求等待的处理函数返回的 Verdict 对象。
        订阅的类型没有登记时会报错。
        """
        validate_event_types(event_type)
        if not isinstance(priority, int) or isinstance(priority, bool):
            raise TypeError("优先级必须是整数")
        if not isinstance(wait, bool):
            raise TypeError("wait 必须是布尔值")
        registered = (event_type,) if isinstance(event_type, EventType) else (event_type or ())
        for item in registered:
            self.contracts.get(item)
        subscription = _Subscription(handler, event_type, priority, wait)
        subscription.order = self._next_order
        self._next_order += 1
        self._subscriptions.append(subscription)
        return handler
    def unsubscribe(self, handler: Handler) -> None:
        """取消登记一个处理函数。这个处理函数没有登记时不做任何事。"""
        self._subscriptions = [entry for entry in self._subscriptions if entry.handler is not handler]

    def publish(self, event: Event) -> Verdict:
        """发布一个事件。

        订阅了这个事件的全部处理函数都会被调用。
        只要其中有一个要求等待，就等全部处理函数执行完再返回，
        并用 merge_verdicts 合并要求等待的处理函数的返回值，只采纳 Verdict 对象。
        没有处理函数要求等待时，不等待，直接返回继续运行。
        事件携带的数据不完整时，发布前会报错。
        """
        missing = self.contracts.validate(event)
        if missing:
            names = ", ".join(missing)
            raise ValueError(f"事件 {event.type.name!r} 缺少字段: {names}")
        matched = self._matching(event.type)
        if not matched:
            return Verdict.CONTINUE
        if event.task_id is not None and event.node_id is not None:
            directory = self._directories.get(event.task_id)
            event.node = directory.node_view(event.node_id) if directory is not None else None
        verdicts: list[object] = []
        for subscription in matched:
            verdict = self._dispatch(event, subscription.handler)
            if subscription.wait:
                verdicts.append(verdict)
        return merge_verdicts(verdicts)
    def has_waiters(self, event: Event) -> bool:
        """是否有处理函数要求在发布这个事件时等待。"""
        return any(subscription.wait for subscription in self._matching(event.type))

    def handlers_for(self, event: Event) -> list[Handler]:
        """订阅了一个事件的处理函数，按执行顺序排列。"""
        return [subscription.handler for subscription in self._matching(event.type)]

    def _dispatch(self, event: Event, handler: Handler) -> Verdict | None:
        """把一个事件交给一个处理函数。处理函数出错时记录异常，并返回 None。"""
        try:
            return handler(event)
        except BaseException as error:
            self.errors.append((handler, error))
            return None
    def take_errors(self) -> list[tuple[Handler, BaseException]]:
        """取出并清空到目前为止记录的异常。"""
        errors = list(self.errors)
        self.errors.clear()
        return errors
