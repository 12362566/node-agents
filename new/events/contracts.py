"""事件契约：登记事件的类型和它携带的数据字段

它有两个用途：

- 发出事件前，检查事件携带的数据是否完整。
- 让使用者能查到有哪些事件可以订阅。

发布一个事件时是否等待处理函数，不在这里登记。它由处理函数在订阅时决定。
"""
from collections.abc import Mapping
from dataclasses import dataclass

from events.envelope import Event, EventType, require_event_type


class EventTypes:
    """内置事件的类型对象。自定义事件可声明自己的 EventType。"""

    TASK_STARTED = EventType("task.started")
    TASK_FINISHED = EventType("task.finished")
    NODE_STARTED = EventType("node.started")
    NODE_PAUSED = EventType("node.paused")
    NODE_LIMITED = EventType("node.limited")
    NODE_FORKED = EventType("node.forked")
    NODE_FINISHED = EventType("node.finished")
    LLM_STARTED = EventType("llm.started")
    LLM_REASONING_DELTA = EventType("llm.reasoning.delta")
    LLM_CONTENT_DELTA = EventType("llm.content.delta")
    LLM_FINISHED = EventType("llm.finished")
    LLM_USAGE = EventType("llm.usage")
    TOOL_CALLED = EventType("tool.called")
    TOOL_FINISHED = EventType("tool.finished")
    PLUGIN_MOUNTED = EventType("plugin.mounted")
    PLUGIN_UNMOUNTED = EventType("plugin.unmounted")
    CONTAINER_STARTED = EventType("container.started")
    CONTAINER_STOPPED = EventType("container.stopped")
    GATE_TRIGGERED = EventType("gate.triggered")
    CONTEXT_COMPRESS_STARTED = EventType("context.compress.started")
    CONTEXT_COMPRESS_FINISHED = EventType("context.compress.finished")


@dataclass(frozen=True)
class EventContract:
    """一种事件的契约。"""

    #: 事件的类型对象。
    type: EventType
    #: 事件携带的数据里必须有哪些字段。
    required_fields: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        require_event_type(self.type)


_LLM_DELTA_FIELDS = ("task_id", "node_id", "request_id", "attempt", "delta")

#: 库里内置的事件契约。
BUILTIN_CONTRACTS: tuple[EventContract, ...] = (
    EventContract(EventTypes.TASK_STARTED, ("task_id",)),
    EventContract(EventTypes.TASK_FINISHED, ("task_id", "status")),
    EventContract(EventTypes.NODE_STARTED, ("task_id", "node_id")),
    EventContract(EventTypes.NODE_PAUSED, ("task_id", "node_id")),
    EventContract(EventTypes.NODE_LIMITED, ("task_id", "node_id")),
    EventContract(EventTypes.NODE_FORKED, ("task_id", "node_id")),
    EventContract(EventTypes.NODE_FINISHED, ("task_id", "node_id", "status")),
    # 模型事件共用 request_id（一次逻辑调用一个，重试全程不变）与 attempt（物理尝试序号，从 1 开始）。
    # finished 带成败、错误与重试信息，订阅者不必从“后面有没有 usage”间接推断失败。
    EventContract(EventTypes.LLM_STARTED, ("task_id", "request_id", "attempt", "max_attempts")),
    EventContract(EventTypes.LLM_REASONING_DELTA, _LLM_DELTA_FIELDS),
    EventContract(EventTypes.LLM_CONTENT_DELTA, _LLM_DELTA_FIELDS),
    EventContract(EventTypes.LLM_FINISHED, ("task_id", "request_id", "attempt", "status", "error_type", "error_message",
                                              "status_code", "will_retry", "backoff_seconds")),
    EventContract(EventTypes.LLM_USAGE, ("task_id", "request_id", "attempt",
                                        "prompt_tokens", "completion_tokens", "total_tokens")),
    EventContract(EventTypes.TOOL_CALLED, ("task_id", "tool", "arguments")),
    EventContract(EventTypes.TOOL_FINISHED, ("task_id", "tool")),
    EventContract(EventTypes.PLUGIN_MOUNTED, ("task_id", "plugin")),
    EventContract(EventTypes.PLUGIN_UNMOUNTED, ("task_id", "plugin")),
    EventContract(EventTypes.CONTAINER_STARTED, ("task_id",)),
    EventContract(EventTypes.CONTAINER_STOPPED, ("task_id",)),
    EventContract(EventTypes.GATE_TRIGGERED, ("task_id", "node_id", "condition", "reason", "source")),
    EventContract(EventTypes.CONTEXT_COMPRESS_STARTED, ("task_id", "node_id", "tokens_before", "summarized_range")),
    EventContract(EventTypes.CONTEXT_COMPRESS_FINISHED, ("task_id", "node_id", "tokens_before", "tokens_after",
                                                          "summarized_range", "trimmed_range")),
)


class EventContracts:
    """登记事件的契约。"""

    def __init__(self, contracts: tuple[EventContract, ...] = BUILTIN_CONTRACTS):
        self._contracts: dict[EventType, EventContract] = {}
        for contract in contracts:
            self.register(contract)

    def register(self, contract: EventContract) -> None:
        """登记一种事件。类型名重复时报错。"""
        event_type = require_event_type(contract.type)
        if event_type in self._contracts:
            raise ValueError(f"事件类型 {event_type.name!r} 已登记")
        self._contracts[event_type] = contract

    def get(self, type: EventType) -> EventContract:
        """取出一种事件的契约，没有登记时报错。"""
        return self._contracts[require_event_type(type)]

    def validate(self, event: Event) -> list[str]:
        """检查一个事件携带的数据是否完整，返回缺少的字段名。没有缺少时返回空列表。"""
        required = self.get(event.type).required_fields
        data = event.data
        if not isinstance(data, Mapping):
            return list(required)
        return [name for name in required if name not in data]

    def types(self) -> list[EventType]:
        """所有已登记的事件类型。"""
        return list(self._contracts)
