"""事件包：库向外部通知"发生了什么"的方式

- Event：一个事件，见 envelope.py
- EventType / EventTypes：事件类型对象 / 内置事件类型
- Verdict：处理函数返回的意见，见 envelope.py
- EventBus：发布事件并调用处理函数，见 bus.py
- EventContracts：登记事件的类型和数据字段，见 contracts.py

发布一个事件时是否等待处理函数，由处理函数在订阅时决定。

使用者通过 agent.event 订阅事件，不需要直接使用 EventBus。
"""
from events.bus import EventBus, Handler
from events.contracts import BUILTIN_CONTRACTS, EventContract, EventContracts, EventTypes
from events.envelope import Event, EventType, Verdict, merge_verdicts

__all__ = [
    "BUILTIN_CONTRACTS",
    "Event",
    "EventBus",
    "EventContract",
    "EventContracts",
    "EventType",
    "EventTypes",
    "Handler",
    "Verdict",
    "merge_verdicts",
]
