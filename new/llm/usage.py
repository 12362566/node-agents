"""用量记录：每次请求结束后，把消耗的 token 数量通过事件发出去

库本身不保存用量，由使用者决定怎样处理。
"""
import uuid
from threading import Lock

from events.bus import EventBus
from events.contracts import EventTypes
from events.envelope import Event
from llm.reply import Usage

class UsageRecorder:
    """把一次请求的用量发出事件。"""

    #: 用量事件的类型。
    EVENT_TYPE = EventTypes.LLM_USAGE

    def __init__(self, bus: EventBus | None = None):
        # 没有事件总线时，用量只累计在本地，不发出事件。
        self.bus = bus
        self._lock = Lock()
        # 到目前为止累计的用量。
        self.total = Usage()
        # 已经记录的请求次数。
        self.requests = 0

    def record(self, usage: Usage, task_id: uuid.UUID | None = None,
               node_id: uuid.UUID | None = None, request_id: str | None = None,
               attempt: int | None = None) -> None:
        """记录一次请求的用量：累计到总数，并在有事件总线时发出事件。

        request_id 与 attempt 把这次用量归到具体的一次逻辑调用及其第几次物理尝试；
        直接调用而未提供时，两项在事件里为 None，累计逻辑不受影响。
        """
        with self._lock:
            self.total = Usage(
                self.total.prompt_tokens + usage.prompt_tokens,
                self.total.completion_tokens + usage.completion_tokens,
                self.total.total_tokens + usage.total_tokens,
            )
            self.requests += 1
        if self.bus is None:
            return
        self.bus.publish(
            Event(
                self.EVENT_TYPE,
                {
                    "task_id": task_id,
                    "node_id": node_id,
                    "request_id": request_id,
                    "attempt": attempt,
                    "prompt_tokens": usage.prompt_tokens,
                    "completion_tokens": usage.completion_tokens,
                    "total_tokens": usage.total_tokens,
                },
                task_id=task_id,
                node_id=node_id,
            ),
        )
    def reset(self) -> None:
        """把累计的用量和请求次数清零。"""
        with self._lock:
            self.total = Usage()
            self.requests = 0
