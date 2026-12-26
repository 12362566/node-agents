"""模型的一轮回复：正文、要求调用的工具、结束原因和用量"""
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class ToolCall:
    """模型要求调用一次工具。"""

    #: 这次调用的编号。把执行结果交还给模型时要用它。
    id: str
    #: 要调用的工具名。
    name: str
    #: 调用工具用的参数，已经从 JSON 文本解析成字典。
    arguments: dict[str, Any] = field(default_factory=dict[str, Any])


@dataclass(frozen=True)
class Usage:
    """一次请求消耗的 token 数量。"""

    #: 输入消耗的 token 数量。
    prompt_tokens: int = 0
    #: 输出消耗的 token 数量。
    completion_tokens: int = 0
    #: 总共消耗的 token 数量。
    total_tokens: int = 0


#: 结束原因的一种取值，表示模型要求调用工具。其余取值表示模型已经给出了回复。
TOOL_CALLS_FINISH_REASON = "tool_calls"


@dataclass(frozen=True)
class Reply:
    """模型一轮回复的完整内容。"""

    #: 模型回复的正文。模型只要求调用工具时，正文可能为空。
    content: str = ""
    #: 模型要求调用的工具，按模型给出的顺序排列。没有时为空。
    tool_calls: tuple[ToolCall, ...] = ()
    #: 模型这一轮回复结束的原因。
    finish_reason: str | None = None
    #: 这一次请求消耗的 token 数量。
    usage: Usage | None = None

    @property
    def wants_tools(self) -> bool:
        """模型是否要求调用工具。"""
        return bool(self.tool_calls) or self.finish_reason == TOOL_CALLS_FINISH_REASON


class StreamReply:
    """流式返回的一轮回复。

    它是一个迭代器，每取一次得到模型新生成的一段正文。全部取完后，
    在它上面可以读到这一轮的工具调用、结束原因和用量。
    """

    def __init__(self, chunks: Iterable[str], finalize: Callable[[], Reply] | None = None,
                 on_invalidate: Callable[[], None] | None = None):
        self._chunks = iter(chunks)
        self._finalize = finalize
        self._on_invalidate = on_invalidate
        self._content: list[str] = []
        self._reply: Reply | None = None

    def invalidate(self) -> None:
        """本次已交付的片段作废：清空正文并通知调用者清除已展示内容。"""
        self._content.clear()
        self._reply = None
        if self._on_invalidate is not None:
            self._on_invalidate()
    def __iter__(self) -> Iterator[str]:
        return self

    def __next__(self) -> str:
        try:
            chunk = next(self._chunks)
        except StopIteration:
            self._finish()
            raise
        if not isinstance(chunk, str):
            raise TypeError("流式片段必须是字符串")
        self._content.append(chunk)
        return chunk

    def _finish(self) -> None:
        if self._reply is not None:
            return
        base = self._finalize() if self._finalize is not None else Reply()
        self._reply = Reply(
            content="".join(self._content),
            tool_calls=base.tool_calls,
            finish_reason=base.finish_reason,
            usage=base.usage,
        )

    @property
    def content(self) -> str:
        """到目前已经生成的正文。"""
        return "".join(self._content)

    @property
    def tool_calls(self) -> tuple[ToolCall, ...]:
        """这一轮模型要求调用的工具。全部取完后才有完整的内容。"""
        return self._reply.tool_calls if self._reply is not None else ()

    @property
    def finish_reason(self) -> str | None:
        """这一轮回复结束的原因。全部取完后才有值。"""
        return self._reply.finish_reason if self._reply is not None else None

    @property
    def usage(self) -> Usage | None:
        """这一次请求消耗的 token 数量。全部取完后才有值。"""
        return self._reply.usage if self._reply is not None else None

    def to_reply(self) -> Reply:
        """全部取完后，把这一轮回复整理成一个 Reply。还没有取完时报错。"""
        if self._reply is None:
            raise RuntimeError("流还没有取完")
        return self._reply
