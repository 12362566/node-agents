"""流式回复：逐段累积正文，结束时读取工具调用、结束原因与用量。"""
from __future__ import annotations

import pytest

from llm.reply import Reply, StreamReply, ToolCall, Usage


def _finalize() -> Reply:
    return Reply(
        tool_calls=(ToolCall("call-1", "lookup", {"value": "x"}),),
        finish_reason="tool_calls",
        usage=Usage(3, 2, 5),
    )


def test_stream_reply_accumulates_chunks_and_metadata() -> None:
    stream = StreamReply(iter(["合", "计 15"]), _finalize)
    assert list(stream) == ["合", "计 15"]
    assert stream.content == "合计 15"
    assert stream.tool_calls == (ToolCall("call-1", "lookup", {"value": "x"}),)
    assert stream.finish_reason == "tool_calls"
    assert stream.usage == Usage(3, 2, 5)
    reply = stream.to_reply()
    assert reply == Reply(
        content="合计 15",
        tool_calls=(ToolCall("call-1", "lookup", {"value": "x"}),),
        finish_reason="tool_calls",
        usage=Usage(3, 2, 5),
    )


def test_stream_reply_requires_exhaustion_before_tool_metadata() -> None:
    stream = StreamReply(["a"])
    assert stream.content == ""
    assert stream.tool_calls == () and stream.finish_reason is None and stream.usage is None
    with pytest.raises(RuntimeError, match="取完"):
        stream.to_reply()
    assert next(stream) == "a"
    assert stream.content == "a"
    with pytest.raises(RuntimeError, match="取完"):
        stream.to_reply()
    with pytest.raises(StopIteration):
        next(stream)
    assert stream.to_reply().content == "a"


def test_stream_reply_rejects_non_text_chunks() -> None:
    bad = StreamReply([1])  # pyright: ignore[reportArgumentType]
    with pytest.raises(TypeError, match="字符串"):
        next(bad)

