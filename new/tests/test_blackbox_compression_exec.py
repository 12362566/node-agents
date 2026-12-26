"""压缩执行：摘要较早对话、替换摘要、裁剪与失败保留。"""
from __future__ import annotations

from typing import Any, cast
from uuid import uuid4

import pytest

from agent.context.compression.compressor import Compressor, TokenCounter
from agent.context.summary.summarizer import Summarizer
from agent.context.types import CompressionResult, ContextParts
from config import CompressionConfig
from events import Event, EventBus, EventTypes


class FakeSummarizer:
    def __init__(self, summary: str = "摘要", *, fail: bool = False) -> None:
        self.summary = summary
        self.fail = fail
        self.calls: list[list[dict[str, Any]]] = []

    def summarize(self, messages: Any, *, task_id: Any, node_id: Any, previous_summary: str = "") -> str:
        self.calls.append([dict(message) for message in messages])
        if self.fail:
            raise RuntimeError("摘要失败")
        return self.summary


def _context(messages: list[dict[str, Any]], *, fixed: str = "fixed") -> ContextParts:
    return ContextParts(node_prompt=fixed, conversation=tuple(messages))


def test_no_compression_when_below_trigger() -> None:
    fake = FakeSummarizer()
    counter = TokenCounter("estimate")
    compressor = Compressor(cast(Summarizer, fake), counter, CompressionConfig(trigger="50%"))
    context = _context([{"role": "user", "content": "短"}], fixed="f")
    result = compressor.compress(context, context_limit=1000, task_id=uuid4(), node_id=uuid4())
    assert result.messages == context.conversation and result.summary == ""
    assert result.notice.tokens_after == result.notice.tokens_before
    assert fake.calls == []


def test_compress_summarizes_older_messages_and_replaces_them() -> None:
    fake = FakeSummarizer("摘要")
    counter = TokenCounter("estimate")
    compressor = Compressor(cast(Summarizer, fake), counter, CompressionConfig(trigger="50%"))
    messages = [{"role": "user", "content": "x" * 20} for _ in range(6)]
    context = _context(messages)
    task_id, node_id = uuid4(), uuid4()
    result = compressor.compress(context, context_limit=100, task_id=task_id, node_id=node_id)
    assert isinstance(result, CompressionResult) and result.summary == "摘要"
    assert len(result.messages) == 2
    assert result.messages[0]["role"] == "system"
    assert "摘要" in str(result.messages[0]["content"])
    assert result.messages[1] == messages[-1]
    assert result.notice.summarized_range == (0, 5)
    assert result.notice.trimmed_range is None
    assert result.notice.tokens_after is not None and result.notice.tokens_after <= 100
    assert fake.calls[0] == messages[:5]


def test_long_summary_is_trimmed_to_fit() -> None:
    fake = FakeSummarizer("长" * 100)
    compressor = Compressor(cast(Summarizer, fake), TokenCounter("estimate"), CompressionConfig(trigger="50%"))
    messages = [{"role": "user", "content": "x" * 20} for _ in range(6)]
    result = compressor.compress(_context(messages), context_limit=100, task_id=uuid4(), node_id=uuid4())
    assert result.summary == "长" * 100
    assert result.messages == (messages[-1],)
    assert result.notice.trimmed_range == (0, 1)
    assert result.notice.tokens_after is not None and result.notice.tokens_after < 100


def test_summary_failure_keeps_original_when_within_capacity() -> None:
    fake = FakeSummarizer(fail=True)
    compressor = Compressor(cast(Summarizer, fake), TokenCounter("estimate"), CompressionConfig(trigger="50%"))
    messages = [{"role": "user", "content": "x" * 20} for _ in range(6)]
    context = _context(messages)
    before = TokenCounter("estimate").count(context)
    result = compressor.compress(context, context_limit=200, task_id=uuid4(), node_id=uuid4())
    assert result.messages == context.conversation and result.summary == ""
    assert result.notice.tokens_before == before and result.notice.tokens_after == before
    assert result.notice.summarized_range is None and result.notice.trimmed_range is None


def test_summary_failure_over_capacity_is_reported() -> None:
    fake = FakeSummarizer(fail=True)
    compressor = Compressor(cast(Summarizer, fake), TokenCounter("estimate"), CompressionConfig(trigger="50%"))
    messages = [{"role": "user", "content": "x" * 20} for _ in range(6)]
    with pytest.raises(ValueError, match="容量"):
        compressor.compress(_context(messages), context_limit=100, task_id=uuid4(), node_id=uuid4())


def test_fixed_parts_over_limit_are_reported() -> None:
    compressor = Compressor(cast(Summarizer, FakeSummarizer()), TokenCounter("estimate"), CompressionConfig(trigger="50%"))
    context = _context([], fixed="f" * 200)
    with pytest.raises(ValueError, match="固定说明"):
        compressor.compress(context, context_limit=100, task_id=uuid4(), node_id=uuid4())


def test_compression_emits_started_and_finished_events() -> None:
    seen: list[tuple[str, dict[str, Any]]] = []
    bus = EventBus()

    def handler(event: Event) -> None:
        data = event.data
        if isinstance(data, dict):
            seen.append((event.type.name, data))

    bus.subscribe(handler, [EventTypes.CONTEXT_COMPRESS_STARTED, EventTypes.CONTEXT_COMPRESS_FINISHED])
    compressor = Compressor(cast(Summarizer, FakeSummarizer()), TokenCounter("estimate"), CompressionConfig(trigger="50%"), bus)
    messages = [{"role": "user", "content": "x" * 20} for _ in range(6)]
    compressor.compress(_context(messages), context_limit=100, task_id=uuid4(), node_id=uuid4())
    assert [name for name, _ in seen] == ["context.compress.started", "context.compress.finished"]
    assert seen[0][1]["tokens_before"] == 125 and seen[0][1]["summarized_range"] == (0, 5)
    assert seen[1][1]["tokens_after"] is not None and seen[1][1]["trimmed_range"] is None
    assert seen[0][1]["notice"] != seen[1][1]["notice"]

