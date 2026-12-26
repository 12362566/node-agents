"""上下文消息、token 计量、裁剪、压缩通知与用量记录。"""
from __future__ import annotations

from dataclasses import replace
from typing import cast
from uuid import uuid4

import pytest

from agent.context.compression.compressor import Compressor, TokenCounter
from agent.context.summary.summarizer import Summarizer
from agent.context.types import CompressionNotice, ContextParts
from config import CompressionConfig
from events import EventBus, EventTypes, Verdict
from llm.reply import Reply, ToolCall, Usage
from llm.usage import UsageRecorder


def test_messages_put_fixed_parts_in_a_system_message_and_copy_conversation() -> None:
    parts = ContextParts(
        node_prompt="节点",
        role_prompt="角色",
        skill_instructions="技能",
        mount_prompt="挂载提示",
        mount_docs="挂载文档",
        conversation=({"role": "user", "content": "继续"},),
    )
    messages = parts.messages()
    assert messages[0] == {
        "role": "system",
        "content": "节点\n\n角色\n\n技能\n\n挂载提示\n\n挂载文档",
    }
    assert messages[1:] == [{"role": "user", "content": "继续"}]
    messages[1]["content"] = "改写"
    assert parts.conversation[0]["content"] == "继续"
    empty = ContextParts(conversation=({"role": "user", "content": "只有对话"},))
    assert empty.messages() == [{"role": "user", "content": "只有对话"}]


def test_token_counter_estimate_exact_and_observed_usage() -> None:
    counter = TokenCounter("estimate")
    base = ContextParts(node_prompt="abc")
    base_count = counter.count(base)
    longer = replace(base, conversation=({"role": "user", "content": "de"},))
    assert counter.count(longer) == base_count + 2
    exact = TokenCounter("exact", tokenizer=len)
    assert exact.count(longer) == counter.count(longer)
    without_tokenizer = TokenCounter("exact")
    with pytest.raises(ValueError, match="分词器"):
        without_tokenizer.count(base)
    usage = Usage(prompt_tokens=10, completion_tokens=5, total_tokens=15)
    counter.observe(base, usage)
    assert counter.count(base) == 10  # 只校准输入，不把本轮输出算到下一次请求中
    assert counter.count(longer) == base_count + 2


def test_compression_trigger_parses_percentage_and_fixed_tokens() -> None:
    counter = TokenCounter("estimate")
    context = ContextParts(node_prompt="a" * 100)
    compressor = Compressor(cast(Summarizer, None), counter, CompressionConfig(trigger="80%"))
    assert compressor.needs_compression(context, context_limit=1000) is False
    assert compressor.needs_compression(context, context_limit=100) is True
    fixed = Compressor(cast(Summarizer, None), counter, CompressionConfig(trigger=50))
    assert fixed.needs_compression(context, context_limit=0) is True
    with pytest.raises(ValueError, match="容量"):
        compressor.needs_compression(context, context_limit=0)


def test_trim_keeps_newest_messages_and_drops_orphan_tool_results() -> None:
    compressor = Compressor(cast(Summarizer, None), TokenCounter("estimate"))
    messages = [
        {"role": "user", "content": "a" * 10},
        {"role": "assistant", "content": "b" * 10},
        {"role": "user", "content": "c" * 10},
    ]
    trimmed = compressor.trim(messages, token_budget=20)
    assert trimmed == ({"role": "assistant", "content": "b" * 10}, {"role": "user", "content": "c" * 10})
    tool_round = [
        {"role": "assistant", "content": "", "tool_calls": [{"id": "call-1"}]},
        {"role": "tool", "tool_call_id": "call-1", "content": "result"},
        {"role": "assistant", "content": "done"},
    ]
    kept = compressor.trim(tool_round, token_budget=10)
    assert kept == ({"role": "assistant", "content": "done"},)
    with pytest.raises(ValueError, match="预算"):
        compressor.trim(messages, token_budget=0)


def test_notify_publishes_scoped_compression_notice_and_merges_verdicts() -> None:
    task_id, node_id = uuid4(), uuid4()
    notice = CompressionNotice(task_id, node_id, 90)
    bus = EventBus()

    def waiter(event_object: object) -> Verdict:
        return Verdict.PAUSE

    bus.subscribe(waiter, EventTypes.CONTEXT_COMPRESS_STARTED, wait=True)
    compressor = Compressor(cast(Summarizer, None), TokenCounter("estimate"), CompressionConfig(), bus)
    assert compressor.notify(notice, before=True) is Verdict.PAUSE
    with pytest.raises(ValueError, match="压缩后"):
        compressor.notify(notice, before=False)
    finished = replace(notice, tokens_after=50, summarized_range=(0, 2))
    assert compressor.notify(finished, before=False) is Verdict.CONTINUE
    offline = Compressor(cast(Summarizer, None), TokenCounter("estimate"))
    assert offline.notify(notice, before=True) is Verdict.CONTINUE


def test_reply_wants_tools_and_usage_recorder() -> None:
    assert Reply().wants_tools is False
    assert Reply(tool_calls=(ToolCall("call-1", "lookup"),)).wants_tools is True
    assert Reply(finish_reason="tool_calls").wants_tools is True
    recorder = UsageRecorder()
    recorder.record(Usage(3, 2, 5))
    recorder.record(Usage(4, 1, 5), task_id=uuid4())
    assert recorder.total == Usage(7, 3, 10) and recorder.requests == 2
    recorder.reset()
    assert recorder.total == Usage() and recorder.requests == 0
    bus = EventBus()
    seen: list[dict[str, object]] = []

    def on_usage(event_object: object) -> None:
        data = getattr(event_object, "data", None)
        if isinstance(data, dict):
            seen.append(data)

    bus.subscribe(on_usage, EventTypes.LLM_USAGE)
    UsageRecorder(bus).record(Usage(1, 1, 2), task_id=uuid4())
    assert seen and seen[0]["total_tokens"] == 2

