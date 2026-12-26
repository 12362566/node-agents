"""节点压缩接入：请求前替换上下文、请求后记录用量。"""
from __future__ import annotations

from typing import Any, cast

from agent.context.compression.compressor import TokenCounter
from agent.context.types import CompressionNotice, CompressionResult, ContextParts
from fixtures.node_examples import TextNode
from llm.llm import LLMClient
from llm.reply import Reply, Usage
from task_mgr.task import Task


class FakeLLM:
    def __init__(self) -> None:
        self.messages: list[Any] = []

    def chat(self, messages: Any, tools: Any = (), task_id: Any = None, node_id: Any = None) -> Reply:
        self.messages = list(messages)
        return Reply(content="完成", usage=Usage(3, 2, 5))


class FakeCompressor:
    def __init__(self) -> None:
        self.calls = 0

    def compress(self, context: ContextParts, *, context_limit: int, task_id: Any, node_id: Any) -> CompressionResult:
        self.calls += 1
        notice = CompressionNotice(task_id, node_id, 10, tokens_after=4, summarized_range=(0, 1))
        return CompressionResult(({"role": "system", "content": "摘要"},), "摘要", notice)


async def test_node_compresses_before_request_and_observes_usage() -> None:
    fake = FakeCompressor()
    counter = TokenCounter("estimate")
    node = TextNode()
    node.llm = cast(LLMClient, FakeLLM())
    node.task = Task()
    node.context = [{"role": "user", "content": "很长的旧对话" * 100}]
    node.compressor = fake
    node.counter = counter
    # 上限须容得下固定说明和适配器摘要；不足时单独验证拒发。
    node.context_limit = 150
    reply = await node.one_time_conversation()
    assert reply.content == "完成"
    assert fake.calls == 1
    assert node.summary == "摘要"
    assert node.context == [{"role": "system", "content": "摘要"}]
    assert counter.last_usage is not None and counter.last_usage.total_tokens == 5


async def test_legacy_adapter_cannot_bypass_fixed_or_final_capacity():
    import pytest
    from agent.context.compression import ContextCapacityError

    for temporary in (False, True):
        node = TextNode()
        node.llm = FakeLLM()
        node.task = Task()
        node.context = [{"role": "user", "content": "很长的旧对话" * 100}]
        node.compressor = fake = FakeCompressor()
        node.counter = TokenCounter("estimate")
        # 摘要加固定输入刚好触及上限，必须在适配器被调用之后拒绝发送。
        from dataclasses import replace

        parts = node.build_context(tool_view=node.resolve_tools())
        final = replace(parts, conversation=({"role": "system", "content": "摘要"},))
        node.context_limit = node.counter.layout(final).total_tokens
        if temporary:
            node.arrangement_context = lambda: {"role": "system", "content": "拓扑" * 500}
        with pytest.raises(ContextCapacityError):
            await node.one_time_conversation()
        assert not node.llm.messages
        assert fake.calls == (0 if temporary else 1)


async def test_legacy_adapter_does_not_overwrite_new_or_tracked_messages():
    node = TextNode()
    node.llm = FakeLLM()
    node.task = Task()
    node.context = [{"role": "user", "content": "旧历史"}]
    node.context_limit = 1000

    class Concurrent(FakeCompressor):
        async def compress_async(self, *args, **kwargs):
            node._append_input("并发新消息")
            return self.compress(*args, **kwargs)

    node.compressor = fake = Concurrent()
    await node.one_time_conversation()
    assert [m["content"] for m in node.context] == ["旧历史", "并发新消息"]
    await node.one_time_conversation()
    assert fake.calls == 1
