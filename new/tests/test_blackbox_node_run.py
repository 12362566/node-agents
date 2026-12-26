"""节点运行：模型循环、工具执行、暂停与终止。"""
from __future__ import annotations

import json
from typing import Any, cast
from uuid import uuid4

import pytest

from agent.agent import Agent
from agent.nodes.nodes import NodeCursor, NodeOutcome
from fixtures.node_examples import ToolNode
from llm.llm import LLMClient
from llm.reply import Reply, ToolCall
from task_mgr.task import Task


class FakeLLM:
    def __init__(self, replies: list[Reply]) -> None:
        self.replies = list(replies)
        self.calls: list[dict[str, Any]] = []

    def chat(self, messages: Any, tools: Any = (), task_id: Any = None, node_id: Any = None) -> Reply:
        self.calls.append({"messages": list(messages), "tools": list(tools), "task_id": task_id, "node_id": node_id})
        return self.replies.pop(0)


async def echo(value: str) -> str:
    return f"echo:{value}"


async def test_run_executes_tool_calls_and_returns_finished() -> None:
    fake = FakeLLM([
        Reply(tool_calls=(ToolCall("call-1", "echo", {"value": "x"}),), finish_reason="tool_calls"),
        Reply(content="完成"),
    ])
    node = ToolNode(tools=[echo])
    node.llm = cast(LLMClient, fake)
    node.task = Task()
    result = await node.run("开始")
    assert result.outcome is NodeOutcome.FINISHED and result.content == "完成"
    assert node.context[0] == {"role": "user", "content": "开始"}
    assert node.context[1]["role"] == "assistant"
    assert node.context[1]["tool_calls"][0]["id"] == "call-1"
    assert node.context[2] == {"role": "tool", "tool_call_id": "call-1", "content": "echo:x"}
    assert node.context[3]["role"] == "assistant"
    assert fake.calls[0]["node_id"] == node.node_id
    assert node.cursor.model_round == 2
    assert node.cursor.completed_tool_ids == ("call-1",)


async def test_pause_before_run_and_resume_from_cursor() -> None:
    fake = FakeLLM([
        Reply(tool_calls=(ToolCall("call-1", "echo", {"value": "x"}),), finish_reason="tool_calls"),
        Reply(content="完成"),
    ])
    node = ToolNode(tools=[echo])
    node.llm = cast(LLMClient, fake)
    node.task = Task()
    node.pause()
    result = await node.run("开始")
    assert result.outcome is NodeOutcome.PAUSED and fake.calls == []
    node.resume()
    result = await node.run()
    assert result.outcome is NodeOutcome.FINISHED and result.content == "完成"
    assert node.cursor.completed_tool_ids == ("call-1",)


async def test_immediate_pause_keeps_remaining_tool_calls_pending() -> None:
    holder: dict[str, ToolNode] = {}

    paused_once = {"done": False}

    async def pause_after(value: str) -> str:
        if not paused_once["done"]:
            paused_once["done"] = True
            holder["node"].pause(immediate=True)
        return value

    fake = FakeLLM([
        Reply(
            tool_calls=(
                ToolCall("call-1", "pause_after", {"value": "a"}),
                ToolCall("call-2", "pause_after", {"value": "b"}),
            ),
            finish_reason="tool_calls",
        ),
        Reply(content="完成"),
    ])
    node = ToolNode(tools=[pause_after])
    holder["node"] = node
    node.llm = cast(LLMClient, fake)
    node.task = Task()
    result = await node.run("开始")
    assert result.outcome is NodeOutcome.PAUSED
    assert node.cursor.completed_tool_ids == ("call-1",)
    assert node.cursor.pending_tool_calls == (ToolCall("call-2", "pause_after", {"value": "b"}),)
    node.resume()
    result = await node.run()
    assert result.outcome is NodeOutcome.FINISHED and result.content == "完成"
    assert node.cursor.completed_tool_ids == ("call-1", "call-2")


async def test_abort_marks_remaining_calls_unknown() -> None:
    holder: dict[str, ToolNode] = {}

    async def stop_after(value: str) -> str:
        holder["node"].terminate()
        return value

    fake = FakeLLM([
        Reply(
            tool_calls=(
                ToolCall("call-1", "stop_after", {"value": "a"}),
                ToolCall("call-2", "stop_after", {"value": "b"}),
            ),
            finish_reason="tool_calls",
        ),
    ])
    node = ToolNode(tools=[stop_after])
    holder["node"] = node
    node.llm = cast(LLMClient, fake)
    node.task = Task()
    result = await node.run("开始")
    assert result.outcome is NodeOutcome.ABORTED
    assert node.cursor.unknown_tool_ids == ("call-2",)
    assert node.cursor.completed_tool_ids == ("call-1",)


async def test_tool_errors_are_returned_to_the_model() -> None:
    async def broken(value: str) -> str:
        raise ValueError("工具失败")

    fake = FakeLLM([
        Reply(tool_calls=(ToolCall("call-1", "broken", {"value": "x"}),), finish_reason="tool_calls"),
        Reply(content="完成"),
    ])
    node = ToolNode(tools=[broken])
    node.llm = cast(LLMClient, fake)
    node.task = Task()
    result = await node.run("开始")
    assert result.outcome is NodeOutcome.FINISHED
    content = node.context[2]["content"]
    assert json.loads(content) == {"error": "工具失败"}


async def test_unknown_tool_is_reported_and_loop_continues() -> None:
    fake = FakeLLM([
        Reply(tool_calls=(ToolCall("call-1", "missing", {}),), finish_reason="tool_calls"),
        Reply(content="完成"),
    ])
    node = ToolNode(tools=[echo])
    node.llm = cast(LLMClient, fake)
    node.task = Task()
    result = await node.run("开始")
    assert result.outcome is NodeOutcome.FINISHED
    content = node.context[2]["content"]
    assert "missing" in content and "没有登记" in content


async def test_one_time_conversation_uses_context_and_tools() -> None:
    def lookup(value: str) -> str:
        return value

    fake = FakeLLM([Reply(content="回复")])
    node = ToolNode(tools=[lookup])
    node.llm = cast(LLMClient, fake)
    node.context = [{"role": "user", "content": "问题"}]
    node.tool_view = node.resolve_tools()
    reply = await node.one_time_conversation()
    assert reply.content == "回复"
    assert fake.calls[0]["messages"][0]["role"] == "system"
    assert fake.calls[0]["messages"][1:] == [{"role": "user", "content": "问题"}]
    assert fake.calls[0]["tools"] == []


async def test_export_and_restore_keeps_pending_calls() -> None:
    node = ToolNode(tools=[echo])
    node.cursor = NodeCursor(pending_tool_calls=(ToolCall("call-1", "echo", {"value": "x"}),), model_round=1)
    state = node.export_state()
    restored = ToolNode(tools=[echo])
    restored.restore_state(state)
    assert restored.cursor.pending_tool_calls == node.cursor.pending_tool_calls
    assert restored.cursor.model_round == 1
