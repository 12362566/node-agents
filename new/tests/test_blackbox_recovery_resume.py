"""from_file 恢复：不自动运行、resume 继续且不重复投递初始输入（无需容器）。"""
from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any, cast

from agent.agent import Agent
from agent.arrange.auto_node.node_state import NodeState
from agent.nodes.nodes import Node, NodeContract
from agent.nodes.completion import SUMMARY_PROMPT
from fixtures.node_examples import report_reply
from config import Config
from events import EventBus, EventTypes, Verdict
from llm.llm import LLMClient
from llm.reply import Reply, ToolCall
from llm.tools.registry import ToolRegistry, make_spec
from task_mgr.status import TaskStatus
from task_mgr.store import TaskStore

INPUT = "开始"
TOOL_CALL_ID = "call-1"


class PausingAfterToolNode(Node):
    """第一个模型回复要求调用工具；工具完成后节点暂停。"""

    contract = NodeContract("记录一次", ("input",), "记录结果", ("record",), "已经记录")

    prompt = "调用工具后暂停"


class FakeLLM:
    """按 node_id 区分节点请求与编排请求，记录每次请求的上下文。"""

    def __init__(self, node_replies: list[Reply]) -> None:
        self.node_replies = list(node_replies)
        self.node_calls: list[list[dict[str, Any]]] = []
        self.orchestration_calls: list[list[dict[str, Any]]] = []

    def chat(self, messages: Any, tools: Any = (), task_id: Any = None, node_id: Any = None) -> Reply:
        if messages[0]["content"] == SUMMARY_PROMPT:
            return report_reply()
        recorded = [dict(message) for message in messages]
        if node_id is not None:
            self.node_calls.append(recorded)
            return self.node_replies.pop(0)
        self.orchestration_calls.append(recorded)
        return Reply(content="结束")


def _make_tools(effects: list[str]) -> ToolRegistry:
    def record(label: str) -> dict[str, str]:
        """记录一次工具效果。"""
        effects.append(label)
        return {"recorded": label}

    registry = ToolRegistry()
    registry.register(record, make_spec(record, description="记录一次工具效果"))
    return registry


def _pause_after_first_tool(agent: Agent) -> None:
    armed = {"value": True}

    @agent.event(type=EventTypes.TOOL_FINISHED, wait=True)
    def pause_after_tool(event: Any, data: Any) -> Verdict | None:
        if not armed["value"]:
            return None
        armed["value"] = False
        return Verdict.PAUSE


def test_from_file_resume_continues_without_replaying_input_or_tool(tmp_path: Path) -> None:
    effects: list[str] = []
    first_reply = Reply(content="", tool_calls=(ToolCall(TOOL_CALL_ID, "record", {"label": "once"}),))
    llm = FakeLLM([first_reply, Reply(content="完成")])
    agent = Agent(
        llm=cast(LLMClient, llm),
        tools=_make_tools(effects),
        first_node=PausingAfterToolNode,
        save_dir=tmp_path,
        config=Config(),
    )
    _pause_after_first_tool(agent)
    try:
        task = asyncio.run(agent.async_run(INPUT))
        node = next(iter(task.nodes.values()))
        assert next(iter(task.records.values())).state is NodeState.PAUSED
        assert [message["role"] for message in node.context] == ["user", "assistant", "tool"]
        assert effects == ["once"] and len(llm.node_calls) == 1
        agent.pause()
    finally:
        agent._shutdown_runtime()

    store = TaskStore(tmp_path)
    paused_path = next(
        path for path in sorted(tmp_path.glob("*.save"))
        if store.load(path).status is TaskStatus.PAUSED
    )

    restored_llm = FakeLLM([Reply(content="完成")])
    bus = EventBus()
    restored = Agent.from_file(
        paused_path,
        llm=cast(LLMClient, restored_llm),
        tools=_make_tools(effects),
        first_node=PausingAfterToolNode,
        save_dir=tmp_path,
        config=Config(),
        bus=bus,
    )
    try:
        task = restored.task
        assert task is not None and task.status is TaskStatus.PAUSED
        node = next(iter(task.nodes.values()))
        assert node.bus is restored.bus
        assert node.gate_manager is restored.gate_manager and node.gate_manager is not None
        assert node.compressor is restored.compressor and node.compressor is not None
        assert node.counter is restored.counter and node.counter is not None
        assert restored.arrangement is not None
        assert getattr(restored.arrangement, "save_callback", None) == restored.save
        assert restored_llm.node_calls == [] and restored_llm.orchestration_calls == []
        assert effects == ["once"]
        assert restored._runner_active() is False

        restored.resume()
        if restored._runner_thread is not None:
            restored._runner_thread.join(timeout=60)
        assert task.status is TaskStatus.COMPLETED
        record = next(iter(task.records.values()))
        assert record.state is NodeState.FINISHED and record.result == "完成"
        assert len(restored_llm.node_calls) == 1
        assert effects == ["once"]
        assert [message["role"] for message in node.context] == ["user", "assistant", "tool", "assistant"]
        resumed_messages = restored_llm.node_calls[0]
        assert [message for message in resumed_messages if message["role"] == "user"] == [
            {"role": "user", "content": INPUT}
        ]
    finally:
        restored._shutdown_runtime()
