"""门控：工具来源、提示注入与暂停意见。"""
from __future__ import annotations

from typing import Any, cast

from agent.arrange.gate_conditions import GateManager, GateRegistry
from agent.arrange.gates import GateCondition, GateSource, HintMode, tool
from agent.arrange.auto_node.node_state import NodeRecord
from agent.nodes.nodes import NodeOutcome
from fixtures.node_examples import ToolNode
from events.bus import EventBus
from events.contracts import EventTypes
from events.envelope import Event, Verdict
from llm.llm import LLMClient
from llm.reply import Reply, ToolCall
from task_mgr.task import Task


class FakeLLM:
    def __init__(self, replies: list[Reply]) -> None:
        self.replies = list(replies)
        self.calls: list[dict[str, Any]] = []

    def chat(self, messages: Any, tools: Any = (), task_id: Any = None, node_id: Any = None) -> Reply:
        self.calls.append({"messages": list(messages), "tools": list(tools)})
        return self.replies.pop(0)


async def echo(value: str) -> str:
    return f"echo:{value}"


class EchoGate(GateCondition):
    hint_mode = HintMode.BOTH

    def watch(self):
        return [tool("echo")]

    def check(self, source: GateSource) -> bool:
        return True

    def reason(self, source: GateSource) -> str:
        return "工具请求被门控观察到"

    def prompt(self, source: GateSource) -> str:
        return "门控提示：请说明本次工具调用。"


class EventGate(GateCondition):
    hint_mode = HintMode.MOUNT

    def watch(self):
        from agent.arrange.gates import event

        return [event(EventTypes.TOOL_FINISHED)]

    def check(self, source: GateSource) -> bool:
        return True

    def reason(self, source: GateSource) -> str:
        return "工具结束事件"

    def prompt(self, source: GateSource) -> str:
        return "门控事件提示。"


async def test_tool_gate_injects_mount_and_io_prompts() -> None:
    seen: list[GateSource] = []

    class RecordingGate(EchoGate):
        def check(self, source: GateSource) -> bool:
            seen.append(source)
            return True

    fake = FakeLLM([
        Reply(tool_calls=(ToolCall("c1", "echo", {"value": "x"}),), finish_reason="tool_calls"),
        Reply(content="完成"),
    ])
    node = ToolNode(tools=[echo])
    node.llm = cast(LLMClient, fake)
    node.task = Task()
    node.task.records[node.node_id] = NodeRecord(node.node_id, ToolNode)
    bus = EventBus()
    registry = GateRegistry()
    registry.register(RecordingGate())
    node.gate_manager = GateManager(registry, bus)
    node.bus = bus
    result = await node.run("开始")
    assert seen and seen[0].node is not None
    assert seen[0].node.name == "ToolNode" and seen[0].node.id == node.node_id
    assert result.outcome is NodeOutcome.FINISHED
    assert "门控提示" in str(node.context[2]["content"])
    assert "门控提示" in str(fake.calls[1]["messages"][0]["content"])


async def test_gate_verdict_pauses_after_tool() -> None:
    fake = FakeLLM([
        Reply(tool_calls=(ToolCall("c1", "echo", {"value": "x"}),), finish_reason="tool_calls"),
        Reply(content="完成"),
    ])
    node = ToolNode(tools=[echo])
    node.llm = cast(LLMClient, fake)
    node.task = Task()
    bus = EventBus()
    bus.subscribe(lambda event: Verdict.PAUSE, EventTypes.GATE_TRIGGERED, wait=True)
    registry = GateRegistry()
    registry.register(EchoGate())
    node.gate_manager = GateManager(registry, bus)
    node.bus = bus
    result = await node.run("开始")
    assert result.outcome is NodeOutcome.PAUSED
    assert node.cursor.completed_tool_ids == ("c1",)


async def test_event_gate_is_evaluated_for_tool_event() -> None:
    fake = FakeLLM([
        Reply(tool_calls=(ToolCall("c1", "echo", {"value": "x"}),), finish_reason="tool_calls"),
        Reply(content="完成"),
    ])
    node = ToolNode(tools=[echo])
    node.llm = cast(LLMClient, fake)
    node.task = Task()
    bus = EventBus()
    registry = GateRegistry()
    registry.register(EventGate())
    node.gate_manager = GateManager(registry, bus)
    node.bus = bus
    await node.run("开始")
    assert "门控事件提示" in "\n".join(node.gate_prompts)
