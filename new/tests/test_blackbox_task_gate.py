"""任务级门控：Agent 事件路径生成 GateSource，合并意见并统一执行 PAUSE/ABORT。"""
from __future__ import annotations

from pathlib import Path
from typing import Any, cast

from agent.agent import Agent
from agent.arrange.gates import GateCondition, GateSource, SourceKind, event
from agent.nodes.nodes import Node, NodeContract
from agent.nodes.completion import SUMMARY_PROMPT
from fixtures.node_examples import report_reply
from config import Config
from events.contracts import EventTypes
from events.envelope import Event, Verdict
from llm.llm import LLMClient
from llm.reply import Reply
from llm.tools.registry import ToolRegistry
from task_mgr.status import TaskStatus
from task_mgr.store import TaskStore


class Worker(Node):
    contract = NodeContract("处理当前输入", ("input",), "答复", (), "返回答复")
    prompt = "执行任务"


class FakeLLM:
    """把节点请求与编排请求分开记录；没有剩余回复时视为模型选择结束。"""

    def __init__(self, node_replies: list[Reply] | None = None,
                 orchestration_replies: list[Reply] | None = None) -> None:
        self.node_replies = list(node_replies or ())
        self.orchestration_replies = list(orchestration_replies or ())
        self.node_calls: list[Any] = []
        self.orchestration_calls: list[Any] = []

    def chat(self, messages: Any, tools: Any = (), task_id: Any = None, node_id: Any = None) -> Reply:
        if messages[0]["content"] == SUMMARY_PROMPT:
            return report_reply()
        if tools:
            self.orchestration_calls.append((list(messages), list(tools)))
            return self.orchestration_replies.pop(0) if self.orchestration_replies else Reply(content="结束")
        self.node_calls.append((list(messages), task_id, node_id))
        return self.node_replies.pop(0)


class RecordingGate(GateCondition):
    """记录收到的任务级依据；triggered=False 用于验证条件不成立时不发事件。"""

    def __init__(self, watched: Any, *, triggered: bool = True) -> None:
        self.watched = watched
        self.triggered = triggered
        self.sources: list[GateSource] = []

    def watch(self) -> list[Any]:
        return [event(self.watched)]

    def check(self, source: GateSource) -> bool:
        self.sources.append(source)
        return self.triggered

    def reason(self, source: GateSource) -> str:
        return "任务级门控触发"

    def prompt(self, source: GateSource) -> str:
        return "任务级门控提示"


def _agent(tmp_path: Path, fake: FakeLLM, gates: list[GateCondition] | None = None) -> Agent:
    return Agent(
        llm=cast(LLMClient, fake),
        tools=ToolRegistry(),
        first_node=Worker,
        save_dir=tmp_path,
        config=Config(),
        gates=gates or [],
    )


def _waiter(verdict: Verdict):
    def handler(event_object: Event) -> Verdict:
        return verdict

    return handler


def _saved_statuses(tmp_path: Path) -> list[TaskStatus]:
    store = TaskStore(tmp_path)
    return [store.load(path).status for path in sorted(tmp_path.glob("*.save"))]


def test_gate_manager_is_built_before_initialize(tmp_path: Path) -> None:
    agent = _agent(tmp_path, FakeLLM(), [RecordingGate(EventTypes.TASK_FINISHED)])
    assert agent.gate_manager.registry.names() == ["RecordingGate"]


async def test_task_started_gate_pauses_task_before_first_node(tmp_path: Path) -> None:
    fake = FakeLLM()
    gate = RecordingGate(EventTypes.TASK_STARTED)
    agent = _agent(tmp_path, fake, [gate])
    events: list[Event] = []
    agent.bus.subscribe(lambda event_object: events.append(event_object), None)
    agent.bus.subscribe(_waiter(Verdict.PAUSE), EventTypes.GATE_TRIGGERED, wait=True)

    task = await agent.async_run("开始")

    assert task.status is TaskStatus.PAUSED
    assert task.records == {}
    assert fake.node_calls == [] and fake.orchestration_calls == []
    source = gate.sources[0]
    assert source.kind is SourceKind.EVENT
    assert source.name == EventTypes.TASK_STARTED
    assert source.task_id == task.task_id and source.node_id is None
    assert source.payload == {"task_id": task.task_id}
    assert TaskStatus.PAUSED in _saved_statuses(tmp_path)
    names = {event_object.type.name for event_object in events}
    assert {"task.started", "gate.triggered"} <= names


async def test_task_started_gate_abort_terminates_task(tmp_path: Path) -> None:
    fake = FakeLLM()
    gate = RecordingGate(EventTypes.TASK_STARTED)
    agent = _agent(tmp_path, fake, [gate])
    agent.bus.subscribe(_waiter(Verdict.ABORT), EventTypes.GATE_TRIGGERED, wait=True)

    task = await agent.async_run("开始")

    assert task.status is TaskStatus.TERMINATED
    assert task.records == {}
    assert TaskStatus.TERMINATED in _saved_statuses(tmp_path)


async def test_task_started_stricter_verdict_wins_across_gate_and_bus(tmp_path: Path) -> None:
    fake = FakeLLM()
    gate = RecordingGate(EventTypes.TASK_STARTED)
    agent = _agent(tmp_path, fake, [gate])
    agent.bus.subscribe(_waiter(Verdict.PAUSE), EventTypes.GATE_TRIGGERED, wait=True)
    agent.bus.subscribe(_waiter(Verdict.ABORT), EventTypes.TASK_STARTED, wait=True)

    task = await agent.async_run("开始")

    assert task.status is TaskStatus.TERMINATED
    assert task.records == {}


async def test_task_started_bus_waiter_still_controls_without_gate(tmp_path: Path) -> None:
    fake = FakeLLM()
    agent = _agent(tmp_path, fake)
    agent.bus.subscribe(_waiter(Verdict.ABORT), EventTypes.TASK_STARTED, wait=True)

    task = await agent.async_run("开始")

    assert task.status is TaskStatus.TERMINATED
    assert fake.node_calls == []


async def test_task_started_gate_check_false_keeps_running(tmp_path: Path) -> None:
    fake = FakeLLM([Reply(content="完成")], [Reply(content="结束"), Reply(content="结束")])
    gate = RecordingGate(EventTypes.TASK_STARTED, triggered=False)
    agent = _agent(tmp_path, fake, [gate])

    task = await agent.async_run("开始")

    assert task.status is TaskStatus.COMPLETED
    assert len(gate.sources) == 1
    assert len(task.records) == 1


async def test_task_finished_gate_pauses_instead_of_completing(tmp_path: Path) -> None:
    fake = FakeLLM([Reply(content="完成")], [Reply(content="结束"), Reply(content="结束")])
    gate = RecordingGate(EventTypes.TASK_FINISHED)
    agent = _agent(tmp_path, fake, [gate])
    events: list[Event] = []
    agent.bus.subscribe(lambda event_object: events.append(event_object), None)
    agent.bus.subscribe(_waiter(Verdict.PAUSE), EventTypes.GATE_TRIGGERED, wait=True)

    task = await agent.async_run("开始")

    assert task.status is TaskStatus.PAUSED
    assert len(task.records) == 1
    assert next(iter(task.records.values())).state.value == "finished"
    source = gate.sources[0]
    assert source.kind is SourceKind.EVENT and source.node_id is None
    assert source.name == EventTypes.TASK_FINISHED
    assert source.payload["task_id"] == task.task_id
    assert source.payload["status"] == "completed"
    finish = next(event_object for event_object in events if event_object.type == EventTypes.TASK_FINISHED)
    assert finish.data["status"] == "completed"
    statuses = _saved_statuses(tmp_path)
    assert statuses[-1] is TaskStatus.PAUSED and TaskStatus.COMPLETED not in statuses


async def test_task_finished_gate_abort_terminates_instead_of_completing(tmp_path: Path) -> None:
    fake = FakeLLM([Reply(content="完成")], [Reply(content="结束"), Reply(content="结束")])
    gate = RecordingGate(EventTypes.TASK_FINISHED)
    agent = _agent(tmp_path, fake, [gate])
    agent.bus.subscribe(_waiter(Verdict.ABORT), EventTypes.GATE_TRIGGERED, wait=True)

    task = await agent.async_run("开始")

    assert task.status is TaskStatus.TERMINATED
    assert len(task.records) == 1
    assert gate.sources[0].payload["status"] == "completed"
    assert _saved_statuses(tmp_path)[-1] is TaskStatus.TERMINATED


async def test_task_finished_gate_without_waiter_continues(tmp_path: Path) -> None:
    fake = FakeLLM([Reply(content="完成")], [Reply(content="结束"), Reply(content="结束")])
    gate = RecordingGate(EventTypes.TASK_FINISHED)
    agent = _agent(tmp_path, fake, [gate])
    gate_events: list[Event] = []
    agent.bus.subscribe(lambda event_object: gate_events.append(event_object), EventTypes.GATE_TRIGGERED)

    task = await agent.async_run("开始")

    assert task.status is TaskStatus.COMPLETED
    assert len(gate_events) == 1
    assert gate_events[0].data["node_id"] is None
    assert gate_events[0].data["condition"] == "RecordingGate"


async def test_task_finished_bus_waiter_is_applied(tmp_path: Path) -> None:
    fake = FakeLLM([Reply(content="完成")], [Reply(content="结束"), Reply(content="结束")])
    agent = _agent(tmp_path, fake)
    agent.bus.subscribe(_waiter(Verdict.ABORT), EventTypes.TASK_FINISHED, wait=True)

    task = await agent.async_run("开始")

    assert task.status is TaskStatus.TERMINATED
    assert len(task.records) == 1


async def test_from_file_keeps_task_gate_manager(tmp_path: Path) -> None:
    fake = FakeLLM([Reply(content="完成")], [Reply(content="结束"), Reply(content="结束")])
    agent = _agent(tmp_path, fake, [RecordingGate(EventTypes.TASK_STARTED)])
    task = await agent.async_run("开始")
    assert task.status is TaskStatus.COMPLETED
    store = TaskStore(tmp_path)
    saved = next(path for path in tmp_path.glob("*.save") if store.load(path).status is TaskStatus.COMPLETED)
    restored = Agent.from_file(
        saved,
        llm=cast(LLMClient, FakeLLM()),
        tools=ToolRegistry(),
        first_node=Worker,
        save_dir=tmp_path,
        config=Config(),
        gates=[RecordingGate(EventTypes.TASK_FINISHED)],
    )
    assert restored.task is not None and restored.task.status is TaskStatus.COMPLETED
    assert restored.gate_manager.registry.names() == ["RecordingGate"]
