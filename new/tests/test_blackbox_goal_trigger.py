"""目标和触发器仅按文件选装，创建输入不能冒充外部信号。"""
import asyncio
import json
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from pathlib import Path
from shutil import copyfile
from threading import Barrier, Event
from typing import Any, cast
from uuid import uuid4

import pytest

from agent.agent import Agent
from agent.arrange.auto_node.main import AutoNode
from agent.arrange.auto_node.node_state import NodeState
from agent.nodes.loader import NodeLoader
from agent.nodes.nodes import Node, NodeContract, NodeOutcome, NodeResult
from agent.nodes.registry import NodeRegistry
from agent.resources import AgentResources
from config import ArrangeConfig, Config
from events.contracts import EventTypes
from events.envelope import Verdict
from llm.llm import LLMClient
from llm.reply import Reply, ToolCall
from llm.tools.registry import ToolRegistry
from task_mgr.checkpoint import CheckpointValue
from task_mgr.status import TaskStatus
from task_mgr.store import TaskStore


def _load_optional(directory: Path, *names: str) -> NodeRegistry:
    source = Path(__file__).resolve().parents[1] / "nodes" / "goal_trigger"
    for name in names:
        copyfile(source / f"{name}.py", directory / f"{name}.py")
    registry = NodeRegistry()
    loader = NodeLoader(registry, directory)
    loader.load_all()
    assert not loader.errors
    return registry


@pytest.mark.parametrize("names", [(), ("GoalNode",), ("TriggerNode",), ("GoalNode", "TriggerNode")])
def test_optional_loading(tmp_path: Path, names: tuple[str, ...]):
    assert _load_optional(tmp_path, *names).names() == sorted(names)


@pytest.mark.parametrize("mode", ["set", "milestone"])
def test_optional_goal(tmp_path: Path, mode: str):
    node = _load_optional(tmp_path, "GoalNode").get("GoalNode")()
    result = asyncio.run(node.run({"mode": mode, "goal": "发布"}))
    assert result == NodeResult(NodeOutcome.FINISHED, {"mode": mode, "goal": "发布"})


def test_optional_goal_check(tmp_path: Path):
    node = _load_optional(tmp_path, "GoalNode").get("GoalNode")()
    inputs = {"mode": "check", "goal": "发布"}
    assert asyncio.run(node.run({**inputs, "achieved": False})) == NodeResult(NodeOutcome.PAUSED, reason="goal")
    result = asyncio.run(node.run({**inputs, "achieved": True}))
    assert result == NodeResult(NodeOutcome.FINISHED, {"mode": "check", "goal": "发布", "achieved": True})


@pytest.mark.parametrize("inputs", [
    None, {"mode": "set"}, {"goal": "发布"}, {"mode": "set", "goal": "   "},
    {"mode": "set", "goal": 1}, {"mode": "未知", "goal": "发布"},
    {"mode": "check", "goal": "发布"}, {"mode": "check", "goal": "发布", "achieved": 1},
    {"mode": "check", "goal": "发布", "achieved": "false"},
])
def test_optional_goal_invalid(tmp_path: Path, inputs: object):
    node = _load_optional(tmp_path, "GoalNode").get("GoalNode")()
    with pytest.raises(ValueError):
        asyncio.run(node.run(inputs))


def test_optional_trigger(tmp_path: Path):
    node = _load_optional(tmp_path, "TriggerNode").get("TriggerNode")()
    with pytest.raises(ValueError):
        asyncio.run(node.run({"payload": "伪造信号"}))
    assert asyncio.run(node.run()) == NodeResult(NodeOutcome.PAUSED, reason="trigger")


class _Work(Node):
    contract = NodeContract("独立工作", ("input",), "原文", (), "原文已交付")
    prompt = "交付原文"

    async def run(self, inputs: Any = None) -> NodeResult:
        return self.check_result(NodeResult(NodeOutcome.FINISHED, inputs))


class _Model:
    def __init__(self):
        self.requests: list[dict[str, Any]] = []
        self.decisions: list[dict[str, Any]] = []

    def chat(self, messages, tools=(), **kwargs):
        if tools:
            self.requests.append(json.loads(messages[-1]["content"]))
            if self.decisions:
                decisions, self.decisions = self.decisions, []
                return Reply(tool_calls=(ToolCall("1", "next_node", {"decisions": decisions}),))
        return Reply(content="结束")


def _runtime(path: Path, concurrency: int = 1):
    directory = path / "nodes"
    directory.mkdir(parents=True)
    for name in ("GoalNode.py", "TriggerNode.py"):
        copyfile(Path(__file__).resolve().parents[1] / "nodes" / "goal_trigger" / name, directory / name)
    model = _Model()
    agent = Agent(llm=cast(LLMClient, model), tools=ToolRegistry(), first_node=_Work,
                  config=Config(arrange=ArrangeConfig(max_concurrent=concurrency)),
                  save_dir=path, resources=AgentResources(nodes_dir=directory))
    agent.initialize()
    assert isinstance(agent.arrangement, AutoNode)
    return agent, agent.arrangement, model


def _join(agent: Agent):
    thread = agent._runner_thread
    assert thread is not None
    thread.join(timeout=5)
    assert not thread.is_alive() and agent._runner_error is None


@pytest.mark.parametrize("name", ["TriggerNode", "GoalNode"])
def test_signal_outlives_delivery_loop(tmp_path: Path, name: str):
    """投递协程退出不取消自动续跑，也不重放已完成的工作。"""
    agent, arr, _ = _runtime(tmp_path)
    inputs = {"mode": "check", "goal": "发布", "achieved": False} if name == "GoalNode" else None
    target = arr.start_node(arr.node_registry.get(name), inputs)
    work = arr.start_node(_Work, {"input": "独立"})
    started = []
    agent.event(EventTypes.NODE_STARTED)(lambda _, data: started.append(data["node_id"]))
    task = asyncio.run(agent.async_run())
    assert work.finished and target.state is NodeState.PAUSED

    async def deliver():
        if name == "GoalNode":
            agent.update_goal(target.node_id, achieved=True)
        else:
            agent.trigger(target.node_id, 42)

    asyncio.run(deliver())
    _join(agent)
    assert task.status is TaskStatus.COMPLETED
    assert target.result == ({**inputs, "achieved": True} if inputs else {"payload": 42})
    assert started.count(work.node_id) == 1


def test_signal_isolation(tmp_path: Path):
    """单并发也能越过两个等待节点，按实例逆序投递。"""
    agent, arr, _ = _runtime(tmp_path)
    trigger = arr.node_registry.get("TriggerNode")
    first, second = arr.start_node(trigger), arr.start_node(trigger)
    work = arr.start_node(_Work, {"input": "独立"})
    task = asyncio.run(agent.async_run())
    assert work.finished and not arr.is_done()
    agent.trigger(second.node_id, None)
    _join(agent)
    assert second.result == {"payload": None} and first.state is NodeState.PAUSED
    agent.pause()
    payload: list[CheckpointValue] = [1]
    agent.trigger(first.node_id, {"值": payload})
    payload.append(2)
    assert task.status is TaskStatus.PAUSED and first.result is None
    with pytest.raises(ValueError):
        agent.trigger(first.node_id, None)
    agent.resume()
    _join(agent)
    assert first.result == {"payload": {"值": [1]}} and arr.is_done()


def test_signal_goal(tmp_path: Path):
    agent, arr, model = _runtime(tmp_path)
    inputs = {"mode": "check", "goal": "发布", "achieved": False}
    goal = arr.start_node(arr.node_registry.get("GoalNode"), inputs)
    task = asyncio.run(agent.async_run("全局目标"))
    original = task.task_id
    for invalid in (False, 1):
        with pytest.raises(ValueError):
            agent.update_goal(goal.node_id, achieved=cast(Any, invalid))
    model.decisions.append({"kind": "create_node", "node": "_Work",
                            "inputs": {"input": {"$result": str(goal.node_id)}}})
    agent.update_goal(goal.node_id, achieved=True)
    _join(agent)
    assert goal.result == {**inputs, "achieved": True} and goal.inputs == inputs
    assert list(task.records.values())[-1].result == {"input": goal.result}
    assert task.task_id == original and task.status is TaskStatus.COMPLETED
    assert model.requests[-1]["changed"] == [] and model.requests[-1]["objective"] == "全局目标"


def test_signal_reject(tmp_path: Path):
    agent, arr, model = _runtime(tmp_path)
    target = arr.start_node(arr.node_registry.get("TriggerNode"))
    key = target.node_id
    other, foreign, _ = _runtime(tmp_path / "其他")
    gated = foreign.start_node(foreign.node_registry.get("TriggerNode"))
    other.event(EventTypes.NODE_STARTED, wait=True)(lambda *_: Verdict.PAUSE)
    asyncio.run(other.async_run())
    assert gated.state is NodeState.PAUSED
    with pytest.raises(ValueError):
        other.trigger(gated.node_id, None)
    with pytest.raises(ValueError):
        agent.trigger(key, None)
    model.decisions.append({"kind": "wake", "target": str(key)})
    asyncio.run(agent.async_run())
    assert arr.rejected() and target.state is NodeState.PAUSED
    before = deepcopy((target.snapshot(), arr.export_state()))
    circular: list[Any] = []
    circular.append(circular)
    for invalid in (lambda: agent.trigger(uuid4(), None), lambda: agent.trigger(gated.node_id, None),
                    lambda: agent.trigger(key, circular), lambda: agent.trigger(key, cast(Any, object())),
                    lambda: agent.update_goal(key, achieved=True), lambda: agent.resume_node(key)):
        with pytest.raises(ValueError):
            invalid()
        assert (target.snapshot(), arr.export_state()) == before
    agent.resume()
    _join(agent)
    assert target.state is NodeState.PAUSED and not arr.is_done()
    agent.terminate()
    with pytest.raises(ValueError):
        agent.trigger(key, None)


def test_signal_race_callback(tmp_path: Path):
    agent, arr, _ = _runtime(tmp_path)
    target = arr.start_node(arr.node_registry.get("TriggerNode"))
    agent.event(EventTypes.NODE_PAUSED)(lambda _, data: agent.trigger(data["node_id"], "同步"))
    task = asyncio.run(agent.async_run())
    assert target.result == {"payload": "同步"} and task.status is TaskStatus.COMPLETED
    assert not agent.bus.errors


def test_signal_race_exit(tmp_path: Path):
    """任务退出事件尚未返回时，两个调用方竞争同一实例。"""
    agent, arr, _ = _runtime(tmp_path)
    target = arr.start_node(arr.node_registry.get("TriggerNode"))
    exiting, release = Event(), Event()
    finished = []
    agent.event(EventTypes.NODE_FINISHED)(lambda _, data: finished.append(data["node_id"]))

    @agent.event(EventTypes.TASK_FINISHED)
    def hold(*_):
        exiting.set()
        release.wait(5)

    barrier = Barrier(2)
    successes = []

    def send(value: int):
        barrier.wait(5)
        try:
            agent.trigger(target.node_id, value)
        except ValueError:
            return
        successes.append(value)

    agent.run()
    try:
        assert exiting.wait(5)
        with ThreadPoolExecutor(2) as pool:
            list(pool.map(send, [1, 2]))
    finally:
        release.set()
    _join(agent)
    assert len(successes) == 1 and target.result == {"payload": successes[0]}
    assert finished == [target.node_id]


def test_signal_wakes_wait(tmp_path: Path):
    agent, arr, _ = _runtime(tmp_path, 2)
    ready, finished = Event(), Event()
    release = asyncio.Event()

    class Slow(_Work):
        async def run(self, inputs: Any = None) -> NodeResult:
            await release.wait()
            return await super().run(inputs)

    target = arr.start_node(arr.node_registry.get("TriggerNode"))
    arr.start_node(Slow, {"input": "慢任务"})

    @agent.event(EventTypes.NODE_PAUSED)
    def notify(*_):
        # 当前调度轮让出执行权后再从另一线程投递。
        asyncio.get_running_loop().call_soon(ready.set)

    agent.event(EventTypes.NODE_FINISHED)(lambda _, data: finished.set() if data["node_id"] == target.node_id else None)

    async def drive():
        runner = asyncio.create_task(agent.async_run())
        try:
            assert await asyncio.to_thread(ready.wait, 3)
            await asyncio.to_thread(agent.trigger, target.node_id, None)
            assert await asyncio.to_thread(finished.wait, 3)
        finally:
            release.set()
            await runner

    asyncio.run(drive())


def _restore(path: Path) -> Agent:
    return Agent.from_file(path, llm=cast(LLMClient, _Model()), tools=ToolRegistry(), first_node=_Work,
                           save_dir=path.parent, resources=AgentResources(nodes_dir=path.parent / "nodes"))


@pytest.mark.parametrize("name", ["TriggerNode", "GoalNode"])
@pytest.mark.parametrize("phase", ["waiting", "received", "consumed"])
def test_restore_phases(tmp_path: Path, name: str, phase: str):
    """从真实存档续跑：等待不启动、收信不丢失、交接不重复启动。"""
    agent, arr, _ = _runtime(tmp_path)
    inputs = {"mode": "check", "goal": "发布", "achieved": False} if name == "GoalNode" else None
    record = arr.start_node(arr.node_registry.get(name), inputs)
    paused = []
    agent.event(EventTypes.NODE_PAUSED)(lambda _, data: paused.append(data["node_id"]))
    original_id = asyncio.run(agent.async_run()).task_id
    assert paused == [record.node_id]
    node_id = paused[0]

    def send(target: Agent):
        if name == "GoalNode":
            target.update_goal(node_id, achieved=True)
        else:
            target.trigger(node_id, None)

    if phase != "waiting":
        agent.pause()
        send(agent)
    path = agent.save()
    if phase == "consumed":
        agent.resume()
        _join(agent)
        store = TaskStore(tmp_path)
        path = next(p for p in tmp_path.glob("*.save")
                    if (entry := store.load(p).nodes[0]).result is not None and entry.state is NodeState.RUNNING)
    restored = _restore(path)
    task = restored.task
    assert task is not None and task.task_id == original_id and task.status is TaskStatus.PAUSED
    events = []
    restored.event([EventTypes.NODE_STARTED, EventTypes.NODE_FINISHED])(lambda event, _: events.append(event))
    if phase != "waiting":
        with pytest.raises(ValueError):
            send(restored)
    restored.resume()
    _join(restored)
    if phase == "waiting":
        assert not events and task.status is TaskStatus.RUNNING
        send(restored)
        _join(restored)
    assert events == ([EventTypes.NODE_STARTED] if phase != "consumed" else []) + [EventTypes.NODE_FINISHED]
    assert task.status is TaskStatus.COMPLETED
    result = task.records[node_id]
    assert result.finished and result.completion_summary
    assert result.result == ({"mode": "check", "goal": "发布", "achieved": True} if inputs else {"payload": None})
    with pytest.raises(ValueError):
        send(_restore(restored.save()))


@pytest.mark.parametrize("external", [
    {"kind": "goal", "phase": "waiting"}, {"kind": "trigger", "phase": "received"},
    {"kind": "trigger", "phase": "consumed"}, {"kind": "trigger", "phase": "未知"},
    {"kind": "trigger", "phase": "waiting", "value": None},
])
def test_restore_invalid(tmp_path: Path, external: dict):
    agent, arr, _ = _runtime(tmp_path)
    record = arr.start_node(arr.node_registry.get("TriggerNode"))
    asyncio.run(agent.async_run())
    store = TaskStore(tmp_path)
    checkpoint = store.load(agent.save())
    checkpoint.arrange_state["record_memory"] = {str(record.node_id): {"external": external}}
    with pytest.raises(ValueError, match="external"):
        _restore(store.save_checkpoint(checkpoint))


def test_restore_start_gate(tmp_path: Path):
    """没有外部等待标记的启动暂停仍按普通旧快照处理。"""
    agent, arr, _ = _runtime(tmp_path)
    record = arr.start_node(arr.node_registry.get("TriggerNode"))
    agent.event(EventTypes.NODE_STARTED, wait=True)(lambda *_: Verdict.PAUSE)
    asyncio.run(agent.async_run())
    restored = _restore(agent.save())
    with pytest.raises(ValueError):
        restored.trigger(record.node_id, None)
    restored.resume()
    _join(restored)
    restored.trigger(record.node_id, None)
    _join(restored)
    assert restored.task is not None and restored.task.status is TaskStatus.COMPLETED


def test_restore_pending_signals(tmp_path: Path):
    """历史队列里的等待项不执行，重复的收信项只交付一次。"""
    agent, arr, _ = _runtime(tmp_path)
    trigger = arr.node_registry.get("TriggerNode")
    waiting, received = arr.start_node(trigger), arr.start_node(trigger)
    asyncio.run(agent.async_run())
    agent.pause()
    agent.trigger(received.node_id, "已收")
    store = TaskStore(tmp_path)
    checkpoint = store.load(agent.save())
    checkpoint.arrange_state["pending"] = [str(waiting.node_id), str(received.node_id), str(received.node_id)]
    restored = _restore(store.save_checkpoint(checkpoint))
    assert isinstance(restored.arrangement, AutoNode)
    assert list(restored.arrangement.pending) == [received.node_id]
    restored.resume()
    _join(restored)
    assert restored.task is not None
    assert restored.task.records[waiting.node_id].waiting_external
    assert restored.task.records[received.node_id].result == {"payload": "已收"}


def test_restore_unbound_signal(tmp_path: Path):
    """损坏的实例标识不能让等待悄悄变成普通暂停。"""
    agent, arr, _ = _runtime(tmp_path)
    arr.start_node(arr.node_registry.get("TriggerNode"))
    asyncio.run(agent.async_run())
    store = TaskStore(tmp_path)
    checkpoint = store.load(agent.save())
    checkpoint.arrange_state["record_memory"] = {
        str(uuid4()): {"external": {"kind": "trigger", "phase": "waiting"}},
    }
    with pytest.raises(ValueError, match="external"):
        _restore(store.save_checkpoint(checkpoint))
