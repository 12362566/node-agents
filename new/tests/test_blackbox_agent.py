"""Agent 生命周期：运行、保存、恢复与终止。"""
from __future__ import annotations

from pathlib import Path
from typing import Any, cast

from config import Config
from agent.agent import Agent
from agent.nodes.nodes import Node, NodeContract
from agent.nodes.completion import SUMMARY_PROMPT
from fixtures.node_examples import report_reply
from llm.llm import LLMClient
from llm.reply import Reply
from llm.tools.registry import ToolRegistry
from task_mgr.status import TaskStatus
from task_mgr.store import TaskStore


class Worker(Node):
    contract = NodeContract("处理当前输入", ("input",), "答复", (), "返回答复")
    prompt = "执行任务"


class PausingNode(Worker):
    async def run(self, inputs: Any = None):
        if not getattr(self, "_paused_once", False):
            self._paused_once = True
            self.pause()
        return await super().run(inputs)


class FakeLLM:
    def __init__(self, node_replies: list[Reply], orchestration_replies: list[Reply]) -> None:
        self.node_replies = list(node_replies)
        self.orchestration_replies = list(orchestration_replies)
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


def _agent(tmp_path: Path, fake: FakeLLM) -> Agent:
    return Agent(
        llm=cast(LLMClient, fake),
        tools=ToolRegistry(),
        first_node=Worker,
        save_dir=tmp_path,
        config=Config(),
    )


async def test_async_run_completes_and_saves(tmp_path: Path) -> None:
    fake = FakeLLM([Reply(content="完成")], [Reply(content="结束"), Reply(content="结束")])
    agent = _agent(tmp_path, fake)
    task = await agent.async_run("开始")
    assert task.status is TaskStatus.COMPLETED
    assert len(task.records) == 1
    assert task.records[list(task.records)[0]].state.value == "finished"
    assert task.records[list(task.records)[0]].result == "完成"
    saved = list(tmp_path.glob("*.save"))
    assert len(saved) >= 1


def test_run_starts_background_and_returns_task(tmp_path: Path) -> None:
    fake = FakeLLM([Reply(content="完成")], [Reply(content="结束"), Reply(content="结束")])
    agent = _agent(tmp_path, fake)
    task = agent.run("开始")
    assert task.status in (TaskStatus.CREATED, TaskStatus.RUNNING, TaskStatus.COMPLETED)
    assert agent._runner_thread is not None
    agent._runner_thread.join(timeout=3)
    assert task.status is TaskStatus.COMPLETED
    assert len(task.records) == 1


async def test_events_initial_input_and_task_backref(tmp_path: Path) -> None:
    fake = FakeLLM([Reply(content="完成")], [Reply(content="结束"), Reply(content="结束")])
    agent = _agent(tmp_path, fake)
    events: list[Any] = []
    agent.bus.subscribe(lambda event: events.append(event), None)
    task = await agent.async_run("开始")
    types = {event.type.name for event in events}
    assert {"task.started", "node.started", "node.finished", "task.finished"} <= types
    assert all(event.time > 0 for event in events)
    node = next(iter(task.nodes.values()))
    assert node.context[0] == {"role": "user", "content": "开始"}
    assert task.agent is agent


async def test_resume_node_wakes_a_paused_node_and_keeps_task_running(tmp_path: Path) -> None:
    fake = FakeLLM(
        [Reply(content="完成")],
        [Reply(content="结束"), Reply(content="结束"), Reply(content="结束")],
    )
    agent = Agent(
        llm=cast(LLMClient, fake),
        tools=ToolRegistry(),
        first_node=PausingNode,
        save_dir=tmp_path,
        config=Config(),
    )
    task = await agent.async_run("开始")
    assert task.status is TaskStatus.RUNNING
    node_id = next(iter(task.records))
    assert task.records[node_id].state.value == "paused"
    agent.resume_node(node_id)
    if agent._runner_task is not None:
        await agent._runner_task
    elif agent._runner_thread is not None:
        agent._runner_thread.join(timeout=3)
    assert task.status is TaskStatus.COMPLETED


async def test_resume_after_pause_starts_background_run(tmp_path: Path) -> None:
    fake = FakeLLM([Reply(content="完成")], [Reply(content="结束"), Reply(content="结束")])
    agent = _agent(tmp_path, fake)
    agent.initialize()
    agent.pause()
    task = agent.resume()
    if agent._runner_task is not None:
        await agent._runner_task
    elif agent._runner_thread is not None:
        agent._runner_thread.join(timeout=3)
    assert task.status is TaskStatus.COMPLETED


async def test_pause_save_failure_keeps_paused_error(tmp_path: Path) -> None:
    fake = FakeLLM([], [])
    missing = tmp_path / "missing"
    agent = Agent(
        llm=cast(LLMClient, fake),
        tools=ToolRegistry(),
        first_node=Worker,
        save_dir=missing,
        config=Config(),
    )
    agent.initialize()
    with __import__("pytest").raises(RuntimeError, match="保存失败"):
        agent.pause()
    assert agent.task is not None


async def test_terminate_before_run_marks_task_terminated(tmp_path: Path) -> None:
    fake = FakeLLM([], [])
    agent = _agent(tmp_path, fake)
    agent.initialize()
    agent.terminate()
    assert agent.task is not None and agent.task.status is TaskStatus.TERMINATED


async def test_from_file_restores_nodes_and_status(tmp_path: Path) -> None:
    fake = FakeLLM([Reply(content="完成")], [Reply(content="结束"), Reply(content="结束")])
    agent = _agent(tmp_path, fake)
    task = await agent.async_run("开始")
    store = TaskStore(tmp_path)
    saved = next(path for path in tmp_path.glob("*.save") if store.load(path).status is TaskStatus.COMPLETED)
    restored = Agent.from_file(
        saved,
        llm=cast(LLMClient, FakeLLM([], [])),
        tools=ToolRegistry(),
        first_node=Worker,
        save_dir=tmp_path,
        config=Config(),
    )
    assert restored.task is not None
    assert restored.task.status is TaskStatus.COMPLETED
    assert len(restored.task.nodes) == 1
    node = next(iter(restored.task.nodes.values()))
    assert node.llm is restored.llm
    assert node.task is restored.task
    assert restored.arrangement is not None
    assert restored.arrangement.task is restored.task
