"""共享额度只覆盖实际模型调用，命令和事件循环不占用它。"""
from __future__ import annotations

import asyncio
import threading
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from uuid import UUID

import pytest

from agent.agent import Agent
from agent.arrange.auto_node.main import AutoNode
from agent.context.compression import CompressionPolicy, ContextThreshold, SummaryCompression
from agent.nodes.nodes import NodeOutcome, NodeResult
from config import Config, LLMConfig
from container.container import Container
from container.types import ExecResult
from fixtures.node_examples import TextNode, ToolNode, report_reply
from llm.llm import LLMClient, Model
from llm.reply import Reply, ToolCall, Usage
from llm.tools.base import PythonScriptTool
from llm.tools.bind.tool_processor import BoundTool
from llm.tools.registry import ToolRegistry
from llm.usage import UsageRecorder
from task_mgr.task import Task


def node_for(client: Any) -> TextNode:
    node = TextNode()
    node.llm = cast(LLMClient, client)
    return node


async def test_default_two_requests_overlap_and_third_waits() -> None:
    release = threading.Event()
    two = threading.Event()
    three = threading.Event()
    lock = threading.Lock()
    entered: list[UUID] = []

    class Model:
        def chat(self, messages: Any, tools: Any, *, node_id: UUID, **kwargs: Any) -> Reply:
            with lock:
                entered.append(node_id)
                if len(entered) == 2:
                    two.set()
                if len(entered) == 3:
                    three.set()
            assert release.wait(2), "请求阻塞了调度循环"
            return Reply(content=str(node_id))

    client = Model()
    nodes = [node_for(client) for _ in range(3)]
    tasks = [asyncio.create_task(node.run()) for node in nodes]
    try:
        assert await asyncio.to_thread(two.wait, 1)
        assert not await asyncio.to_thread(three.wait, 0.1)
    finally:
        release.set()
        results = await asyncio.gather(*tasks, return_exceptions=True)
    assert [getattr(r, "content", None) for r in results] == [str(n.node_id) for n in nodes]


def test_request_limit_has_own_config_and_validation() -> None:
    settings = {"llm": {"name": "local", "base_url": "local"}}
    config = Config.load(parameters=settings, environ={"AGENT_LLM_MAX_CONCURRENT": "3"})
    assert config.llm.max_concurrent == 3 and config.arrange.max_concurrent == 4
    with pytest.raises(ValueError, match="llm.max_concurrent"):
        Config.load(parameters=settings, environ={"AGENT_LLM_MAX_CONCURRENT": "0"})


def configure_one(client: Any, tmp_path: Path) -> Agent:
    agent = Agent(llm=cast(LLMClient, client), tools=ToolRegistry(), first_node=TextNode,
                  save_dir=tmp_path, config=Config(llm=LLMConfig(max_concurrent=1)))
    agent.initialize()
    return agent


async def test_cancel_inflight_and_queued_then_error_releases_one_slot(tmp_path: Path) -> None:
    started = threading.Event()
    release = threading.Event()
    advanced = threading.Event()
    entered: list[UUID] = []

    class Model:
        def chat(self, messages: Any, tools: Any, *, node_id: UUID, **kwargs: Any) -> Reply:
            entered.append(node_id)
            if len(entered) == 1:
                started.set()
                assert release.wait(2)
            else:
                advanced.set()
                if len(entered) == 2:
                    raise RuntimeError("模拟请求失败")
            return Reply(content="正常")

    client = Model()
    configure_one(client, tmp_path)
    first, queued, failed, last = [node_for(client) for _ in range(4)]
    running = asyncio.create_task(first.run())
    assert await asyncio.to_thread(started.wait, 1)
    waiting = asyncio.create_task(queued.run())
    await asyncio.sleep(0)  # 让第二个请求进入队列
    running.cancel()
    waiting.cancel()
    await asyncio.gather(running, waiting, return_exceptions=True)
    next_request = asyncio.create_task(failed.run())
    try:
        assert not await asyncio.to_thread(advanced.wait, 0.1)
    finally:
        release.set()
    with pytest.raises(RuntimeError, match="模拟请求失败"):
        await next_request
    assert (await last.run()).content == "正常"
    assert entered == [first.node_id, failed.node_id, last.node_id]
    assert first.cursor.model_round == queued.cursor.model_round == 0


@pytest.mark.parametrize("stage", ["业务", "编排"])
@pytest.mark.parametrize("control", ["强停", "立即暂停"])
async def test_interrupt_does_not_wait_for_model(stage: str, control: str, tmp_path: Path) -> None:
    started = threading.Event()
    release = threading.Event()
    calls: list[UUID | None] = []

    class Model:
        def chat(self, messages: Any, tools: Any, *, node_id: UUID | None, **kwargs: Any) -> Reply:
            calls.append(node_id)
            if (stage == "编排") == (node_id is None):
                started.set()
                assert release.wait(3)
            return report_reply()

    agent = configure_one(Model(), tmp_path)
    workflow = asyncio.create_task(agent.async_run())
    try:
        assert await asyncio.to_thread(started.wait, 1)
        if control == "强停":
            agent.force_stop()
        else:
            agent.pause(immediate=True)
        done, _ = await asyncio.wait([workflow], timeout=0.5)
    finally:
        release.set()
        await workflow
    assert workflow in done, "调度仍在等待同步模型返回"
    if stage == "业务":
        assert len(calls) == 1  # 不接受迟到的回复，也不触发额外交接。
        assert isinstance(agent.arrangement, AutoNode)
        assert next(iter(agent.arrangement.nodes.values())).cursor.model_round == 0


class ImmediateNode(TextNode):
    contract = TextNode.contract

    async def run(self, inputs: Any = None) -> NodeResult:
        return NodeResult(NodeOutcome.FINISHED, "交付")


async def test_handoff_compression_and_orchestration_share_business_limit(tmp_path: Path) -> None:
    started = threading.Event()
    release = threading.Event()
    early = threading.Event()
    loop_thread = threading.get_ident()
    calls: list[tuple[str, int]] = []

    class Model:
        def chat(self, messages: Any, tools: Any, *, node_id: UUID | None, **kwargs: Any) -> Reply:
            if node_id == blocker.node_id:
                started.set()
                assert release.wait(2)
                return Reply(content="完成")
            if not release.is_set():
                early.set()
            if node_id is None:
                kind = "编排"
            elif node_id == history.node_id:
                kind = "压缩" if not history.summary else "业务"
            else:
                kind = "交接"
            calls.append((kind, threading.get_ident()))
            return report_reply() if kind == "交接" else Reply(content="已处理")

    client = Model()
    agent = configure_one(client, tmp_path)
    blocker, history = node_for(client), node_for(client)
    history.task = Task()
    history.context_limit = 1500
    history.compressor = agent.compressor
    # 只有有轮次来源且整个辅助请求放得下的历史才可送去摘要。
    history.compression = CompressionPolicy(SummaryCompression(), [ContextThreshold(800)], 0, 0)
    history.cursor.model_round = 1
    history._append_assistant(Reply(tool_calls=(ToolCall("old", "lookup"),)))
    history._append_tool_result(ToolCall("old", "lookup"), "旧" * 900)
    history._append_input("新")
    arrange = AutoNode(agent.llm, ImmediateNode)
    task = Task()
    arrange.bind_task(task)
    first = asyncio.create_task(blocker.run())
    assert await asyncio.to_thread(started.wait, 1)
    workflow = asyncio.create_task(arrange.run(task.task_id))
    compress = asyncio.create_task(history.run())
    try:
        overlapped = await asyncio.to_thread(early.wait, 0.1)
    finally:
        release.set()
    await asyncio.gather(first, workflow, compress)
    assert not overlapped, calls
    assert {kind for kind, _ in calls} == {"压缩", "交接", "业务", "编排"}
    assert all(worker != loop_thread for _, worker in calls)


@pytest.mark.parametrize("kind", ["普通", "绑定", "容器"])
async def test_command_releases_model_to_peer_without_reordering_tools(kind: str, tmp_path: Path) -> None:
    started = threading.Event()
    answered = threading.Event()
    order: list[str] = []

    def command(code: str) -> str:
        order.append(code)
        if code == "第一条":
            started.set()
            if not answered.wait(1):
                order.append("等待超时")
        return "已执行"

    class ContainerStub:
        def run_python(self, code: str, limits: Any) -> ExecResult:
            return ExecResult(True, 0, stdout=command(code))

    class Model:
        def chat(self, messages: Any, tools: Any, *, node_id: UUID, **kwargs: Any) -> Reply:
            if node_id == peer.node_id:
                order.append("另一节点收到回复")
                answered.set()
            elif not worker.cursor.model_round:
                return Reply(tool_calls=(ToolCall("a", "echo", {"code": "第一条"}),
                                         ToolCall("b", "echo", {"code": "第二条"})))
            return Reply(content="完成")

    client = Model()
    agent = configure_one(client, tmp_path)
    tool: Any = command
    if kind == "容器":
        tool = PythonScriptTool(cast(Container, ContainerStub()))
    elif kind == "绑定":
        tool = BoundTool(command, [])
    agent.tools.register(tool, name="echo", spec={"name": "echo"})
    worker = ToolNode(shared_tools=agent.tools)
    worker.llm = agent.llm
    peer = node_for(client)
    running = asyncio.create_task(worker.run())
    assert await asyncio.to_thread(started.wait, 2)
    await peer.run()
    await running
    assert order == ["第一条", "另一节点收到回复", "第二条"]
    assert worker.cursor.completed_tool_ids == ("a", "b")
    assert [msg["tool_call_id"] for msg in worker.context if msg["role"] == "tool"] == ["a", "b"]


async def test_concurrent_first_requests_share_transport_and_count_both(monkeypatch: pytest.MonkeyPatch) -> None:
    creating = threading.Event()
    release = threading.Event()
    duplicated = threading.Event()
    workers = threading.Barrier(2, timeout=2)
    transports: list[Any] = []

    def create(**kwargs: Any) -> Any:
        workers.wait()  # 客户端初始化必须互斥，真正的发送不能互斥。
        choice = SimpleNamespace(finish_reason="stop", message=SimpleNamespace(content="完成", tool_calls=[]))
        return SimpleNamespace(choices=[choice], usage=Usage(3, 2, 5))

    def connect(**kwargs: Any) -> Any:
        transport = SimpleNamespace(chat=SimpleNamespace(completions=SimpleNamespace(create=create)))
        transports.append(transport)
        if len(transports) > 1:
            duplicated.set()
        creating.set()
        assert release.wait(2)
        return transport

    monkeypatch.setattr("llm.llm.OpenAI", connect)
    usage = UsageRecorder()
    llm = LLMClient(Model("local", "local"), usage=usage)
    first = asyncio.create_task(node_for(llm).run())
    assert await asyncio.to_thread(creating.wait, 1)
    second = asyncio.create_task(node_for(llm).run())
    try:
        await asyncio.to_thread(duplicated.wait, 0.1)
    finally:
        release.set()
    await asyncio.gather(first, second)
    assert len(transports) == 1
    assert (usage.requests, usage.total) == (2, Usage(6, 4, 10))
