"""经过节点、脚本工具和任务级 RPC 验证主题投递；常驻进程替身只解释测试指令。"""
from __future__ import annotations

import asyncio
import json
import os
import tempfile
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any, cast
from uuid import UUID, uuid4

import pytest

from agent.agent import Agent
from agent.arrange.auto_node.main import AutoNode
from agent.arrange.auto_node.node_state import NodeRecord, NodeState
from agent.arrange.tree import TreeArrange, TreeRoot
from agent.arrange.tree.checkpoint import prepare_tree
from agent.arrange.tree.state import Branch, NodeMode
from agent.nodes.nodes import Node, NodeContract, NodeOutcome, NodeResult
from agent.plugin.mount import Mount
from agent.plugin.registry import PluginRegistry
from agent.plugin.topics import TopicBus
from config import ArrangeConfig, Config
from container.agent.client.client import TaskClient
from container.agent.server.caller_check import CallerCheck
from container.agent.server.task_server import TaskServer
from container.types import ContainerConfig, ExecResult
from events.bus import EventBus
from events.contracts import EventTypes
from events.envelope import Verdict
from llm.llm import LLMClient
from llm.reply import Reply, ToolCall
from llm.tools.base import PythonScriptTool
from llm.tools.registry import ToolRegistry
from task_mgr.status import TaskStatus
from task_mgr.store import TaskStore
from task_mgr.task import Task


class Peer(Node):
    contract = NodeContract("验证", ("input",), "报告", ("python_script",), "交付报告")
    plugins = [TopicBus]
    topic_group = "审查"


class Other(Peer):
    topic_group = "其他组"


class Plain(Peer):
    plugins = []


class Channel:
    def __init__(self, task: Task, server: TaskServer):
        self.task = task
        registry = PluginRegistry()
        registry.register(TopicBus)
        self.mount = Mount(server, registry, task_id=task.task_id)
        self.rpc = TaskClient(server.location).plugin("TopicBus")
        self.tickets: list[str | None] = []
        self.results: list[Any] = []
        self.tools = ToolRegistry()
        tool = PythonScriptTool(task.container)
        self.tools.register(tool, tool.spec(), tool.NAME)

    def run_python(self, code: str, limits: Any, *, env: dict[str, str]) -> ExecResult:
        ticket = env.get("AGENT_TOPIC_TICKET")
        self.tickets.append(ticket)
        for method, *args in json.loads(code):
            self.results.append(getattr(self.rpc, method)(*args, ticket=ticket))
        return ExecResult(True)

    def chat(self, *args: Any, **kwargs: Any) -> Reply:
        return Reply(content="报告")

    def peer(self, cls: type[Node] = Peer) -> Node:
        node = cls(shared_tools=self.tools)
        node.task, node.llm, node.mount = self.task, cast(LLMClient, self), self.mount
        self.mount.apply(node, None)
        record = NodeRecord(node.node_id, cls)
        self.task.nodes[node.node_id] = node
        self.task.records[node.node_id] = record
        record.transition(NodeState.RUNNING)
        return node


@pytest.fixture
def channel(monkeypatch: pytest.MonkeyPatch) -> Iterator[Channel]:
    task = Task()
    server = TaskServer(str(task.task_id), CallerCheck({os.getpid()}, os.getuid()))
    server.start()
    try:
        channel = Channel(task, server)
        monkeypatch.setattr(task.container, "_started", True)
        monkeypatch.setattr(task.container, "proxy_socket", Path("client.sock"))
        monkeypatch.setattr(task.container, "resident_handle", channel)
        yield channel
    finally:
        server.close()


def script(*actions: tuple[str, ...]) -> ToolCall:
    return ToolCall(str(uuid4()), "python_script", {"code": json.dumps(actions)})


def invoke(node: Node, *actions: tuple[str, ...]) -> None:
    node.cursor.pending_tool_calls = (script(*actions),)
    assert asyncio.run(node.run()).outcome is NodeOutcome.FINISHED
    result = json.loads(next(m["content"] for m in reversed(node.context) if m["role"] == "tool"))
    assert result.get("success"), result


def messages(node: Node) -> list[dict[str, Any]]:
    return [item for m in node.context if m["role"] == "user" and "topic_messages" in m["content"]
            for item in json.loads(m["content"])["topic_messages"]]


def test_same_group_bidirectional_fanout_and_unsubscribe(channel: Channel) -> None:
    a, b, c, d = channel.peer(), channel.peer(), channel.peer(), channel.peer(Other)
    sub = ("subscribe", "验证")
    for node in (a, b, c, d):
        invoke(node, sub, sub)
    invoke(b, ("publish", "验证", "通过"), ("publish", "无关", "无关"))
    assert channel.results[-2:] == [2, 0]
    invoke(c, ("publish", "验证", "复查"))
    invoke(a, ("unsubscribe", "验证"), ("publish", "验证", "已收到"))
    invoke(b, ("publish", "验证", "下一条"))
    invoke(a)
    invoke(d)
    assert [(m["sender_id"], m["topic"], m["message"]) for m in messages(a)] == [
        (str(b.node_id), "验证", "通过"), (str(c.node_id), "验证", "复查"),
    ]
    assert messages(a)[0]["sender"] == {"id": str(b.node_id), "name": "Peer",
                                        "role": None, "status": "running"}
    assert [m["message"] for m in messages(b)] == ["复查", "已收到"]
    assert messages(d) == []


def test_topic_group_belongs_to_each_instance(channel: Channel, monkeypatch: pytest.MonkeyPatch) -> None:
    older, sender = channel.peer(), channel.peer()
    invoke(older, ("subscribe", "验证"))
    # 改变后续实例的默认分组，不能让既有发布者跨组投递。
    monkeypatch.setattr(Peer, "topic_group", "新组")
    newer = channel.peer()
    invoke(newer, ("subscribe", "验证"))
    invoke(sender, ("publish", "验证", "原组报告"))
    invoke(older)
    invoke(newer)
    assert [item["message"] for item in messages(older)] == ["原组报告"]
    assert not messages(newer)


def test_ticket_is_ephemeral_and_only_for_declared_nodes(channel: Channel) -> None:
    peer = channel.peer()
    invoke(peer, ("subscribe", "验证"))
    ticket = channel.tickets[-1]
    assert ticket and ticket not in json.dumps(peer.export_state())
    with pytest.raises(PermissionError):
        channel.rpc.publish("验证", "过期", ticket=ticket)
    with pytest.raises(PermissionError):
        channel.rpc.subscribe("验证", ticket=str(peer.node_id))
    plain = channel.peer(Plain)
    invoke(plain)
    assert channel.tickets[-1] is None
    assert plain.tool_receipts == {"python_script": 1}
    assert channel.tools.names() == ["python_script"]


class Exchange:
    """第一个节点等待，第二个节点发布。编排器不主动 wake。"""

    def __init__(self, send: Callable[..., ToolCall] = script, *, ack: bool = False) -> None:
        self.send = send
        self.ack = ack
        self.waiter: UUID | None = None
        self.publisher: UUID | None = None
        self.order: list[UUID] = []

    def chat(self, messages: Any, tools: Any, *, node_id: UUID | None, **kwargs: Any) -> Reply:
        if node_id is None or messages[0]["content"].startswith("[completion_summary]"):
            return Reply(content="结束")
        if node_id not in (self.waiter, self.publisher):
            # 树的管理根不调用业务插件。
            if self.waiter is None or self.order.count(self.waiter) < 2:
                return Reply(tool_calls=(ToolCall(str(uuid4()), "tree_wait", {"until": "children"}),))
            return Reply(tool_calls=(ToolCall(str(uuid4()), "tree_finish", {"sources": [str(self.waiter)]}),))
        self.order.append(node_id)
        if self.order.count(node_id) == 1:
            if node_id == self.waiter:
                return Reply(tool_calls=(self.send(("subscribe", "验证"), ("wait_message",)),))
            if self.ack:
                return Reply(tool_calls=(self.send(("subscribe", "回执"), ("publish", "验证", "通过"),
                                                   ("wait_message",)),))
            return Reply(tool_calls=(self.send(("publish", "验证", "通过")),))
        if self.ack and node_id == self.waiter and self.order.count(node_id) == 2:
            return Reply(tool_calls=(self.send(("publish", "回执", "已收到")),))
        return Reply(content="交付")


def setup(kind: type, channel: Channel, model: Exchange, worker: type[Node] = Peer) -> Any:
    arrangement = kind(model, Peer, max_concurrent=1, tools=channel.tools)
    channel.task.status = TaskStatus.RUNNING
    arrangement.bind_task(channel.task)
    arrangement.mount = channel.mount
    if kind is TreeArrange:
        arrangement.create(TreeRoot, {"input": "验证"}, Branch(None, NodeMode.MANAGER))
    model.waiter = spawn(arrangement, worker)
    return arrangement


def spawn(arrangement: Any, worker: type[Node] = Peer) -> UUID:
    if isinstance(arrangement, TreeArrange):
        return arrangement.create(worker, None, Branch(arrangement.root_id, NodeMode.WORKER))
    return arrangement.start_node(worker).node_id


def run(arrangement: Any) -> None:
    async def drive() -> None:
        await asyncio.wait_for(arrangement.run(arrangement.task.task_id), timeout=5)
    asyncio.run(drive())


@pytest.mark.parametrize("kind", [AutoNode, TreeArrange])
def test_wait_releases_only_slot_and_fills_next_round(kind: type, channel: Channel) -> None:
    model = Exchange()
    arr = setup(kind, channel, model)
    model.publisher = spawn(arr)
    run(arr)
    assert model.order == [model.waiter, model.publisher, model.publisher, model.waiter]
    assert [m["message"] for m in messages(arr.nodes[model.waiter])] == ["通过"]
    assert arr.is_done()
    assert "topic_mailbox" not in arr.nodes[model.waiter].export_state()


@pytest.mark.parametrize("kind", [AutoNode, TreeArrange])
def test_recover_until_publish_not_just_resume(kind: type, channel: Channel) -> None:
    model = Exchange()
    arr = setup(kind, channel, model)
    run(arr)
    assert model.order == [model.waiter]
    checkpoint = channel.task.checkpoint(arrange_state=arr.export_state())
    restored = Task(channel.task.task_id)
    arr = kind(model, Peer, tools=channel.tools, max_concurrent=1)
    arr.bind_task(restored)
    arr.mount = channel.mount
    for entry in checkpoint.nodes:
        cls = Peer if entry.node_name == "Peer" else TreeRoot
        node = cls(shared_tools=channel.tools)
        node.task, node.llm, node.node_id = restored, cast(LLMClient, model), entry.node_id
        restored.nodes[entry.node_id] = node
        restored.records[entry.node_id] = NodeRecord(entry.node_id, cls)
    if kind is TreeArrange:
        prepare_tree(arr, checkpoint)
    restored.restore(checkpoint)
    arr.restore_state(checkpoint.arrange_state)
    for node in restored.nodes.values():
        channel.mount.apply(node, node.role)
        node.mount = channel.mount
    restored.status = TaskStatus.RUNNING
    arr.resume()
    assert not arr.has_queued_work()
    model.publisher = spawn(arr)
    run(arr)
    assert model.order == [model.waiter, model.publisher, model.publisher, model.waiter]
    assert [m["message"] for m in messages(arr.nodes[model.waiter])] == ["通过"]
    assert arr.is_done()


def test_mailbox_snapshot_detaches_queue_and_validates_group(channel: Channel) -> None:
    a, b = channel.peer(), channel.peer()
    invoke(a, ("subscribe", "验证"))
    invoke(b, ("publish", "验证", "已发送"))
    state = a.export_state()
    invoke(a)
    assert len(messages(a)) == 1
    a.restore_state(state)
    invoke(a)
    assert [m["message"] for m in messages(a)] == ["已发送"]
    with pytest.raises(ValueError, match="协作组"):
        Other().restore_state(state)
    with pytest.raises(ValueError, match="TopicBus"):
        Plain().restore_state(state)


def test_delivered_topic_batch_is_typed_detached_and_recovers_legacy_inbox(channel: Channel) -> None:
    from agent.role.base import Role

    class Reviewer(Role):
        prompt = "私有内容"

    receiver, sender = channel.peer(), channel.peer()
    sender.role = Reviewer()
    invoke(receiver, ("subscribe", "验证"))
    invoke(sender, ("publish", "验证", "通过"))
    queued = receiver.export_state()
    sender.role = None
    invoke(receiver)
    msg, = receiver.topic_messages
    assert (msg.sender.id, msg.sender.name, msg.sender.role) == (sender.node_id, "Peer", "Reviewer")
    assert "私有内容" not in str(messages(receiver))
    with pytest.raises(AttributeError):
        setattr(msg.sender, "name", "篡改")
    delivered = receiver.export_state()
    invoke(receiver)
    assert not receiver.topic_messages
    receiver.restore_state(delivered)
    assert receiver.topic_messages == (msg,)
    # 旧存档的发送者是一个 UUID 字符串，不包含快照。
    cast(Any, queued["topic_mailbox"])["inbox"] = [
        {"sender": str(sender.node_id), "topic": "验证", "message": "历史消息"}]
    receiver.restore_state(queued)
    invoke(receiver)
    old, = receiver.topic_messages
    assert old.sender.name == "Peer" and old.message == "历史消息"


@pytest.mark.skipif(os.geteuid() == 0 or not os.getenv("AGENT_CONTAINER_ROOTFS"),
                    reason="需要非 root 身份和 AGENT_CONTAINER_ROOTFS")
@pytest.mark.parametrize("restore", [False, True])
def test_real_container_topic_plugin(tmp_path: Path, restore: bool) -> None:
    def python(*actions: tuple[str, ...]) -> ToolCall:
        code = [
            "import os",
            "from container.agent.client.proxy import get_client",
            "bus = get_client().plugin('TopicBus')",
            "k = os.environ['AGENT_TOPIC_TICKET']",
        ]
        for method, *args in actions:
            if method == "publish" and args[0] == "回执":
                code += [
                    "msg, = bus.messages(ticket=k)",
                    "assert msg.sender.name == 'Peer' and msg.sender.id.version == 4",
                    "assert msg.topic == '验证' and msg.message == '通过'",
                    "assert bus.messages(ticket=k) == (msg,)",
                ]
            code.append(f"print(bus.{method}(*{args!r}, ticket=k))")
        return ToolCall(str(uuid4()), "python_script", {"code": "\n".join(code)})

    model = Exchange(python, ack=True)

    def register_script(agent: Agent) -> AutoNode:
        assert agent.task is not None and isinstance(agent.arrangement, AutoNode)
        tool = PythonScriptTool(agent.task.container)
        agent.tools.register(tool, tool.spec(), tool.NAME)
        return agent.arrangement

    with tempfile.TemporaryDirectory(prefix="topic-") as base:
        options: dict[str, Any] = dict(
            llm=cast(LLMClient, model), first_node=Peer, plugins=[TopicBus],
            save_dir=tmp_path, config=Config(arrange=ArrangeConfig(1)),
            container_config=ContainerConfig(user_name="", base_dir=base,
                                             rootfs_archive=os.environ["AGENT_CONTAINER_ROOTFS"]),
        )
        agent = Agent(tools=ToolRegistry(), **options)
        agent.initialize()
        try:
            arr = register_script(agent)
            model.waiter = arr.start_node(Peer).node_id
            if restore:
                asyncio.run(agent.async_run())
                assert model.order == [model.waiter]
                path = agent.save()
                agent.force_stop()
                agent = Agent.from_file(path, tools=ToolRegistry(), **options)
                arr = register_script(agent)
            model.publisher = arr.start_node(Peer).node_id
            if restore:
                task = agent.resume()
                assert agent._runner_thread is not None
                agent._runner_thread.join(timeout=10)
                assert not agent._runner_thread.is_alive() and agent._runner_error is None
            else:
                task = asyncio.run(agent.async_run())
            waiter = arr.nodes[model.waiter]
            assert [m["message"] for m in messages(waiter)] == ["通过"], waiter.context
            publisher = arr.nodes[model.publisher]
            assert [m["message"] for m in messages(publisher)] == ["已收到"], publisher.context
            assert model.order == [model.waiter, model.publisher, model.waiter, model.waiter, model.publisher]
            assert task.status is TaskStatus.COMPLETED
        finally:
            if agent.task is not None and agent.task.container.started:
                agent.force_stop()


@pytest.mark.parametrize("kind", [AutoNode, TreeArrange])
@pytest.mark.parametrize("pause", ["gate", "limit"])
def test_incoming_mail_cannot_override_pause(kind: type, pause: str, channel: Channel) -> None:
    model = Exchange()
    arr = setup(kind, channel, model)
    assert model.waiter is not None
    key = model.waiter
    waiter = arr.nodes[key]
    if pause == "gate":
        waiter.bus = EventBus()
        waiter.bus.subscribe(lambda _: Verdict.PAUSE, EventTypes.TOOL_FINISHED, wait=True)
    else:
        waiter.max_rounds = 1
    model.publisher = spawn(arr)
    run(arr)
    assert model.order == [key, model.publisher, model.publisher]
    assert arr.records[key].state is (NodeState.PAUSED if pause == "gate" else NodeState.LIMITED)
    assert not messages(waiter)
    if pause == "gate":
        arr.wake_node(key)
    elif kind is TreeArrange:
        arr.control(key, "resume", "", 1)
    else:
        arr.renew_node(key, 1)
    run(arr)
    assert [m["message"] for m in messages(waiter)] == ["通过"]
    assert arr.is_done()


@pytest.mark.parametrize("kind", [AutoNode, TreeArrange])
def test_receive_while_returning_slot(kind: type, channel: Channel, monkeypatch: pytest.MonkeyPatch) -> None:
    """强制消息在脚本返回之后、调度器收集暂停结果之前到达。"""
    model = Exchange()
    arr = setup(kind, channel, model)
    arr.max_concurrent = 2
    model.publisher = spawn(arr)
    waiter, publisher = arr.nodes[model.waiter], arr.nodes[model.publisher]
    wait, publish = waiter.run, publisher.run
    pending, delivered = asyncio.Event(), asyncio.Event()

    async def receive(inputs: Any) -> Any:
        result = await wait(inputs)
        if result.reason == "topic_wait":
            pending.set()
            await delivered.wait()
        return result

    async def send(inputs: Any) -> Any:
        await pending.wait()
        result = await publish(inputs)
        delivered.set()
        return result

    monkeypatch.setattr(waiter, "run", receive)
    monkeypatch.setattr(publisher, "run", send)
    run(arr)
    assert delivered.is_set() and arr.is_done()
    assert [m["message"] for m in messages(waiter)] == ["通过"]


def test_full_mailbox_rejects_entire_fanout(channel: Channel) -> None:
    first, full, sender = channel.peer(), channel.peer(), channel.peer()
    invoke(full, ("subscribe", "验证"))
    invoke(sender, *(("publish", "验证", str(i)) for i in range(64)))
    invoke(first, ("subscribe", "验证"))
    sender.cursor.pending_tool_calls = (script(("publish", "验证", "超额")),)
    asyncio.run(sender.run())
    error = next(m["content"] for m in reversed(sender.context) if m["role"] == "tool")
    assert "收件箱已满" in error
    invoke(first)
    invoke(full)
    assert not messages(first)
    assert [m["message"] for m in messages(full)] == list(map(str, range(64)))


@pytest.mark.parametrize("kind", [AutoNode, TreeArrange])
def test_stop_waiting_node_releases_subscriptions(kind: type, channel: Channel) -> None:
    model = Exchange()
    arr = setup(kind, channel, model)
    run(arr)
    assert "topic_mailbox" in arr.nodes[model.waiter].export_state()
    arr.terminate()
    run(arr)
    assert "topic_mailbox" not in arr.nodes[model.waiter].export_state()


def test_restore_requires_topic_runtime(channel: Channel, tmp_path: Path) -> None:
    model = Exchange()
    arr = setup(AutoNode, channel, model)
    run(arr)
    checkpoint = channel.task.checkpoint(arrange_state=arr.export_state())
    path = TaskStore(tmp_path).save_checkpoint(checkpoint)
    with pytest.raises(ValueError, match="TopicBus"):
        Agent.from_file(path, llm=cast(LLMClient, model), tools=ToolRegistry(),
                        first_node=Peer, save_dir=tmp_path)


@pytest.mark.parametrize("early", [True, False])
def test_immediate_pause_at_topic_handoff(channel: Channel, early: bool) -> None:
    model = Exchange()
    arr = setup(AutoNode, channel, model)
    arr.max_concurrent = 2

    async def interrupt() -> None:
        # 让节点协程先返回，模拟调度器仍在处理上一轮编排决策、尚未收集结果。
        arr._start_queued()
        await arr._tasks[model.waiter]
        if early:
            model.publisher = spawn(arr)
            await arr._tasks[model.publisher]
        arr.pause(immediate=True)
        await arr.run(channel.task.task_id)

    asyncio.run(interrupt())
    assert not arr.has_queued_work()
    arr.resume()
    if not early:
        assert not arr.has_queued_work()
        model.publisher = spawn(arr)
    run(arr)
    assert arr.is_done()
    assert [m["message"] for m in messages(arr.nodes[model.waiter])] == ["通过"]


@pytest.mark.parametrize("kind", [AutoNode, TreeArrange])
def test_pause_reason_alone_does_not_request_topic_wait(kind: type, channel: Channel) -> None:
    class LocalPause(Plain):
        async def run(self, inputs: Any = None) -> NodeResult:
            return NodeResult(NodeOutcome.PAUSED, reason="topic_wait")

    model = Exchange()
    arr = setup(kind, channel, model, LocalPause)
    run(arr)
    arr.wake_node(model.waiter)
    assert arr.has_queued_work()


def test_failed_script_cannot_wait(channel: Channel, monkeypatch: pytest.MonkeyPatch) -> None:
    execute = channel.run_python

    def fail(code: str, limits: Any, *, env: dict[str, str]) -> ExecResult:
        execute(code, limits, env=env)
        return ExecResult(False, exit_code=1)

    monkeypatch.setattr(channel, "run_python", fail)
    model = Exchange()
    arr = setup(AutoNode, channel, model)
    run(arr)
    assert model.order == [model.waiter, model.waiter] and arr.is_done()
    assert not arr.nodes[model.waiter].tool_receipts
