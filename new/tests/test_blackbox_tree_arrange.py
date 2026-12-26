"""树形模式只经原生工具行动，不依赖全局面板或真实模型。"""
from __future__ import annotations

import asyncio
import json
import threading
from collections import Counter
from dataclasses import replace
from pathlib import Path
from typing import Any, Callable, cast
from uuid import UUID, uuid4

import pytest

from agent.agent import Agent
from agent.arrange.auto_node.main import AutoNode
from agent.arrange.auto_node.node_state import NodeState
from agent.arrange.tree import TreeArrange, TreeRoot
from agent.nodes.nodes import Node, NodeContract, NodeOutcome, NodeResult
from agent.nodes.registry import NodeDefinition
from config import ArrangeConfig, Config
from events.contracts import EventTypes
from events.envelope import Verdict
from fixtures.node_examples import TextNode, ToolNode, report_reply
from llm.llm import LLMClient
from llm.reply import Reply, ToolCall
from llm.tools.registry import ToolRegistry
from task_mgr.status import TaskStatus
from task_mgr.store import TaskStore


def call(name: str, **args: Any) -> ToolCall:
    return ToolCall(str(uuid4()), "tree_" + name, args)


def act(*calls: ToolCall) -> Reply:
    return Reply(tool_calls=calls)


def spawn(text: str, mode: str = "hybrid", name: str = "TextNode") -> ToolCall:
    return call("spawn", node=name, inputs={"input": text}, mode=mode)


def wait_all() -> ToolCall:
    return call("wait", until="children")


def finish(*ids: str) -> Reply:
    return act(call("finish", sources=list(ids)))


class Script:
    """记录模型实际拿到的消息和原生工具，而非检查调度器的内部提示。"""

    def __init__(self, decide: Callable[..., Reply]):
        self.decide = decide
        self.rounds: Counter[str] = Counter()
        self.calls: list[tuple[dict[str, Any], set[str], str]] = []
        self.summaries: list[UUID] = []
        self.errors: list[Exception] = []

    def chat(self, messages: Any, tools: Any, *, node_id: UUID, **kwargs: Any) -> Reply:
        if messages[0]["content"].startswith("[completion_summary]"):
            self.summaries.append(node_id)
            return report_reply()
        try:
            view = json.loads(messages[-1]["content"])["tree"]
            key = str(node_id)
            assert view["self"]["node_id"] == key
            self.rounds[key] += 1
            assert self.rounds[key] < 10, "调度空转"
            names = {t["function"]["name"] for t in tools}
            text = json.dumps(messages, ensure_ascii=False)
            self.calls.append((view, names, text))
            children = [c["node_id"] for c in view["children"]]
            return self.decide(view, self.rounds[key], children, text)
        except Exception as exc:
            self.errors.append(exc)
            raise


def build(tmp_path: Path, model: Script, *, first: type[Node] = TextNode, slots: int = 1,
          tools: ToolRegistry | None = None) -> Agent:
    return Agent(llm=cast(LLMClient, model), tools=tools or ToolRegistry(), first_node=first,
                 save_dir=tmp_path, arrange=TreeArrange, config=Config(arrange=ArrangeConfig(slots)))


async def drive(agent: Agent, inputs: Any = "原始任务") -> Any:
    task = await asyncio.wait_for(agent.async_run(inputs), 4)
    assert not cast(Any, agent.llm).errors
    return task


async def test_only_builtin_root_then_verified_child_result(tmp_path: Path) -> None:
    def decide(v: dict[str, Any], n: int, kids: list[str], text: str) -> Reply:
        if v["parent"] is None:
            assert "原始任务" in text
            return act(spawn("算一项", "worker"), wait_all()) if n == 1 else finish(*kids)
        return Reply(content="仅来自业务")

    model = Script(decide)
    agent = build(tmp_path, model)
    task = await drive(agent)
    assert task.status is TaskStatus.COMPLETED
    root, leaf = task.records.values()
    assert root.node_cls is TreeRoot and leaf.node_cls is TextNode
    assert root.result == leaf.result == "仅来自业务"
    assert model.calls[0][0]["children"] == []
    assert set(model.calls[0][0]["catalog"]) == {"TextNode"}
    assert model.calls[0][0]["self"]["mode"] == "manager"
    assert model.calls[1][1] == {"tree_report", "tree_wait", "tree_create_trigger"}
    assert model.calls[1][0]["parent"]["node_id"] == str(root.node_id)
    child = task.nodes[leaf.node_id]
    assert child.parent == leaf.parent and child.parent.name == "TreeRoot"
    assert child.parent.id == root.node_id and not child.sources
    history = task.nodes[root.node_id].context
    created = next(json.loads(m["content"]) for m in history if m["role"] == "tool")
    assert created["node_id"] == created["child"]["id"] == str(leaf.node_id)
    assert created["child"]["name"] == "TextNode" and created["child"]["status"] == "pending"
    mail = next(json.loads(m["content"])["tree_events"] for m in history if "tree_events" in m["content"])
    assert mail[-1]["sender"]["name"] == "TextNode" and mail[-1]["sender_id"] == str(leaf.node_id)
    assert task.nodes[root.node_id].tree_events[-1].sender.id == leaf.node_id
    assert not any("next_node" in names or "board_read" in names for _, names, _ in model.calls)
    assert len(model.calls) == 3 and len(model.summaries) == 2
    default = Agent(llm=agent.llm, tools=ToolRegistry(), first_node=TextNode, save_dir=tmp_path)
    default.initialize()
    assert isinstance(default.arrangement, AutoNode)
    assert default.pending_triggers() == ()


@pytest.mark.parametrize("name", ["tree_spawn", "tree_create_trigger"])
def test_cannot_shadow_builtin_tree_tool(tmp_path: Path, name: str) -> None:
    tools = ToolRegistry()
    tools.register(lambda: 1, name=name)
    with pytest.raises(ValueError, match="保留名"):
        build(tmp_path, Script(lambda *_: Reply(content="不可执行")), tools=tools).initialize()


async def test_management_cannot_execute_business_or_submit_text(tmp_path: Path) -> None:
    hits: list[int] = []
    tools = ToolRegistry()
    tools.register(lambda: hits.append(1), name="echo")

    def decide(v: dict[str, Any], n: int, kids: list[str], text: str) -> Reply:
        if n == 1:
            return act(ToolCall("fake", "echo"), call("spawn", node="TreeRoot"),
                       call("finish", sources=[str(uuid4())]))
        return Reply(content="自行交卷")

    model = Script(decide)
    task = await drive(build(tmp_path, model, first=ToolNode, tools=tools))
    root, = task.records.values()
    assert root.state is NodeState.ABORTED and root.result is None and root.abort_reason
    assert task.status is TaskStatus.TERMINATED and not hits
    assert "echo" not in model.calls[0][1] and model.calls[1][2].count("error") >= 3


async def test_local_visibility_authority_and_ordered_join(tmp_path: Path) -> None:
    ids: list[str] = []

    def decide(v: dict[str, Any], n: int, kids: list[str], text: str) -> Reply:
        if v["parent"] is None:
            if n == 1:
                return act(spawn("主管", "manager"), wait_all())
            assert all(i not in text for i in ids)
            return finish(*kids)
        if v["self"]["mode"] == "manager":
            if n == 1:
                return act(spawn("甲", "worker"), spawn("乙", "worker"), spawn("丙", "worker"), wait_all())
            if n == 2:
                ids.extend(kids)
                assert "第一份" not in text
                return act(call("spawn", node="TextNode", sources=kids[:1] * 2),
                           call("spawn", node="TextNode", inputs={"bad": 1}),
                           call("spawn", node="TextNode", sources=kids[::-1], field="input", mode="worker"),
                           wait_all())
            assert len(kids) == 4 and text.count("error") >= 2
            return finish(kids[-1])
        if "第一份" in text:
            assert text.index("第三份") < text.index("第二份") < text.index("第一份")
            assert all(i not in text for i in ids)
            return Reply(content="复核完成")
        if n == 1:
            return act(spawn("越权"))
        assert "error" in text
        return Reply(content=next(b for a, b in zip("甲乙丙", ("第一份", "第二份", "第三份")) if a in text))

    model = Script(decide)
    agent = build(tmp_path, model)
    task = await drive(agent)
    assert task.status is TaskStatus.COMPLETED and len(task.records) == 6
    root, manager, a, b, c, review = task.records.values()
    assert review.inputs == {"input": [c.result, b.result, a.result]}
    assert root.result == manager.result == review.result == "复核完成"
    for view, _, text in model.calls:
        if view["self"]["node_id"] in ids:
            assert str(root.node_id) not in text
            assert all(other not in text for other in ids if other != view["self"]["node_id"])
    path = agent.save()
    other = restore(path, model)
    assert other.task and other.task.status is TaskStatus.COMPLETED
    assert other.task.records[review.node_id].join_sources == (c.node_id, b.node_id, a.node_id)
    store = TaskStore(tmp_path)
    bad = store.load(path)
    cast(Any, bad.arrange_state["branches"])[str(review.node_id)]["sources"].reverse()
    with pytest.raises(ValueError, match="复核输入"):
        restore(store.save_checkpoint(bad), model)


async def test_cannot_delegate_more_tools_than_granted(tmp_path: Path) -> None:
    def decide(v: dict[str, Any], n: int, kids: list[str], text: str) -> Reply:
        if v["parent"] is None:
            return act(spawn("分包"), wait_all()) if n == 1 else finish(*kids)
        if n == 1:
            return act(spawn("越权派发", name="ToolNode"))
        assert "error" in text and not kids
        return Reply(content="执行完毕")

    agent = build(tmp_path, Script(decide))
    agent.initialize()
    assert isinstance(agent.arrangement, TreeArrange)
    agent.arrangement.node_registry.register(NodeDefinition("ToolNode", ToolNode, Path("<tool>"), ""))
    task = await drive(agent)
    assert len(task.records) == 2 and task.status is TaskStatus.COMPLETED


async def test_requests_wake_parent_and_message_resumes_worker(tmp_path: Path) -> None:
    def decide(v: dict[str, Any], n: int, kids: list[str], text: str) -> Reply:
        if v["parent"] is None:
            if n == 1:
                return act(spawn("等待确认", "worker"), wait_all())
            if n == 2:
                assert "要继续吗" in text and "进度二" in text and "进度一" not in text
                return act(call("control", target=kids[0], action="message", message="允许继续"), wait_all())
            return finish(*kids)
        if n == 1:
            return act(call("report", kind="progress", message="进度一"),
                       call("report", kind="progress", message="进度二"),
                       call("report", kind="request_decision", message="要继续吗"), call("wait"))
        assert "允许继续" in text
        return Reply(content="已完成")

    model = Script(decide)
    task = await drive(build(tmp_path, model))
    assert task.status is TaskStatus.COMPLETED and len(model.calls) == 5


async def test_pause_holds_mail_until_resume_and_rejects_sibling_actions(tmp_path: Path) -> None:
    def decide(v: dict[str, Any], n: int, kids: list[str], text: str) -> Reply:
        if v["parent"] is None:
            if n == 1:
                return act(spawn("甲"), spawn("乙"), call("wait"))
            if n == 2:
                return act(call("control", target=kids[0], action="pause"),
                           call("control", target=kids[0], action="update_goal", message="新的目标"),
                           call("control", target=kids[0], action="request_report"))
            if n == 3:
                assert v["children"][0]["status"] == "paused"
                return act(call("control", target=kids[0], action="resume"), wait_all())
            return finish(*kids)
        if "甲" in text:
            if n == 1:
                return act(call("report", kind="blocked", message="等新目标"), call("wait"))
            assert "新的目标" in text and "parent.request_report" in text
            return Reply(content="甲好了")
        if n == 1:
            return act(call("control", target=model.calls[1][0]["self"]["node_id"], action="terminate"))
        assert "error" in text
        return Reply(content="乙好了")

    model = Script(decide)
    task = await drive(build(tmp_path, model))
    root = next(iter(task.records.values()))
    assert task.status is TaskStatus.COMPLETED and root.result == ["甲好了", "乙好了"]


@pytest.mark.parametrize("action", ["finish_early", "terminate"])
async def test_cancel_branch_and_exclude_partial_from_delivery(tmp_path: Path, action: str) -> None:
    def decide(v: dict[str, Any], n: int, kids: list[str], text: str) -> Reply:
        if v["parent"] is None:
            if n == 1:
                return act(spawn("不再需要"), call("wait"))
            if n == 2:
                return act(call("control", target=kids[0], action=action), spawn("替代"), wait_all())
            if n == 3:
                return finish(kids[0])
            assert "error" in text
            return finish(kids[-1])
        if "替代" in text:
            return Reply(content="正式成果")
        if v["self"]["mode"] == "worker":
            return act(call("wait"))
        return act(spawn("孙节点", "worker"), call("report", kind="progress", message="阶段资料"),
                   call("report", kind="request_help", message="需要帮助"), call("wait"))

    task = await drive(build(tmp_path, Script(decide)))
    root, branch, grandchild, other = task.records.values()
    assert root.result == other.result == "正式成果" and task.status is TaskStatus.COMPLETED
    assert branch.state is grandchild.state is NodeState.ABORTED
    if action == "finish_early":
        assert branch.result["partial"] and "阶段资料" in str(branch.result)
    else:
        assert branch.result is None


async def test_wait_for_external_signal_uses_no_idle_turn(tmp_path: Path) -> None:
    def decide(v: dict[str, Any], n: int, kids: list[str], text: str) -> Reply:
        if v["parent"] is None:
            return act(spawn("等触发"), wait_all()) if n == 1 else finish(*kids)
        if n == 1:
            return act(call("report", kind="progress", message="待命"), call("wait"))
        assert "外部数据" in text
        return Reply(content="收到")

    model = Script(decide)
    agent = build(tmp_path, model)
    task = await drive(agent)
    root, child = task.records.values()
    assert task.status is TaskStatus.RUNNING and len(model.calls) == 2
    assert root.state is child.state is NodeState.PAUSED
    agent.trigger(child.node_id, {"data": "外部数据"})
    assert agent._runner_thread is not None
    await asyncio.to_thread(agent._runner_thread.join, 3)
    assert not agent._runner_thread.is_alive() and agent._runner_error is None
    assert task.status is TaskStatus.COMPLETED and len(model.calls) == 4
    with pytest.raises(ValueError):
        agent.trigger(child.node_id, "过期")


async def test_tree_trigger_worker_mail_then_wake(tmp_path: Path) -> None:
    """静默投信不空转；触发器不成为子交付，也不会触发独立模型请求。"""
    def decide(v: dict[str, Any], n: int, kids: list[str], text: str) -> Reply:
        if v["parent"] is None:
            return act(spawn("收信", "worker"), wait_all()) if n == 1 else finish(*kids)
        if n == 1:
            return act(call("create_trigger", mode="message"), call("create_trigger"),
                       call("create_trigger"), call("wait"))
        assert not kids and "trigger.message" in text and "trigger.wake" in text
        assert text.count("稍后处理") == text.count("继续处理") == 1
        assert text.index("稍后处理") < text.index("继续处理") and "已被修改" not in text
        assert str(quiet.trigger_id) in text and str(wake.trigger_id) in text
        return Reply(content="有序收到")

    model = Script(decide)
    agent = build(tmp_path, model)
    task = await drive(agent)
    root, worker = task.records.values()
    assert "tree_create_trigger" in model.calls[1][1]
    quiet, wake, spare = agent.pending_triggers()
    assert quiet.mode == "message" and wake.mode == "wake"
    assert quiet.creator.name == quiet.target.name == "TextNode"
    assert quiet.target.id == worker.node_id and quiet.id == quiet.trigger_id
    detail = next(json.loads(m["content"]) for m in task.nodes[worker.node_id].context if m["role"] == "tool")
    assert detail["trigger"]["target"]["name"] == "TextNode" and detail["trigger_id"] == str(quiet.id)
    assert all(t.creator_id == t.target_id == worker.node_id for t in agent.pending_triggers())
    with pytest.raises(ValueError):
        agent.update_goal(quiet.trigger_id, achieved=True)
    with pytest.raises(ValueError):
        agent.trigger(quiet.trigger_id, cast(Any, object()))
    payload: dict[str, Any] = {"内容": ["稍后处理"]}
    agent.trigger(quiet, payload)
    payload["内容"].append("已被修改")
    assert not agent._runner_active() and worker.state is NodeState.PAUSED
    with pytest.raises(ValueError):
        agent.trigger(quiet.trigger_id, "重复")
    agent.trigger(wake.trigger_id, "继续处理")
    assert agent._runner_thread is not None
    await asyncio.to_thread(agent._runner_thread.join, 3)
    assert not model.errors and not agent._runner_thread.is_alive() and agent._runner_error is None
    assert task.status is TaskStatus.COMPLETED and root.result == "有序收到"
    assert len(model.calls) == 4 and len(model.summaries) == 2 and not agent.pending_triggers()
    with pytest.raises(ValueError):
        agent.trigger(spare.trigger_id, None)


@pytest.mark.parametrize("mode", ["manager", "hybrid", "worker"])
async def test_tree_trigger_only_creator_even_for_nonroot_manager(tmp_path: Path, mode: str) -> None:
    def decide(v: dict[str, Any], n: int, kids: list[str], text: str) -> Reply:
        if v["parent"] is None:
            return act(spawn("创建者", mode), wait_all())
        parent = v["parent"]["node_id"]
        if n == 1:
            return act(call("create_trigger", target=parent), call("create_trigger", creator_id=parent),
                       call("create_trigger", mode="resume"), call("create_trigger"))
        assert text.count("error") == 3 and "trigger_id" in text
        return act(call("wait"))

    agent = build(tmp_path, Script(decide))
    task = await drive(agent)
    root, child = task.records
    trigger, = agent.pending_triggers()
    assert trigger.creator_id == trigger.target_id == child != root
    agent.terminate()
    assert not agent.pending_triggers()
    with pytest.raises(ValueError):
        agent.trigger(trigger.trigger_id, None)


async def test_tree_trigger_root_targets_grandchild_not_parent(tmp_path: Path) -> None:
    def decide(v: dict[str, Any], n: int, kids: list[str], text: str) -> Reply:
        if v["parent"] is None:
            if n == 1:
                return act(spawn("主管", "manager"), wait_all())
            if n == 2:
                assert leaf_id[0] in text
                return act(call("create_trigger", target=str(uuid4())),
                           call("create_trigger", target=leaf_id[0]), wait_all())
            assert "error" in text and "给孙节点" not in text
            return finish(*kids)
        if v["self"]["mode"] == "manager":
            if n == 1:
                return act(spawn("接收者", "worker"))
            if n == 2:
                leaf_id.extend(kids)
                return act(call("report", kind="request_decision", message=kids[0]), wait_all())
            assert "给孙节点" not in text
            return finish(*kids)
        if n == 1:
            return act(call("wait"))
        assert "给孙节点" in text
        return Reply(content="已办")

    leaf_id: list[str] = []
    model = Script(decide)
    agent = build(tmp_path, model)
    task = await drive(agent)
    root, manager, child = task.records.values()
    trigger, = agent.pending_triggers()
    assert trigger.creator_id == root.node_id and trigger.target_id == child.node_id
    agent.trigger(trigger.trigger_id, "给孙节点")
    assert agent._runner_thread is not None
    await asyncio.to_thread(agent._runner_thread.join, 3)
    assert not model.errors and task.status is TaskStatus.COMPLETED
    assert root.result == manager.result == child.result == "已办"
    assert model.rounds[str(manager.node_id)] == 3


@pytest.mark.parametrize("held", [False, True])
async def test_tree_trigger_arrives_before_wait_and_respects_gate(tmp_path: Path, held: bool) -> None:
    def decide(v: dict[str, Any], n: int, kids: list[str], text: str) -> Reply:
        if v["parent"] is None:
            if held and n == 2:
                assert "child.paused" in text and v["children"][0]["status"] == "paused"
                return act(wait_all())
            return act(spawn("收信"), wait_all()) if n == 1 else finish(*kids)
        if n == 1:
            return act(call("create_trigger"), call("wait"))
        assert text.count("抢先到达") == 1
        return Reply(content="收到")

    model = Script(decide)
    agent = build(tmp_path, model)

    def intercept(event: Any) -> Verdict:
        if event.data["tool"] == "tree_create_trigger":
            trigger, = agent.pending_triggers()
            agent.trigger(trigger.trigger_id, "抢先到达")
        assert agent.task is not None
        if held and event.data["tool"] == "tree_wait" and event.node_id != next(iter(agent.task.records)):
            return Verdict.PAUSE
        return Verdict.CONTINUE

    agent.bus.subscribe(intercept, EventTypes.TOOL_FINISHED, wait=True)
    task = await drive(agent)
    root, worker = task.records.values()
    assert not agent.bus.errors
    if held:
        assert task.status is TaskStatus.RUNNING and worker.state is NodeState.PAUSED
        agent.resume_node(worker.node_id)
        assert agent._runner_task is not None
        await asyncio.wait_for(agent._runner_task, 3)
    assert not model.errors and task.status is TaskStatus.COMPLETED and root.result == "收到"


async def test_tree_trigger_concurrent_once_while_task_paused(tmp_path: Path) -> None:
    def decide(v: dict[str, Any], n: int, kids: list[str], text: str) -> Reply:
        if v["parent"] is None:
            return act(spawn("并发"), wait_all()) if n == 1 else finish(*kids)
        if n == 1:
            return act(call("create_trigger"), call("wait"))
        assert text.count("trigger.wake") == 1
        return Reply(content="一次")

    model = Script(decide)
    agent = build(tmp_path, model)
    task = await drive(agent)
    trigger, = agent.pending_triggers()
    agent.pause()
    results = await asyncio.gather(*(asyncio.to_thread(agent.trigger, trigger.trigger_id, i)
                                     for i in range(6)), return_exceptions=True)
    assert results.count(None) == 1 and sum(isinstance(r, ValueError) for r in results) == 5
    assert task.status is TaskStatus.PAUSED and len(model.calls) == 2
    assert (await resume(agent)).status is TaskStatus.COMPLETED


async def test_tree_trigger_control_pause_requires_explicit_resume(tmp_path: Path) -> None:
    """根能叫醒自己，但投给被控制暂停的孩子的信须等显式恢复才能读取。"""
    def decide(v: dict[str, Any], n: int, kids: list[str], text: str) -> Reply:
        if v["parent"] is not None:
            assert n == 1 and text.count("给孩子的提醒") == 1
            return Reply(content="已处理")
        assert "给孩子的提醒" not in text
        if n == 1:
            return act(spawn("受控", "worker"))
        if n == 2:
            return act(call("control", target=kids[0], action="pause"),
                       call("create_trigger", target=kids[0]), wait_all())
        if n == 3:
            assert v["children"][0]["status"] == "paused"
            return act(call("create_trigger"), wait_all())
        if n == 4:
            assert "放行" in text and v["children"][0]["status"] == "paused"
            return act(call("control", target=kids[0], action="resume"), wait_all())
        if n == 5:
            return act(call("create_trigger", target=kids[0]))
        assert "error" in text
        return finish(*kids)

    model = Script(decide)
    agent = build(tmp_path, model)
    task = await drive(agent)
    root, child = task.records
    notice, release = agent.pending_triggers()
    assert notice.creator_id == release.creator_id == release.target_id == root
    agent.trigger(notice.trigger_id, {"target": str(root), "message": "给孩子的提醒"})
    assert not agent._runner_active() and not model.rounds[str(child)]
    agent.trigger(release.trigger_id, "放行")
    assert agent._runner_thread is not None
    await asyncio.to_thread(agent._runner_thread.join, 3)
    assert not model.errors and task.status is TaskStatus.COMPLETED
    assert task.records[root].result == "已处理" and not agent.pending_triggers()


def restore(path: Path, model: Script, *, first: type[Node] = TextNode,
            tools: ToolRegistry | None = None, arrange: Any = TreeArrange) -> Agent:
    return Agent.from_file(path, llm=cast(LLMClient, model), tools=tools or ToolRegistry(),
                           save_dir=path.parent, first_node=first, arrange=arrange)


async def resume(agent: Agent) -> Any:
    task = agent.resume()
    assert agent._runner_task is not None
    await asyncio.wait_for(agent._runner_task, 4)
    assert not cast(Any, agent.llm).errors
    return task


async def test_tree_trigger_restore_unread_and_pending(tmp_path: Path) -> None:
    def decide(v: dict[str, Any], n: int, kids: list[str], text: str) -> Reply:
        if v["parent"] is None:
            if n == 1:
                return act(spawn("收件人", "worker"))
            if n == 2:
                return act(call("create_trigger", target=kids[0]), wait_all())
            return finish(*kids)
        if n == 1:
            return act(call("create_trigger", mode="message"), call("wait"))
        assert text.count("保留静默信") == text.count("继续工作") == 1
        assert text.index("保留静默信") < text.index("继续工作")
        return Reply(content="恢复后完成")

    model = Script(decide)
    agent = build(tmp_path, model)
    task = await drive(agent)
    root, worker = task.records
    wake, quiet = agent.pending_triggers()
    assert wake.creator_id == root and wake.target_id == quiet.creator_id == worker
    copy = restore(agent.save(), model)
    assert copy.pending_triggers() == (wake, quiet)
    copy.trigger(quiet.trigger_id, "保留静默信")
    copy = restore(copy.save(), model)
    assert copy.pending_triggers() == (wake,)
    with pytest.raises(ValueError):
        copy.trigger(quiet.trigger_id, "重复")
    assert (await resume(copy)).status is TaskStatus.RUNNING and len(model.calls) == 3
    copy.pause()
    copy.trigger(wake.trigger_id, "继续工作")
    assert len(model.calls) == 3
    copy = restore(copy.save(), model)
    assert not copy.pending_triggers()
    with pytest.raises(ValueError):
        copy.trigger(wake.trigger_id, None)
    task = await resume(copy)
    assert task.status is TaskStatus.COMPLETED and task.records[root].result == "恢复后完成"
    assert model.rounds == {str(root): 3, str(worker): 2}


async def test_tree_trigger_restore_rejects_invalid_routes_and_replay(tmp_path: Path) -> None:
    def decide(v: dict[str, Any], n: int, kids: list[str], text: str) -> Reply:
        if v["parent"] is None:
            return act(spawn("收件人", "worker"), wait_all())
        return act(call("create_trigger", mode="message"), call("create_trigger"), call("wait"))

    model = Script(decide)
    agent = build(tmp_path, model)
    task = await drive(agent)
    root, worker = map(str, task.records)
    quiet, wake = agent.pending_triggers()
    agent.trigger(quiet.trigger_id, "未读")
    path = agent.save()
    store = TaskStore(tmp_path)
    for field, value in [("target", root), ("target", str(uuid4())), ("creator", str(uuid4())), ("mode", "resume")]:
        bad = store.load(path)
        cast(Any, bad.arrange_state["triggers"])[str(wake.trigger_id)][field] = value
        with pytest.raises(ValueError):
            restore(store.save_checkpoint(bad), model)
    for occupied in (worker, str(quiet.trigger_id)):
        bad = store.load(path)
        triggers = cast(Any, bad.arrange_state["triggers"])
        triggers[occupied] = triggers.pop(str(wake.trigger_id))
        with pytest.raises(ValueError):
            restore(store.save_checkpoint(bad), model)
    for used in ([], [worker, str(quiet.trigger_id)], [str(quiet.trigger_id)] * 2):
        bad = store.load(path)
        bad.arrange_state["consumed_triggers"] = [*used]
        with pytest.raises(ValueError):
            restore(store.save_checkpoint(bad), model)
    for field, value in [("sender", str(uuid4())), ("data", {"trigger_id": root, "payload": "伪造"}),
                         ("data", {"trigger_id": str(quiet.trigger_id)})]:
        bad = store.load(path)
        cast(Any, bad.arrange_state["branches"])[worker]["inbox"][0][field] = value
        with pytest.raises(ValueError):
            restore(store.save_checkpoint(bad), model)


async def test_tree_trigger_restore_rejects_consumed_address_after_read(tmp_path: Path) -> None:
    def decide(v: dict[str, Any], n: int, kids: list[str], text: str) -> Reply:
        if n == 1:
            return act(call("create_trigger"), call("wait"))
        assert text.count("已读提醒") == 1
        return act(call("wait"))

    model = Script(decide)
    agent = build(tmp_path, model)
    await drive(agent)
    trigger, = agent.pending_triggers()
    store = TaskStore(tmp_path)
    path = agent.save()
    copy = restore(path, model)
    copy.trigger(trigger.trigger_id, "已读提醒")
    await resume(copy)
    assert len(model.calls) == 2
    latest = copy.save()
    restored = restore(latest, model)
    with pytest.raises(ValueError):
        restored.trigger(trigger.trigger_id, None)
    # 收件箱已清空。仅把旧登记混回新存档也不能再激活该地址。
    bad = store.load(latest)
    bad.arrange_state["triggers"] = store.load(path).arrange_state["triggers"]
    with pytest.raises(ValueError):
        restore(store.save_checkpoint(bad), model)
    del bad.arrange_state["consumed_triggers"]
    with pytest.raises(ValueError):
        restore(store.save_checkpoint(bad), model)


async def test_tree_trigger_restore_gate_from_concurrent_autosave(tmp_path: Path) -> None:
    """门控裁决后，另一个节点可能在调度器处理暂停结果前自动保存。"""
    release = asyncio.Event()

    class ConcurrentNode(TextNode):
        async def run(self, inputs: Any = None) -> NodeResult:
            if inputs == {"input": "旁路"}:
                await release.wait()
                return NodeResult(NodeOutcome.FINISHED, "旁路完成")
            return await super().run(inputs)

    def decide(v: dict[str, Any], n: int, kids: list[str], text: str) -> Reply:
        if v["parent"] is None:
            if n == 1:
                return act(spawn("收信", name="ConcurrentNode"), spawn("旁路", name="ConcurrentNode"), wait_all())
            return finish(*kids) if all(c["status"] == "finished" for c in v["children"]) else act(wait_all())
        if n == 1:
            return act(call("create_trigger"), call("wait"))
        assert text.count("门控中的提醒") == 1
        return Reply(content="已放行")

    def gate(event: Any) -> Verdict:
        if event.data["tool"] == "tree_wait" and any(t.target_id == event.node_id for t in agent.pending_triggers()):
            release.set()
            return Verdict.PAUSE
        return Verdict.CONTINUE

    model = Script(decide)
    agent = build(tmp_path, model, first=ConcurrentNode, slots=2)
    agent.bus.subscribe(gate, EventTypes.TOOL_FINISHED, wait=True)
    await drive(agent)
    store = TaskStore(tmp_path)
    snapshots = sorted(tmp_path.glob("*.save"), key=lambda p: store.load(p).saved_at)
    first = next(p for p in snapshots if store.load(p).nodes[-1].result == "旁路完成")
    copy = restore(first, model, first=ConcurrentNode)
    trigger, = copy.pending_triggers()
    copy.trigger(trigger.trigger_id, "门控中的提醒")
    task = await resume(copy)
    assert model.rounds[str(trigger.target_id)] == 1 and task.status is TaskStatus.RUNNING
    copy.resume_node(trigger.target_id)
    assert copy._runner_task is not None
    await asyncio.wait_for(copy._runner_task, 3)
    assert not model.errors and task.status is TaskStatus.COMPLETED


async def test_waiting_checkpoint_mode_mail_and_topology(tmp_path: Path) -> None:
    def decide(v: dict[str, Any], n: int, kids: list[str], text: str) -> Reply:
        if v["parent"] is None:
            return act(spawn("原样输入", "worker"), wait_all()) if n == 1 else finish(*kids)
        if n == 1:
            return act(call("wait"))
        assert text.count("原样输入") == text.count("保存后的信") == 1
        return Reply(content="恢复完成")

    model = Script(decide)
    agent = build(tmp_path, model)
    task = await drive(agent)
    root, child = task.records
    path = agent.save()
    store = TaskStore(tmp_path)
    saved = store.load(path)
    assert saved.arrange_state["mode"] == "tree" and saved.arrange_state["version"] == 1
    legacy = {k: v for k, v in saved.arrange_state.items() if k not in ("triggers", "consumed_triggers")}
    assert not restore(store.save_checkpoint(replace(saved, arrange_state=legacy)), model).pending_triggers()
    with pytest.raises(ValueError, match="编排模式"):
        restore(path, model, arrange=AutoNode)
    for field, value in [("parent", None), ("parent", str(child)), ("mode", "admin"), ("waiting", "busy")]:
        bad = store.load(path)
        cast(Any, bad.arrange_state["branches"])[str(child)][field] = value
        with pytest.raises(ValueError):
            restore(store.save_checkpoint(bad), model)
    with pytest.raises(ValueError):
        restore(store.save_checkpoint(replace(saved, arrange_state={**saved.arrange_state, "version": 0})), model)
    copy = restore(path, model)
    assert copy.task and copy.task.status is TaskStatus.PAUSED
    copy.trigger(child, "保存后的信")
    assert len(model.calls) == 2
    assert (await copy.async_run()).status is TaskStatus.PAUSED
    assert len(model.calls) == 2
    copy = restore(copy.save(), model)
    task = await resume(copy)
    assert task.status is TaskStatus.COMPLETED and task.records[root].result == "恢复完成"
    assert model.rounds == {str(root): 2, str(child): 2}
    terminal = restore(copy.save(), model)
    assert terminal.task and terminal.task.status is TaskStatus.COMPLETED
    assert terminal.task.records[root].result == "恢复完成"
    corrupt = store.load(copy.save())
    cast(Any, corrupt.arrange_state["branches"])[str(root)]["selected"] = [str(root)]
    with pytest.raises(ValueError):
        restore(store.save_checkpoint(corrupt), model)


def test_unmarked_checkpoints_remain_auto_only(tmp_path: Path) -> None:
    model = Script(lambda *args: Reply())
    old = Agent(llm=cast(LLMClient, model), tools=ToolRegistry(), first_node=TextNode, save_dir=tmp_path)
    old.initialize()
    path = old.save()
    assert isinstance(restore(path, model, arrange=AutoNode).arrangement, AutoNode)
    with pytest.raises(ValueError, match="编排模式"):
        restore(path, model)


@pytest.mark.parametrize("mode", [None, "unknown"])
def test_stripped_mode_never_downgrades_an_empty_tree(tmp_path: Path, mode: str | None) -> None:
    model = Script(lambda *_: Reply())
    agent = build(tmp_path, model)
    agent.initialize()
    store = TaskStore(tmp_path)
    saved = store.load(agent.save())
    del saved.arrange_state["mode"]
    if mode:
        saved.arrange_state["mode"] = mode
    with pytest.raises(ValueError, match="编排模式"):
        restore(store.save_checkpoint(saved), model, arrange=AutoNode)


class Receipted(Node):
    contract = NodeContract("核对输入", ("input",), "答案", ("echo",), "成功调用", ("echo",))


async def test_checkpoint_between_business_and_summary_never_replays(tmp_path: Path) -> None:
    hits = []
    tools = ToolRegistry()
    tools.register(lambda: hits.append(1) or "已执行", name="echo",
                   spec={"type": "function", "function": {"name": "echo", "parameters": {"type": "object"}}})

    def decide(v: dict[str, Any], n: int, kids: list[str], text: str) -> Reply:
        if v["parent"] is None:
            return act(spawn("业务", name="Receipted"), wait_all()) if n == 1 else finish(*kids)
        return act(ToolCall("once", "echo")) if n == 1 else Reply(content="凭证")

    model = Script(decide)
    agent = build(tmp_path, model, first=Receipted, tools=tools)
    task = await drive(agent)
    root, leaf = task.records
    assert hits == [1] and task.status is TaskStatus.COMPLETED
    store = TaskStore(tmp_path)
    pending = [p for p in tmp_path.glob("*.save") if any(entry.node_id == leaf and entry.result == "凭证"
               and entry.completion_summary is None for entry in store.load(p).nodes)]
    assert pending
    for outcome in (None, "limited"):
        corrupt = store.load(pending[0])
        branch = cast(Any, corrupt.arrange_state["branches"])[str(leaf)]
        branch["pending_outcome"] = outcome
        if outcome:
            branch["limit_proposal"] = {"kind": "round_limit"}
        with pytest.raises(ValueError):
            restore(store.save_checkpoint(corrupt), model, first=Receipted, tools=tools)
    restored = restore(pending[0], model, first=Receipted, tools=tools)
    task = await resume(restored)
    assert hits == [1] and model.rounds[str(leaf)] == 2
    assert model.summaries.count(leaf) == 2
    assert task.status is TaskStatus.COMPLETED and task.records[root].result == "凭证"
    assert "echo" not in model.calls[2][1] and "tree_report" in model.calls[2][1]


async def test_waiting_parent_receives_first_completion_while_sibling_runs(tmp_path: Path) -> None:
    hold = threading.Event()
    started = threading.Event()

    def decide(v: dict[str, Any], n: int, kids: list[str], text: str) -> Reply:
        if v["parent"] is None:
            if n == 1:
                return act(spawn("慢节点"), spawn("快节点"), call("wait"))
            if n == 2:
                assert started.is_set() and not hold.is_set()
                return finish(kids[1])
            if n == 3:
                assert "error" in text
                hold.set()
                return act(wait_all())
            return finish(kids[1])
        if "慢节点" in text:
            started.set()
            assert hold.wait(3)
        else:
            assert started.wait(1)
        return Reply(content="业务完成")

    agent = build(tmp_path, Script(decide), slots=2)
    try:
        task = await drive(agent)
        assert task.status is TaskStatus.COMPLETED
        assert hold.is_set()
    finally:
        hold.set()


class Limited(TextNode):
    max_rounds = 1


async def test_limit_proposal_requires_explicit_renewal(tmp_path: Path) -> None:
    def decide(v: dict[str, Any], n: int, kids: list[str], text: str) -> Reply:
        if v["parent"] is None:
            if n == 1:
                return act(spawn("到限", name="Limited"), wait_all())
            if n == 2:
                assert "child.limited" in text and v["children"][0]["status"] == "limited"
                return act(call("control", target=kids[0], action="resume", rounds=1), wait_all())
            return finish(*kids)
        if n == 1:
            return act(call("report", kind="progress", message="半途"))
        return Reply(content="续租后完成")

    task = await drive(build(tmp_path, Script(decide), first=Limited))
    assert task.status is TaskStatus.COMPLETED
    root, child = task.records.values()
    assert root.result == child.result == "续租后完成"


async def test_task_abort_while_root_is_waiting_has_one_terminal_transition(tmp_path: Path) -> None:
    agent = build(tmp_path, Script(lambda *_: act(call("wait"))))
    agent.bus.subscribe(lambda _: Verdict.ABORT, EventTypes.TASK_FINISHED, wait=True)
    task = await drive(agent)
    root, = task.records.values()
    assert task.status is TaskStatus.TERMINATED and root.state is NodeState.ABORTED
    assert not task.container.started
    with pytest.raises(ValueError):
        agent.resume()


@pytest.mark.parametrize("tool", ["tree_wait", "tree_finish"])
@pytest.mark.parametrize("pause_task", [False, True])
async def test_tool_pause_precedes_wait_or_finish_and_survives_reload(
    tmp_path: Path, tool: str, pause_task: bool,
) -> None:
    def decide(v: dict[str, Any], n: int, kids: list[str], text: str) -> Reply:
        if v["parent"] is None:
            return act(spawn("一次"), wait_all()) if n == 1 else finish(*kids)
        return Reply(content="交付")

    model = Script(decide)
    agent = build(tmp_path, model)

    def gate(event: Any) -> Verdict:
        if event.data["tool"] != tool:
            return Verdict.CONTINUE
        if pause_task:
            agent.pause()
        return Verdict.PAUSE

    agent.bus.subscribe(gate, EventTypes.TOOL_FINISHED, wait=True)
    task = await drive(agent)
    root, child = task.records.values()
    assert task.status is (TaskStatus.PAUSED if pause_task else TaskStatus.RUNNING)
    assert root.state is NodeState.PAUSED and root.result is None
    if not pause_task:
        assert child.finished
    other = restore(agent.save(), model)
    assert (await resume(other)).status is TaskStatus.RUNNING
    other.resume_node(root.node_id)
    assert other._runner_task is not None
    task = await asyncio.wait_for(other._runner_task, 3)
    assert task.status is TaskStatus.COMPLETED and task.records[root.node_id].result == "交付"
    assert model.rounds == {str(root.node_id): 2, str(child.node_id): 1}


@pytest.mark.parametrize("stop", [False, True])
async def test_stop_during_model_request_never_applies_late_reply(tmp_path: Path, stop: bool) -> None:
    entered = threading.Event()
    release = threading.Event()

    def decide(v: dict[str, Any], n: int, kids: list[str], text: str) -> Reply:
        if v["parent"] is None:
            return act(spawn("仅投递一次"), wait_all()) if n == 1 else finish(*kids)
        if n == 1:
            entered.set()
            assert release.wait(4)
            return Reply(content="过期结果")
        assert text.count("仅投递一次") == 1 and "过期结果" not in text
        return Reply(content="有效结果")

    model = Script(decide)
    agent = build(tmp_path, model)
    running = asyncio.create_task(agent.async_run("任务"))
    try:
        assert await asyncio.to_thread(entered.wait, 2)
        if stop:
            agent.force_stop()
        else:
            agent.pause(immediate=True)
        task = await asyncio.wait_for(running, 1.5)
        root, child = task.records.values()
        assert child.result is None and root.result is None
        if stop:
            assert task.status is TaskStatus.TERMINATED
            assert root.state is child.state is NodeState.ABORTED
            with pytest.raises(ValueError):
                agent.resume()
        else:
            assert task.status is TaskStatus.PAUSED
            copy = restore(agent.save(), model)
    finally:
        release.set()
    if not stop:
        task = await resume(copy)
        assert task.status is TaskStatus.COMPLETED and task.records[root.node_id].result == "有效结果"
    assert not model.errors


@pytest.mark.parametrize("when", [EventTypes.TOOL_CALLED, EventTypes.TOOL_FINISHED])
async def test_force_stop_in_tool_event_prevents_side_effect(tmp_path: Path, when: Any) -> None:
    hits: list[int] = []
    tools = ToolRegistry()

    async def echo() -> str:
        hits.append(1)
        return "效果已发生"

    tools.register(echo, name="echo", spec={"type": "function", "function": {"name": "echo"}})

    def decide(v: dict[str, Any], n: int, kids: list[str], text: str) -> Reply:
        if v["parent"] is None:
            return act(spawn("业务", name="Receipted"), wait_all())
        if n == 1:
            return act(call("report", kind="progress", message="准备"), ToolCall("side-effect", "echo"))
        return Reply(content="不应到达")

    agent = build(tmp_path, Script(decide), first=Receipted, tools=tools)
    target = "tree_report" if when == EventTypes.TOOL_FINISHED else "echo"
    agent.bus.subscribe(lambda e: agent.force_stop() if e.data["tool"] == target else None, when, wait=True)
    task = await drive(agent)
    assert task.status is TaskStatus.TERMINATED and not hits
    assert all(r.state is NodeState.ABORTED for r in task.records.values())
    assert not any(node.cursor.pending_tool_calls for node in task.nodes.values())


@pytest.mark.parametrize("stop", [False, True])
async def test_task_control_in_node_started_prevents_launch(tmp_path: Path, stop: bool) -> None:
    def decide(v: dict[str, Any], n: int, kids: list[str], text: str) -> Reply:
        if v["parent"] is None:
            return act(spawn("待启动"), wait_all()) if n == 1 else finish(*kids)
        return Reply(content="完成")

    model = Script(decide)
    agent = build(tmp_path, model)
    agent.bus.subscribe(lambda _: agent.force_stop() if stop else agent.pause(immediate=True),
                        EventTypes.NODE_STARTED, wait=True)
    task = await drive(agent)
    assert not model.calls
    if stop:
        assert task.status is TaskStatus.TERMINATED
    else:
        assert task.status is TaskStatus.PAUSED
        assert (await resume(restore(agent.save(), model))).status is TaskStatus.COMPLETED


async def test_resume_before_safe_pause_settles_is_not_a_manual_hold(tmp_path: Path) -> None:
    def decide(v: dict[str, Any], n: int, kids: list[str], text: str) -> Reply:
        if v["parent"] is None:
            return act(spawn("等待"), wait_all()) if n == 1 else finish(*kids)
        return Reply(content="孩子已完成")

    agent = build(tmp_path, Script(decide))

    def cycle(event: Any) -> None:
        if event.data["tool"] == "tree_wait":
            agent.pause()
            agent.resume()

    agent.bus.subscribe(cycle, EventTypes.TOOL_FINISHED, wait=True)
    assert (await drive(agent)).status is TaskStatus.COMPLETED


@pytest.mark.parametrize("root_failure", [False, True])
async def test_save_in_first_aborted_event_is_a_consistent_tree(tmp_path: Path, root_failure: bool) -> None:
    snapshots: list[Path] = []

    def decide(v: dict[str, Any], n: int, kids: list[str], text: str) -> Reply:
        if v["parent"] is None:
            if n == 1:
                return act(spawn("分支"), call("wait"))
            if root_failure:
                return Reply(content="根自行交卷")
            if n == 2:
                return act(call("control", target=kids[0], action="terminate"), spawn("补救"), wait_all())
            return finish(kids[-1])
        if "补救" in text:
            return Reply(content="替代成果")
        if v["self"]["mode"] == "worker":
            return act(call("wait"))
        return act(spawn("叶子", "worker"), call("report", kind="blocked", message="阻塞"), call("wait"))

    model = Script(decide)
    agent = build(tmp_path, model)

    def save(event: Any) -> None:
        if not snapshots and event.data["status"] == "aborted":
            snapshots.append(agent.save())

    agent.bus.subscribe(save, EventTypes.NODE_FINISHED, wait=True)
    await drive(agent)
    other = restore(snapshots[0], model)
    assert other.task is not None
    if root_failure:
        assert other.task.status is TaskStatus.TERMINATED
    else:
        assert (await resume(other)).status is TaskStatus.COMPLETED


@pytest.mark.parametrize("force", [False, True])
async def test_idle_stop_snapshot_in_finished_event_is_terminal(tmp_path: Path, force: bool) -> None:
    model = Script(lambda *_: act(call("wait")))
    agent = build(tmp_path, model)
    task = await drive(agent)
    snapshots: list[Path] = []
    agent.bus.subscribe(lambda _: snapshots.append(agent.save()), EventTypes.NODE_FINISHED, wait=True)
    if force:
        agent.force_stop()
    else:
        agent.terminate()
    assert task.status is TaskStatus.TERMINATED
    other = restore(snapshots[0], model)
    assert other.task and other.task.status is TaskStatus.TERMINATED
    with pytest.raises(ValueError):
        other.resume()
