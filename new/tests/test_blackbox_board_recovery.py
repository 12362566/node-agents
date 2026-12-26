"""面板和编排决定必须与业务游标一起保存，不重放已处理的建议或调用。"""
from __future__ import annotations

import asyncio
from dataclasses import replace
from pathlib import Path
from typing import Any, cast
from uuid import UUID, uuid4

import pytest

from agent.agent import Agent
from agent.arrange.auto_node.main import AutoNode
from agent.arrange.auto_node.node_state import NodeState
from config import ArrangeConfig, Config
from events.contracts import EventTypes
from events.envelope import Event, Verdict
from fixtures.board_runtime import Model, Worker
from llm.llm import LLMClient
from llm.reply import Reply, ToolCall
from llm.tools.registry import ToolRegistry
from task_mgr.status import TaskStatus
from task_mgr.store import TaskStore


def runtime(path: Path, model: Model, stored: Path | None = None) -> tuple[Agent, AutoNode]:
    options: dict[str, Any] = dict(llm=cast(LLMClient, model), first_node=Worker, tools=model.tools,
                                   save_dir=path, config=Config(arrange=ArrangeConfig(max_concurrent=1)))
    agent = Agent(**options) if stored is None else Agent.from_file(stored, **options)
    agent.initialize()
    assert isinstance(agent.arrangement, AutoNode)
    return agent, agent.arrangement


async def resume(agent: Agent) -> None:
    assert agent.task is not None and agent.task.status is TaskStatus.PAUSED
    agent.resume()
    assert agent._runner_task is not None
    await agent._runner_task


@pytest.mark.parametrize("action", ["accept", "decline"])
async def test_restore_review(tmp_path: Path, action: str) -> None:
    model = Model("fail")
    agent, arr = runtime(tmp_path, model)
    with pytest.raises(RuntimeError, match="编排暂时不可用"):
        await agent.async_run("父任务")
    assert model.first is not None
    parent = model.first
    snapshot = arr.export_state()
    assert snapshot["record_memory"][str(parent)]["split_review"] is True
    assert snapshot["board"]["pending"] == [1]
    snapshot["board"]["messages"].clear()
    model.action = action
    model.payloads.clear()
    restored, new = runtime(tmp_path, model, agent.save())
    assert not new.pending and not model.payloads
    with pytest.raises(ValueError):
        new.wake_node(parent)
    assert not new.pending
    await resume(restored)
    assert len(model.reviewed) == 1 and model.payloads[0] == model.reviewed[0]
    assert new.is_done() and model.effects == [1]
    assert model.calls[parent] == (1 if action == "accept" else 2)
    view = await new.nodes[parent].resolve_tools().get("board_read")()
    assert view["messages"] == model.reviewed[0]["suggestions"]
    assert view["messages"][0]["sender_node_id"] == str(parent)
    assert new.export_state()["board"]["pending"] == []


@pytest.mark.parametrize("rounds", [1, 5])
async def test_restore_batch(tmp_path: Path, rounds: int) -> None:
    model = Model("decline")
    agent, arr = runtime(tmp_path, model)
    saved: list[Path] = []

    def stop(event: Event) -> Verdict:
        if event.data["tool"] == "board_suggest":
            saved.append(agent.save())
            return Verdict.PAUSE
        return Verdict.CONTINUE

    agent.bus.subscribe(stop, EventTypes.TOOL_FINISHED, wait=True)
    parent = arr.start_node(Worker, "父任务").node_id
    arr.nodes[parent].max_rounds = rounds
    await agent.async_run()
    assert len(saved) == 1 and not model.effects
    restored, new = runtime(tmp_path, model, saved[0])
    node = new.nodes[parent]
    assert [c.id for c in node.cursor.pending_tool_calls] == ["effect"]
    await resume(restored)
    assert model.effects == [1] and len(model.reviewed) == 1
    assert node.cursor.completed_tool_ids == ("proposal", "effect")
    assert node.tool_receipts == {"board_suggest": 1, "count": 1}
    assert new.records[parent].state is (NodeState.LIMITED if rounds == 1 else NodeState.FINISHED)
    assert len(new.export_state()["board"]["messages"]) == 1


@pytest.mark.parametrize("action", ["accept", "decline", "nested"])
async def test_restore_resolved(tmp_path: Path, action: str, monkeypatch: pytest.MonkeyPatch) -> None:
    model = Model(action)
    model.nested = action == "nested"
    agent, arr = runtime(tmp_path, model)
    saved: list[Path] = []

    save = agent.save

    def capture() -> Path:
        # 取裁决生效后、任何后继业务调用前的自动检查点。
        path = save()
        state = arr.export_state()
        if (not saved and len(model.reviewed) == (2 if action == "nested" else 1)
                and not state["board"]["pending"]):
            saved.append(path)
        return path

    monkeypatch.setattr(agent, "save", capture)
    await agent.async_run("父任务")
    assert saved and not arr.save_errors and model.first is not None
    after = Model("fail")
    after.first = model.first
    after.calls[model.first] = 1
    restored, new = runtime(tmp_path, after, saved[0])
    await resume(restored)
    assert new.is_done() and not after.reviewed and not after.effects
    assert len(new.records) == {"accept": 4, "decline": 1, "nested": 7}[action]
    assert after.calls[model.first] == (2 if action == "decline" else 1)
    assert {k: (r.state, r.fork_parent, r.join_sources) for k, r in arr.records.items()} == {
        k: (r.state, r.fork_parent, r.join_sources) for k, r in new.records.items()}
    for record in new.finished():
        if record.join_sources:
            assert after.calls[record.node_id] == 1
    reply = await new.nodes[model.first].resolve_tools().get("board_post")(text="已查阅", reply_to=1)
    assert reply["seq"] == (3 if action == "nested" else 2)


def test_legacy_snapshot_without_board(tmp_path: Path) -> None:
    model = Model()
    agent, arr = runtime(tmp_path, model)
    key = arr.start_node(Worker).node_id
    assert agent.task is not None
    old = agent.task.checkpoint(arrange_state={"pending": [str(key)]})
    _, restored = runtime(tmp_path, model, TaskStore(tmp_path).save_checkpoint(old))
    assert restored.records[key].parent_node_id is None
    assert restored.export_state()["board"] == {"messages": [], "pending": []}
    assert "board_read" in restored.nodes[key].resolve_tools().names()


def test_board_sender_snapshot_survives_role_change_and_rejects_substitution(tmp_path: Path) -> None:
    from agent.role.base import Role

    class Reviewer(Role):
        prompt = "不应进入面板"

    model = Model()
    agent, arr = runtime(tmp_path, model)
    writer = arr.start_node(Worker).node_id
    reader = arr.start_node(Worker).node_id
    arr.nodes[writer].role = Reviewer()
    sent = asyncio.run(arr.nodes[writer].resolve_tools().get("board_post")(text="请复核"))
    assert "不应进入面板" not in str(sent)
    _, restored = runtime(tmp_path, model, agent.save())
    page = asyncio.run(restored.nodes[reader].read_board())
    assert page.messages[0].sender.role == "Reviewer" and page.nodes[0].role is None
    state = restored.board.export_state()
    state["messages"][0]["sender"]["id"] = str(reader)
    with pytest.raises(ValueError, match="board"):
        restored.board.restore_state(state)
    del state["messages"][0]["sender"]  # 旧版只存 sender_node_id。
    restored.board.restore_state(state)
    assert asyncio.run(restored.nodes[reader].read_board()).messages[0].sender.id == writer


def test_create_parent_survives_checkpoint_and_board_read(tmp_path: Path) -> None:
    model = Model()
    agent, arr = runtime(tmp_path, model)
    root = arr.start_node(Worker).node_id
    child = arr.start_node(Worker, parent_node_id=root).node_id
    assert agent.task is not None
    checkpoint = agent.task.checkpoint(arrange_state=arr.export_state())
    _, restored = runtime(tmp_path, model, TaskStore(tmp_path).save_checkpoint(checkpoint))
    assert restored.records[child].parent_node_id == root
    assert restored.records[child].fork_parent is None
    view = asyncio.run(restored.nodes[child].resolve_tools().get("board_read")())
    assert {n["node_id"]: n["parent"] for n in view["nodes"]} == {str(root): None, str(child): str(root)}


@pytest.mark.parametrize("parent", ["unknown", "self", "later"])
def test_restore_rejects_invalid_create_parent(tmp_path: Path, parent: str) -> None:
    model = Model()
    agent, arr = runtime(tmp_path, model)
    first = arr.start_node(Worker).node_id
    second = arr.start_node(Worker).node_id
    invalid = {"unknown": uuid4(), "self": first, "later": second}[parent]
    state = arr.export_state()
    state["record_memory"][str(first)] = {"parent_node_id": str(invalid)}
    assert agent.task is not None
    stored = TaskStore(tmp_path).save_checkpoint(agent.task.checkpoint(arrange_state=state))
    with pytest.raises(ValueError):
        runtime(tmp_path, model, stored)


@pytest.mark.parametrize("damage", [
    "sender", "target", "seq", "kind", "pending", "repeat", "extra", "wrong-state", "orphan",
    "consumed", "not-bool", "reply", "parent", "sources", "same-source", "queue", "batch",
    "wrong-node", "no-suggestion", "unknown",
])
def test_corrupt_board_rejected(tmp_path: Path, damage: str) -> None:
    model = Model()
    agent, arr = runtime(tmp_path, model)
    parent = arr.start_node(Worker)
    foreign = str(uuid4())
    key = str(parent.node_id)
    parent.transition(NodeState.RUNNING)
    if damage != "wrong-state":
        parent.transition(NodeState.PAUSED)
    else:
        parent.transition(NodeState.FINISHED)
    msg: dict[str, Any] = dict(seq=1, kind="split", sender_node_id=key, parent=key, reason="拆分")
    board: dict[str, Any] = {"messages": [msg], "pending": [1]}
    memory: dict[str, Any] = {"split_review": True}
    state: dict[str, Any] = {"board": board, "record_memory": {key: memory}}
    if damage == "sender":
        msg["sender_node_id"] = foreign
    elif damage == "target":
        msg["parent"] = foreign
    elif damage == "seq":
        msg["seq"] = 2
    elif damage == "kind":
        msg["kind"] = "renew"
    elif damage == "pending":
        board["pending"] = [2]
    elif damage == "repeat":
        board["pending"] = [1, 1]
    elif damage == "extra":
        msg["children"] = []
    elif damage == "orphan":
        state["record_memory"][foreign] = memory
    elif damage == "consumed":
        board["pending"] = []
    elif damage == "not-bool":
        memory["split_review"] = 1
    elif damage == "reply":
        board["messages"].append(dict(seq=2, sender_node_id=key, text="回复", reply_to=2))
    elif damage == "parent":
        memory["fork_parent"] = foreign
    elif damage == "sources":
        memory["join_sources"] = [key, foreign]
    elif damage == "same-source":
        memory["join_sources"] = [key, key]
    elif damage == "queue":
        state["pending"] = [key]
    elif damage == "batch":
        arr.nodes[parent.node_id].cursor.pending_tool_calls = model.propose(parent.node_id).tool_calls
    elif damage == "wrong-node":
        state["record_memory"] = {foreign: memory}
    elif damage == "no-suggestion":
        state.pop("board")
    elif damage == "unknown":
        state["pending"] = [foreign]
    assert agent.task is not None
    path = TaskStore(tmp_path).save_checkpoint(agent.task.checkpoint(arrange_state=state))
    with pytest.raises(ValueError):
        runtime(tmp_path, model, path)


async def test_saved_fork_rejects_mixed_parent_cycle(tmp_path: Path) -> None:
    model = Model()
    agent, arr = runtime(tmp_path, model)
    await agent.async_run("父任务")
    assert agent.task is not None
    checkpoint = agent.task.checkpoint(arrange_state=arr.export_state())
    state = cast(dict[str, Any], checkpoint.arrange_state)
    parent, child, *others = checkpoint.nodes
    assert state["record_memory"][str(child.node_id)]["fork_parent"] == str(parent.node_id)
    # 模拟损坏的检查点：子节点排在父节点之前，父节点又把它记为发起者。
    state["record_memory"].setdefault(str(parent.node_id), {})["parent_node_id"] = str(child.node_id)
    corrupt = replace(checkpoint, nodes=(child, parent, *others), arrange_state=state)
    path = TaskStore(tmp_path).save_checkpoint(corrupt)
    with pytest.raises(ValueError, match="成环"):
        runtime(tmp_path, model, path)


async def test_saved_fork_rejects_wrong_join_lineage(tmp_path: Path) -> None:
    model = Model()
    agent, arr = runtime(tmp_path, model)
    await agent.async_run("父任务")
    assert agent.task is not None
    checkpoint = agent.task.checkpoint(arrange_state=arr.export_state())
    state = cast(dict[str, Any], checkpoint.arrange_state)
    join = next(r for r in arr.finished() if r.join_sources)
    state["record_memory"][str(join.node_id)]["join_sources"][0] = str(model.first)
    path = TaskStore(tmp_path).save_checkpoint(replace(checkpoint, arrange_state=state))
    with pytest.raises(ValueError):
        runtime(tmp_path, model, path)


async def test_snapshot_inside_tool_never_replays_unknown(tmp_path: Path) -> None:
    saved: list[Path] = []

    class Capture(Model):
        def count(self) -> str:
            result = super().count()
            saved.append(agent.save())
            return result

    model = Capture("decline")
    agent, _ = runtime(tmp_path, model)
    await agent.async_run("父任务")
    assert len(saved) == 1 and model.first is not None
    restored, new = runtime(tmp_path, model, saved[0])
    node = new.nodes[model.first]
    assert node.cursor.unknown_tool_ids == ("effect",)
    assert not node.cursor.pending_tool_calls
    assert node.context[-1]["tool_call_id"] == "effect" and "未知" in node.context[-1]["content"]
    await resume(restored)
    assert model.effects == [1] and new.is_done()


def test_legacy_pending_does_not_repeat_known_calls() -> None:
    node = Worker()
    node.restore_state({
        "pending_tool_calls": [{"id": i, "name": "count"} for i in ("finished", "unknown", "new")],
        "completed_tool_ids": ["finished"], "unknown_tool_ids": ["unknown"],
    })
    assert [c.id for c in node.cursor.pending_tool_calls] == ["new"]


async def test_immediate_pause_records_unknown_once(tmp_path: Path) -> None:
    model = Model("decline")
    started = asyncio.Event()

    async def hold() -> None:
        model.effects.append(1)
        started.set()
        await asyncio.Future()

    model.tools = ToolRegistry()
    model.tools.register(hold, name="count")
    agent, arr = runtime(tmp_path, model)
    assert agent.task is not None
    parent = arr.start_node(Worker, "父任务")
    await asyncio.wait_for(started.wait(), 2)
    arr.pause(immediate=True)
    await arr.run(agent.task.task_id)
    node = arr.nodes[parent.node_id]
    assert node.cursor.unknown_tool_ids == ("effect",)
    assert node.export_state()["unknown_tool_ids"] == ["effect"]
    assert node.context[-1]["tool_call_id"] == "effect"
    arr.resume()
    await arr.run(agent.task.task_id)
    assert parent.finished and model.effects == [1]


async def test_restore_conversation_and_waiting_join(tmp_path: Path) -> None:
    model = Model("join")
    agent, arr = runtime(tmp_path, model)
    left = arr.start_node(Worker)
    right = arr.start_node(Worker)
    model.peer = right.node_id
    publish = arr.nodes[left.node_id].resolve_tools().get("board_post")
    await publish(text="按序汇总")
    await arr.nodes[right.node_id].resolve_tools().get("board_post")(text="同意", reply_to=1)
    agent.bus.subscribe(lambda event: Verdict.PAUSE, EventTypes.TOOL_FINISHED, wait=True)
    await agent.async_run()
    assert not model.reviewed and arr.export_state()["board"]["pending"] == [3]
    restored, new = runtime(tmp_path, model, agent.save())
    await resume(restored)
    assert len(model.reviewed) == 1 and model.effects == [1]
    assert model.reviewed[0]["suggestions"][0]["seq"] == 3
    assert new.is_done() and new.finished()[-1].join_sources == (right.node_id, left.node_id)
    view = await new.nodes[right.node_id].resolve_tools().get("board_read")()
    reply = view["messages"][1]
    assert reply["sender"]["name"] == "Worker" and reply["sender"]["id"] == str(right.node_id)
    assert {k: v for k, v in reply.items() if k != "sender"} == {
        "seq": 2, "text": "同意", "reply_to": 1, "sender_node_id": str(right.node_id)}
    join = new.finished()[-1]
    assert [ref.id for ref in join.sources] == [right.node_id, left.node_id]
    assert new.nodes[join.node_id].sources == join.sources
    assert [ref["id"] for ref in view["messages"][2]["source_refs"]] == [str(right.node_id), str(left.node_id)]


async def test_reused_tool_id_in_new_round_is_not_a_replay(tmp_path: Path) -> None:
    class Repeat(Model):
        def chat(self, messages: Any, tools: Any = (), node_id: UUID | None = None, **kwargs: Any) -> Reply:
            if node_id is not None and not self.effects:
                return Reply(tool_calls=(ToolCall("effect", "count"),))
            return super().chat(messages, tools, node_id, **kwargs)

    model = Repeat("decline")
    agent, _ = runtime(tmp_path, model)
    agent.bus.subscribe(lambda event: Verdict.PAUSE if event.data["tool"] == "board_suggest"
                        else Verdict.CONTINUE, EventTypes.TOOL_FINISHED, wait=True)
    await agent.async_run("父任务")
    assert model.first is not None and model.effects == [1]
    restored, new = runtime(tmp_path, model, agent.save())
    await resume(restored)
    node = new.nodes[model.first]
    assert model.effects == [1, 1] and node.tool_receipts["count"] == 2
    assert node.cursor.completed_tool_ids == ("effect", "proposal", "effect")
    assert len(model.reviewed) == 1 and new.is_done()


async def test_join_start_event_saves_consumed_suggestion(tmp_path: Path) -> None:
    model = Model("join")
    agent, arr = runtime(tmp_path, model)
    saved: list[Path] = []

    def capture(event: Event) -> None:
        if event.node is not None and event.node.sources:
            assert event.node.id == event.node_id and event.node.name == "Worker"
            assert event.node.sources[0].id == model.peer
            saved.append(agent.save())

    agent.bus.subscribe(capture, EventTypes.NODE_STARTED, wait=True)
    arr.start_node(Worker)
    model.peer = arr.start_node(Worker).node_id
    await agent.async_run()
    assert len(saved) == 1 and len(arr.records) == 3
    restored, new = runtime(tmp_path, model, saved[0])
    await resume(restored)
    assert len(model.reviewed) == 1 and len(new.records) == 3 and new.is_done()


@pytest.mark.parametrize("part", [1, 2])
async def test_nested_abort_closes_dependent_joins(tmp_path: Path, part: int) -> None:
    model = Model()
    model.nested = True
    agent, arr = runtime(tmp_path, model)

    def stop(event: Event) -> Verdict:
        if (event.node_id is not None and len(model.reviewed) == 2
                and arr.records[event.node_id].inputs == {"part": part}):
            return Verdict.ABORT
        return Verdict.CONTINUE

    agent.bus.subscribe(stop, EventTypes.NODE_STARTED, wait=True)
    await agent.async_run("父任务")
    joins = [r for r in arr.records.values() if r.join_sources]
    assert len(joins) == 2 and all(r.state is NodeState.ABORTED for r in joins)
    assert not any(r.node_id in model.calls for r in joins) and arr.is_done()
    _, new = runtime(tmp_path, model, agent.save())
    assert new.is_done() and not new.pending


async def test_terminated_fork_can_be_loaded(tmp_path: Path) -> None:
    model = Model()
    agent, arr = runtime(tmp_path, model)
    agent.bus.subscribe(lambda event: agent.force_stop(), EventTypes.NODE_FORKED, wait=True)
    await agent.async_run("父任务")
    assert len(arr.records) == 4 and not arr.active()
    restored, new = runtime(tmp_path, model, agent.save())
    assert restored.task is not None and restored.task.status is TaskStatus.TERMINATED
    assert not new.pending and not new.active()


async def test_queued_fork_child_cannot_be_dropped(tmp_path: Path) -> None:
    model = Model()
    agent, _ = runtime(tmp_path, model)
    saved: list[Path] = []
    agent.bus.subscribe(lambda event: saved.append(agent.save()), EventTypes.NODE_FORKED, wait=True)
    await agent.async_run("父任务")
    store = TaskStore(tmp_path)
    checkpoint = store.load(saved[0])
    state = cast(dict[str, Any], checkpoint.arrange_state)
    state["pending"].pop()
    with pytest.raises(ValueError, match="pending"):
        runtime(tmp_path, model, store.save_checkpoint(checkpoint))


@pytest.mark.parametrize("saved_copy", [False, True])
@pytest.mark.parametrize("boundary", [EventTypes.TOOL_FINISHED, EventTypes.TOOL_CALLED])
async def test_immediate_task_pause_stops_before_next_call(
    tmp_path: Path, saved_copy: bool, boundary: Any,
) -> None:
    model = Model("decline")
    agent, arr = runtime(tmp_path, model)
    saved: list[Path] = []

    def stop(event: Event) -> None:
        target = "board_suggest" if boundary == EventTypes.TOOL_FINISHED else "count"
        if event.data["tool"] == target and not saved:
            agent.pause(immediate=True)
            saved.append(agent.save())

    agent.bus.subscribe(stop, boundary, wait=True)
    await agent.async_run("父任务")
    assert len(saved) == 1 and not model.effects and not model.reviewed
    if saved_copy:
        agent, arr = runtime(tmp_path, model, saved[0])
    await resume(agent)
    assert len(model.reviewed) == 1 and model.effects == [1] and arr.is_done()


async def test_interrupt_only_marks_inflight_call_unknown(tmp_path: Path) -> None:
    class WithTail(Model):
        def propose(self, node_id: UUID) -> Reply:
            calls = super().propose(node_id).tool_calls
            return Reply(tool_calls=(*calls, ToolCall("tail", "board_post", {"text": "最后一项"})))

    model = WithTail("decline")
    started = asyncio.Event()

    async def hold() -> None:
        model.effects.append(1)
        started.set()
        await asyncio.Future()

    model.tools = ToolRegistry()
    model.tools.register(hold, name="count")
    agent, arr = runtime(tmp_path, model)
    run = asyncio.create_task(agent.async_run("父任务"))
    await asyncio.wait_for(started.wait(), 2)
    agent.pause(immediate=True)
    await asyncio.wait_for(run, 2)
    assert model.first is not None
    node = arr.nodes[model.first]
    assert node.cursor.unknown_tool_ids == ("effect",)
    assert [c.id for c in node.cursor.pending_tool_calls] == ["tail"]
    await resume(agent)
    assert node.cursor.completed_tool_ids == ("proposal", "tail")
    assert model.effects == [1] and len(model.reviewed) == 1 and arr.is_done()
