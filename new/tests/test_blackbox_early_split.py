"""分叉建议须经安全点和编排选择；普通消息与暂停不改变权限。"""
from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any, cast
from uuid import uuid4

import pytest

from agent.arrange.auto_node.decisions import ChildSpec
from agent.arrange.auto_node.main import AutoNode
from agent.arrange.auto_node.node_state import NodeState
from agent.arrange.gate_conditions import GateManager, GateRegistry
from agent.arrange.gates import GateCondition, GateSource, HintMode, tool
from agent.nodes.nodes import Node, NodeContract, NodeOutcome, NodeResult
from agent.nodes.registry import NodeDefinition
from events.bus import EventBus
from events.contracts import EventTypes
from events.envelope import Verdict
from fixtures.board_runtime import Model, Worker
from llm.llm import LLMClient
from llm.reply import Reply, ToolCall
from task_mgr.task import Task


class Wide(Node):
    contract = NodeContract("越权", ("part",), "结果", ("extra",), "交付")


def runtime(model: Model, capacity: int = 1) -> tuple[AutoNode, Task]:
    arrange = AutoNode(cast(LLMClient, model), Worker, capacity, tools=model.tools, bus=EventBus())
    arrange.node_registry.register(NodeDefinition("Wide", Wide, Path("<Wide>"), ""))
    task = Task()
    arrange.bind_task(task)
    arrange.initial_inputs = "父任务"
    return arrange, task


@pytest.mark.parametrize("rounds", [5, None])
async def test_early_split_at_boundary(rounds: int | None) -> None:
    model = Model()
    model.repeat = True
    arr, task = runtime(model)
    parent = arr.start_node(Worker, "父任务")
    node = task.nodes[parent.node_id]
    node.max_rounds = rounds
    await arr.run(task.task_id)
    assert parent.state is NodeState.FORKED and arr.is_done()
    assert model.effects == [1] and model.calls[parent.node_id] == 1
    assert node.cursor.completed_tool_ids == ("proposal", "again", "effect")
    assert not node.cursor.pending_tool_calls and parent.completion_summary is None
    assert len(model.reviewed) == 1 and len(model.reviewed[0]["suggestions"]) == 2
    info = model.reviewed[0]["nodes"][0]
    assert info["split_review"] and info["rounds_used"] == 1 and info["max_rounds"] == rounds
    assert "已执行" not in str(model.reviewed)
    assert len(arr.finished()) == 3 and model.payloads[-1]["changed"] == []
    view = await node.resolve_tools().get("board_read")()
    children = [r for r in view["nodes"] if r["parent"] == str(parent.node_id)]
    assert len(children) == 3 and len(children[-1]["sources"]) == 2


@pytest.mark.parametrize("action", ["decline", "unrelated", "wide", "bad-input", "malformed", "wake"])
async def test_decline_continues(action: str) -> None:
    model = Model(action)
    model.repeat = True
    arr, task = runtime(model)
    await arr.run(task.task_id)
    parent = next(iter(arr.records.values()))
    node = task.nodes[parent.node_id]
    assert len(model.reviewed) == 1 and len(model.reviewed[0]["suggestions"]) == 2
    assert parent.finished and arr.is_done() and len(arr.records) == (2 if action == "unrelated" else 1)
    assert bool(arr.rejected()) == (action not in ("decline", "unrelated"))
    assert node.cursor.model_round == 2 and node.max_rounds == 5 and model.effects == [1]
    assert node.tool_receipts == {"board_suggest": 2, "count": 1}
    assert [m["content"] for m in node.context if m["role"] == "user"] == ["父任务"]


async def test_limit_wins_and_text_cannot_dispatch() -> None:
    model = Model("decline")
    arr, task = runtime(model)
    record = arr.start_node(Worker)
    task.nodes[record.node_id].max_rounds = 1
    await arr.run(task.task_id)
    assert record.state is NodeState.LIMITED and record.completion_summary
    assert model.effects == [1] and model.calls[record.node_id] == 1
    assert len(model.reviewed) == 1 and model.reviewed[0]["nodes"][0]["status"] == "limited"
    text = Model("text")
    arr, task = runtime(text)
    await arr.run(task.task_id)
    assert not text.reviewed and len(arr.records) == 1 and arr.is_done()


async def test_nested_split() -> None:
    model = Model()
    model.nested = True
    arr, task = runtime(model)
    await arr.run(task.task_id)
    assert arr.is_done() and len(arr.records) == 7 and len(model.reviewed) == 2
    assert model.effects == [1, 1] and set(model.calls.values()) == {1}
    outer, inner = [r for r in arr.finished() if r.join_sources]
    assert outer.join_sources[0] == inner.node_id
    assert outer.inputs["sources"][0]["node_id"] == str(inner.node_id)


@pytest.mark.parametrize("action", ["join", "join-decline"])
async def test_join_suggestion(action: str) -> None:
    model = Model(action)
    arr, task = runtime(model)
    left = arr.start_node(Worker)
    right = arr.start_node(Worker)
    model.peer = right.node_id
    await arr.run(task.task_id)
    assert arr.is_done() and len(model.reviewed) == 1
    assert all(r["status"] == "finished" for r in model.reviewed[0]["nodes"])
    assert not model.payloads[0].get("suggestions") and model.payloads[-1]["changed"] == []
    assert len(arr.records) == (3 if action == "join" else 2)
    if action == "join":
        join = arr.finished()[-1]
        assert join.join_sources == (right.node_id, left.node_id)
        assert [s["node_id"] for s in join.inputs["sources"]] == [str(right.node_id), str(left.node_id)]


async def test_peer_proposal_uses_target_not_sender() -> None:
    # 保证建议在目标的下一安全点之前送达；不能依赖两个节点的模型响应先后。
    posted = asyncio.Event()

    class Target(Worker):
        async def run(self, inputs: Any = None) -> NodeResult:
            await asyncio.wait_for(posted.wait(), timeout=2)
            return await super().run(inputs)

    model = Model()
    arr, task = runtime(model, 2)
    assert arr.bus is not None
    arr.bus.subscribe(lambda e: posted.set() if e.data["tool"] == "board_suggest" else None, EventTypes.TOOL_FINISHED)
    sender = arr.start_node(Worker)
    target = arr.start_node(Target)
    model.peer = target.node_id
    await arr.run(task.task_id)
    assert sender.finished and target.state is NodeState.FORKED and arr.is_done()
    proposal = model.reviewed[0]["suggestions"][0]
    assert proposal["sender_node_id"] == str(sender.node_id) and proposal["parent"] == str(target.node_id)


class StopAtProposal(GateCondition):
    def watch(self):
        return [tool("board_suggest")]

    def check(self, source: GateSource) -> bool:
        return True

    def reason(self, source: GateSource) -> str:
        return "等待确认"

    def prompt(self, source: GateSource) -> str:
        return "请核对"


async def test_pause_precedence() -> None:
    model = Model()
    arr, task = runtime(model)
    bus = EventBus()
    bus.subscribe(lambda event: Verdict.PAUSE, EventTypes.GATE_TRIGGERED, wait=True)
    gates = GateRegistry()
    gates.register(StopAtProposal())
    arr.gate_manager = GateManager(gates, bus)
    await arr.run(task.task_id)
    parent = next(iter(arr.records.values()))
    assert parent.state is NodeState.PAUSED and not model.reviewed and not model.effects
    with pytest.raises(ValueError):
        arr.fork_node(parent.node_id, (ChildSpec(Worker), ChildSpec(Worker)), Worker)
    arr.wake_node(parent.node_id)
    await arr.run(task.task_id)
    assert parent.state is NodeState.FORKED and model.effects == [1] and arr.is_done()


@pytest.mark.parametrize("outcome", [NodeOutcome.PAUSED, NodeOutcome.ABORTED, NodeOutcome.FINISHED])
async def test_signal_wait_or_final_result_precedes_peer_request(outcome: NodeOutcome) -> None:
    class Target(Worker):
        external_kind = "trigger"

        async def run(self, inputs: Any = None) -> NodeResult:
            return self.check_result(NodeResult(outcome, "交付", reason="trigger"))

    model = Model()
    arr, task = runtime(model, 2)
    arr.start_node(Worker)
    target = arr.start_node(Target)
    model.peer = target.node_id
    await arr.run(task.task_id)
    assert not model.reviewed and len(arr.records) == 2
    assert target.waiting_external == (outcome is NodeOutcome.PAUSED)
    assert target.state.value == outcome.value


async def test_incomplete_batch_cannot_claim_review() -> None:
    class Target(Worker):
        async def run(self, inputs: Any = None) -> NodeResult:
            self.cursor.pending_tool_calls = (ToolCall("not-done", "count", {}),)
            return NodeResult(NodeOutcome.PAUSED, reason="split_review")

    model = Model()
    arr, task = runtime(model, 2)
    arr.start_node(Worker)
    target = arr.start_node(Target)
    model.peer = target.node_id
    await arr.run(task.task_id)
    assert not target.split_review and not model.reviewed and target.state is NodeState.PAUSED


async def test_aborted_join_source_expires_without_review() -> None:
    class Stop(Worker):
        async def run(self, inputs: Any = None) -> NodeResult:
            return NodeResult(NodeOutcome.ABORTED, reason="取消")

    model = Model("join")
    arr, task = runtime(model)
    arr.start_node(Worker)
    model.peer = arr.start_node(Stop).node_id
    await arr.run(task.task_id)
    assert not model.reviewed and len(arr.records) == 2 and arr.is_done()


async def test_task_pause_does_not_decide_until_resume() -> None:
    model = Model()
    arr, task = runtime(model)
    assert arr.bus is not None
    arr.bus.subscribe(lambda event: arr.pause(), EventTypes.NODE_PAUSED)
    await arr.run(task.task_id)
    assert not model.reviewed and not arr.pending
    parent = next(iter(arr.records.values()))
    with pytest.raises(ValueError):
        arr.wake_node(parent.node_id)
    arr.resume()
    assert not arr.pending
    await arr.run(task.task_id)
    assert parent.state is NodeState.FORKED and arr.is_done() and model.effects == [1]


@pytest.mark.parametrize("mode", [HintMode.IO, HintMode.BOTH])
async def test_failed_suggestion_with_io_hint_has_no_receipt(mode: HintMode) -> None:
    class Required(Worker):
        contract = NodeContract("必须提出建议", (), "答复", ("board_suggest",), "提交答复",
                                required_tools=("board_suggest",))

    model = Model()
    model.peer = uuid4()  # 跨任务的目标不会写入面板。
    arr, task = runtime(model)
    condition = StopAtProposal()
    condition.hint_mode = mode
    gates = GateRegistry()
    gates.register(condition)
    assert arr.bus is not None
    arr.gate_manager = GateManager(gates, arr.bus)
    parent = arr.start_node(Required)
    await arr.run(task.task_id)
    node = task.nodes[parent.node_id]
    assert not arr.export_state()["board"]["messages"]
    assert any("请核对" in m.get("content", "") for m in node.context if m["role"] == "tool")
    assert not node.tool_receipts and parent.state is NodeState.ABORTED


@pytest.mark.parametrize("valid", [False, True])
async def test_split_join_input_reference_is_resolved_before_fork(valid: bool) -> None:
    class WithReference(Model):
        def decide(self, payload: dict[str, Any]) -> Reply:
            reply = super().decide(payload)
            if payload.get("suggestions"):
                item = reply.tool_calls[0].arguments["decisions"][0]
                item["inputs"] = {"$result": str(source.node_id if valid else uuid4())}
            return reply

    model = WithReference()
    arr, task = runtime(model)
    parent = arr.start_node(Worker)
    source = arr.start_node(Worker)
    # 一个与待审父节点无关的已有交付。
    arr.pending.remove(source.node_id)
    source.transition(NodeState.RUNNING)
    source.result = {"output": "先行结果"}
    source.transition(NodeState.FINISHED)
    await arr.run(task.task_id)
    assert arr.is_done() and len(model.reviewed) == 1
    if valid:
        join = next(r for r in arr.finished() if r.join_sources)
        assert join.inputs["inputs"] == source.result and parent.state is NodeState.FORKED
    else:
        assert parent.finished and len(arr.records) == 2 and arr.rejected()
