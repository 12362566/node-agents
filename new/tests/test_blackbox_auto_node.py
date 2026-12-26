"""AutoNode：启动首个节点、询问模型、应用选择与结束判断。"""
from __future__ import annotations

from pathlib import Path
from typing import Any, cast
from uuid import uuid4

import pytest

from agent.arrange.auto_node.decisions import Decision, DecisionKind
from agent.arrange.auto_node.main import AutoNode
from agent.arrange.auto_node.node_state import NodeRecord, NodeState
from agent.nodes.nodes import Node, NodeContract
from agent.nodes.completion import SUMMARY_PROMPT
from fixtures.node_examples import report_reply
from agent.nodes.registry import NodeRegistry
from llm.llm import LLMClient
from llm.reply import Reply, ToolCall
from task_mgr.task import Task


class Worker(Node):
    contract = NodeContract("处理当前输入", ("input",), "答复", (), "返回答复")
    prompt = "执行任务"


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
            return self.orchestration_replies.pop(0)
        self.node_calls.append((list(messages), task_id, node_id))
        return self.node_replies.pop(0)


async def test_run_starts_first_node_asks_model_and_applies_create() -> None:
    fake = FakeLLM(
        [Reply(content="一"), Reply(content="二")],
        [
            Reply(
                tool_calls=(
                    ToolCall(
                        "call-1",
                        "next_node",
                        {"decisions": [{"kind": "create_node", "node": "Worker", "inputs": "第二阶段"}]},
                    ),
                ),
                finish_reason="tool_calls",
            ),
            Reply(content="结束"),
            Reply(content="结束"),
        ],
    )
    arrange = AutoNode(cast(LLMClient, fake), Worker, max_concurrent=2)
    task = Task()
    arrange.bind_task(task)
    result = await arrange.run(task.task_id)
    assert len(arrange.records) == 2
    assert all(record.state.value == "finished" for record in arrange.records.values())
    assert [record.result for record in arrange.records.values()] == ["一", "二"]
    assert arrange.final_check_done is True and arrange.is_done() is True
    assert len(result) == 2
    assert [item["result"] for item in result] == ["一", "二"]
    root, child = arrange.records.values()
    assert root.parent_node_id is None and child.parent_node_id == root.node_id
    assert [item["parent_node_id"] for item in result] == [None, str(root.node_id)]
    assert fake.node_calls[0][1] == task.task_id
    assert len(fake.orchestration_calls) == 3
    assert fake.orchestration_calls[0][1][0]["function"]["name"] == "next_node"


def test_create_parent_belongs_to_this_decision_batch() -> None:
    fake = FakeLLM([], [])
    arrange = AutoNode(cast(LLMClient, fake), Worker)
    arrange.bind_task(Task())
    left, right, earlier = (arrange.start_node(Worker) for _ in range(3))
    earlier.transition(NodeState.RUNNING)
    earlier.transition(NodeState.FINISHED)
    earlier.result = "交付物"
    create = {"kind": "create_node", "node": "Worker",
              "inputs": {"input": {"$result": str(earlier.node_id)}}}
    batch = [{**create, "parent": str(left.node_id)}, {**create, "parent": str(earlier.node_id)},
             create, {**create, "parent": str(right.node_id)}]
    fake.orchestration_replies.extend([
        Reply(tool_calls=(ToolCall("batch", "next_node", {"decisions": batch}),)),
        Reply(tool_calls=(ToolCall("final", "next_node", {"decisions": [create]}),)),
    ])

    children = arrange.apply(arrange.ask_model([right, left]))
    assert len(children) == 3 and len(arrange.rejected()) == 1
    assert [child.parent_node_id for child in children] == [left.node_id, None, right.node_id]
    assert all(child.inputs == {"input": "交付物"} for child in children)
    final, = arrange.apply(arrange.ask_model([]))
    assert final.parent_node_id is None
    assert not arrange.apply([Decision(DecisionKind.CREATE, node_cls=Worker, parent=uuid4())])


async def test_export_restore_and_skill_mounts() -> None:
    from agent.skills.registry import SkillRegistry
    from agent.skills.types import Skill, SkillKind
    from pathlib import Path
    from container.types import DirectoryMount

    arrange = AutoNode(cast(LLMClient, FakeLLM([], [])), Worker)
    task = Task()
    arrange.bind_task(task)
    arrange.pending.append(uuid4())
    arrange.final_check_done = True
    state = arrange.export_state()
    restored = AutoNode(cast(LLMClient, FakeLLM([], [])), Worker)
    restored.bind_task(task)
    restored.restore_state(state)
    assert len(restored.pending) == 1 and restored.final_check_done is True

    skill_dir = Path("/tmp/skill-demo")
    skill_dir.mkdir(exist_ok=True)
    registry = SkillRegistry()
    registry.register(Skill(name="demo", description="d", instructions="i", path=skill_dir, kind=SkillKind.USER))
    arrange.skill_registry = registry

    class SkillNode(Worker):
        skills = ["demo"]

    record = arrange.start_node(SkillNode)
    mounts = task.container.skill_mounts
    assert any(mount.target == "/skills/demo" for mount in mounts)


async def test_multi_node_skill_mounts_union_and_disabled(tmp_path: Path) -> None:
    from agent.skills.registry import SkillRegistry
    from agent.skills.types import Skill, SkillKind

    arrange = AutoNode(cast(LLMClient, FakeLLM([], [])), Worker)
    task = Task()
    arrange.bind_task(task)
    registry = SkillRegistry()
    for name in ("alpha", "beta"):
        directory = Path(tmp_path) / name
        directory.mkdir()
        registry.register(Skill(name=name, description=name, instructions=name, path=directory, kind=SkillKind.USER))
    arrange.skill_registry = registry

    class NodeAlpha(Worker):
        skills = ["alpha"]

    class NodeBeta(Worker):
        skills = ["beta"]

    arrange._update_node_skill_mounts(NodeAlpha())
    assert any(mount.target == "/skills/alpha" for mount in task.container.skill_mounts)
    registry.disable("beta")
    arrange._update_node_skill_mounts(NodeBeta())
    assert all(mount.target != "/skills/beta" for mount in task.container.skill_mounts)
    registry.enable("beta")
    arrange._update_node_skill_mounts(NodeBeta())
    assert {mount.target for mount in task.container.skill_mounts} == {"/skills/alpha", "/skills/beta"}


async def test_rejected_decision_is_recorded() -> None:
    arrange = AutoNode(cast(LLMClient, FakeLLM([], [])), Worker)
    task = Task()
    arrange.bind_task(task)
    arrange.start_node(Worker)
    decision = Decision(DecisionKind.WAKE, target=uuid4())
    assert arrange.apply([decision]) == []
    assert arrange.rejected()[0][0] is decision
    assert "没有节点" in arrange.rejected()[0][1]


async def test_wake_paused_node_and_join_requires_finished_sources() -> None:
    fake = FakeLLM([Reply(content="唤醒后完成")], [Reply(content="结束"), Reply(content="结束")])
    arrange = AutoNode(cast(LLMClient, fake), Worker)
    task = Task()
    arrange.bind_task(task)
    node = Worker()
    node_id = node.node_id
    node.llm = cast(LLMClient, fake)
    node.task = task
    record = NodeRecord(node_id, Worker)
    record.transition(NodeState.RUNNING)
    record.transition(NodeState.PAUSED)
    arrange.nodes[node_id] = node
    arrange.records[node_id] = record
    arrange.wake_node(node_id)
    await arrange.run(task.task_id)
    assert record.state is NodeState.FINISHED and record.result == "唤醒后完成"
    with pytest.raises(ValueError, match="来源"):
        arrange.join_nodes((uuid4(), uuid4()), Worker)
