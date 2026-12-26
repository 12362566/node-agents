"""轮次上限：节点提议续租/拆分，编排模型决定。"""
from __future__ import annotations

import asyncio
import json
from typing import Any, cast
from uuid import uuid4

from agent.arrange.auto_node.decisions import ChildSpec
from agent.arrange.auto_node.main import AutoNode
from agent.arrange.auto_node.node_state import NodeRecord, NodeState
from agent.nodes.nodes import Node, NodeContract, NodeOutcome
from agent.nodes.completion import SUMMARY_PROMPT
from fixtures.node_examples import report_reply
from agent.nodes.registry import NodeDefinition, NodeRegistry
from pathlib import Path
from llm.llm import LLMClient
from llm.reply import Reply, ToolCall
from task_mgr.task import Task


class ZeroRoundNode(Node):
    contract = NodeContract("处理父任务", ("input",), "回复", (), "任务处理完毕")
    max_rounds = 0
    prompt = "先试一下"


class ChildNode(Node):
    contract = NodeContract("处理分片", ("part",), "分片结果", (), "提交结果")
    prompt = "子任务"


class JoinNode(Node):
    contract = NodeContract("汇总分片", ("sources", "inputs"), "汇总结果", (), "返回汇总结果")
    prompt = "汇总"


class SplittingLLM:
    """第一次看到 limited 时拆分，之后让子节点和汇总节点完成。"""

    def __init__(self) -> None:
        self.split = False

    def chat(self, messages: Any, tools: Any = (), task_id: Any = None, node_id: Any = None) -> Reply:
        if messages[0]["content"] == SUMMARY_PROMPT:
            return report_reply()
        if node_id is None:
            if not self.split:
                self.split = True
                payload = json.loads(messages[-1]["content"])
                parent = next(item["node_id"] for item in payload["nodes"] if item["status"] == "limited")
                return Reply(tool_calls=(ToolCall("split-1", "next_node", {
                    "decisions": [{
                        "kind": "split",
                        "parent": parent,
                        "children": [
                            {"node": "ChildNode", "inputs": {"part": 1}},
                            {"node": "ChildNode", "inputs": {"part": 2}},
                        ],
                        "join": "JoinNode",
                    }],
                }),), finish_reason="tool_calls")
            return Reply(content="结束")
        return Reply(content="汇总完成" if node_id else "子任务完成")


class RenewingLLM:
    """编排第一次看到 limited 时续租，节点随后完成。"""

    def __init__(self) -> None:
        self.renewed = False

    def chat(self, messages: Any, tools: Any = (), task_id: Any = None, node_id: Any = None) -> Reply:
        if messages[0]["content"] == SUMMARY_PROMPT:
            return report_reply()
        if node_id is None:
            payload = json.loads(messages[-1]["content"])
            status = payload["nodes"]
            if not self.renewed:
                self.renewed = True
                record = next(item for item in status if item.get("status") == "limited")
                return Reply(tool_calls=(ToolCall("renew-1", "next_node", {
                    "decisions": [{"kind": "renew", "target": record["node_id"], "rounds": 2}],
                }),), finish_reason="tool_calls")
            return Reply(content="结束")
        return Reply(content="完成")


async def test_node_returns_structured_limit_proposal() -> None:
    node = ZeroRoundNode()
    result = await node.run("开始")
    assert result.outcome is NodeOutcome.LIMITED
    assert isinstance(result.content, dict)
    assert result.content["kind"] == "round_limit"
    assert result.content["rounds_used"] == 0
    assert result.content["completed_tool_ids"] == []


async def test_auto_node_renews_a_limited_node() -> None:
    llm = RenewingLLM()
    arrange = AutoNode(cast(LLMClient, llm), ZeroRoundNode, max_concurrent=1)
    task = Task(uuid4())
    arrange.bind_task(task)
    await arrange.run(task.task_id)
    assert arrange.is_done()
    assert len(arrange.records) == 1
    record = next(iter(arrange.records.values()))
    assert record.state is NodeState.FINISHED
    assert record.result == "完成"


async def test_auto_node_splits_and_joins_after_limit() -> None:
    llm = SplittingLLM()
    arrange = AutoNode(cast(LLMClient, llm), ZeroRoundNode, max_concurrent=2)
    registry = NodeRegistry()
    for cls in (ChildNode, JoinNode):
        registry.register(NodeDefinition(cls.__name__, cls, Path(f"<{cls.__name__}>"), ""))
    arrange.node_registry = registry
    task = Task(uuid4())
    arrange.bind_task(task)
    await arrange.run(task.task_id)
    assert arrange.is_done()
    states = {record.node_cls.__name__: record.state for record in arrange.records.values()}
    assert states["ZeroRoundNode"] is NodeState.FORKED
    assert states["ChildNode"] is NodeState.FINISHED
    assert states["JoinNode"] is NodeState.FINISHED


def test_fork_records_children_and_join() -> None:
    arrange = AutoNode(cast(LLMClient, RenewingLLM()), ZeroRoundNode, max_concurrent=2)
    task = Task(uuid4())
    arrange.bind_task(task)
    parent = NodeRecord(uuid4(), ZeroRoundNode, "父任务")
    arrange.records[parent.node_id] = parent
    parent.transition(NodeState.RUNNING)
    parent.transition(NodeState.LIMITED)
    parent.limit_proposal = {"kind": "round_limit"}
    children = (ChildSpec(ChildNode, {"part": 1}), ChildSpec(ChildNode, {"part": 2}))
    join = arrange.fork_node(parent.node_id, children, JoinNode, {"summary": True})
    assert parent.state is NodeState.FORKED
    assert len(arrange.records) == 4
    assert all(r.parent_node_id == parent.node_id for r in arrange.records.values() if r is not parent)
    assert join.join_sources == tuple(record.node_id for record in arrange.records.values() if record.node_cls is ChildNode)
    assert join.state is NodeState.PENDING
