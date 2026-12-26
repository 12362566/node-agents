"""节点职责是注册、执行和拆分边界，而不仅是提示词。"""
from __future__ import annotations

from pathlib import Path
from typing import Any, cast

import pytest

from agent.agent import Agent
from agent.arrange.auto_node.decisions import ChildSpec
from agent.arrange.auto_node.main import AutoNode
from agent.arrange.auto_node.node_state import NodeState
from agent.arrange.base import Arrangement
from agent.nodes.nodes import Node, NodeContract, NodeOutcome, NodeResult
from agent.nodes.registry import NodeDefinition, NodeRegistry
from llm.llm import LLMClient
from llm.reply import Reply, ToolCall
from llm.tools.registry import ToolRegistry, make_spec
from task_mgr.task import Task


class Probe(Node):
    contract = NodeContract("仅检查清单", (), "清单", ("look",), "取得清单后立即交付", required_tools=("look",))


class Writer(Node):
    contract = NodeContract("补充记录", ("data",), "记录", ("write",), "已写入")


class Join(Node):
    contract = NodeContract("合并", ("sources", "inputs"), "报告", (), "列出所有差异")


def test_contract_is_mandatory_and_cannot_grant_undeclared_evidence() -> None:
    class Missing(Node):
        prompt = "有提示词也不能代替声明"

    with pytest.raises(ValueError, match="contract"):
        NodeRegistry().register(NodeDefinition("Missing", Missing, Path("Missing.py"), ""))
    with pytest.raises(ValueError, match="contract"):
        Missing()
    with pytest.raises(ValueError, match="required_tools"):
        NodeContract("检查", (), "报告", (), "检查完成", required_tools=("write",))
    with pytest.raises(ValueError, match="objective"):
        NodeContract(" ", (), "报告", (), "检查完成")


class Script:
    def __init__(self, *replies: Reply) -> None:
        self.replies = iter(replies)
        self.calls: list[Any] = []

    def chat(self, messages: Any, tools: Any = (), **kwargs: Any) -> Reply:
        self.calls.append((messages, tools))
        return next(self.replies)


async def test_view_and_execution_enforce_identical_scope_even_with_injected_view() -> None:
    effects: list[str] = []

    def look() -> str:
        effects.append("look")
        return "B"

    def write() -> None:
        effects.append("write")

    shared = ToolRegistry()
    for func in (look, write):
        shared.register(func, make_spec(func))
    node = Probe(shared_tools=shared)
    assert node.resolve_tools().names() == ["look"] and shared.names() == ["look", "write"]
    node.tool_view = shared
    model = Script(Reply(tool_calls=(ToolCall("1", "write", {}), ToolCall("2", "look", {}),
                                     ToolCall("3", "look", {}))), Reply(content="清单：B"))
    node.llm = cast(LLMClient, model)
    result = await node.run()
    assert result.outcome is NodeOutcome.FINISHED and effects == ["look"]
    messages, tools = model.calls[0]
    assert "仅检查清单" in str(messages) and "取得清单后立即交付" in str(messages)
    assert [item["function"]["name"] for item in tools] == ["look"] and not model.calls[1][1]
    restored = Probe()
    restored.restore_state(node.export_state())
    assert not restored.build_context(tool_view=shared).tools


async def test_error_or_missing_tool_receipt_is_not_completion() -> None:
    def look() -> str:
        raise RuntimeError("读取失败")

    node = Probe(tools=[look])
    node.llm = cast(LLMClient, Script(Reply(tool_calls=(ToolCall("1", "look", {}),)), Reply(content="已完成")))
    result = await node.run()
    assert result.outcome is NodeOutcome.ABORTED and "look" in result.reason


async def test_custom_run_cannot_declare_completion_without_required_receipts() -> None:
    class EmptyProbe(Probe):
        async def run(self, inputs: Any = None) -> NodeResult:
            return NodeResult(NodeOutcome.FINISHED, "已完成")

    model = Script(Reply(content="结束"), Reply(content="结束"), Reply(content="结束"))
    arrange = AutoNode(cast(LLMClient, model), EmptyProbe)
    task = Task()
    arrange.bind_task(task)
    await arrange.run(task.task_id)
    record = next(iter(arrange.records.values()))
    assert record.state is NodeState.ABORTED and "look" in record.abort_reason
    assert record.result is None and record.completion_summary is None


async def test_blank_output_is_not_a_deliverable() -> None:
    node = Writer()
    node.llm = cast(LLMClient, Script(Reply(content="  ")))
    result = await node.run()
    assert result.outcome is NodeOutcome.ABORTED and "交付" in result.reason


def test_reject_extra_inputs_or_wider_fork_before_changing_records() -> None:
    arrange = AutoNode(cast(LLMClient, Script()), Probe)
    with pytest.raises(ValueError, match="输入"):
        arrange.start_node(Probe, {"goal": "全局任务"})
    assert not arrange.records
    record = arrange.start_node(Probe)
    record.transition(NodeState.RUNNING)
    record.transition(NodeState.LIMITED)
    for child, join in [(Writer, Join), (Probe, Writer)]:
        with pytest.raises(ValueError, match="工具"):
            arrange.fork_node(record.node_id, (ChildSpec(Probe), ChildSpec(child)), join)
        assert record.state is NodeState.LIMITED and len(arrange.records) == 1


def test_reference_requires_finished_source_and_delivers_full_isolated_result() -> None:
    arrange = AutoNode(cast(LLMClient, Script()), Probe)
    source = arrange.start_node(Probe)
    ref = {"data": {"$result": str(source.node_id)}}
    with pytest.raises(ValueError, match="完成"):
        arrange.start_node(Writer, ref)
    source.transition(NodeState.RUNNING)
    source.result = {"payload": ["长数据" * 3000]}
    source.transition(NodeState.FINISHED)
    target = arrange.start_node(Writer, ref)
    assert target.inputs == {"data": source.result} and target.inputs["data"] is not source.result


def test_initialization_requires_contract_even_for_custom_arrangement(tmp_path: Path) -> None:
    class Missing(Node):
        prompt = "没有职责"

    class Custom(Arrangement):
        async def run(self, task_id: Any) -> None:
            raise AssertionError("初始化不应该运行任务")

    agent = Agent(llm=cast(LLMClient, Script()), tools=ToolRegistry(), first_node=Missing,
                  arrange=Custom, save_dir=tmp_path)
    with pytest.raises(ValueError, match="contract"):
        agent.initialize()


def test_spec_must_match_the_registered_tool_name() -> None:
    def look() -> str:
        return "B"

    shared = ToolRegistry()
    shared.register(look, make_spec(look, name="write"))
    with pytest.raises(ValueError, match="工具名"):
        Probe().build_context(tool_view=shared)


def test_first_input_projection_and_wake_use_the_same_allowed_keys() -> None:
    objective = {"data": "本节点输入", "goal": "全局要求"}
    assert Writer.contract.project_initial(objective) == {"data": "本节点输入"}
    assert Writer.contract.project_initial("全局要求") is None
    arrange = AutoNode(cast(LLMClient, Script()), Writer)
    record = arrange.start_node(Writer, {"data": "原始输入"})
    record.transition(NodeState.RUNNING)
    record.transition(NodeState.PAUSED)
    with pytest.raises(ValueError, match="输入"):
        arrange.wake_node(record.node_id, objective)
    assert record.state is NodeState.PAUSED and record.inputs == {"data": "原始输入"}
