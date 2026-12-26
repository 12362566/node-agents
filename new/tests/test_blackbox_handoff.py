"""单节点交接：在调度之前总结，恢复时不重放业务请求或工具。"""
from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any, cast

import pytest

from agent.agent import Agent
from agent.arrange.auto_node.main import AutoNode
from agent.arrange.auto_node.node_state import NodeState
from agent.nodes.nodes import Node, NodeContract, NodeOutcome, NodeResult
from events.contracts import EventTypes
from llm.llm import LLMClient, LLMError
from llm.reply import Reply, ToolCall
from llm.tools.registry import ToolRegistry, make_spec
from task_mgr.status import TaskStatus
from task_mgr.store import TaskStore


class Worker(Node):
    contract = NodeContract("核对记录", (), "结果", ("inspect_item",), "报告差异")
    prompt = "仅核对记录" + "长说明" * 1000
    max_rounds = 2


REPORT = {"completed": "已核对", "changes": [], "verification": "存在差异", "unresolved": ["修正差异"]}
RESULT = json.dumps({"verdict": "fail", "failures": ["diff"], "body": "完整结果" * 5000}, ensure_ascii=False)


class Model:
    """工具循环、交接和编排共用一个离线模型；区分请求用途。"""

    def __init__(self, summary: Reply | Exception = Reply(content=json.dumps(REPORT))) -> None:
        self.summary = summary
        self.order: list[str] = []
        self.reports: list[Any] = []
        self.payloads: list[Any] = []
        self.work: list[Any] = []

    def chat(self, messages: Any, tools: Any = (), task_id: Any = None, node_id: Any = None) -> Reply:
        if node_id is None:
            self.order.append("dispatch")
            self.payloads.append(json.loads(messages[-1]["content"]))
            return Reply(content="结束")
        if not tools:
            self.order.append("summary")
            self.reports.append((task_id, node_id, messages))
            if isinstance(self.summary, Exception):
                raise self.summary
            return self.summary
        self.order.append("work")
        self.work.append(messages)
        if len(self.work) == 1:
            return Reply(tool_calls=(ToolCall("t1", "inspect_item", {}),))
        return Reply(content=RESULT)


def make_agent(tmp_path: Path, model: Model, effects: list[str]) -> Agent:
    def inspect_item() -> str:
        effects.append("检查")
        return "发现差异"

    tools = ToolRegistry()
    tools.register(inspect_item, make_spec(inspect_item))
    return Agent(llm=cast(LLMClient, model), tools=tools, first_node=Worker, save_dir=tmp_path)


async def test_handoff_precedes_event_and_dispatch_and_excludes_raw_data(tmp_path: Path) -> None:
    model = Model(Reply(content=json.dumps({**REPORT, "verdict": "pass", "failures": []})))
    effects: list[str] = []
    agent = make_agent(tmp_path, model, effects)
    agent.bus.subscribe(lambda event: model.order.append("finished"), EventTypes.NODE_FINISHED)
    task = await agent.async_run("全局目标")
    assert model.order == ["work", "work", "summary", "finished", "dispatch", "dispatch"]
    record = next(iter(task.records.values()))
    node = task.nodes[record.node_id]
    assert record.result == RESULT and node.cursor.model_round == 2 and effects == ["检查"]
    assert "全局目标" not in str(model.work)
    assert node.context[-1]["content"] == RESULT and not node.summary
    assert model.reports[0][:2] == (task.task_id, record.node_id)
    report_request = model.reports[0][2]
    assert "发现差异" in str(report_request) and "inspect_item" in str(report_request)
    assert len(str(report_request)) < 12000
    assert record.completion_summary is not None
    assert record.completion_summary["completed"] == "已核对"
    first, last = model.payloads
    assert first["objective"] == "全局目标" and "Worker" in first["available_nodes"]
    assert first["changed"] == [str(record.node_id)] and last["changed"] == []
    assert first["nodes"] == last["nodes"] and len(first["nodes"]) == 1
    item = first["nodes"][0]
    assert item["completion_summary"] == record.completion_summary
    assert item["completion_summary"]["verdict"] == "fail"
    assert item["completion_summary"]["failures"] == ["diff"]
    assert "inputs" not in item and "result" not in item and "source_hash" not in item
    assert "完整结果" not in str(first) and "长说明" not in str(first)
    assert not {"finished", "status", "limited"}.intersection(first)


@pytest.mark.parametrize("reply", [
    LLMError("不可转发的错误"), Reply(content=""), Reply(content="{坏的 JSON"),
    Reply(tool_calls=(ToolCall("t2", "inspect_item", {}),)),
    Reply(content=json.dumps(REPORT), finish_reason="tool_calls"),
])
async def test_bad_report_never_replays_work_or_calls_tools(tmp_path: Path, reply: Any) -> None:
    model, effects = Model(reply), list[str]()
    agent = make_agent(tmp_path, model, effects)
    task = await agent.async_run("目标")
    record = next(iter(task.records.values()))
    assert len(model.reports) == 1 and len(model.work) == 2
    assert record.finished and record.result == RESULT and effects == ["检查"]
    summary = record.completion_summary
    assert summary is not None
    assert summary["fallback"] is True and summary["verdict"] == "fail"
    assert "完整结果" not in str(model.payloads) and "不可转发" not in str(model.payloads)


async def test_restore_before_and_after_summary_keeps_goal_and_never_replays_work(tmp_path: Path) -> None:
    model, effects = Model(), list[str]()
    original = make_agent(tmp_path, model, effects)
    await original.async_run("原始目标")
    store = TaskStore(tmp_path)
    saved = [(p, store.load(p)) for p in tmp_path.glob("*.save")]
    for state, expected in [(NodeState.RUNNING, 1), (NodeState.FINISHED, 0)]:
        paths = [p for p, cp in saved if cp.nodes[0].state == state and cp.nodes[0].result == RESULT
                 and cp.status is TaskStatus.RUNNING]
        assert paths, f"缺少 {state.value} 交接检查点"
        after = Model()
        restored = Agent.from_file(paths[0], llm=cast(LLMClient, after), tools=original.tools,
                                   first_node=Worker, save_dir=tmp_path)
        assert after.order == []
        task = restored.resume()
        assert restored._runner_task is not None
        await restored._runner_task
        assert task.status is TaskStatus.COMPLETED
        assert not after.work and effects == ["检查"] and len(after.reports) == expected
        assert after.payloads[0]["objective"] == "原始目标"
        assert after.payloads[0]["nodes"][0]["completion_summary"]["completed"] == "已核对"


async def test_pause_during_summary_stops_dispatch_until_resume(tmp_path: Path) -> None:
    loop = asyncio.get_running_loop()

    class PauseOnSummary(Model):
        def chat(self, messages: Any, tools: Any = (), **kwargs: Any) -> Reply:
            reply = super().chat(messages, tools, **kwargs)
            if not tools:
                loop.call_soon_threadsafe(agent.pause)
            return reply

    model, effects = PauseOnSummary(), list[str]()
    agent = make_agent(tmp_path, model, effects)
    task = await agent.async_run("全局目标")
    assert task.status is TaskStatus.PAUSED and not model.payloads
    assert next(iter(task.records.values())).completion_summary is not None
    agent.resume()
    assert agent._runner_task is not None
    await agent._runner_task
    assert task.status is TaskStatus.COMPLETED and effects == ["检查"]
    assert len(model.reports) == len(model.payloads) == 1
    assert model.payloads[0]["objective"] == "全局目标"


@pytest.mark.parametrize("outcome", [NodeOutcome.PAUSED, NodeOutcome.ABORTED])
async def test_pause_and_abort_are_not_handoffs(tmp_path: Path, outcome: NodeOutcome) -> None:
    class Interrupted(Worker):
        async def run(self, inputs: Any = None) -> NodeResult:
            return NodeResult(outcome, reason="中断")

    model = Model()
    agent = Agent(llm=cast(LLMClient, model), tools=ToolRegistry(), first_node=Interrupted, save_dir=tmp_path)
    task = await agent.async_run()
    assert not model.reports and not model.work
    assert next(iter(task.records.values())).completion_summary is None


async def test_limited_progress_is_replaced_on_renewal(tmp_path: Path) -> None:
    model, effects = Model(), list[str]()
    agent = make_agent(tmp_path, model, effects)
    agent.initialize()
    arrange = cast(AutoNode, agent.arrangement)
    record = arrange.start_node(Worker)
    node = arrange.nodes[record.node_id]
    node.max_rounds = 1
    task = await agent.async_run("核对")
    assert record.state is NodeState.LIMITED and len(model.reports) == 1
    assert "limited" in str(model.reports[0][2]) and "发现差异" in str(model.reports[0][2])
    limited = model.payloads[0]["nodes"][0]
    assert limited["status"] == "limited" and limited["rounds_used"] == 1
    assert limited["completion_summary"]["unresolved"] == ["修正差异"]
    assert "last_content" not in str(limited) and "completed_tool_ids" not in str(limited)
    arrange.renew_node(record.node_id, 1)
    assert record.completion_summary is None
    await arrange.run(task.task_id)
    assert record.finished and len(model.reports) == 2 and node.cursor.model_round == 2
    final = task.records[record.node_id].completion_summary
    assert final is not None and final["verdict"] == "fail" and effects == ["检查"]
