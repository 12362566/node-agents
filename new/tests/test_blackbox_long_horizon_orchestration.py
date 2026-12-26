"""mini_scheduler 长任务：受限本地工具、FakeLLM 与确定性 AutoNode 编排。

覆盖 Survey A/B、Join、Implement、Verify 失败、Repair、Review、暂停保存、
from_file/resume 与无重复工具效果。不启动容器、不访问网络、不提交。
"""
from __future__ import annotations

import sys
from pathlib import Path
from typing import Any, cast

import pytest

from agent.agent import Agent
from agent.arrange.auto_node.node_state import NodeState
from agent.nodes.nodes import Node, NodeContract
from agent.resources import AgentResources
from config import ArrangeConfig, Config
from events.bus import EventBus
from events.contracts import EventTypes
from events.envelope import Verdict
from llm.llm import LLMClient
from llm.tools.registry import ToolRegistry
from task_mgr.status import TaskStatus
from task_mgr.store import TaskStore

from fixtures.long_horizon import harness, hidden_acceptance

NODE_NAMES = {
    "Bootstrap", "SurveyA", "SurveyB", "JoinSurvey", "Implement",
    "VerifyFirst", "Repair", "VerifySecond", "Review",
}
STAGES = {"survey", "plan", "implement", "verify", "repair", "review"}


@pytest.fixture(autouse=True)
def _no_bytecode(monkeypatch: pytest.MonkeyPatch) -> None:
    """测试运行不把 __pycache__ 写进夹具目录。"""
    monkeypatch.setattr(sys, "dont_write_bytecode", True)


class Bootstrap(Node):
    """首个节点：确认工作区就绪，只读。"""

    contract = NodeContract(
        "确认工作区就绪", (), "文件清单",
        ("list_files",), "仅列一次文件后交付", required_tools=("list_files",),
    )

    prompt = "[mini-scheduler:BOOTSTRAP] 确认工作区就绪：列出文件，不修改任何文件。"


def _config() -> Config:
    """两个节点并发，足以覆盖并行调查但不制造额外资源压力。"""
    return Config(arrange=ArrangeConfig(max_concurrent=2))


def _agent(tmp_path: Path, llm: harness.ScriptedLLM, tools: ToolRegistry, *,
           bus: EventBus | None = None) -> Agent:
    """构造只加载长任务节点目录、不启动容器的 Agent。"""
    return Agent(
        llm=cast(LLMClient, llm),
        tools=tools,
        first_node=Bootstrap,
        save_dir=tmp_path,
        config=_config(),
        bus=bus if bus is not None else EventBus(),
        resources=AgentResources(nodes_dir=harness.NODES_DIR),
    )


def _records(task: Any) -> dict[str, Any]:
    """按节点类名索引编排记录。"""
    return {record.node_cls.__name__: record for record in task.records.values()}


def _paused_save(tmp_path: Path) -> Path:
    """取最近一次 PAUSED 检查点；没有时直接失败。"""
    store = TaskStore(tmp_path)
    candidates = [path for path in sorted(tmp_path.glob("*.save"))
                  if store.load(path).status is TaskStatus.PAUSED]
    assert candidates, "没有 PAUSED 检查点"
    return candidates[-1]


def _runtime_list(runtime: Any, field: str) -> list[Any]:
    """读取检查点 runtime_data 的列表字段；缺失或不是列表时返回空列表。"""
    value = runtime.get(field) if isinstance(runtime, dict) else None
    return list(value) if isinstance(value, list) else []


def test_hidden_acceptance_suite_has_twelve_named_checks() -> None:
    """12 个隐藏验收：参考实现全过，缺陷变体恰好失败两条，基线全败。"""
    checks = hidden_acceptance.ACCEPTANCE_CHECKS
    assert len(checks) == 12
    assert len({check.name for check in checks}) == 12
    reference = hidden_acceptance.run_acceptance_file(harness.REFERENCE_SOURCE)
    assert (reference["passed"], reference["failed"]) == (12, 0)
    variant = hidden_acceptance.run_acceptance_file(harness.VARIANT_SOURCE)
    assert (variant["passed"], variant["failed"]) == (10, 2)
    assert set(variant["failures"]) == {"priority_tiebreak", "critical_path_longest_tie"}
    baseline = hidden_acceptance.run_acceptance_file(harness.WORKSPACE_SOURCE / "src" / "mini_scheduler.py")
    assert (baseline["passed"], baseline["failed"]) == (0, 12)


async def test_restricted_tools_stay_inside_workspace(tmp_path: Path) -> None:
    """受限工具只读写工作区；越界路径被拒绝且不产生效果。"""
    workspace_root = harness.prepare_workspace(tmp_path / "workspace")
    workspace = harness.Workspace(workspace_root)
    tools = harness.build_tools(workspace)
    assert set(tools.names()) == set(harness.TOOL_NAMES)
    assert {path.name for path in workspace_root.iterdir()} == {"SPEC.md", "README.md", "src", "tests"}
    assert workspace.read_file("SPEC.md")["content"].startswith("# Mini Scheduler Specification")
    assert workspace.write_file("notes/plan.txt", "ok")["written"] is True
    assert (workspace_root / "notes" / "plan.txt").read_text(encoding="utf-8") == "ok"
    assert workspace.list_files("src")["files"] == ["src/mini_scheduler.py"]
    assert workspace.ledger.totals() == {"read_file": 1, "write_file": 1, "list_files": 1}
    outside = tmp_path / "outside.txt"
    outside.write_text("secret", encoding="utf-8")
    with pytest.raises(harness.WorkspaceError):
        workspace.read_file("../outside.txt")
    with pytest.raises(harness.WorkspaceError):
        workspace.write_file(str(outside), "x")
    with pytest.raises(harness.WorkspaceError):
        workspace.read_file("/etc/passwd")
    with pytest.raises(harness.WorkspaceError):
        await tools.get("read_file")(path="../outside.txt")
    assert workspace.ledger.totals() == {"read_file": 1, "write_file": 1, "list_files": 1}
    visible = workspace.run_visible_tests()
    assert visible["ok"] is False and visible["exit_code"] != 0


async def test_reuse_requires_same_candidate_conditions_and_purpose(tmp_path: Path) -> None:
    root = harness.prepare_workspace(tmp_path / "workspace")
    workspace = harness.Workspace(root)
    tools = harness.build_tools(workspace)
    workspace.write_file("src/mini_scheduler.py", harness.variant_source())
    first = workspace.run_hidden_acceptance()
    assert first["failed"] == 2
    first["failures"].clear()
    repeated = workspace.run_hidden_acceptance()
    assert len(repeated["failures"]) == 2 and repeated["reused"]
    assert workspace.ledger.count("run_hidden_acceptance") == 1
    workspace.write_file("src/mini_scheduler.py", harness.reference_source())
    second = workspace.run_hidden_acceptance()
    assert second["failed"] == 0 and second["version"] != first["version"]
    review = await tools.get("review_hidden_acceptance")()
    assert not review["reused"] and review["purpose"] == "review"
    assert review["version"] == second["version"]
    assert workspace.ledger.count("run_hidden_acceptance") == 3
    visible = workspace.run_visible_tests()
    assert visible["ok"] and workspace.run_visible_tests()["reused"]
    checks = root / "tests" / "test_visible.py"
    checks.write_text(checks.read_text(encoding="utf-8") + "\n# revised suite\n", encoding="utf-8")
    changed = workspace.run_visible_tests()
    assert not changed["reused"] and visible["conditions"] != changed["conditions"]
    assert workspace.ledger.count("run_visible_tests") == 2
    with pytest.raises(harness.WorkspaceError):
        await tools.get("write_file")(path="tests/test_visible.py", content="")


async def test_deterministic_orchestration_reaches_review(tmp_path: Path) -> None:
    """一次完整的确定性长任务：6 个阶段、9 个节点、14 次工具效果、审查通过。"""
    workspace_root = harness.prepare_workspace(tmp_path / "workspace")
    workspace = harness.Workspace(workspace_root)
    tools = harness.build_tools(workspace)
    llm = harness.ScriptedLLM(harness.reference_source(), harness.variant_source())
    agent = _agent(tmp_path, llm, tools)
    events: list[Any] = []
    agent.bus.subscribe(lambda event: events.append(event), None)

    task = await agent.async_run("调查并实现 mini_scheduler，验证失败后修复并审查")

    assert task.status is TaskStatus.COMPLETED
    assert agent.load_errors == []
    records = _records(task)
    assert set(records) == NODE_NAMES
    assert all(record.state is NodeState.FINISHED for record in task.records.values())

    joined = records["JoinSurvey"].inputs
    assert len(joined["sources"]) == 2
    assert {source["node"] for source in joined["sources"]} == {"SurveyA", "SurveyB"}
    assert all(source["completion_summary"] and source["result"] for source in joined["sources"])
    assert records["Implement"].inputs == {"plan": records["JoinSurvey"].result}
    assert records["Review"].inputs == {"verify": records["VerifySecond"].result}
    assert records["Bootstrap"].inputs is None
    assert all(not record.completion_summary.get("fallback") for record in records.values())
    assert all(source["state"] == "finished" for source in joined["sources"])
    survey_a = harness.parse_result(records["SurveyA"].result)
    survey_b = harness.parse_result(records["SurveyB"].result)
    assert survey_a["visible_tests"] == 4
    assert survey_b["api"] == ["validate_tasks", "schedule", "critical_path", "replan"]
    assert survey_b["stub"] is True

    first = harness.parse_result(records["VerifyFirst"].result)
    assert first["verdict"] == "fail" and first["passed"] == 10 and first["failed"] == 2
    assert first["visible_ok"] is True
    assert set(first["failures"]) == {"priority_tiebreak", "critical_path_longest_tie"}
    second = harness.parse_result(records["VerifySecond"].result)
    assert second["verdict"] == "pass" and second["passed"] == 12 and second["failed"] == 0
    assert second["visible_ok"] is True
    review = harness.parse_result(records["Review"].result)
    assert review["verdict"] == "approve" and review["passed"] == 12
    stages = {harness.parse_result(records[name].result).get("stage") for name in NODE_NAMES} - {None}
    assert STAGES <= stages

    assert workspace.ledger.count("list_files") == 1
    assert workspace.ledger.count("read_file") == 6
    assert workspace.ledger.count("write_file", "src/mini_scheduler.py") == 2
    assert workspace.ledger.count("run_visible_tests") == 2
    assert workspace.ledger.count("run_hidden_acceptance") == 3
    assert len(workspace.ledger.snapshot()) == 14
    assert (workspace_root / "src" / "mini_scheduler.py").read_text(encoding="utf-8").strip() == harness.reference_source().strip()
    final = hidden_acceptance.run_acceptance_file(workspace_root / "src" / "mini_scheduler.py")
    assert final["passed"] == 12

    assert len(llm.node_calls) == 17 and len(llm.summary_calls) == 9
    assert {call["node_id"] for call in llm.summary_calls} == set(task.records)
    assert all(not call["tools"] for call in llm.summary_calls)
    assert len(llm.orchestration_calls) >= 8
    payloads = [harness.parse_result(call[-1]["content"]) for call in llm.orchestration_calls]
    assert all(payload.get("rejected") == [] for payload in payloads)
    assert any(payload["changed"] for payload in payloads)
    assert all("result" not in item and "inputs" not in item for p in payloads for item in p["nodes"])
    assert all(call["tools"] == ["list_files"] or not call["tools"] for call in llm.node_calls
               if call["node_id"] == records["Bootstrap"].node_id)
    names = {event.type.name for event in events}
    assert {"task.started", "task.finished", "node.started", "node.finished", "tool.called",
            "tool.finished"} <= names
    assert "container.started" not in names and "llm.started" not in names
    assert len([event for event in events if event.type == EventTypes.NODE_STARTED]) == 9
    assert len([event for event in events if event.type == EventTypes.NODE_FINISHED]) == 9
    assert len([event for event in events if event.type == EventTypes.TOOL_CALLED]) == 14

    store = TaskStore(tmp_path)
    completed = [path for path in sorted(tmp_path.glob("*.save"))
                 if store.load(path).status is TaskStatus.COMPLETED]
    assert completed
    checkpoint = store.load(completed[-1])
    assert checkpoint.status is TaskStatus.COMPLETED
    assert {entry.node_name for entry in checkpoint.nodes} == NODE_NAMES
    assert set(checkpoint.node_hashes) == NODE_NAMES
    verify_entry = next(entry for entry in checkpoint.nodes if entry.node_name == "VerifyFirst")
    runtime = verify_entry.runtime_data or {}
    completed_ids = _runtime_list(runtime, "completed_tool_ids")
    assert completed_ids == ["call-verify-first-1", "call-verify-first-2"]
    assert _runtime_list(runtime, "unknown_tool_ids") == []


async def test_pause_from_file_resume_does_not_replay_tool_effects(tmp_path: Path) -> None:
    """验证失败后暂停保存；from_file 不自动运行；resume 继续且不重放工具。"""
    workspace_root = harness.prepare_workspace(tmp_path / "workspace")
    workspace = harness.Workspace(workspace_root)
    tools = harness.build_tools(workspace)
    llm = harness.ScriptedLLM(harness.reference_source(), harness.variant_source())
    agent = _agent(tmp_path, llm, tools, bus=EventBus())
    armed = {"value": True}

    def pause_after_hidden(event: Any) -> Verdict | None:
        """隐藏验收一结束就暂停对应节点，模拟验证失败后的人工介入点。"""
        if not armed["value"] or event.data.get("tool") != "run_hidden_acceptance":
            return None
        record = agent.task.records.get(event.node_id) if agent.task is not None else None
        if record is None or record.node_cls.__name__ != "VerifyFirst":
            return None
        armed["value"] = False
        return Verdict.PAUSE

    agent.bus.subscribe(pause_after_hidden, EventTypes.TOOL_FINISHED, wait=True)

    task = await agent.async_run("调查并实现 mini_scheduler，验证失败后暂停")
    records = _records(task)
    assert records["VerifyFirst"].state is NodeState.PAUSED
    assert records["Implement"].state is NodeState.FINISHED
    assert "Repair" not in records
    assert task.status is TaskStatus.RUNNING
    assert len(workspace.ledger.snapshot()) == 9
    assert workspace.ledger.count("run_hidden_acceptance") == 1
    assert workspace.ledger.count("write_file", "src/mini_scheduler.py") == 1
    assert (workspace_root / "src" / "mini_scheduler.py").read_text(encoding="utf-8").strip() == harness.variant_source().strip()
    pre_pause_effects = workspace.ledger.snapshot()

    agent.pause()
    assert task.status is TaskStatus.PAUSED
    paused_path = _paused_save(tmp_path)
    store = TaskStore(tmp_path)
    checkpoint = store.load(paused_path)
    assert checkpoint.status is TaskStatus.PAUSED
    assert {entry.node_name for entry in checkpoint.nodes} == {
        "Bootstrap", "SurveyA", "SurveyB", "JoinSurvey", "Implement", "VerifyFirst"
    }
    verify_entry = next(entry for entry in checkpoint.nodes if entry.node_name == "VerifyFirst")
    runtime = verify_entry.runtime_data or {}
    assert _runtime_list(runtime, "completed_tool_ids") == ["call-verify-first-1", "call-verify-first-2"]
    assert _runtime_list(runtime, "unknown_tool_ids") == []
    assert _runtime_list(runtime, "pending_tool_calls") == []

    restored = Agent.from_file(
        paused_path,
        llm=cast(LLMClient, llm),
        tools=tools,
        first_node=Bootstrap,
        save_dir=tmp_path,
        config=_config(),
        bus=EventBus(),
        resources=AgentResources(nodes_dir=harness.NODES_DIR),
    )
    assert restored.task is not None and restored.task.status is TaskStatus.PAUSED
    assert restored._runner_task is None and restored._runner_thread is None
    assert restored.arrangement is not None and restored.arrangement.task is restored.task
    assert workspace.ledger.snapshot() == pre_pause_effects
    assert len(llm.node_calls) == 10 and len(llm.summary_calls) == 5
    restored_records = _records(restored.task)
    assert restored_records["VerifyFirst"].state is NodeState.PAUSED
    verify_node = restored.task.nodes[records["VerifyFirst"].node_id]
    assert [message["role"] for message in verify_node.context] == ["user", "assistant", "tool", "tool"]

    restored.resume()
    runner_task = getattr(restored, "_runner_task", None)
    if runner_task is not None:
        await runner_task
    else:
        runner_thread = getattr(restored, "_runner_thread", None)
        if runner_thread is not None:
            runner_thread.join(timeout=90)
    if restored._runner_error is not None:
        raise restored._runner_error
    assert restored.task.status is TaskStatus.COMPLETED
    final_records = _records(restored.task)
    assert set(final_records) == NODE_NAMES
    assert all(record.state is NodeState.FINISHED for record in restored.task.records.values())
    first = harness.parse_result(final_records["VerifyFirst"].result)
    assert first["verdict"] == "fail" and first["passed"] == 10
    second = harness.parse_result(final_records["VerifySecond"].result)
    assert second["verdict"] == "pass" and second["passed"] == 12
    review = harness.parse_result(final_records["Review"].result)
    assert review["verdict"] == "approve"
    assert len(llm.summary_calls) == 9

    after = workspace.ledger.snapshot()
    assert after[: len(pre_pause_effects)] == pre_pause_effects
    assert len(after) == 14
    assert workspace.ledger.count("run_hidden_acceptance") == 3
    assert workspace.ledger.count("run_visible_tests") == 2
    assert workspace.ledger.count("write_file", "src/mini_scheduler.py") == 2
    tool_messages = [message for message in verify_node.context if message["role"] == "tool"]
    assert [message["tool_call_id"] for message in tool_messages] == [
        "call-verify-first-1", "call-verify-first-2"
    ]
    assert verify_node.cursor.unknown_tool_ids == ()
    assert len(verify_node.cursor.completed_tool_ids) == 2
    assert (workspace_root / "src" / "mini_scheduler.py").read_text(encoding="utf-8").strip() == harness.reference_source().strip()
    final = hidden_acceptance.run_acceptance_file(workspace_root / "src" / "mini_scheduler.py")
    assert final["passed"] == 12
