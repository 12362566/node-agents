"""mini_scheduler 长任务：真实模型驱动同一夹具（默认跳过）。

这是 t1 确定性夹具的实机版本：工作区、受限本地工具、EffectLedger、隐藏验收与 8 个阶段节点
全部复用 `fixtures/long_horizon`，只把 ScriptedLLM 换成真实 LLMClient。真实模型同时负责
编排（AutoNode 的 next_node 决策）与节点内工具循环，因此一次运行同时检验长任务编排与节点执行。

运行条件（缺一即跳过）：

- `AGENT_LIVE_LLM=1`
- `AGENT_LLM_NAME`、`AGENT_LLM_BASE_URL`、`AGENT_LLM_API_KEY`
- `AGENT_LLM_REASONING_EFFORT=max`（本任务要求 od/deepseek-v4.1-flash-eco 以 max 推理运行）

预算用 `AGENT_LIVE_*` 覆盖；默认值保证测试有界：墙钟、单节点模型轮次、编排次数与总模型请求数。
预算命中时节点被终止或整个任务被强行停止，原因写入 `early_stops`，不伪装成正常完成。

传输方式：od 提供方在 Cloudflare 之后，非流式请求在源站超过 120 秒时直接收到 524，实测两次
节点「最终总结」调用即在此失败。测试适配器改用 `LLMClient.chat_stream` 收完整轮（Node 仍是
「一轮完整回复后才执行工具」的语义），并在摘要里记录 transport=streaming 与首块延迟；模型、
提示词、工具与夹具都没有改变。

断言只覆盖夹具集成不变量：真实模型请求与用量、任务有界结束、检查点可读且可重建（不重放工具
效果）、工具效果不越界、隐藏验收与可见测试被真实执行。模型是否跑完全部 9 个节点、隐藏验收是否
12/12 属于被测量的结果，如实打印在 `outcome` 中，不由断言改写。
不启动容器、不访问外部目标；模型请求与本地工作区是仅有的外部效果。
"""
from __future__ import annotations

import json
import os
import re
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, cast

import pytest

from agent.agent import Agent
from agent.arrange.auto_node.node_state import NodeState
from agent.nodes.nodes import Node, NodeContract
from agent.nodes.completion import SUMMARY_PROMPT
from agent.resources import AgentResources
from config import ArrangeConfig, Config, LLMConfig
from events.bus import EventBus
from events.contracts import EventTypes
from llm.llm import LLMClient, LLMError, Model
from llm.retry import RetryPolicy
from task_mgr.status import TaskStatus
from task_mgr.store import TaskStore

from fixtures.long_horizon import harness, hidden_acceptance

LIVE_SETTINGS = ("AGENT_LLM_NAME", "AGENT_LLM_BASE_URL", "AGENT_LLM_API_KEY")
pytestmark = [
    pytest.mark.skipif(os.environ.get("AGENT_LIVE_LLM") != "1",
                       reason="设置 AGENT_LIVE_LLM=1 才运行真实模型长任务"),
    pytest.mark.skipif(not all(os.environ.get(name) for name in LIVE_SETTINGS),
                       reason="缺少 AGENT_LLM_NAME/BASE_URL/API_KEY 模型设置"),
]

_MARKER = re.compile(r"\[mini-scheduler:(?P<marker>[A-Z_]+)\]")


class Bootstrap(Node):
    """首个节点：确认工作区就绪，只读。"""

    contract = NodeContract(
        "确认工作区就绪", (), "文件清单",
        ("list_files",), "仅列一次文件后交付", required_tools=("list_files",),
    )

    prompt = "[mini-scheduler:BOOTSTRAP] 确认工作区就绪：列出文件，不修改任何文件。"


@pytest.fixture(autouse=True)
def _no_bytecode(monkeypatch: pytest.MonkeyPatch) -> None:
    """测试运行不把 __pycache__ 写进夹具目录。"""
    monkeypatch.setattr(sys, "dont_write_bytecode", True)


def _env_number(name: str, default: float) -> float:
    """读取数字预算；缺省或非法时使用默认值。"""
    text = os.environ.get(name)
    if text is None or not text.strip():
        return default
    try:
        return float(text)
    except ValueError:
        return default


def _env_int(name: str, default: int) -> int:
    """读取整数预算；缺省或非法时使用默认值。"""
    text = os.environ.get(name)
    if text is None or not text.strip():
        return default
    try:
        return int(text)
    except ValueError:
        return default


@dataclass(frozen=True)
class LiveBudget:
    """真实模型长任务的硬预算；任何一项命中都记为提前停止。"""

    wall_seconds: float = 600.0
    grace_seconds: float = 300.0
    max_llm_calls: int = 60
    max_node_rounds: int = 12
    max_orchestration_calls: int = 30
    request_timeout: float = 120.0

    @classmethod
    def from_environ(cls) -> "LiveBudget":
        """从 AGENT_LIVE_* 与 AGENT_LLM_TIMEOUT 读取预算。"""
        return cls(
            wall_seconds=_env_number("AGENT_LIVE_BUDGET_SECONDS", 600.0),
            grace_seconds=_env_number("AGENT_LIVE_GRACE_SECONDS", 300.0),
            max_llm_calls=_env_int("AGENT_LIVE_MAX_LLM_CALLS", 60),
            max_node_rounds=_env_int("AGENT_LIVE_MAX_NODE_ROUNDS", 12),
            max_orchestration_calls=_env_int("AGENT_LIVE_MAX_ORCHESTRATION_CALLS", 30),
            request_timeout=_env_number("AGENT_LLM_TIMEOUT", 120.0),
        )


def _short(value: Any, limit: int = 300) -> str:
    """把工具参数或结果压成一行，避免把整份实现写进摘要。"""
    text = json.dumps(value, ensure_ascii=False, default=str) if not isinstance(value, str) else value
    return text if len(text) <= limit else text[:limit] + "…"


def _system_marker(messages: Any) -> str:
    """从系统提示词里取出节点标记，用于把请求对回阶段节点。"""
    system = next((message.get("content") for message in messages if message.get("role") == "system"), "")
    match = _MARKER.search(str(system))
    return match.group("marker") if match else ""


class RecordingLLM:
    """用真实 LLMClient.chat_stream 收完整轮并记录；不改变请求或回复内容。"""

    def __init__(self, inner: LLMClient) -> None:
        self.inner = inner
        self.calls: list[dict[str, Any]] = []

    def chat(self, messages: Any, tools: Any = (), task_id: Any = None,
             node_id: Any = None) -> Any:
        """通过流式通道发一次请求，收完整轮后返回 Reply，并记录用量与时延。"""
        started = time.monotonic()
        stream = self.inner.chat_stream(messages, tools, task_id=task_id, node_id=node_id)
        first_chunk: float | None = None
        for _piece in stream:
            if first_chunk is None:
                first_chunk = time.monotonic() - started
        reply = stream.to_reply()
        usage = reply.usage
        record = {
            "kind": ("orchestration" if node_id is None else
                     "summary" if messages[0]["content"] == SUMMARY_PROMPT else "node"),
            "transport": "streaming",
            "node_id": str(node_id) if node_id is not None else None,
            "marker": _system_marker(messages),
            "message_roles": [str(message.get("role")) for message in messages],
            "finish_reason": reply.finish_reason,
            "content": str(reply.content)[:2000],
            "tool_calls": [
                {"name": call.name, "arguments": call.arguments if node_id is None else _short(call.arguments)}
                for call in reply.tool_calls
            ],
            "usage": {
                "prompt_tokens": usage.prompt_tokens if usage is not None else 0,
                "completion_tokens": usage.completion_tokens if usage is not None else 0,
                "total_tokens": usage.total_tokens if usage is not None else 0,
            },
            "first_chunk_seconds": round(first_chunk, 3) if first_chunk is not None else None,
            "elapsed_seconds": round(time.monotonic() - started, 3),
        }
        self.calls.append(record)
        return reply


class LiveRetryPolicy(RetryPolicy):
    """补上真实网关特有的情况；传输层超时与断连已由内置 RetryPolicy 按类型识别。"""

    _PROXY_STATUSES = frozenset({520, 521, 522, 523, 524})

    def should_retry(self, error: BaseException) -> bool:
        """在 Cloudflare 5xx、无类型锚点的传输中断消息与库原有分类上重试。"""
        status = getattr(error, "status_code", None)
        if type(status) is int and status in self._PROXY_STATUSES:
            return True
        message = str(error).lower()
        if "incomplete chunked read" in message or "peer closed connection" in message:
            return True
        return super().should_retry(error)


@dataclass
class LiveTrace:
    """事件侧的真实运行记录：模型轮次、工具效果、用量、节点时序与提前停止。"""

    budget: LiveBudget
    started_at: float = field(default_factory=time.monotonic)
    llm_calls: int = 0
    orchestration_calls: int = 0
    node_rounds: dict[str, int] = field(default_factory=dict)
    usage: dict[str, int] = field(default_factory=lambda: {"prompt": 0, "completion": 0, "total": 0})
    node_usage: dict[str, dict[str, int]] = field(default_factory=dict)
    tool_calls: dict[str, int] = field(default_factory=dict)
    node_tools: dict[str, dict[str, int]] = field(default_factory=dict)
    node_started_at: dict[str, float] = field(default_factory=dict)
    node_durations: dict[str, float] = field(default_factory=dict)
    node_finished: dict[str, str] = field(default_factory=dict)
    node_order: list[str] = field(default_factory=list)
    early_stops: list[str] = field(default_factory=list)
    guard_errors: list[str] = field(default_factory=list)

    def note_early(self, reason: str) -> None:
        """记录一次预算命中，不重复记录同一原因。"""
        if reason not in self.early_stops:
            self.early_stops.append(reason)

    @property
    def elapsed(self) -> float:
        """从测试开始到当前的秒数。"""
        return time.monotonic() - self.started_at


def _node_name(agent: Agent, node_id: Any) -> str:
    """把节点标识对回节点类名；记录不存在时退回标识前缀。"""
    if agent.task is not None and node_id is not None:
        record = agent.task.records.get(node_id)
        if record is not None:
            return record.node_cls.__name__
    return str(node_id)[:8] if node_id is not None else "orchestration"


def _install_guard(agent: Agent, trace: LiveTrace) -> None:
    """订阅事件，执行预算并在命中时终止节点或整个任务。"""

    def guard(event: Any) -> None:
        try:
            if event.type is EventTypes.LLM_STARTED:
                trace.llm_calls += 1
                if event.node_id is None:
                    trace.orchestration_calls += 1
                    if trace.orchestration_calls > trace.budget.max_orchestration_calls:
                        trace.note_early("orchestration-call-cap")
                        agent.force_stop()
                elif not (agent.task and agent.task.records.get(event.node_id)
                          and agent.task.records[event.node_id].pending_outcome):
                    key = str(event.node_id)
                    trace.node_rounds[key] = trace.node_rounds.get(key, 0) + 1
                    node = agent.task.nodes.get(event.node_id) if agent.task is not None else None
                    if (node is not None and trace.node_rounds[key] > trace.budget.max_node_rounds
                            and not node._abort_requested):
                        trace.note_early(f"node-round-cap:{_node_name(agent, event.node_id)}")
                        node.terminate()
                if trace.llm_calls > trace.budget.max_llm_calls:
                    trace.note_early("llm-call-cap")
                    agent.force_stop()
            elif event.type is EventTypes.LLM_USAGE:
                prompt = int(event.data.get("prompt_tokens", 0) or 0)
                completion = int(event.data.get("completion_tokens", 0) or 0)
                total = int(event.data.get("total_tokens", 0) or 0)
                trace.usage["prompt"] += prompt
                trace.usage["completion"] += completion
                trace.usage["total"] += total
                key = "orchestration" if event.node_id is None else str(event.node_id)
                bucket = trace.node_usage.setdefault(key, {"prompt": 0, "completion": 0, "total": 0})
                bucket["prompt"] += prompt
                bucket["completion"] += completion
                bucket["total"] += total
            elif event.type is EventTypes.TOOL_CALLED:
                name = str(event.data.get("tool"))
                trace.tool_calls[name] = trace.tool_calls.get(name, 0) + 1
                key = str(event.node_id)
                bucket = trace.node_tools.setdefault(key, {})
                bucket[name] = bucket.get(name, 0) + 1
            elif event.type is EventTypes.NODE_STARTED:
                name = _node_name(agent, event.node_id)
                trace.node_order.append(name)
                trace.node_started_at[str(event.node_id)] = time.monotonic()
            elif event.type in (EventTypes.NODE_FINISHED, EventTypes.NODE_PAUSED):
                key = str(event.node_id)
                trace.node_finished[key] = str(event.data.get("status", ""))
                started = trace.node_started_at.get(key)
                if started is not None:
                    trace.node_durations[key] = round(time.monotonic() - started, 3)
        except Exception as error:  # 订阅错误由总线记录；这里单独留证以区分夹具故障
            trace.guard_errors.append(f"{type(error).__name__}: {error}")

    agent.bus.subscribe(guard, None)


def _config(budget: LiveBudget) -> Config:
    """只用真实模型设置与并发数构造配置；不读取配置文件。"""
    return Config(
        llm=LLMConfig(
            name=os.environ["AGENT_LLM_NAME"],
            base_url=os.environ["AGENT_LLM_BASE_URL"],
            api_key=os.environ.get("AGENT_LLM_API_KEY", ""),
            timeout=budget.request_timeout,
        ),
        arrange=ArrangeConfig(max_concurrent=2),
    )


def _llm(config: Config, bus: EventBus, effort: str) -> LLMClient:
    """构建真实模型客户端；传输/代理失败最多尝试三次，不无限重试。"""
    return LLMClient(
        Model(config.llm.name, config.llm.base_url, config.llm.api_key),
        retry=LiveRetryPolicy(max_attempts=3, backoff=5.0, multiplier=2.0, max_backoff=30.0),
        timeout=config.llm.timeout,
        bus=bus,
        options={"reasoning_effort": effort},
    )


def _latest_checkpoint(save_dir: Path) -> tuple[Path | None, Any]:
    """取最近一次保存的检查点；不存在时返回 (None, None)。"""
    saves = sorted(save_dir.glob("*.save"))
    if not saves:
        return None, None
    store = TaskStore(save_dir)
    return saves[-1], store.load(saves[-1])


def _duplicates(entries: list[tuple[str, str]]) -> dict[str, int]:
    """统计同一工具同一参数键的重复效果；重复执行会在这里显形。"""
    counts: dict[str, int] = {}
    for tool, key in entries:
        name = f"{tool}:{key}" if key else tool
        counts[name] = counts.get(name, 0) + 1
    return {name: count for name, count in sorted(counts.items()) if count > 1}


def _effects_inside_workspace(entries: list[tuple[str, str]]) -> list[str]:
    """列出越界的路径效果；受限工作区本应拒绝写入，这里作为证据复核。"""
    offenders: list[str] = []
    for tool, key in entries:
        if tool not in {"read_file", "write_file", "list_files"}:
            continue
        path = Path(key)
        if path.is_absolute() or ".." in path.parts:
            offenders.append(f"{tool}:{key}")
    return offenders


def _orchestration_decisions(calls: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """从编排请求里取出真实模型给出的 next_node 决策序列。"""
    decisions: list[dict[str, Any]] = []
    for call in calls:
        if call.get("kind") != "orchestration":
            continue
        for tool in call.get("tool_calls", []):
            if tool.get("name") != "next_node":
                continue
            arguments = tool.get("arguments")
            if not isinstance(arguments, dict):
                continue
            for item in arguments.get("decisions", []) or []:
                if isinstance(item, dict):
                    decisions.append({
                        "kind": item.get("kind"),
                        "node": item.get("node"),
                        "sources": item.get("sources"),
                        "inputs": _short(item.get("inputs"), 120),
                    })
    return decisions


def test_live_long_horizon_agent_drives_the_same_fixture(tmp_path: Path) -> None:
    """真实模型在预算内驱动同一夹具；结果与提前停止原因全部记录，不伪造成功。"""
    effort = os.environ.get("AGENT_LLM_REASONING_EFFORT", "")
    assert effort == "max", "真实长任务必须在 AGENT_LLM_REASONING_EFFORT=max 下运行"
    budget = LiveBudget.from_environ()
    workspace_root = harness.prepare_workspace(tmp_path / "workspace")
    workspace = harness.Workspace(workspace_root)
    tools = harness.build_tools(workspace)
    bus = EventBus()
    config = _config(budget)
    real_llm = RecordingLLM(_llm(config, bus, effort))
    save_dir = tmp_path / "saves"
    save_dir.mkdir(parents=True, exist_ok=True)
    agent = Agent(
        llm=cast(LLMClient, real_llm),
        tools=tools,
        first_node=Bootstrap,
        save_dir=save_dir,
        config=config,
        bus=bus,
        resources=AgentResources(nodes_dir=harness.NODES_DIR),
    )
    trace = LiveTrace(budget=budget)
    _install_guard(agent, trace)

    agent.run("调查并实现 mini_scheduler，验证失败后修复并审查")
    thread = agent._runner_thread
    assert thread is not None, "Agent 没有启动后台运行线程"
    thread.join(timeout=budget.wall_seconds)
    if thread.is_alive():
        trace.note_early("wall-clock-cap")
        agent.force_stop()
        thread.join(timeout=budget.grace_seconds)
    assert not thread.is_alive(), "真实模型长任务在预算与宽限期后仍未结束"
    runner_error = agent._runner_error
    if runner_error is not None:
        # 网关传输错误不是编排结论：记录后把仍在运行的任务收束成终止态，继续采集证据。
        assert isinstance(runner_error, LLMError), repr(runner_error)
        trace.note_early(f"provider-error:{type(runner_error).__name__}")
        if agent.task is not None and agent.task.status is TaskStatus.RUNNING:
            agent.force_stop()
            agent.save()
    elapsed = trace.elapsed
    assert agent.load_errors == [], agent.load_errors
    assert agent.bus.errors == [], agent.bus.errors
    assert runner_error is None or isinstance(runner_error, LLMError), repr(runner_error)
    assert trace.guard_errors == [], trace.guard_errors
    task = agent.task
    assert task is not None
    assert task.status in (TaskStatus.COMPLETED, TaskStatus.TERMINATED), task.status
    assert task.records, "任务没有产生节点记录"
    assert trace.llm_calls >= 1 and len(real_llm.calls) >= 1, "没有真实模型请求"
    assert trace.usage["total"] > 0, "真实模型没有报告 token 用量"
    assert config.llm.name == os.environ["AGENT_LLM_NAME"]

    effects_before_checks = workspace.ledger.snapshot()
    assert effects_before_checks, "真实模型没有执行任何受限工具"
    assert _effects_inside_workspace(list(effects_before_checks)) == [], "受限工具产生了越界效果"

    records: list[dict[str, Any]] = []
    for record in task.records.values():
        node = task.nodes.get(record.node_id)
        result = str(record.result) if record.result is not None else ""
        parsed = harness.parse_result(record.result)
        records.append({
            "node": record.node_cls.__name__,
            "node_id": str(record.node_id),
            "state": record.state.value,
            "abort_reason": record.abort_reason,
            "model_round": node.cursor.model_round if node is not None else 0,
            "completed_tool_ids": len(node.cursor.completed_tool_ids) if node is not None else 0,
            "unknown_tool_ids": len(node.cursor.unknown_tool_ids) if node is not None else 0,
            "result": result[:400],
            "verdict": parsed.get("verdict"),
        })

    checkpoint_path, checkpoint = _latest_checkpoint(save_dir)
    assert checkpoint_path is not None and checkpoint is not None, "没有保存任何检查点"
    assert checkpoint.status is task.status, (checkpoint.status, task.status)
    assert checkpoint.nodes, "检查点没有节点"
    checkpoint_nodes = [
        {
            "node": entry.node_name,
            "state": getattr(entry.state, "value", str(entry.state)),
            "model_round": int((entry.runtime_data or {}).get("model_round", 0)),
            "completed_tool_ids": len((entry.runtime_data or {}).get("completed_tool_ids", [])),
            "unknown_tool_ids": len((entry.runtime_data or {}).get("unknown_tool_ids", [])),
            "pending_tool_calls": len((entry.runtime_data or {}).get("pending_tool_calls", [])),
        }
        for entry in checkpoint.nodes
    ]

    candidate = workspace_root / "src" / "mini_scheduler.py"
    final = hidden_acceptance.run_acceptance_file(candidate)
    assert final["total"] == len(hidden_acceptance.ACCEPTANCE_CHECKS) == 12
    assert final["passed"] + final["failed"] == 12
    visible = workspace.run_visible_tests()
    effects_after_checks = workspace.ledger.snapshot()
    assert len(effects_after_checks) == len(effects_before_checks) + 1, "收尾可见测试没有留下唯一效果"

    restored_llm_calls = len(real_llm.calls)
    restored = Agent.from_file(
        checkpoint_path,
        llm=cast(LLMClient, real_llm),
        tools=tools,
        first_node=Bootstrap,
        save_dir=save_dir,
        config=config,
        bus=EventBus(),
        resources=AgentResources(nodes_dir=harness.NODES_DIR),
    )
    assert restored.task is not None and restored.task.status is checkpoint.status
    assert restored.arrangement is not None and restored.arrangement.task is restored.task
    assert restored._runner_task is None and restored._runner_thread is None
    assert len(real_llm.calls) == restored_llm_calls, "读取检查点不能再发模型请求"
    assert workspace.ledger.snapshot() == effects_after_checks, "读取检查点不能重放工具效果"
    assert restored.task.records
    for node_id, node in restored.task.nodes.items():
        assert node.llm is real_llm
        assert node.task is restored.task

    finished = [record for record in task.records.values() if record.state is NodeState.FINISHED]
    aborted = [record for record in task.records.values() if record.state is NodeState.ABORTED]
    summary = {
        "model": config.llm.name,
        "base_url": config.llm.base_url,
        "reasoning_effort": effort,
        "budget": {
            "wall_seconds": budget.wall_seconds,
            "max_llm_calls": budget.max_llm_calls,
            "max_node_rounds": budget.max_node_rounds,
            "max_orchestration_calls": budget.max_orchestration_calls,
            "request_timeout": budget.request_timeout,
        },
        "run": {
            "elapsed_seconds": round(elapsed, 2),
            "transport": "streaming(chat_stream)",
            "task_status": task.status.value,
            "runner_error": repr(runner_error) if runner_error is not None else None,
            "early_stops": trace.early_stops,
            "llm_calls": trace.llm_calls,
            "model_replies": len(real_llm.calls),
            "summary_calls": sum(call["kind"] == "summary" for call in real_llm.calls),
            "orchestration_calls": trace.orchestration_calls,
            "tokens": trace.usage,
            "tokens_by_node": trace.node_usage,
            "tool_calls": trace.tool_calls,
            "tool_calls_by_node": trace.node_tools,
            "node_start_order": trace.node_order,
            "node_durations": trace.node_durations,
            "node_finish_states": trace.node_finished,
        },
        "nodes": records,
        "checkpoint": {
            "path": checkpoint_path.name,
            "status": checkpoint.status.value,
            "nodes": checkpoint_nodes,
            "arrange_state": checkpoint.arrange_state,
            "save_files": len(list(save_dir.glob("*.save"))),
        },
        "effects": {
            "total": len(effects_before_checks),
            "totals": workspace.ledger.totals(),
            "duplicates": _duplicates(list(effects_before_checks)),
            "entries": [list(entry) for entry in effects_before_checks],
        },
        "hidden_acceptance": {
            "passed": final["passed"],
            "failed": final["failed"],
            "failures": final["failures"],
            "import_error": final.get("import_error"),
        },
        "visible_tests": visible,
        "orchestration_decisions": _orchestration_decisions(real_llm.calls),
        "requests": [
            {
                "kind": call["kind"],
                "marker": call["marker"],
                "node_id": call["node_id"],
                "finish_reason": call["finish_reason"],
                "tools": [tool["name"] for tool in call["tool_calls"]],
                "usage": call["usage"],
                "first_chunk_seconds": call["first_chunk_seconds"],
                "elapsed_seconds": call["elapsed_seconds"],
            }
            for call in real_llm.calls
        ],
        "restore": {
            "status": restored.task.status.value,
            "records": len(restored.task.records),
            "llm_calls_during_restore": len(real_llm.calls) - restored_llm_calls,
            "effects_during_restore": len(workspace.ledger.snapshot()) - len(effects_after_checks),
        },
        "outcome": {
            "finished_nodes": len(finished),
            "aborted_nodes": len(aborted),
            "reached_review": any(record.node_cls.__name__ == "Review" for record in task.records.values()),
            "hidden_acceptance_passed": final["passed"],
            "visible_tests_ok": bool(visible.get("ok")),
            "implementation_bytes": candidate.stat().st_size if candidate.is_file() else 0,
            "early_stopped": bool(trace.early_stops),
            "provider_error": runner_error is not None,
        },
    }
    metrics_path = tmp_path / "live_metrics.json"
    metrics_path.write_text(json.dumps(summary, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    assert elapsed <= budget.wall_seconds + budget.grace_seconds + 60, elapsed
    assert metrics_path.is_file()
    print(json.dumps({"live_long_horizon": summary}, ensure_ascii=False, indent=2, default=str))
