"""真实模型闭环：Agent + AutoNode + Node 工具循环、事件、保存与 from_file 恢复。

只在显式提供真实模型时运行（AGENT_LIVE_LLM=1，模型设置来自 AGENT_LLM_*；可选 AGENT_LLM_REASONING_EFFORT）。
节点与工具都是离线验证用的本地实现：不启动容器、不访问目标、不加载业务角色。
"""
from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
from typing import Any

import pytest

from agent.agent import Agent
from agent.nodes.nodes import Node, NodeContract
from config import Config
from events.bus import EventBus
from events.contracts import EventTypes
from llm.llm import LLMClient, Model
from llm.tools.registry import ToolRegistry
from task_mgr.status import TaskStatus
from task_mgr.store import TaskStore

LIVE_SETTINGS = ("AGENT_LLM_NAME", "AGENT_LLM_BASE_URL", "AGENT_LLM_API_KEY")
pytestmark = [
    pytest.mark.skipif(os.environ.get("AGENT_LIVE_LLM") != "1",
                       reason="设置 AGENT_LIVE_LLM=1 才运行真实模型闭环"),
    pytest.mark.skipif(not all(os.environ.get(name) for name in LIVE_SETTINGS),
                       reason="缺少 AGENT_LLM_NAME/BASE_URL/API_KEY 模型设置"),
]

#: 验证工具的说明；只有本地加法，不产生任何外部效果。
ADD_SPEC = {
    "type": "function",
    "function": {
        "name": "add",
        "description": "把两个整数相加，以字符串返回结果。",
        "parameters": {
            "type": "object",
            "properties": {"a": {"type": "integer"}, "b": {"type": "integer"}},
            "required": ["a", "b"],
        },
    },
}


async def add(a: int, b: int) -> str:
    """把两个整数相加，返回结果的字符串。"""
    return str(a + b)


class LiveWorker(Node):
    """只做本地加法与文本回复的验证节点，不接触目标。"""

    contract = NodeContract("计算和", ("input",), "数值", ("add",), "给出相加结果", required_tools=("add",))

    prompt = (
        "你是闭环验证节点。必须调用 add 工具恰好一次，参数 a=17、b=25；"
        "拿到工具结果后只回复一行：TOOL_OK 42。不要调用其他工具，不要解释。"
    )


def _config() -> Config:
    """从 AGENT_LLM_* 读取模型设置；参数覆盖只调整超时，不改变模型名与端点。"""
    return Config.load(parameters={"llm": {"timeout": 300.0}})


def _registry() -> ToolRegistry:
    registry = ToolRegistry()
    registry.register(add, ADD_SPEC, name="add")
    return registry


def _llm(config: Config, bus: EventBus) -> LLMClient:
    """把事件总线接进模型客户端；LLM 事件由客户端发出，不由 Agent 代发。"""
    effort = os.environ.get("AGENT_LLM_REASONING_EFFORT")
    options = {"reasoning_effort": effort} if effort else None
    return LLMClient(
        Model(config.llm.name, config.llm.base_url, config.llm.api_key),
        timeout=config.llm.timeout,
        bus=bus,
        options=options,
    )


def test_live_agent_autonode_tool_loop_save_and_restore(tmp_path: Path) -> None:
    config = _config()
    registry = _registry()
    bus = EventBus()
    agent = Agent(
        llm=_llm(config, bus),
        tools=registry,
        first_node=LiveWorker,
        save_dir=tmp_path,
        config=config,
        bus=bus,
    )
    events: list[Any] = []
    agent.bus.subscribe(lambda event: events.append(event), None)

    task = asyncio.run(agent.async_run("开始真实模型闭环验证"))

    assert task.status is TaskStatus.COMPLETED
    assert task.records, "任务没有产生节点记录"
    assert all(record.state.value == "finished" for record in task.records.values())
    results = [str(record.result) for record in task.records.values()]
    assert any("TOOL_OK 42" in result for result in results), results

    names = {event.type.name for event in events}
    required_events = {
        "task.started", "node.started", "llm.started", "llm.finished", "llm.usage",
        "tool.called", "tool.finished", "node.finished", "task.finished",
    }
    assert required_events <= names, sorted(required_events - names)
    assert EventTypes.CONTAINER_STARTED.name not in names

    llm_starts = [event for event in events if event.type == EventTypes.LLM_STARTED]
    orchestration_calls = [event for event in llm_starts if event.node_id is None]
    node_calls = [event for event in llm_starts if event.node_id in task.records]
    assert orchestration_calls, "AutoNode 没有发起编排模型调用"
    assert node_calls, "Node 没有发起节点模型调用"

    tool_data = [event.data for event in events if event.type == EventTypes.TOOL_CALLED]
    assert tool_data and tool_data[0]["tool"] == "add"
    assert tool_data[0]["arguments"] == {"a": 17, "b": 25}
    usage_totals = [event.data["total_tokens"] for event in events if event.type == EventTypes.LLM_USAGE]
    assert usage_totals and sum(usage_totals) > 0

    store = TaskStore(tmp_path)
    saves = sorted(path for path in tmp_path.glob("*.save") if store.load(path).status is TaskStatus.COMPLETED)
    assert saves, "没有保存出已完成状态的检查点"
    checkpoint = store.load(saves[-1])
    assert checkpoint.status is TaskStatus.COMPLETED
    assert checkpoint.nodes
    assert any(node.node_name == "LiveWorker" for node in checkpoint.nodes)
    runtime = checkpoint.nodes[0].runtime_data or {}
    assert runtime.get("completed_tool_ids"), "检查点没有保留已完成工具调用"

    restored = Agent.from_file(
        saves[-1],
        llm=_llm(config, EventBus()),
        tools=_registry(),
        first_node=LiveWorker,
        save_dir=tmp_path,
        config=config,
    )
    assert restored.task is not None and restored.task.status is TaskStatus.COMPLETED
    assert restored.task.nodes and restored.arrangement is not None
    assert restored.arrangement.task is restored.task
    assert restored._runner_task is None and restored._runner_thread is None
    for node_id, node in restored.task.nodes.items():
        assert node.llm is restored.llm
        assert node.task is restored.task
        record = restored.task.records[node_id]
        assert record.state.value == "finished"
    restored_results = [str(record.result) for record in restored.task.records.values()]
    assert any("TOOL_OK 42" in result for result in restored_results), restored_results

    print(json.dumps({
        "live_e2e": "ok",
        "model": config.llm.name,
        "base_url": config.llm.base_url,
        "task_id": str(task.task_id),
        "task_status": task.status.value,
        "node_count": len(task.records),
        "results": results,
        "events": sorted(names),
        "tool_calls": tool_data,
        "orchestration_llm_calls": len(orchestration_calls),
        "node_llm_calls": len(node_calls),
        "llm_total_tokens": sum(usage_totals),
        "reasoning_effort": os.environ.get("AGENT_LLM_REASONING_EFFORT"),
        "save_files": len(list(tmp_path.glob("*.save"))),
        "checkpoint_status": checkpoint.status.value,
        "restored_status": restored.task.status.value,
        "restored_results": restored_results,
    }, ensure_ascii=False, default=str))
