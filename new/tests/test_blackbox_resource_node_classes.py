"""AgentResources.node_classes：直接传节点类列表，让 initialize / from_file 的注册表包含全部业务节点。"""
from __future__ import annotations

from pathlib import Path

import pytest
from agent.agent import Agent
from agent.arrange.auto_node.node_state import NodeState
from agent.nodes.nodes import Node, NodeContract
from agent.resources import AgentResources
from config import Config
from llm.reply import Reply, ToolCall
from llm.tools.registry import ToolRegistry, make_spec


class FirstNode(Node):
    contract = NodeContract("首节点", ("input",), "答复", (), "返回答复")


class SecondNode(Node):
    contract = NodeContract("第二节点", ("input",), "答复", ("record",), "已经记录")


class _LLM:
    """最小替身：框架 initialize 需要一个有连接池属性的 llm。"""
    _agent_request_pool = None

    def chat(self, messages, tools=(), task_id=None, node_id=None):
        return Reply(content="完成", finish_reason="stop")


def _tools(effects: list[str]) -> ToolRegistry:
    def record(label: str) -> dict[str, str]:
        """记录一次。"""
        effects.append(label)
        return {"recorded": label}
    r = ToolRegistry()
    r.register(record, spec=make_spec(record))
    return r


def test_initialize_registers_node_classes(tmp_path: Path) -> None:
    agent = Agent(llm=_LLM(), tools=ToolRegistry(), first_node=FirstNode, save_dir=tmp_path, config=Config(),  # type: ignore[arg-type]
                  resources=AgentResources(node_classes=[SecondNode]))
    agent.initialize()
    assert "SecondNode" in agent.node_registry.names()  # type: ignore[union-attr]


def test_from_file_restores_checkpoint_that_reached_a_later_node(tmp_path: Path) -> None:
    """检查点引用了非首节点时，from_file 必须能凭 node_classes 验证并恢复，而不是「节点没有登记」。"""
    effects: list[str] = []

    class ScriptedLLM:
        def __init__(self) -> None: self.calls = 0
        def chat(self, messages, tools=(), task_id=None, node_id=None):
            first = messages[0]["content"] if messages else ""
            if first.startswith("[completion_summary]"):
                return Reply(content='{"completed":"x","changes":[],"verification":"none","unresolved":[]}', finish_reason="stop")
            if node_id is None:
                # 编排：第一次派发 SecondNode，之后不再派发
                from agent.arrange.contracts import Decision
                if not hasattr(self, "_did"):
                    self._did = True
                    from agent.arrange.auto_node.decision import create_node  # type: ignore
                return Reply(content="结束", finish_reason="stop")
            self.calls += 1
            return Reply(content="完成", finish_reason="stop")

    # 直接构造一个引用 SecondNode 的检查点（比驱动真实编排更可靠）
    import asyncio
    agent = Agent(llm=_LLM(), tools=_tools(effects), first_node=FirstNode, save_dir=tmp_path,  # type: ignore[arg-type]
                  config=Config())
    agent.initialize()
    # 手动把一个 SecondNode 记录塞进 task，再保存，模拟"任务已推进到非首节点"
    import uuid
    from agent.arrange.auto_node.node_state import NodeRecord
    nid = uuid.uuid4()
    agent.task.records[nid] = NodeRecord(nid, SecondNode, {"input": "x"})  # type: ignore[union-attr]
    agent.task.records[nid].state = NodeState.FINISHED  # type: ignore[union-attr]
    agent.save()
    saved = sorted(tmp_path.rglob("*.save"))[-1]
    agent._shutdown_runtime()

    restored = Agent.from_file(saved, llm=_LLM(), tools=_tools(effects), first_node=FirstNode, save_dir=tmp_path,  # type: ignore[arg-type]
                               resources=AgentResources(node_classes=[SecondNode]))
    try:
        assert any(r.node_cls is SecondNode for r in restored.task.records.values())  # type: ignore[union-attr]
    finally:
        restored._shutdown_runtime()

