"""AgentResources：目录加载与轻量恢复状态。"""
from __future__ import annotations

from pathlib import Path
from typing import Any, cast

from agent.agent import Agent
from agent.nodes.nodes import Node, NodeContract
from agent.resources import AgentResources
from config import Config
from llm.llm import LLMClient
from llm.reply import Reply
from llm.tools.registry import ToolRegistry


class FakeLLM:
    def chat(self, messages: Any, tools: Any = (), task_id: Any = None, node_id: Any = None) -> Reply:
        return Reply(content="完成")


class Worker(Node):
    contract = NodeContract("处理当前输入", ("input",), "答复", (), "返回答复")
    prompt = "执行任务"


NODE_SOURCE = '''
from agent.nodes.nodes import Node, NodeContract
class LoadedNode(Node):
    contract = NodeContract("读取输入", ("input",), "答复", (), "返回答复")
    prompt = "加载节点"
'''


ROLE_SOURCE = '''
from agent.role.base import Role
class Reviewer(Role):
    prompt = "审查"
'''


GATE_SOURCE = '''
from agent.arrange.gates import GateCondition, HintMode, tool
class LoadedGate(GateCondition):
    hint_mode = HintMode.MOUNT
    def watch(self): return [tool("loaded")]
    def check(self, source): return True
    def reason(self, source): return "loaded"
    def prompt(self, source): return "loaded prompt"
'''


def _skill(path: Path) -> None:
    directory = path / "demo"
    directory.mkdir(parents=True)
    (directory / "SKILL.md").write_text("---\nname: demo\ndescription: demo skill\n---\n\n正文", encoding="utf-8")


async def test_agent_loads_resources_and_records_errors(tmp_path: Path) -> None:
    nodes = tmp_path / "nodes"
    nodes.mkdir()
    (nodes / "LoadedNode.py").write_text(NODE_SOURCE, encoding="utf-8")
    gates = tmp_path / "gates"
    gates.mkdir()
    (gates / "loaded.py").write_text(GATE_SOURCE, encoding="utf-8")
    skills = tmp_path / "skills"
    skills.mkdir()
    _skill(skills)
    roles = tmp_path / "roles"
    roles.mkdir()
    (roles / "Reviewer.py").write_text(ROLE_SOURCE, encoding="utf-8")
    agent = Agent(
        llm=cast(LLMClient, FakeLLM()),
        tools=ToolRegistry(),
        first_node=Worker,
        save_dir=tmp_path,
        config=Config(),
        resources=AgentResources(nodes_dir=nodes, roles_dir=roles, gates_dir=gates, user_skills_dir=skills),
    )
    agent.initialize()
    assert agent.node_registry is not None and "LoadedNode" in agent.node_registry.names()
    assert agent.gate_registry.names() == ["LoadedGate"]
    assert agent.skill_registry is not None and "demo" in agent.skill_registry.names()
    assert agent.role_registry is not None and "Reviewer" in agent.role_registry.names()
    assert agent.load_errors == []
