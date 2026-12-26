"""节点加载、工具合并、上下文组装与游标导出。"""
from __future__ import annotations

import hashlib
from pathlib import Path
from typing import Any, cast
from uuid import uuid4

import pytest

from agent.context.types import ContextParts
from agent.nodes.loader import NodeLoader, NodeLoadFailure
from fixtures.node_examples import ViewNode
from agent.nodes.registry import NodeRegistry
from agent.role.base import Role
from agent.skills.registry import SkillRegistry
from agent.skills.types import Skill, SkillKind
from llm.reply import ToolCall
from llm.tools.registry import ToolConflictError, ToolRegistry


def _node_source(name: str, prompt: str | None) -> str:
    body = f"    prompt = {prompt!r}\n" if prompt else "    pass\n"
    return ("from agent.nodes.nodes import Node, NodeContract\n\n\nclass " + name + "(Node):\n"
            '    contract = NodeContract("读取", (), "记录", (), "已返回")\n' + body)


def _write_file_node(base: Path, name: str, prompt: str | None) -> Path:
    base.mkdir(parents=True, exist_ok=True)
    path = base / f"{name}.py"
    path.write_text(_node_source(name, prompt), encoding="utf-8")
    return path


def _write_directory_node(base: Path, name: str, prompt: str | None, markdown: str | None = None) -> Path:
    directory = base / name
    directory.mkdir(parents=True, exist_ok=True)
    (directory / "nodes.py").write_text(_node_source(name, prompt), encoding="utf-8")
    if markdown is not None:
        (directory / "nodes.md").write_text(markdown, encoding="utf-8")
    return directory


def test_loader_loads_single_file_and_directory_nodes(tmp_path: Path) -> None:
    base = tmp_path / "nodes"
    _write_file_node(base, "collect", "收集信息")
    _write_directory_node(base, "analyze", None, "分析说明")
    registry = NodeRegistry()
    loader = NodeLoader(registry, base)
    definitions = loader.load_all()
    assert sorted(definition.name for definition in definitions) == ["analyze", "collect"]
    assert registry.get("collect").prompt == "收集信息"
    assert registry.get("analyze").prompt == "分析说明"
    assert registry.descriptions()["analyze"] == "分析说明"
    assert all(len(definition.source_hash) == 64 for definition in definitions)


def test_markdown_is_not_part_of_code_hash(tmp_path: Path) -> None:
    base = tmp_path / "nodes"
    directory = _write_directory_node(base, "analyze", None, "第一版")
    loader = NodeLoader(NodeRegistry(), base)
    first = loader.source_hash(directory)
    expected = hashlib.sha256((directory / "nodes.py").read_bytes()).hexdigest()
    (directory / "nodes.md").write_text("第二版", encoding="utf-8")
    assert loader.source_hash(directory) == first
    (directory / "nodes.py").write_text((directory / "nodes.py").read_text(encoding="utf-8") + "# changed\n", encoding="utf-8")
    assert loader.source_hash(directory) != first
    assert first == expected


def test_failures_are_recorded_and_loading_continues(tmp_path: Path) -> None:
    base = tmp_path / "nodes"
    _write_file_node(base, "collect", "收集信息")
    _write_directory_node(base, "broken", None)
    (base / "wrongname.py").write_text(_node_source("other", "说明"), encoding="utf-8")
    (base / "legacy.py").write_text(
        'from agent.nodes.nodes import Node\nclass legacy(Node):\n    prompt = "旧节点"\n', encoding="utf-8",
    )
    loader = NodeLoader(NodeRegistry(), base)
    definitions = loader.load_all()
    assert [definition.name for definition in definitions] == ["collect"]
    assert len(loader.errors) == 3
    assert any(error.path.name == "legacy.py" and "contract" in error.reason for error in loader.errors)
    assert all(isinstance(error, NodeLoadFailure) for error in loader.errors)


def test_missing_directory_and_init_file_are_not_nodes(tmp_path: Path) -> None:
    loader = NodeLoader(NodeRegistry(), tmp_path / "absent")
    assert loader.discover() == [] and loader.load_all() == []
    base = tmp_path / "nodes"
    base.mkdir()
    (base / "__init__.py").write_text("", encoding="utf-8")
    assert NodeLoader(NodeRegistry(), base).discover() == []


def test_explicit_load_raises_for_invalid_node(tmp_path: Path) -> None:
    base = tmp_path / "nodes"
    _write_directory_node(base, "broken", None)
    loader = NodeLoader(NodeRegistry(), base)
    with pytest.raises(ValueError, match="prompt"):
        loader.load(base / "broken")


def test_resolve_tools_merges_without_mutating_shared_registry() -> None:
    def shared_tool(value: str) -> str:
        return value

    def node_tool(value: str) -> str:
        return value

    shared = ToolRegistry()
    shared.register(shared_tool, {"type": "function", "function": {"name": "shared_tool"}})
    node = ViewNode(tools=[node_tool], shared_tools=shared)
    view = node.resolve_tools()
    assert view.names() == ["node_tool", "shared_tool"]
    assert shared.names() == ["shared_tool"]
    standalone = ViewNode(tools=[node_tool])
    assert standalone.resolve_tools().names() == ["node_tool"]


def test_resolve_tools_reports_conflicting_definitions() -> None:
    def first(value: str) -> str:
        return value

    def second(value: str) -> str:
        return value

    first.__name__ = "same"
    second.__name__ = "same"
    shared = ToolRegistry()
    shared.register(first)
    node = ViewNode(tools=[second], shared_tools=shared)
    with pytest.raises(ToolConflictError):
        node.resolve_tools()
    same = ViewNode(tools=[first], shared_tools=shared)
    assert same.resolve_tools().names() == ["same"]


def test_build_context_orders_parts_and_resolves_declared_skills(tmp_path: Path) -> None:
    class Reviewer(Role):
        prompt = "审查身份"

    class FakeSkills:
        def resolve(self, node_skills: list[str], role_skills: list[str] | None = None) -> list[Skill]:
            return [Skill("alpha", "说明", "技能做法", tmp_path, SkillKind.USER)]

    class FakeMount:
        def plugin_prompt(self) -> str:
            return "插件提示"

        def plugin_docs(self) -> str:
            return "插件文档"

    def lookup(value: str) -> str:
        return value

    view = ToolRegistry()
    view.register(lookup, {"type": "function", "function": {"name": "lookup"}})
    node = ViewNode(skills=["alpha"])
    node.role = Reviewer()
    setattr(node, "mount", FakeMount())
    node.context = [{"role": "user", "content": "继续"}]
    context = node.build_context(tool_view=view, skill_registry=cast(SkillRegistry, FakeSkills()))
    assert "验证节点视图" in context.node_prompt and context.role_prompt == "审查身份"
    assert context.skill_instructions == "技能做法"
    assert context.tools == ({"type": "function", "function": {"name": "lookup"}},)
    assert context.mount_prompt == "插件提示" and context.mount_docs == "插件文档"
    assert context.conversation == ({"role": "user", "content": "继续"},)
    with pytest.raises(ValueError, match="alpha"):
        ViewNode(skills=["alpha"]).build_context(tool_view=view)


def test_export_and_restore_round_trip() -> None:
    node = ViewNode()
    node.context = [{"role": "assistant", "content": "继续", "tool_calls": [{"id": "call-1"}]}]
    node.summary = "摘要"
    node.cursor.model_round = 2
    node.cursor.next_tool_index = 1
    node.cursor.pending_tool_calls = (ToolCall("call-2", "lookup", {"value": "x"}),)
    node.cursor.completed_tool_ids = ("call-1",)
    state = node.export_state()
    restored = ViewNode()
    restored.restore_state(state)
    assert restored.context == node.context and restored.summary == "摘要"
    assert restored.cursor.model_round == 2 and restored.cursor.next_tool_index == 1
    assert restored.cursor.pending_tool_calls == (ToolCall("call-2", "lookup", {"value": "x"}),)
    assert restored.cursor.completed_tool_ids == ("call-1",)
    with pytest.raises(ValueError, match="model_round"):
        ViewNode().restore_state({"model_round": "2"})
    assert isinstance(ContextParts(), ContextParts)
