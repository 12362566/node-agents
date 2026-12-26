"""架构接口合同：只检查声明、初始化与副作用，不验证尚未实现的运行逻辑。"""
from __future__ import annotations

import importlib
import inspect
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, get_type_hints
from uuid import uuid4

import pytest


@pytest.mark.parametrize(("module", "symbols"), [
    ("task_mgr.status", ("TaskStatus",)),
    ("task_mgr.checkpoint", ("TaskCheckpoint", "CheckpointVerifier", "NodeHashMismatchError")),
    ("task_mgr.store", ("TaskStore",)),
    ("agent.nodes.registry", ("NodeRegistry", "NodeDefinition")),
    ("agent.nodes.loader", ("NodeLoader",)),
    ("agent.arrange.gates", ("GateCondition", "GateSource", "HintMode", "event", "tool")),
    ("agent.arrange.gate_conditions", ("GateRegistry", "GateManager")),
    ("agent.arrange.auto_node.gate_loader", ("GateLoader",)),
    ("agent.skills.types", ("Skill", "SkillKind")),
    ("agent.skills.registry", ("SkillRegistry",)),
    ("agent.skills.loader", ("SkillLoader",)),
    ("config", ("Config", "CompressionConfig", "LLMConfig", "ArrangeConfig")),
    ("agent.context.types", ("ContextParts", "CompressionNotice")),
    ("agent.context.compression.compressor", ("Compressor", "TokenCounter")),
    ("agent.context.summary.summarizer", ("Summarizer",)),
    ("agent.arrange.base", ("Arrangement",)),
    ("agent.agent", ("Agent",)),
])
def test_public_contract_can_be_imported(module: str, symbols: tuple[str, ...]) -> None:
    try:
        loaded = importlib.import_module(module)
    except (ImportError, NameError) as exc:
        pytest.fail(f"接口模块不可导入：{module}: {exc}")
    for symbol in symbols:
        assert hasattr(loaded, symbol), f"缺少接口 {module}.{symbol}"


def test_node_preserves_class_declarations_without_sharing_lists() -> None:
    from agent.nodes.nodes import Node, NodeContract
    from llm.tools.registry import ToolRegistry

    def local_tool() -> str:
        return "local"

    class Declared(Node):
        contract = NodeContract("执行本地工具", (), "结果", ("local_tool",), "执行完成")
        tools = [local_tool]
        skills = ["example-skill"]

    registry = ToolRegistry()
    a = Declared(shared_tools=registry)
    b = Declared(shared_tools=registry)
    assert a.shared_tools is registry and b.shared_tools is registry
    assert a.tools == [local_tool] and b.tools == [local_tool]
    a.tools.clear()
    a.skills.append("another-skill")
    assert b.tools == [local_tool] and Declared.tools == [local_tool]
    assert b.skills == ["example-skill"]


def test_node_copies_constructor_lists() -> None:
    from fixtures.node_examples import TextNode

    supplied = ["example-skill"]
    a = TextNode(skills=supplied)
    b = TextNode(skills=supplied)
    a.skills.clear()
    assert supplied == ["example-skill"] and b.skills == ["example-skill"]


def test_node_context_requires_the_effective_tool_view() -> None:
    from agent.nodes.nodes import Node
    from llm.tools.registry import ToolRegistry

    assert get_type_hints(ToolRegistry.merged)["return"] is ToolRegistry
    assert get_type_hints(Node.resolve_tools)["return"] is ToolRegistry
    assert get_type_hints(Node.build_context)["tool_view"] is ToolRegistry
    param = inspect.signature(Node.build_context).parameters["tool_view"]
    assert param.default is inspect.Parameter.empty


def test_checkpoint_preserves_node_data_without_live_node_objects() -> None:
    from agent.arrange.auto_node.node_state import NodeState
    from task_mgr.checkpoint import NodeCheckpoint, TaskCheckpoint
    from task_mgr.status import TaskStatus

    paused = NodeCheckpoint(
        node_id=uuid4(), node_name="summarize", state=NodeState.PAUSED,
        runtime_data={"model_round": 1},
    )
    pending = NodeCheckpoint(node_id=uuid4(), node_name="summarize", state=NodeState.PENDING)
    checkpoint = TaskCheckpoint(
        task_id=uuid4(), status=TaskStatus.PAUSED, saved_at=datetime.now(UTC),
        nodes=(paused, pending), node_hashes={"summarize": "example-digest"},
    )
    assert get_type_hints(TaskCheckpoint)["nodes"] == tuple[NodeCheckpoint, ...]
    assert checkpoint.nodes[0].runtime_data == {"model_round": 1}
    assert checkpoint.nodes[1].runtime_data is None
    assert not hasattr(paused, "node_cls")


def test_config_construction_does_not_read_environment_or_files(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from config import Config

    monkeypatch.setenv("AGENT_CONTAINER_NETWORK", "true")
    cfg = Config()
    assert cfg.container.network is False
    assert cfg.compression.trigger == "80%"
    assert not list(tmp_path.iterdir())
    with pytest.raises(FileNotFoundError):
        Config.load(path=tmp_path / "missing.toml")


def test_task_construction_has_no_runtime_side_effects(tmp_path: Path) -> None:
    from task_mgr.task import Task
    from task_mgr.status import TaskStatus

    task = Task(save_dir=tmp_path)
    assert task.status is TaskStatus.CREATED
    assert task.save_dir == tmp_path
    assert task.container.task_id == str(task.task_id)
    assert not task.container.started
    assert not list(tmp_path.iterdir())
    other = Task(save_dir=tmp_path)
    assert other.nodes is not task.nodes and other.records is not task.records


def test_agent_constructor_injects_dependencies_without_starting(tmp_path: Path) -> None:
    from agent.agent import Agent
    from agent.arrange.auto_node.main import AutoNode
    from fixtures.node_examples import TextNode
    from config import Config
    from events import EventTypes
    from llm import LLMClient, Model
    from llm.tools.registry import ToolRegistry

    client = LLMClient(Model("example-model", "http://example.invalid/v1"))
    tools = ToolRegistry()
    agent = Agent(llm=client, tools=tools, arrange=AutoNode, first_node=TextNode, save_dir=tmp_path, config=Config())
    assert agent.llm is client and agent.tools is tools
    assert agent.arrange_class is AutoNode and agent.task is None
    assert not list(tmp_path.iterdir())
    assert inspect.signature(agent.event).parameters["wait"].default is False
    assert inspect.signature(agent.pause).parameters["immediate"].default is False
    decorator = agent.event(type=[EventTypes.NODE_FINISHED, EventTypes.LLM_FINISHED,
                                  EventTypes.LLM_REASONING_DELTA, EventTypes.LLM_CONTENT_DELTA], wait=True)
    assert callable(decorator)
    strings: Any = ["node.finished"]
    with pytest.raises(TypeError, match="EventType"):
        agent.event(type=strings, wait=True)


def test_auto_node_exposes_control_and_queue_contracts() -> None:
    from agent.arrange.base import Arrangement
    from agent.arrange.auto_node.main import AutoNode

    assert issubclass(AutoNode, Arrangement)
    for name in ("run", "pause", "resume", "terminate", "force_stop"):
        assert callable(getattr(AutoNode, name))
    assert inspect.signature(AutoNode.pause).parameters["immediate"].default is False
    assert "tools" in inspect.signature(AutoNode).parameters


def test_plugin_compression_hooks_are_not_remote_methods() -> None:
    from agent.plugin.types import Plugin

    class Example(Plugin):
        def submit(self, data: object) -> object:
            return data

        def before_compress(self, notice: object) -> None:
            return None

    assert hasattr(Plugin, "before_compress") and hasattr(Plugin, "after_compress")
    assert getattr(Example.submit, "_pyroExposed", False)
    assert not getattr(Example.before_compress, "_pyroExposed", False)


def test_skill_is_loaded_data_not_an_executable_plugin(tmp_path: Path) -> None:
    from agent.skills.types import Skill, SkillKind

    skill = Skill(name="example-skill", description="示例", instructions="步骤", path=tmp_path, kind=SkillKind.USER)
    assert skill.enabled is True
    assert not hasattr(skill, "before_compress")


def test_context_and_notice_keep_node_scope() -> None:
    from agent.context.types import ContextParts, CompressionNotice

    task_id, node_id = uuid4(), uuid4()
    parts = ContextParts(node_prompt="节点", role_prompt="角色")
    assert parts.conversation == () and parts.tools == ()
    notice = CompressionNotice(task_id=task_id, node_id=node_id, tokens_before=80)
    assert notice.task_id == task_id and notice.node_id == node_id
    assert notice.tokens_after is None


def test_task_store_does_not_silently_select_save_location(tmp_path: Path) -> None:
    from task_mgr.store import TaskStore

    assert inspect.signature(TaskStore).parameters["save_dir"].default is inspect.Parameter.empty
    store = TaskStore(tmp_path)
    assert store.save_dir == tmp_path
    with pytest.raises(FileNotFoundError):
        store.load(tmp_path / "absent.save")


def test_task_store_chooses_first_unused_numeric_suffix(tmp_path: Path) -> None:
    from task_mgr.checkpoint import TaskCheckpoint
    from task_mgr.status import TaskStatus
    from task_mgr.store import TaskStore

    task_id = uuid4()
    checkpoint = TaskCheckpoint(task_id, TaskStatus.RUNNING, datetime(2026, 12, 12, 18, 30, 5, tzinfo=UTC))
    store = TaskStore(tmp_path)
    base = f"task_2026-12-12 18：30：05_{task_id}"

    first = store.path_for(checkpoint)
    assert first == tmp_path / f"{base}.save"
    first.write_bytes(b"first")

    second = store.path_for(checkpoint)
    assert second == tmp_path / f"{base}_1.save"
    second.write_bytes(b"second")

    third = store.path_for(checkpoint)
    assert third == tmp_path / f"{base}_2.save"
    assert not third.exists()
    assert first.read_bytes() == b"first" and second.read_bytes() == b"second"


def test_io_interceptors_require_all_three_hooks() -> None:
    from llm.tools.io.tool_interceptor import IOInterceptor

    class BeforeOnly(IOInterceptor):
        def before_call(self, tool_name: str, arguments: dict[str, Any]) -> dict[str, Any]:
            return arguments

    assert IOInterceptor.__abstractmethods__ == {"before_call", "after_call", "on_error"}
    assert inspect.isabstract(BeforeOnly)


def test_builtin_io_hooks_pass_results_and_propagate_errors() -> None:
    from llm.tools.destructive import DestructiveCheck
    from llm.tools.scope import ScopeCheck

    result = object()
    error = RuntimeError("tool failed")
    for interceptor in (ScopeCheck([]), DestructiveCheck()):
        assert interceptor.after_call("test", result) is result
        with pytest.raises(RuntimeError) as caught:
            interceptor.on_error("test", error)
        assert caught.value is error


def test_function_tools_can_register_compression_callbacks() -> None:
    from llm.tools.registry import Tool, ToolRegistry, register

    for entry in (Tool, ToolRegistry.register, register):
        params = inspect.signature(entry).parameters
        assert "before_compress" in params and "after_compress" in params


def test_node_keeps_resume_cursor_separate_from_live_resources() -> None:
    from fixtures.node_examples import TextNode

    a, b = TextNode(), TextNode()
    assert a.cursor is not b.cursor
    assert a.cursor.completed_tool_ids == ()
    assert a.cursor.unknown_tool_ids == ()


def test_only_split_review_pause_allows_fork() -> None:
    from agent.arrange.auto_node.node_state import NodeRecord, NodeState
    from fixtures.node_examples import TextNode

    record = NodeRecord(uuid4(), TextNode)
    record.transition(NodeState.RUNNING)
    record.transition(NodeState.PAUSED)
    assert not record.can_transition(NodeState.FORKED) and record.resumable
    record.split_review = True
    assert not record.resumable and not record.can_transition(NodeState.RUNNING)
    record.transition(NodeState.FORKED)
    assert not record.split_review and not record.active
