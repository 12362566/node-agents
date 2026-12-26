"""versioned agent_core 包边界：元数据、导入洁净度、无产品/第三方依赖。"""
from __future__ import annotations

import ast
import os
import subprocess
import sys
import tomllib
from pathlib import Path

import pytest

import agent_core


NEW_DIR = Path(__file__).resolve().parents[1]
AGENT_CORE_DIR = NEW_DIR / "agent_core"


def test_package_metadata_matches_runtime_version() -> None:
    with (NEW_DIR / "pyproject.toml").open("rb") as stream:
        data = tomllib.load(stream)
    project = data["project"]
    assert project["name"] == "agent-core"
    assert project["version"] == agent_core.__version__ == "0.2.10"
    assert project["dependencies"] == []
    assert "agent_core" in data["tool"]["hatch"]["build"]["targets"]["wheel"]["packages"]
    assert (AGENT_CORE_DIR / "__init__.py").exists()


def _top_level_imports(path: Path) -> set[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    imports: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                imports.add(alias.name.split(".")[0])
        elif isinstance(node, ast.ImportFrom):
            if node.level == 0 and node.module:
                imports.add(node.module.split(".")[0])
    return imports


def test_framework_source_imports_only_stdlib_and_relative_modules() -> None:
    allowed = set(sys.stdlib_module_names)
    forbidden = {
        "pentest_agent", "agent", "events", "task_mgr", "llm", "config", "ext",
        "agent_ext", "langchain", "langgraph", "pyro5", "Pyro5", "sqlalchemy", "pydantic",
        "fastapi", "strawberry", "serpent", "openai", "backend", "src",
    }
    # 整个 agent_core 包（含 t2 内核模块与 t3 自包含 agent_core.container）只允许
    # Python 标准库与包内相对导入；不得引用旧顶层包或产品/第三方执行依赖。
    paths = sorted(AGENT_CORE_DIR.rglob("*.py"))
    assert len(paths) >= 16
    checked = 0
    for path in paths:
        if "__pycache__" in path.parts:
            continue
        checked += 1
        imports = _top_level_imports(path)
        assert not (imports & forbidden), f"{path.relative_to(AGENT_CORE_DIR)} 导入了禁用模块: {sorted(imports & forbidden)}"
        unexpected = imports - allowed - {"agent_core"}
        assert not unexpected, f"{path.relative_to(AGENT_CORE_DIR)} 导入了非标准库/非包内模块: {sorted(unexpected)}"
    assert checked >= 16


def test_import_in_python_without_site_packages_or_product_path() -> None:
    env = {"PATH": os.environ.get("PATH", ""), "PYTHONPATH": str(NEW_DIR)}
    code = (
        "import sys; import agent_core; "
        "assert agent_core.__version__ == '0.2.10'; "
        "assert 'pentest_agent' not in sys.modules; "
        "assert 'langchain' not in sys.modules and 'langgraph' not in sys.modules; "
        "assert 'events' not in sys.modules and 'agent' not in sys.modules; "
        "assert 'task_mgr' not in sys.modules and 'llm' not in sys.modules; "
        "assert 'pyro5' not in sys.modules; "
        "from agent_core.container import TaskContainer, CallScope, NetworkPolicy; "
        "assert TaskContainer and CallScope and NetworkPolicy; "
        "assert 'container' not in sys.modules; "
        "print('AGENT_CORE_IMPORT_OK')"
    )
    completed = subprocess.run([sys.executable, "-S", "-c", code], env=env, capture_output=True, text=True,
                               cwd=NEW_DIR, check=False)
    assert completed.returncode == 0, completed.stderr
    assert "AGENT_CORE_IMPORT_OK" in completed.stdout


def test_public_surface_has_contract_ports() -> None:
    for name in (
        "TaskStore", "TaskTransaction", "TaskStoreBackend", "TransactionalTaskStore", "InMemoryTaskStoreBackend",
        "FileTaskStoreBackend", "EventRegistry", "EventContract", "NotificationBus", "EventMessageProjector",
        "EventPublicProjector", "HostPolicy", "PolicyEngine", "PolicyCommitter", "ObligationLedger",
        "HostPlugin", "HostServices", "PluginNode", "DeterministicPluginRunner", "ModelPort", "ToolPort",
        "ContextPort", "NodeSession", "RuntimeNodeSession", "GuardedToolPort", "recover_task",
        "ContentRef", "ClaimLease", "WriteFence", "EventDraft", "CommittedEvent", "TaskSnapshot", "TaskView",
        "TaskQueueView", "TaskQueueEntry", "TaskQueueRecord", "ClaimNextResult", "derive_task_status",
        "AuxiliaryModelCaller", "ModelCallSite", "CompressionKernel", "ContextBudget",
        "ContextSourceProvider", "ContextSourceConsumer", "PluginContextPort", "PluginToolCatalog",
        "SkillLoader", "SkillRegistry", "SkillIndexEntry", "skill_catalog_contribution",
        "ObligationProofBinding", "NodeFrontierReport", "ToolObservation", "ToolObservationContext",
        "TaskDriver", "ArrangementLoop", "TaskDriverPorts", "ClaimNotification",
        "PublicEventContract", "PublicEventDraft", "PublicProjectionContext", "INTERNAL_ONLY",
        "DEFAULT_PUBLIC_EVENT_MAPPINGS", "default_canonical_public_mapper", "default_business_write_mapper",
        "MessageProjection", "CompressionOverlay", "OpaqueCursorCodec", "encode_opaque_cursor",
        "decode_opaque_cursor", "ModelTimelineItem", "ModelTimelinePage", "ModelRequestDetail",
        "ModelRequestDetailPage", "project_model_timeline", "project_model_request_detail",
        "load_model_timeline", "load_model_request_details",
    ):
        assert hasattr(agent_core, name), f"公开面缺少 {name}"
