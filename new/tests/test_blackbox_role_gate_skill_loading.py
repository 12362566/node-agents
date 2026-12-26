"""角色、门控与技能：目录加载、登记、保护与合并。"""
from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

import pytest

from agent.arrange.gate_conditions import GateManager, GateRegistry
from agent.arrange.gates import GateCondition, GateSource, GateWatch, SourceKind, event
from agent.arrange.auto_node.gate_loader import GateLoader
from agent.role.base import Role
from agent.role.loader import RoleLoader
from agent.role.registry import RoleRegistry
from agent.skills.loader import SkillLoader
from agent.skills.registry import SkillRegistry, SystemSkillProtectedError
from agent.skills.types import Skill, SkillKind
from events import Event, EventBus, EventTypes, Verdict


def _write_role(base: Path, name: str, body: str) -> Path:
    base.mkdir(parents=True, exist_ok=True)
    path = base / f"{name}.py"
    path.write_text("from agent.role.base import Role\n\n\n" + body, encoding="utf-8")
    return path


def _write_gate(base: Path, name: str, body: str) -> Path:
    base.mkdir(parents=True, exist_ok=True)
    path = base / f"{name}.py"
    path.write_text(body, encoding="utf-8")
    return path


def _write_skill(base: Path, name: str, description: str | None = "说明", extra: str = "") -> Path:
    base.mkdir(parents=True, exist_ok=True)
    directory = base / name
    directory.mkdir()
    described = "" if description is None else f"description: {description}\n"
    text = "---\nname: " + name + "\n" + described + extra + "---\n\n# 标题\n\n技能做法\n"
    (directory / "SKILL.md").write_text(text, encoding="utf-8")
    return directory


def test_role_loader_registers_named_role_and_reports_failures(tmp_path: Path) -> None:
    base = tmp_path / "roles"
    _write_role(base, "reviewer", "class reviewer(Role):\n    prompt = '审查'\n")
    _write_role(base, "broken", "class other(Role):\n    prompt = '错名'\n")
    _write_role(base, "plugin_role", "class missing_plugin:\n    pass\n\n\nclass plugin_role(Role):\n    plugins = [missing_plugin]\n")
    registry = RoleRegistry(lambda plugin_cls: False)
    loader = RoleLoader(registry, base)
    names = loader.load_all()
    assert names == ["reviewer"]
    assert registry.get("reviewer").prompt == "审查"
    assert len(loader.errors) == 2
    with pytest.raises(FileNotFoundError):
        loader.load("missing")
    with pytest.raises(ValueError, match="broken"):
        loader.load("broken")


def test_role_loader_missing_directory_is_empty(tmp_path: Path) -> None:
    loader = RoleLoader(RoleRegistry(lambda plugin_cls: True), tmp_path / "absent")
    assert loader.load_all() == []


GATE_BODY = """from agent.arrange.gates import GateCondition, GateSource, GateWatch, event
from events import EventTypes


class ScopeGate(GateCondition):
    def watch(self) -> list[GateWatch]:
        return [event(EventTypes.NODE_FINISHED)]

    def check(self, source: GateSource) -> bool:
        return True

    def reason(self, source: GateSource) -> str:
        return "示例原因"

    def prompt(self, source: GateSource) -> str:
        return "示例提示"
"""


def test_gate_loader_registers_conditions_and_reports_failures(tmp_path: Path) -> None:
    base = tmp_path / "gates"
    _write_gate(base, "scope", GATE_BODY)
    _write_gate(base, "empty", "value = 1\n")
    registry = GateRegistry()
    loader = GateLoader(registry, base)
    conditions = loader.load_all()
    assert [type(condition).__name__ for condition in conditions] == ["ScopeGate"]
    assert registry.names() == ["ScopeGate"]
    assert len(loader.errors) == 1
    source = GateSource(SourceKind.EVENT, EventTypes.NODE_FINISHED, uuid4(), uuid4(), {}, datetime.now(UTC))
    assert [type(condition).__name__ for condition in registry.matching(source)] == ["ScopeGate"]


def test_gate_loader_missing_directory_is_empty(tmp_path: Path) -> None:
    loader = GateLoader(GateRegistry(), tmp_path / "absent")
    assert loader.load_all() == []


def test_gate_manager_publishes_notices_and_merges_waiter_verdicts() -> None:
    condition = GateRegistry()
    condition.register(_SampleGate())
    bus = EventBus()

    def waiter(event_object: Event) -> Verdict:
        return Verdict.PAUSE

    bus.subscribe(waiter, EventTypes.GATE_TRIGGERED, wait=True)
    source = GateSource(SourceKind.EVENT, EventTypes.NODE_FINISHED, uuid4(), uuid4(), {}, datetime.now(UTC))
    evaluation = GateManager(condition, bus).evaluate(source)
    assert len(evaluation.notices) == 1 and evaluation.notices[0].reason == "示例原因"
    assert evaluation.verdict is Verdict.PAUSE
    assert bus.errors == []
    quiet = GateManager(condition, EventBus()).evaluate(source)
    assert quiet.verdict is Verdict.CONTINUE


def _SampleGate() -> GateCondition:
    class Sample(GateCondition):
        def watch(self) -> list[GateWatch]:
            return [event(EventTypes.NODE_FINISHED)]

        def check(self, source: GateSource) -> bool:
            return True

        def reason(self, source: GateSource) -> str:
            return "示例原因"

        def prompt(self, source: GateSource) -> str:
            return "示例提示"

    return Sample()


def test_skill_loader_reads_front_matter_and_body(tmp_path: Path) -> None:
    system_dir = tmp_path / "system"
    user_dir = tmp_path / "user"
    _write_skill(system_dir, "sys", "系统技能", "custom: value\n")
    _write_skill(user_dir, "alpha", "用户技能")
    registry = SkillRegistry()
    loader = SkillLoader(registry, system_dir, user_dir)
    skills = loader.load_all()
    assert sorted(skill.name for skill in skills) == ["alpha", "sys"]
    alpha = registry.get("alpha")
    assert alpha.kind is SkillKind.USER and alpha.enabled is True
    assert alpha.description == "用户技能" and alpha.instructions == "# 标题\n\n技能做法"
    assert registry.get("sys").metadata == {"custom": "value"}


def test_skill_loader_reports_bad_names_and_missing_description(tmp_path: Path) -> None:
    base = tmp_path / "user"
    _write_skill(base, "alpha", None)
    (base / "beta").mkdir()
    (base / "beta" / "SKILL.md").write_text("---\nname: Gamma\ndescription: x\n---\n\n正文\n", encoding="utf-8")
    loader = SkillLoader(SkillRegistry(), tmp_path / "absent", base)
    assert loader.load_all() == []
    assert len(loader.errors) == 2


def test_skill_registry_protects_system_and_resolves_order(tmp_path: Path) -> None:
    registry = SkillRegistry()
    system = Skill("sys", "系统", "方法", tmp_path / "sys", SkillKind.SYSTEM)
    beta = Skill("beta", "乙", "乙做法", tmp_path / "beta", SkillKind.USER)
    alpha = Skill("alpha", "甲", "甲做法", tmp_path / "alpha", SkillKind.USER)
    for skill in (system, beta, alpha):
        registry.register(skill)
    assert registry.names() == ["alpha", "beta", "sys"]
    with pytest.raises(SystemSkillProtectedError):
        registry.disable("sys")
    with pytest.raises(SystemSkillProtectedError):
        registry.remove("sys")
    registry.disable("beta")
    resolved = registry.resolve(["beta", "alpha"], ["alpha"])
    assert [skill.name for skill in resolved] == ["alpha", "sys"]
    with pytest.raises(KeyError, match="gamma"):
        registry.resolve(["gamma"])
    mounts = registry.mounts_for(resolved)
    assert mounts[0].target == "/skills/alpha" and mounts[0].readonly is True
    registry.remove("beta")
    assert registry.names() == ["alpha", "sys"]

