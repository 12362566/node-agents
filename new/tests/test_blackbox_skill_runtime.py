"""版本发布必须以整包为单位，不能用宿主正在编辑的目录作为旧版。"""
from __future__ import annotations

from pathlib import Path

import pytest

from agent.skills.registry import SkillRegistry, SystemSkillProtectedError
from agent.skills.runtime import SkillRuntime, SkillSelection


def package(root: Path, name: str = "report", body: str = "REPORT-V1") -> Path:
    path = root / name
    path.mkdir(parents=True, exist_ok=True)
    (path / "SKILL.md").write_text(f"---\nname: {name}\ndescription: describe-{name}\n---\n{body}")
    return path


def test_atomic_versions(tmp_path: Path) -> None:
    src = tmp_path / "user"
    report = package(src)
    code = report / "run.py"
    code.write_text("old")
    registry = SkillRegistry()
    rt = SkillRuntime(registry, tmp_path / "store", user=src)
    rt.refresh()
    selection = SkillSelection(declared=("report",))
    old = rt.acquire(selection)
    assert old.active[0].path != report
    rt.refresh()
    assert rt.acquire(selection).generation == old.generation
    code.write_text("new")
    rt.refresh()
    new = rt.acquire(selection)
    assert old.view_id != new.view_id
    assert (old.active[0].path / "run.py").read_text() == "old"
    assert (new.active[0].path / "run.py").read_text() == "new"
    (report / "SKILL.md").write_text("bad")
    code.write_text("broken")
    rt.refresh()
    assert rt.errors and rt.acquire(selection).view_id == new.view_id
    package(src, body="REPORT-V2")
    (report / "escape").symlink_to(tmp_path)
    rt.refresh()
    assert rt.errors and registry.get("report").instructions == "REPORT-V1"
    (report / "escape").unlink()
    rt.refresh()
    assert not rt.errors and registry.get("report").instructions == "REPORT-V2"


def test_explicit_registration_does_not_override_disabled_user(tmp_path: Path) -> None:
    root = tmp_path / "user"
    folder = package(root)
    registry = SkillRegistry()
    rt = SkillRuntime(registry, tmp_path / "store", user=root)
    rt.refresh()
    original = registry.get("report")
    registry.disable("report")
    (folder / "SKILL.md").unlink()
    rt.refresh()
    registry.register(original)
    assert not registry.get("report").enabled
    registry.enable("report")
    assert registry.get("report").enabled


def test_controls(tmp_path: Path) -> None:
    src = tmp_path / "user"
    system = tmp_path / "system"
    protected = package(system, "system")
    report = package(src)
    package(src, "system", "SHADOW")
    registry = SkillRegistry()
    rt = SkillRuntime(registry, tmp_path / "store", system=system, user=src)
    rt.refresh()
    assert rt.errors and registry.get("system").instructions == "REPORT-V1"
    assert rt.acquire(SkillSelection()).active[0].name == "system"
    with pytest.raises(SystemSkillProtectedError):
        registry.disable("system")
    registry.disable("report")
    package(src, body="edited")
    rt.refresh()
    assert not registry.get("report").enabled
    registry.enable("report")
    selected = SkillSelection(picks=(("report", registry.epoch("report")),), allowed=True)
    assert len(rt.acquire(selected).active) == 2
    (report / "SKILL.md").unlink()
    (protected / "SKILL.md").unlink()
    rt.refresh()
    assert registry.names() == ["system"]
    package(src)
    rt.refresh()
    assert [s.name for s in rt.acquire(selected).active] == ["system"]
    registry.remove("report")
    rt.refresh()
    assert registry.names() == ["system"] and report.is_dir()
    with pytest.raises(ValueError):
        SkillRuntime(SkillRegistry(), src / "store", user=src)
