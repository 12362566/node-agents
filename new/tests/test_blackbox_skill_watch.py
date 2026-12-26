"""原生文件事件发布条件；不以睡眠时间推测监听成功。"""
from __future__ import annotations

import asyncio
import threading
from pathlib import Path
from typing import Any, cast

import pytest

from agent.agent import Agent
from agent.nodes.nodes import Node, NodeContract
from agent.resources import AgentResources
from agent.skills.registry import SkillRegistry
from agent.skills.runtime import SkillRuntime
from llm.llm import LLMClient
from llm.reply import Reply
from llm.tools.registry import ToolRegistry


def package(root: Path, name: str = "report", body: str = "REPORT-V1") -> Path:
    path = root / name
    path.mkdir(parents=True, exist_ok=True)
    (path / "SKILL.md").write_text(f"---\nname: {name}\ndescription: describe-{name}\n---\n{body}")
    return path


def test_live_events(tmp_path: Path) -> None:
    root = tmp_path / "user"
    root.mkdir()
    reg = SkillRegistry()
    rt = SkillRuntime(reg, tmp_path / "store", user=root)
    rt.start()
    try:
        rt.start()
        d = package(root)
        with reg.changed:
            assert reg.changed.wait_for(lambda: reg.names() == ["report"], timeout=6)
        (d / "SKILL.md").write_text("bad")
        with reg.changed:
            assert reg.changed.wait_for(lambda: d in rt.errors, timeout=6)
            assert reg.get("report").instructions == "REPORT-V1"
        (d / "tmp").write_text("---\nname: report\ndescription: updated\n---\nNEW")
        (d / "tmp").replace(d / "SKILL.md")
        with reg.changed:
            assert reg.changed.wait_for(lambda: reg.get("report").instructions == "NEW", timeout=6)
            assert not rt.errors
        root.rename(tmp_path / "old")
        package(root, body="REPLACED")
        with reg.changed:
            assert reg.changed.wait_for(lambda: reg.get("report").instructions == "REPLACED", timeout=6)
        (root / "report" / "SKILL.md").unlink()
        with reg.changed:
            assert reg.changed.wait_for(lambda: not reg.names(), timeout=6)
    finally:
        rt.stop()
    assert not any(t.name.startswith("skill-watch-") for t in threading.enumerate())


def test_single_root_and_restart(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root = tmp_path / "late"
    reg = SkillRegistry()
    package(tmp_path, "outsider")
    monkeypatch.chdir(tmp_path)
    rt = SkillRuntime(reg, tmp_path / "store", user=root)
    rt.start()
    try:
        package(root)
        with reg.changed:
            assert reg.changed.wait_for(lambda: reg.names() == ["report"], timeout=6)
    finally:
        rt.stop()
    package(root, body="AFTER")
    rt.start()
    try:
        assert reg.get("report").instructions == "AFTER"
    finally:
        rt.stop()


class Worker(Node):
    prompt = "工作"
    contract = NodeContract("工作", ("input",), "结果", (), "完成")


class Offline:
    def chat(self, messages: Any, *args: Any, **kwargs: Any) -> Reply:
        return Reply(content="完成")


@pytest.mark.parametrize("watch", [True, False])
async def test_driver_gap(tmp_path: Path, watch: bool) -> None:
    root = tmp_path / "user"
    root.mkdir()
    app = Agent(llm=cast(LLMClient, Offline()), tools=ToolRegistry(), first_node=Worker, save_dir=tmp_path,
                resources=AgentResources(user_skills_dir=root, watch_skills=watch))
    app.initialize()
    package(root)
    await app.async_run("任务")
    assert app.skill_registry is not None
    assert app.skill_registry.names() == (["report"] if watch else [])
    assert not any(t.name.startswith("skill-watch-") for t in threading.enumerate())


async def test_cancel_while_starting(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    app = Agent(llm=cast(LLMClient, Offline()), tools=ToolRegistry(), first_node=Worker, save_dir=tmp_path,
                resources=AgentResources(user_skills_dir=tmp_path / "user"))
    app.initialize()
    assert app.skill_runtime is not None
    entered, release = asyncio.Event(), threading.Event()
    loop = asyncio.get_running_loop()
    order = []

    def start() -> None:
        loop.call_soon_threadsafe(entered.set)
        assert release.wait(5)
        order.append("started")

    monkeypatch.setattr(app.skill_runtime, "start", start)
    monkeypatch.setattr(app.skill_runtime, "stop", lambda: order.append("stopped"))
    driver = asyncio.create_task(app.async_run("任务"))
    await asyncio.wait_for(entered.wait(), 5)
    driver.cancel()
    loop.call_soon(release.set)
    with pytest.raises(asyncio.CancelledError):
        await driver
    assert order == ["started", "stopped"]


def test_missing_parent_fails_closed(tmp_path: Path) -> None:
    rt = SkillRuntime(SkillRegistry(), tmp_path / "store", user=tmp_path / "missing" / "user")
    with pytest.raises(RuntimeError, match="监听失败"):
        rt.start()
    assert rt.watcher is None
    assert not any(t.name.startswith("skill-watch-") for t in threading.enumerate())
