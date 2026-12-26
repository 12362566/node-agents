from __future__ import annotations

import asyncio
import contextvars
import os
from pathlib import Path
from uuid import uuid4

import pytest

from agent.nodes.nodes import Node, NodeContract
from agent.skills.registry import SkillRegistry
from agent.skills.runtime import SkillRuntime
from container.container import Container
from container.resident import ResidentHandle, ResidentProcess
from container.types import ContainerConfig, DirectoryMount
from llm.reply import Reply, ToolCall
from task_mgr.task import Task
from test_blackbox_skill_context import Chat, Reader, package, pick


def mounts(root: Path, version: str) -> tuple[DirectoryMount, ...]:
    source = root / version
    source.mkdir()
    (source / "version").write_text(version)
    return (DirectoryMount(source, "/skills/report", True),)


def fake(tmp_path, monkeypatch):
    c = Container(str(uuid4()))
    c._started, c.task_dir = True, tmp_path
    c.resident = ResidentProcess(tmp_path, "", None, 0, 0)
    c.resident_handle = ResidentHandle(c.resident.socket_path)
    seen = []

    def intercept(payload, timeout):
        assert str(tmp_path) not in repr(payload)
        seen.append(payload)
        mounts = c.resident._command_mounts(payload)
        return dict(success=True, stdout=",".join(Path(p).name for p, t, _ in mounts if t.startswith("/skills/")))

    monkeypatch.setattr(c.resident_handle, "_request", intercept)
    return c, seen


async def test_host_must_choose_between_live_views(tmp_path, monkeypatch):
    c, _ = fake(tmp_path, monkeypatch)
    task = Task(container=c)
    runtime = SkillRuntime(SkillRegistry(), tmp_path / "versions", system=tmp_path / "sys")
    workers = [Reader(), Reader()]
    for node, body in zip(workers, ("OLD", "NEW")):
        package(tmp_path / "sys", body=body)
        runtime.refresh()
        node.task, node.skill_registry = task, runtime.registry
        await node._skills.prepare()
    try:
        with pytest.raises(ValueError, match="冲突"):
            c.run(["true"])
        with c.bind_skills(()):
            assert c.run(["true"]).stdout == ""
    finally:
        for node in workers:
            node._skills.release()
    assert c.run(["true"]).success


async def test_isolated_calls(tmp_path, monkeypatch):
    c, seen = fake(tmp_path, monkeypatch)
    c.set_skill_mounts(mounts(tmp_path, "static"))
    gate = asyncio.Barrier(2)

    async def run(version):
        with c.bind_skills(mounts(tmp_path, version)):
            await gate.wait()
            result = await asyncio.to_thread(c.run_python, "pass")
            return result.stdout

    assert sorted(await asyncio.gather(run("v1"), run("v2"))) == ["v1", "v2"]
    with pytest.raises(ValueError, match="挂载"):
        c.resident._command_mounts(seen[0])
    with c.bind_skills(()):
        delayed = contextvars.copy_context()
        assert c.run(["true"]).stdout == ""
        other, _ = fake(tmp_path, monkeypatch)
        with pytest.raises(ValueError, match="绑定"):
            other.run_python("pass")
        other.task_id = c.task_id
        other.set_skill_mounts(c.skill_mounts)
        assert other.run_python("pass").stdout == ""
    with c.bind_skills(c.skill_mounts):
        with pytest.raises(ValueError, match="绑定"):
            other.run_python("pass")
    with pytest.raises(ValueError, match="绑定"):
        delayed.run(other.run_python, "pass")
    with pytest.raises(ValueError, match="绑定"):
        delayed.run(c.run_python, "pass")
    assert c.run_python("pass").stdout == "static"


@pytest.mark.skipif(not os.environ.get("AGENT_CONTAINER_ROOTFS"), reason="需要真实容器")
async def test_real_skill_mounts(tmp_path):
    c = Container(str(uuid4()), ContainerConfig(user_name="", rootfs_archive=os.environ["AGENT_CONTAINER_ROOTFS"]))
    gate = asyncio.Barrier(2)

    async def run(version):
        with c.bind_skills(mounts(tmp_path, version)):
            await gate.wait()
            result = await asyncio.to_thread(c.run_python, "print(open('/skills/report/version').read())")
            assert result.success, result
            write = await asyncio.to_thread(c.run, ["touch", "/skills/report/edit"])
            assert not write.success
            return result.stdout.strip()

    try:
        c.start("")
        c.set_skill_mounts(mounts(tmp_path, "static"))
        assert sorted(await asyncio.gather(run("v1"), run("v2"))) == ["v1", "v2"]
        with c.bind_skills(()):
            assert not c.run(["test", "-e", "/skills/report/version"]).success
    finally:
        c.stop()


@pytest.mark.skipif(not os.environ.get("AGENT_CONTAINER_ROOTFS"), reason="需要真实容器")
async def test_two_nodes_pin_body_and_resource_together(tmp_path):
    c = Container(str(uuid4()), ContainerConfig(user_name="", rootfs_archive=os.environ["AGENT_CONTAINER_ROOTFS"]))
    task = Task(container=c)
    runtime = SkillRuntime(SkillRegistry(), tmp_path / "versions", system=tmp_path / "sys", user=tmp_path / "user")
    package(tmp_path / "user", "charts", "CHARTS-TEXT")
    ready, gate = asyncio.Event(), asyncio.Barrier(2)

    class Worker(Node):
        contract = NodeContract("读取", ("input",), "结果", ("load_skill", "read"), "返回内容")

    def reader(version):
        path = package(tmp_path / "sys", body="REPORT-" + version)
        (path / "version").write_text(version)
        runtime.refresh()
        results = []

        async def read():
            if not results:
                ready.set()
                await gate.wait()
            code = "import os;print(open('/skills/report/version').read(), os.path.exists('/skills/charts'))"
            reply = await asyncio.to_thread(c.run_python, code)
            results.append(reply.stdout.strip() if reply.success else str(reply))
            return "已读取"

        worker = Worker(tools=[read])
        worker.skill_registry, worker.task = runtime.registry, task
        worker.llm = Chat(Reply(tool_calls=(pick(), ToolCall("first", "read"))),
                          Reply(tool_calls=(ToolCall("next", "read"),)), Reply(content="done"))
        return worker, results

    try:
        c.start("")
        old, old_results = reader("v1")
        async with asyncio.timeout(20), asyncio.TaskGroup() as group:
            group.create_task(old.run("开始"))
            await ready.wait()
            new, new_results = reader("v2")
            group.create_task(new.run("开始"))
        assert old_results == ["v1 False", "v2 True"]
        assert new_results == ["v2 False", "v2 True"]
        assert "REPORT-v1" in old.llm.calls[0][0] and "REPORT-v2" in new.llm.calls[0][0]
        assert "REPORT-v2" in old.llm.calls[1][0]
    finally:
        c.stop()
