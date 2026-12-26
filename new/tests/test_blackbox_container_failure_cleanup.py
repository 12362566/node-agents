"""容器失败清理：rootfs 缺失、用户创建失败、代理退出、启动中途异常与启动后代理死亡。"""
from __future__ import annotations

import asyncio
import os
import shutil
import subprocess
import time
import uuid
from pathlib import Path
from typing import Any, cast

import pytest

from agent.agent import Agent
from agent.nodes.nodes import Node, NodeContract
from agent.plugin.types import Plugin
from config import Config
from container.container import Container
from container.errors import ContainerStartError, ContainerUnavailableError
from container.types import ContainerConfig
from llm.llm import LLMClient
from llm.tools.base import PythonScriptTool
from llm.tools.registry import ToolRegistry

ARCHIVE = os.environ.get("AGENT_CONTAINER_ROOTFS")

pytestmark = [
    pytest.mark.skipif(os.geteuid() != 0, reason="容器与专用用户需要 root"),
    pytest.mark.skipif(not ARCHIVE, reason="没有设置 AGENT_CONTAINER_ROOTFS"),
]


class EchoPlugin(Plugin):
    docs = "恢复验证用插件"

    def ping(self, value: str) -> str:
        return value


class Worker(Node):
    contract = NodeContract("处理当前输入", ("input",), "答复", (), "返回答复")
    plugins = [EchoPlugin]
    prompt = "失败清理验证"


class FakeLLM:
    def chat(self, messages: Any, tools: Any = (), task_id: Any = None, node_id: Any = None) -> Any:
        raise RuntimeError("失败清理测试不调用模型")


def _user_name(task_id: str) -> str:
    return "agent-" + task_id.replace("-", "")[:12]


def _user_exists(name: str) -> bool:
    return subprocess.run(["getent", "passwd", name], capture_output=True, text=True).returncode == 0


def _task_dirs(task_id: str, base_dir: str = "/var/tmp") -> list[Path]:
    return sorted(Path(base_dir).glob(f"agent-{task_id}-*"))


def _server_dirs(task_id: str) -> list[Path]:
    return sorted(Path("/tmp").glob(f"task-{task_id[:8]}-*"))


def _assert_container_clean(container: Container, task_id: str, *, check_user: bool = True) -> None:
    """失败后容器、目录、专用用户与进程都不留残留。"""
    assert container.started is False
    assert container.uid is None
    assert container.alive() is False
    assert container.proxy_process is None
    assert container.resident_handle is None
    assert container.process_ids == []
    assert container.task_dir is None
    assert container.rootfs is None
    assert container.workspace is None
    assert container.resident is None
    assert _task_dirs(task_id, container.config.base_dir) == []
    if check_user:
        assert _user_exists(_user_name(task_id)) is False


def _make_config(archive: str | None = None) -> ContainerConfig:
    return ContainerConfig(user_name="", rootfs_archive=archive if archive is not None else cast(str, ARCHIVE), network=True)


def test_missing_rootfs_archive_cleans_everything() -> None:
    task_id = str(uuid.uuid4())
    missing = f"/var/tmp/agent-missing-rootfs-{uuid.uuid4().hex}.tar.gz"
    container = Container(task_id, _make_config(missing))
    with pytest.raises(ContainerUnavailableError, match="压缩包"):
        container.start("")
    _assert_container_clean(container, task_id)
    assert not Path(missing).exists()
    container.stop()
    _assert_container_clean(container, task_id)


def test_user_creation_failure_cleans_everything() -> None:
    task_id = str(uuid.uuid4())
    name = _user_name(task_id)
    assert _user_exists(name) is False
    subprocess.run(["useradd", "--no-create-home", "--shell", "/usr/sbin/nologin", "--user-group", name], check=True, capture_output=True, text=True)
    container = Container(task_id, _make_config())
    try:
        with pytest.raises(ContainerUnavailableError, match="创建专用用户失败"):
            container.start("")
        # 失败发生在创建本任务用户之前，清理不能误删已存在的同名用户；测试最后自行删除它。
        _assert_container_clean(container, task_id, check_user=False)
    finally:
        subprocess.run(["userdel", name], capture_output=True, text=True, check=False)
    assert _user_exists(name) is False


def test_corrupt_rootfs_archive_removes_partial_extraction() -> None:
    task_id = str(uuid.uuid4())
    archive = Path(f"/var/tmp/agent-corrupt-rootfs-{uuid.uuid4().hex}.tar.gz")
    archive.write_text("这不是一个 tar 压缩包", encoding="utf-8")
    container = Container(task_id, _make_config(str(archive)))
    try:
        with pytest.raises(ContainerUnavailableError, match="解压失败"):
            container.start("")
        _assert_container_clean(container, task_id)
    finally:
        archive.unlink(missing_ok=True)


def _broken_proxy_runtime(self: Container, uid: int, gid: int) -> Path:
    """用一个会立即退出的 proxy_runner 替换正常代理运行时。"""
    assert self.task_dir is not None
    proxy_dir = self.task_dir / "proxy"
    proxy_dir.mkdir()
    os.chown(proxy_dir, uid, gid)
    runner = proxy_dir / "proxy_runner.py"
    runner.write_text("raise SystemExit(9)\n", encoding="utf-8")
    os.chmod(runner, 0o644)
    return proxy_dir


def test_proxy_exit_during_start_cleans_everything(monkeypatch: pytest.MonkeyPatch) -> None:
    task_id = str(uuid.uuid4())
    monkeypatch.setattr(Container, "_prepare_proxy_runtime", _broken_proxy_runtime)
    container = Container(task_id, _make_config())
    with pytest.raises(ContainerStartError, match="客户端代理退出"):
        container.start("")
    _assert_container_clean(container, task_id)


def test_mid_start_failure_after_resident_starts_cleans_everything() -> None:
    task_id = str(uuid.uuid4())
    container = Container(task_id, _make_config())
    missing_socket = f"/var/tmp/agent-missing-server-{uuid.uuid4().hex}/s.sock"
    with pytest.raises(FileNotFoundError):
        container.start("", server_socket=missing_socket)
    _assert_container_clean(container, task_id)


def test_agent_startup_failure_closes_server_and_container(tmp_path: Path) -> None:
    missing = f"/var/tmp/agent-missing-rootfs-{uuid.uuid4().hex}.tar.gz"
    agent = Agent(
        llm=cast(LLMClient, FakeLLM()),
        tools=ToolRegistry(),
        first_node=Worker,
        save_dir=tmp_path,
        config=Config(),
        plugins=[EchoPlugin],
        container_config=_make_config(missing),
    )
    with pytest.raises(ContainerUnavailableError, match="压缩包"):
        agent.initialize()
    assert agent.task is not None
    task_id = str(agent.task.task_id)
    container = agent.task.container
    assert container.started is False
    assert agent.server is None
    assert agent.mount is None
    assert _server_dirs(task_id) == []
    _assert_container_clean(container, task_id)
    assert getattr(agent.arrangement, "mount", None) is None


def test_proxy_dies_after_start_and_stop_cleans_everything() -> None:
    task_id = str(uuid.uuid4())
    container = Container(task_id, _make_config())
    container.start("")
    try:
        assert container.started and container.alive()
        process = container.proxy_process
        assert process is not None
        pid = process.pid
        process.kill()
        process.wait(timeout=10)
        deadline = time.monotonic() + 5
        while container.alive() and time.monotonic() < deadline:
            time.sleep(0.02)
        assert container.alive() is False
        assert container.resident is not None and container.resident.socket_path.exists()
        # 代理死亡后插件通道失败即失败，不回退到宿主机执行。
        dead_proxy = container.run_python(
            "from container.agent.client.proxy import get_client\n"
            "print(get_client().plugin('Anything').ping('x'))",
        )
        assert dead_proxy.success is False
        assert "x" not in dead_proxy.stdout
    finally:
        container.stop()
    _assert_container_clean(container, task_id)
    assert not Path(f"/proc/{pid}").exists()
    with pytest.raises(RuntimeError, match="没有启动"):
        asyncio.run(PythonScriptTool(container)(code="print(42)"))
