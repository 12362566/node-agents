"""容器集成测试：显式指定工具环境，同时覆盖系统用户和非 root 命名空间。"""
from __future__ import annotations

import os
import asyncio
import shutil
from pathlib import Path
from typing import Any, cast
import uuid

import pytest

from agent.agent import Agent
from agent.arrange.auto_node.main import AutoNode
from agent.nodes.nodes import Node, NodeContract
from agent.plugin.types import Plugin
from container.agent.server.caller_check import CallerCheck
from container.agent.server.task_server import TaskServer
from container.container import Container
from container.types import ContainerConfig, DirectoryMount
from config import Config
from llm.tools.base import PythonScriptTool
from llm.tools.registry import ToolRegistry

ARCHIVE = os.environ.get("AGENT_CONTAINER_ROOTFS")

pytestmark = [
    pytest.mark.skipif(not ARCHIVE, reason="没有设置 AGENT_CONTAINER_ROOTFS"),
]


class EchoPlugin(Plugin):
    docs = "调用 client.plugin('EchoPlugin').submit(task_id, value) 回显数据。"

    def submit(self, task_id: str, value: str) -> dict[str, str]:
        return {"task_id": task_id, "value": value}


class AgentNode(Node):
    contract = NodeContract("使用插件", (), "结果", (), "返回结果")
    plugins = [EchoPlugin]
    prompt = "使用插件"


class FakeLLM:
    def chat(self, messages: Any, tools: Any = (), task_id: Any = None, node_id: Any = None) -> Any:
        raise RuntimeError("初始化测试不调用模型")


def test_container_runs_echo_python_and_script_tool() -> None:
    assert ARCHIVE is not None
    container = Container(
        str(uuid.uuid4()),
        ContainerConfig(user_name="", rootfs_archive=ARCHIVE, network=True),
    )
    try:
        container.start("")
        assert container.started and container.alive()
        echo = container.run(["/bin/echo", "hello"])
        assert echo.success and echo.stdout == "hello\n"
        python = container.run_python("print('py-ok')")
        assert python.success and python.stdout == "py-ok\n"
        limits = container.run(["python3", "-c", "import resource; print(resource.getrlimit(resource.RLIMIT_NPROC)); print(resource.getrlimit(resource.RLIMIT_AS))"])
        assert limits.success
        assert "(128, 128)" in limits.stdout and "(2147483648, 2147483648)" in limits.stdout
        tool = PythonScriptTool(container)
        result = asyncio.run(tool(code="print(6 * 7)"))
        assert result["success"] and result["stdout"] == "42\n"
    finally:
        container.stop()
    assert container.started is False
    assert container.user.uid is None


def test_agent_initializes_server_container_and_mount(tmp_path: Path) -> None:
    assert ARCHIVE is not None
    agent = Agent(
        llm=FakeLLM(),  # type: ignore[arg-type]
        tools=ToolRegistry(),
        first_node=AgentNode,
        save_dir=tmp_path,
        config=Config(),
        plugins=[EchoPlugin],
        container_config=ContainerConfig(user_name="", rootfs_archive=ARCHIVE, network=True),
    )
    events: list[Any] = []
    agent.bus.subscribe(lambda event: events.append(event), None)
    agent.initialize()
    try:
        assert agent.task is not None and agent.task.container.started
        assert agent.server is not None and agent.mount is not None
        arrangement = agent.arrangement
        assert isinstance(arrangement, AutoNode)
        record = arrangement.start_node(AgentNode)
        assert agent.mount.mounted == [EchoPlugin]
        node = agent.task.nodes[record.node_id]
        assert node.mount is agent.mount
        names = {event.type.name for event in events}
        assert "container.started" in names and "plugin.mounted" in names
    finally:
        agent._shutdown_runtime()
    assert agent.task is not None and agent.task.container.started is False


def test_skill_mount_is_readonly_and_visible() -> None:
    assert ARCHIVE is not None
    source = Path("/var/tmp") / f"agent-skill-{uuid.uuid4().hex}"
    source.mkdir(mode=0o755)
    (source / "data.txt").write_text("skill-data", encoding="utf-8")
    container = Container(str(uuid.uuid4()), ContainerConfig(user_name="", rootfs_archive=ARCHIVE, network=True))
    try:
        container.start("")
        container.set_skill_mounts((DirectoryMount(source, "/skills/demo", True),))
        assert container.resident is not None
        result = container.run(["python3", "-c", "print(open('/skills/demo/data.txt').read())"])
        assert result.success and result.stdout == "skill-data\n"
    finally:
        container.stop()
        shutil.rmtree(source, ignore_errors=True)
    assert container.user.uid is None


def test_plugin_call_through_proxy_and_caller_check() -> None:
    assert ARCHIVE is not None
    task_id = str(uuid.uuid4())
    caller_check = CallerCheck(set(), None)
    server = TaskServer(task_id, caller_check)
    server.register(EchoPlugin(), "EchoPlugin")
    server.start()
    container = Container(task_id, ContainerConfig(user_name="", rootfs_archive=ARCHIVE, network=True))
    try:
        container.start(
            server.location,
            caller_check=caller_check,
            server_socket=server.socket_path,
        )
        code = """
from container.agent.client.proxy import get_client
print(get_client().plugin("EchoPlugin").submit("task-1", "hello"))
"""
        result = container.run_python(code)
        assert result.success, result.stderr + result.error
        assert result.stdout.strip() == "{'task_id': 'task-1', 'value': 'hello'}"
        assert caller_check.allowed_uid == (container.uid if os.geteuid() == 0 else os.geteuid())
        assert container.proxy_process is not None
        assert caller_check.allowed_pids == {container.proxy_process.pid}
    finally:
        container.stop()
        server.close()
    assert container.user.uid is None
