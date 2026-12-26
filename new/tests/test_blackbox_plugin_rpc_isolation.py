"""多任务插件 RPC 隔离：两个 TaskServer、两个 CallerCheck、两个容器代理互不串任务。"""
from __future__ import annotations

import ast
import os
import subprocess
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import pytest
from Pyro5.api import Proxy

from agent.plugin.types import Plugin
from container.agent.server.caller_check import CallerCheck
from container.agent.server.task_server import TaskServer
from container.container import Container
from container.types import ContainerConfig

ARCHIVE = os.environ.get("AGENT_CONTAINER_ROOTFS")

pytestmark = [
    pytest.mark.skipif(os.geteuid() != 0, reason="容器与专用用户需要 root"),
    pytest.mark.skipif(not ARCHIVE, reason="没有设置 AGENT_CONTAINER_ROOTFS"),
]


class MarkerPlugin(Plugin):
    """同名插件在任务 A/B 各自登记一份，返回各自的标记与调用记录。"""

    def __init__(self, marker: str) -> None:
        self.marker = marker
        self.calls: list[str] = []

    def probe(self, value: str) -> dict[str, str]:
        self.calls.append(value)
        return {"marker": self.marker, "value": value}

    def seen(self) -> list[str]:
        return list(self.calls)


class OnlyAPlugin(Plugin):
    """只登记到任务 A 的插件。"""

    def only_a(self) -> str:
        return "A-only"


class OnlyBPlugin(Plugin):
    """只登记到任务 B 的插件。"""

    def only_b(self) -> str:
        return "B-only"


def _plugin_call(container: Container, plugin: str, method: str, *args: Any) -> Any:
    """经容器的客户端代理调用插件，返回容器内的执行结果。"""
    arguments = ", ".join(repr(argument) for argument in args)
    code = (
        "from container.agent.client.proxy import get_client\n"
        f"print(get_client().plugin({plugin!r}).{method}({arguments}))"
    )
    return container.run_python(code)


def _plugin_value(result: Any) -> Any:
    assert result.success, result.stderr + result.error
    return ast.literal_eval(result.stdout.strip())


def _run_as_task_user(container: Container, script: str) -> subprocess.CompletedProcess[str]:
    """以任务用户的身份在宿主机上运行一段客户端代码（不是代理进程，进程号不被允许）。"""
    assert container.task_dir is not None and container.user.gid is not None
    proxy_dir = Path(container.task_dir) / "proxy"
    return subprocess.run(
        ["/usr/bin/python3", "-c", script],
        cwd=str(proxy_dir),
        env={"PYTHONPATH": str(proxy_dir), "PYTHONUNBUFFERED": "1"},
        user=container.uid,
        group=container.user.gid,
        extra_groups=[],
        capture_output=True,
        text=True,
        timeout=30,
    )


def _proxy_location(container: Container) -> str:
    process = container.proxy_process
    assert process is not None and isinstance(process.args, list)
    location = process.args[3]
    assert isinstance(location, str)
    return location


def _root_call(server: TaskServer, plugin: str, method: str, *args: Any) -> tuple[bool, str]:
    """以宿主机 root 进程直接调用任务服务端，用于触发 CallerCheck 的用户号校验。"""
    try:
        with Proxy(server.uri_for(plugin)) as proxy:
            proxy._pyroTimeout = 5
            result = getattr(proxy, method)(*args)
        return True, repr(result)
    except Exception as error:
        return False, f"{type(error).__name__}: {error}"


def test_two_task_servers_and_proxies_are_isolated() -> None:
    assert ARCHIVE is not None
    config = ContainerConfig(user_name="", rootfs_archive=ARCHIVE, network=True)
    task_ids = [str(uuid.uuid4()), str(uuid.uuid4())]
    checks = [CallerCheck(set(), None), CallerCheck(set(), None)]
    servers = [TaskServer(task_ids[0], checks[0]), TaskServer(task_ids[1], checks[1])]
    marker_a = MarkerPlugin("A")
    marker_b = MarkerPlugin("B")
    servers[0].register(marker_a, "MarkerPlugin")
    servers[0].register(OnlyAPlugin(), "OnlyAPlugin")
    servers[1].register(marker_b, "MarkerPlugin")
    servers[1].register(OnlyBPlugin(), "OnlyBPlugin")
    for server in servers:
        server.start()
    containers = [Container(task_ids[0], config), Container(task_ids[1], config)]
    try:
        for index in (0, 1):
            containers[index].start(
                servers[index].location,
                caller_check=checks[index],
                server_socket=servers[index].socket_path,
            )

        # 两个服务端、两个独立代理、两份互不共享的调用方检查。
        assert servers[0].registered() == ["MarkerPlugin", "OnlyAPlugin"]
        assert servers[1].registered() == ["MarkerPlugin", "OnlyBPlugin"]
        assert checks[0].allowed_uid == containers[0].uid
        assert checks[1].allowed_uid == containers[1].uid
        assert containers[0].uid != containers[1].uid
        assert containers[0].proxy_process is not None and containers[1].proxy_process is not None
        assert containers[0].proxy_process.pid != containers[1].proxy_process.pid
        assert checks[0].allowed_pids == {containers[0].proxy_process.pid}
        assert checks[1].allowed_pids == {containers[1].proxy_process.pid}
        assert containers[0].proxy_socket != containers[1].proxy_socket
        assert _proxy_location(containers[0]) == servers[0].location
        assert _proxy_location(containers[1]) == servers[1].location

        # 同名插件的同名方法：各自返回本任务挂载的实例数据，调用记录也不混。
        first = _plugin_value(_plugin_call(containers[0], "MarkerPlugin", "probe", "a-1"))
        assert first == {"marker": "A", "value": "a-1"}
        second = _plugin_value(_plugin_call(containers[1], "MarkerPlugin", "probe", "b-1"))
        assert second == {"marker": "B", "value": "b-1"}
        _plugin_value(_plugin_call(containers[0], "MarkerPlugin", "probe", "a-2"))
        assert marker_a.calls == ["a-1", "a-2"]
        assert marker_b.calls == ["b-1"]
        seen = _plugin_value(_plugin_call(containers[1], "MarkerPlugin", "seen"))
        assert seen == ["b-1"]

        # 不同插件方法：只能调用本任务服务端登记过的插件。
        assert _plugin_call(containers[0], "OnlyAPlugin", "only_a").stdout.strip() == "A-only"
        assert _plugin_call(containers[1], "OnlyBPlugin", "only_b").stdout.strip() == "B-only"
        cross_a = _plugin_call(containers[0], "OnlyBPlugin", "only_b")
        assert not cross_a.success, cross_a.stdout
        assert "B-only" not in cross_a.stdout
        cross_b = _plugin_call(containers[1], "OnlyAPlugin", "only_a")
        assert not cross_b.success, cross_b.stdout
        assert "A-only" not in cross_b.stdout

        # 清空本任务的允许进程号：容器代理仍以本任务用户运行，但进程号不再被允许。
        proxy_pid_a = containers[0].proxy_process.pid
        checks[0].allowed_pids.discard(proxy_pid_a)
        rejected_a = _plugin_call(containers[0], "MarkerPlugin", "probe", "a-rejected")
        assert not rejected_a.success, rejected_a.stdout
        assert "不属于本任务" in rejected_a.stderr
        still_b = _plugin_value(_plugin_call(containers[1], "MarkerPlugin", "probe", "b-2"))
        assert still_b == {"marker": "B", "value": "b-2"}
        checks[0].allowed_pids.add(proxy_pid_a)
        assert _plugin_value(_plugin_call(containers[0], "MarkerPlugin", "probe", "a-3")) == {
            "marker": "A", "value": "a-3"
        }

        # 同一任务用户号、不同进程号：能连上本任务服务端，但仍须被 CallerCheck 拒绝。
        script = (
            "from client import TaskClient\n"
            f"print(TaskClient({servers[0].location!r}).call('MarkerPlugin', 'probe', 'same-uid'))"
        )
        same_uid = _run_as_task_user(containers[0], script)
        assert same_uid.returncode != 0, same_uid.stdout
        assert "不属于本任务" in same_uid.stderr
        assert "A" not in same_uid.stdout

        # 同一任务用户号调用另一个任务的服务端：连套接字就被任务用户的目录权限挡住。
        script = (
            "from client import TaskClient\n"
            f"print(TaskClient({servers[1].location!r}).call('MarkerPlugin', 'probe', 'cross-task'))"
        )
        cross_task = _run_as_task_user(containers[0], script)
        assert cross_task.returncode != 0, cross_task.stdout
        assert "B" not in cross_task.stdout
        assert "Permission" in cross_task.stderr or "denied" in cross_task.stderr.lower()

        # root 进程能连上两个服务端，但两个 CallerCheck 都按自己的任务拒绝它。
        allowed, message = _root_call(servers[0], "MarkerPlugin", "probe", "root-a")
        assert not allowed and "不属于本任务" in message
        allowed, message = _root_call(servers[1], "MarkerPlugin", "probe", "root-b")
        assert not allowed and "不属于本任务" in message

        # 只放宽任务 B 的检查：B 的包装方法放行 root，A 的包装方法仍拒绝。
        original_pids = set(checks[1].allowed_pids)
        original_uid = checks[1].allowed_uid
        checks[1].allowed_uid = None
        checks[1].allow_pid(os.getpid())
        allowed, message = _root_call(servers[1], "MarkerPlugin", "probe", "root-allowed")
        assert allowed and "'B'" in message, message
        allowed, message = _root_call(servers[0], "MarkerPlugin", "probe", "root-still-denied")
        assert not allowed and "不属于本任务" in message
        checks[1].allowed_pids = original_pids
        checks[1].allowed_uid = original_uid
        allowed, message = _root_call(servers[1], "MarkerPlugin", "probe", "root-denied-again")
        assert not allowed and "不属于本任务" in message
        assert marker_b.calls == ["b-1", "b-2", "root-allowed"]

        # 取消任务 A 的登记不影响任务 B；重新登记 A 使用新实例，B 仍返回自己的标记。
        servers[0].unregister("MarkerPlugin")
        assert servers[0].registered() == ["OnlyAPlugin"]
        missing = _plugin_call(containers[0], "MarkerPlugin", "probe", "a-missing")
        assert not missing.success, missing.stdout
        assert "A" not in missing.stdout
        assert _plugin_value(_plugin_call(containers[1], "MarkerPlugin", "probe", "b-3")) == {
            "marker": "B", "value": "b-3"
        }
        replacement = MarkerPlugin("A2")
        servers[0].register(replacement, "MarkerPlugin")
        assert _plugin_value(_plugin_call(containers[0], "MarkerPlugin", "probe", "a-4")) == {
            "marker": "A2", "value": "a-4"
        }
        assert _plugin_value(_plugin_call(containers[1], "MarkerPlugin", "probe", "b-4")) == {
            "marker": "B", "value": "b-4"
        }
        assert replacement.calls == ["a-4"]
        assert marker_b.calls == ["b-1", "b-2", "root-allowed", "b-3", "b-4"]

        # 两条任务链路并发调用：各自的包装方法仍只返回本任务实例的数据。
        def hammer(container: Container, tag: str) -> list[dict[str, str]]:
            return [
                _plugin_value(_plugin_call(container, "MarkerPlugin", "probe", f"{tag}-{index}"))
                for index in range(3)
            ]

        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = [pool.submit(hammer, containers[index], f"c{chr(65 + index)}") for index in (0, 1)]
            results = [future.result() for future in futures]
        assert all(item["marker"] == "A2" for item in results[0])
        assert all(item["marker"] == "B" for item in results[1])
        assert [item["value"] for item in results[0]] == [f"cA-{index}" for index in range(3)]
        assert [item["value"] for item in results[1]] == [f"cB-{index}" for index in range(3)]
        assert replacement.calls[-3:] == [f"cA-{index}" for index in range(3)]
        assert marker_b.calls[-3:] == [f"cB-{index}" for index in range(3)]
    finally:
        for container in containers:
            container.stop()
        for server in servers:
            server.close()
    for container in containers:
        assert container.started is False and container.uid is None
