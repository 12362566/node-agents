"""容器内核逐调用隔离测试：真实 bwrap、非 root user namespace 与不透明工作区句柄。"""
from __future__ import annotations

import asyncio
import http.server
import json
import os
import shutil
import tarfile
import threading
import time
from pathlib import Path
from typing import Any

import pytest

from agent_core.container import (
    CallScope,
    CaptureRequest,
    DirectoryMount,
    DirectoryWorkspaceHandle,
    NetworkPolicy,
    ResourceLimits,
    RuntimePolicy,
    TaskContainer,
    ToolboxRef,
)
from agent_core.container import ContainerNotStartedError, ContainerPolicyError, ContainerUnavailableError

ROOT = Path(__file__).resolve().parents[2]
ARCHIVE = Path(os.environ.get("AGENT_CONTAINER_ROOTFS") or (ROOT / "new" / "toolbox" / "agent-rootfs.tar.gz"))

pytestmark = pytest.mark.skipif(
    not (shutil.which("bwrap") and ARCHIVE.is_file()),
    reason="需要真实 bwrap 与 toolbox rootfs",
)

PYTHON = "/usr/bin/python3"
ENV_NAMES = ("PATH", "HOME", "USER", "LANG", "PWD")


def _limits(**overrides: Any) -> ResourceLimits:
    values: dict[str, Any] = dict(
        max_processes=64, memory_limit=256 * 1024 * 1024, core_limit=0,
        timeout=10.0, output_limit=200_000,
    )
    values.update(overrides)
    return ResourceLimits(**values)


def _scope(task_id: str, workspace: Any, *, network: NetworkPolicy = NetworkPolicy.NONE,
           limits: ResourceLimits | None = None, layers: tuple[DirectoryMount, ...] = (),
           pty: bool = False, env_allowlist: tuple[str, ...] = ENV_NAMES,
           call_id: str = "call-1", visit: int = 1) -> CallScope:
    return CallScope(
        task_id=task_id, call_id=call_id, node_id="node-1", branch_id="branch-1",
        visit=visit, workspace=workspace, readonly_layers=layers, network=network,
        limits=limits or _limits(), env_allowlist=env_allowlist, pty=pty,
    )


def _py(script: str) -> list[str]:
    return [PYTHON, "-I", "-S", "-c", script]


async def _wait_for_file(path: Path, timeout: float = 3.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if path.exists() and path.stat().st_size > 0:
            return
        await asyncio.sleep(0.02)
    raise AssertionError(f"文件未在限定时间内出现：{path}")


class _HttpHandler(http.server.BaseHTTPRequestHandler):
    marker = b"capture-body-marker"

    def do_GET(self) -> None:  # noqa: N802
        body = self.marker
        self.send_response(200)
        self.send_header("Content-Type", "text/plain")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args: Any) -> None:
        return


def _start_http_server() -> tuple[http.server.ThreadingHTTPServer, int]:
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _HttpHandler)
    port = int(server.server_address[1])
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server, port


async def test_percall_workspaces_private_home_and_symlink_escape(tmp_path: Path) -> None:
    workspace_root = tmp_path / "workspaces"
    (workspace_root / "node-a").mkdir(parents=True)
    (workspace_root / "node-b").mkdir()
    (workspace_root / "node-a" / "a.txt").write_text("AAA", encoding="utf-8")
    (workspace_root / "node-b" / "b.txt").write_text("BBB", encoding="utf-8")
    # 工作区内的符号链接不能把沙箱带到宿主兄弟目录。
    os.symlink(str(workspace_root / "node-b" / "b.txt"), workspace_root / "node-a" / "abs-escape")
    os.symlink("../node-b/b.txt", workspace_root / "node-a" / "rel-escape")
    handle_a = DirectoryWorkspaceHandle(workspace_root, "node-a", handle_id="handle-a")
    handle_b = DirectoryWorkspaceHandle(workspace_root, "node-b", handle_id="handle-b")
    task_id = "task-percall-isolation"
    container = TaskContainer(task_id, runtime_policy=RuntimePolicy(base_dir=str(tmp_path / "tasks")))
    try:
        await container.start(
            rootfs_ref=ToolboxRef(archive=ARCHIVE),
            runtime_policy=RuntimePolicy(base_dir=str(tmp_path / "tasks")),
        )
        sandbox_a = await container.open_call(_scope(task_id, handle_a, call_id="call-a"))
        sandbox_b = await container.open_call(_scope(task_id, handle_b, call_id="call-b"))
        script = """
import os, sys
print('CWD', os.getcwd())
print('A', open('/workspace/a.txt').read())
st = os.stat('/workspace')
print('DEVINO', st.st_dev, st.st_ino)
for path in ('/workspace/abs-escape', '/workspace/rel-escape'):
    try:
        open(path).read()
        print('ESCAPED', path)
    except OSError:
        print('ESCAPE_FAILED', path)
open('/workspace/persist.txt', 'w').write('kept')
open('/home/sandbox/secret.txt', 'w').write('home')
open('/tmp/secret.txt', 'w').write('tmp')
home = [line for line in open('/proc/self/mountinfo') if line.split()[4] == '/home/sandbox']
print('HOME_TMPFS', len(home), home[0].split(' - ', 1)[1].split()[0])
try:
    open('/etc/readonly-probe', 'w').write('x')
    print('READONLY_BROKEN')
except OSError:
    print('READONLY_OK')
"""
        result_a = await sandbox_a.exec(_py(script))
        assert result_a.success, result_a.stderr + result_a.error
        assert "CWD /workspace" in result_a.stdout
        assert "A AAA" in result_a.stdout
        assert "ESCAPED" not in result_a.stdout
        assert "ESCAPE_FAILED /workspace/abs-escape" in result_a.stdout
        assert "ESCAPE_FAILED /workspace/rel-escape" in result_a.stdout
        assert "HOME_TMPFS 1 tmpfs" in result_a.stdout
        assert "READONLY_OK" in result_a.stdout
        identity_a = handle_a.identity()
        assert f"DEVINO {identity_a['device']} {identity_a['inode']}" in result_a.stdout
        assert result_a.extra["workspace_handle"] == "handle-a"
        assert result_a.extra["mount"] == "bwrap_bind_fd"
        assert result_a.extra["home"] == "private_tmpfs"
        assert (workspace_root / "node-a" / "persist.txt").read_text(encoding="utf-8") == "kept"
        # 下一次调用：工作区保留，但 HOME 与 /tmp 是全新的私有 tmpfs。
        second = await sandbox_a.exec(_py("""
import os
print('PERSIST', open('/workspace/persist.txt').read())
print('HOMEFILE', os.path.exists('/home/sandbox/secret.txt'))
print('TMPFILE', os.path.exists('/tmp/secret.txt'))
"""))
        assert second.success, second.stderr + second.error
        assert "PERSIST kept" in second.stdout
        assert "HOMEFILE False" in second.stdout
        assert "TMPFILE False" in second.stdout
        result_b = await sandbox_b.exec(_py("""
import os
print('B', open('/workspace/b.txt').read())
print('HAS_A', os.path.exists('/workspace/a.txt'), os.path.exists('/workspace/persist.txt'))
st=os.stat('/workspace')
print('DEVINO', st.st_dev, st.st_ino)
"""))
        assert result_b.success, result_b.stderr + result_b.error
        assert "B BBB" in result_b.stdout
        assert "HAS_A False False" in result_b.stdout
        identity_b = handle_b.identity()
        assert f"DEVINO {identity_b['device']} {identity_b['inode']}" in result_b.stdout
        assert identity_a["inode"] != identity_b["inode"]
        await sandbox_a.close()
        await sandbox_b.close()
    finally:
        await container.close()


async def test_non_root_user_namespace_limits_env_and_validation(tmp_path: Path) -> None:
    workspace_root = tmp_path / "workspaces"
    (workspace_root / "w" / "sub").mkdir(parents=True)
    handle = DirectoryWorkspaceHandle(workspace_root, "w")
    task_id = "task-userns-limits"
    base_dir = str(tmp_path / "tasks")
    container = TaskContainer(task_id, runtime_policy=RuntimePolicy(base_dir=base_dir))
    host_userns = os.readlink("/proc/self/ns/user")
    os.environ["HOST_SECRET_MARKER"] = "must-not-leak"
    try:
        await container.start(
            rootfs_ref=ToolboxRef(archive=ARCHIVE),
            runtime_policy=RuntimePolicy(base_dir=base_dir),
        )
        limits = _limits(max_processes=64, memory_limit=256 * 1024 * 1024, core_limit=0)
        sandbox = await container.open_call(_scope(task_id, handle, limits=limits))
        script = """
import os, resource, sys
print('UID', os.getuid())
print('NS', os.readlink('/proc/self/ns/user'))
print('NPROC', resource.getrlimit(resource.RLIMIT_NPROC))
print('CORE', resource.getrlimit(resource.RLIMIT_CORE))
print('AS', resource.getrlimit(resource.RLIMIT_AS))
print('ENVVARS', ','.join(sorted(os.environ)))
print('PWD', os.environ.get('PWD'))
print('BROWSER_ENV', os.environ.get('PLAYWRIGHT_BROWSERS_PATH'))
print('TERM', os.environ.get('TERM'))
print('EXE', sys.executable)
print('HOST_SECRET', os.environ.get('HOST_SECRET_MARKER'))
"""
        result = await sandbox.exec(_py(script))
        assert result.success, result.stderr + result.error
        lines = dict(line.split(" ", 1) for line in result.stdout.strip().splitlines())
        assert lines["UID"] == "0"
        assert lines["NS"] != host_userns
        assert lines["NPROC"] == "(64, 64)"
        assert lines["CORE"] == "(0, 0)"
        assert lines["AS"] == f"({256 * 1024 * 1024}, {256 * 1024 * 1024})"
        assert lines["ENVVARS"] == (
            "HOME,LANG,PATH,PLAYWRIGHT_BROWSERS_PATH,PWD,TERM,USER"
        )
        assert lines["PWD"] == "/workspace"
        assert lines["BROWSER_ENV"] == "/home/sandbox/.cache/ms-playwright"
        assert lines["TERM"] == "xterm-256color"
        assert lines["EXE"] == PYTHON
        assert lines["HOST_SECRET"] == "None"
        # 逐次资源限制覆盖在同一任务容器上生效。
        other_limits = _limits(max_processes=32, memory_limit=None)
        other = await container.open_call(_scope(task_id, handle, limits=other_limits, call_id="call-2"))
        second = await other.exec(_py("""
import resource
print(resource.getrlimit(resource.RLIMIT_NPROC), resource.getrlimit(resource.RLIMIT_AS))
"""))
        assert second.success, second.stderr + second.error
        assert second.stdout.startswith("(32, 32) (-1, -1)")
        await other.close()
        # 非法环境变量白名单、非法限制与工作区外 cwd 均 fail-closed。
        with pytest.raises(ContainerPolicyError):
            await container.open_call(_scope(task_id, handle, env_allowlist=("PATH", "HOST_SECRET_MARKER")))
        with pytest.raises(ContainerPolicyError):
            await container.open_call(_scope(task_id, handle, limits=_limits(max_processes=0)))
        with pytest.raises(ValueError):
            await sandbox.exec(_py("print(1)"), cwd="/etc")
        with pytest.raises(ValueError):
            await sandbox.exec([])
        stdin_result = await sandbox.exec(
            _py("import os, sys; print(os.getcwd()); print(os.environ.get('PWD')); print(sys.stdin.read())"),
            cwd="/workspace/sub", input_text="stdin-payload",
        )
        assert stdin_result.success, stdin_result.stderr + stdin_result.error
        assert stdin_result.stdout == "/workspace/sub\n/workspace/sub\nstdin-payload\n"
        await sandbox.close()
    finally:
        os.environ.pop("HOST_SECRET_MARKER", None)
        await container.close()

async def test_workspace_handle_drift_and_invalid_handles_fail_closed(tmp_path: Path) -> None:
    workspace_root = tmp_path / "workspaces"
    (workspace_root / "a").mkdir(parents=True)
    (workspace_root / "b").mkdir()
    (workspace_root / "b" / "b.txt").write_text("BBB", encoding="utf-8")
    handle = DirectoryWorkspaceHandle(workspace_root, "a", handle_id="drift-handle")
    task_id = "task-handle-drift"
    base_dir = str(tmp_path / "tasks")
    container = TaskContainer(task_id, runtime_policy=RuntimePolicy(base_dir=base_dir))
    try:
        await container.start(
            rootfs_ref=ToolboxRef(archive=ARCHIVE),
            runtime_policy=RuntimePolicy(base_dir=base_dir),
        )
        sandbox = await container.open_call(_scope(task_id, handle))
        ok = await sandbox.exec(_py("open('/workspace/before.txt', 'w').write('yes')"))
        assert ok.success, ok.stderr + ok.error
        # 目录被替换成新目录：旧句柄身份漂移，调用必须 fail-closed。
        (workspace_root / "a").rename(workspace_root / "old-a")
        (workspace_root / "a").mkdir()
        with pytest.raises(ContainerUnavailableError):
            await sandbox.exec(_py("open('/workspace/pwn', 'w').write('x')"))
        assert not (workspace_root / "a" / "pwn").exists()
        # 目录被替换成符号链接：逐级 O_NOFOLLOW 拒绝，且不跟随到兄弟目录。
        shutil.rmtree(workspace_root / "a")
        os.symlink(str(workspace_root / "b"), workspace_root / "a")
        with pytest.raises(ContainerUnavailableError):
            await sandbox.exec(_py("open('/workspace/pwn', 'w').write('x')"))
        assert not (workspace_root / "b" / "pwn").exists()
        # 新句柄不可用/身份不符/非目录 FD 均在 open_call 或 exec 前拒绝。
        class RaisingHandle:
            handle_id = "raising"
            def identity(self) -> dict[str, str]:
                return {"device": "1", "inode": "1"}
            def open_fd(self) -> int:
                raise OSError("gone")

        class MismatchHandle:
            handle_id = "mismatch"
            def __init__(self, real: DirectoryWorkspaceHandle):
                self._real = real
            def identity(self) -> dict[str, str]:
                return {"device": self._real.identity()["device"], "inode": "999999999"}
            def open_fd(self) -> int:
                return self._real.open_fd()

        class FileHandle:
            handle_id = "file"
            def __init__(self, path: Path):
                self._path = path
            def identity(self) -> dict[str, str]:
                info = self._path.stat()
                return {"device": str(info.st_dev), "inode": str(info.st_ino)}
            def open_fd(self) -> int:
                return os.open(self._path, os.O_RDONLY | os.O_CLOEXEC)

        for bad in (RaisingHandle(), MismatchHandle(handle), FileHandle(workspace_root / "b" / "b.txt")):
            with pytest.raises(ContainerUnavailableError):
                await container.open_call(_scope(task_id, bad, call_id="bad"))
        # 句柄在 open_call 后失效：exec 也必须再次核对身份并使命令不执行。
        class MutableHandle:
            handle_id = "mutable"
            def __init__(self, real: DirectoryWorkspaceHandle):
                self._real = real
                self.broken = False
            def identity(self) -> dict[str, str]:
                return dict(self._real.identity())
            def open_fd(self) -> int:
                if self.broken:
                    raise OSError("drifted")
                return self._real.open_fd()

        mutable = MutableHandle(DirectoryWorkspaceHandle(workspace_root, "b"))
        sb2 = await container.open_call(_scope(task_id, mutable, call_id="mutable"))
        mutable.broken = True
        with pytest.raises(ContainerUnavailableError):
            await sb2.exec(_py("open('/workspace/pwn', 'w').write('x')"))
        assert not (workspace_root / "b" / "pwn").exists()
        await sb2.close()
        await sandbox.close()
    finally:
        await container.close()


async def test_readonly_layers_and_skill_mounts_are_percall(tmp_path: Path) -> None:
    workspace_root = tmp_path / "workspaces"
    (workspace_root / "w").mkdir(parents=True)
    layer = tmp_path / "layer"
    layer.mkdir()
    (layer / "data.txt").write_text("LAYER-DATA", encoding="utf-8")
    handle = DirectoryWorkspaceHandle(workspace_root, "w")
    task_id = "task-layers"
    base_dir = str(tmp_path / "tasks")
    container = TaskContainer(task_id, runtime_policy=RuntimePolicy(base_dir=base_dir))
    try:
        await container.start(
            rootfs_ref=ToolboxRef(archive=ARCHIVE),
            runtime_policy=RuntimePolicy(base_dir=base_dir),
        )
        mount = DirectoryMount(layer, "/skills/demo", True)
        sandbox = await container.open_call(_scope(task_id, handle, layers=(mount,)))
        script = """
print('READ', open('/skills/demo/data.txt').read())
try:
    open('/skills/demo/data.txt', 'a').write('x')
    print('WRITE_ALLOWED')
except OSError:
    print('WRITE_DENIED')
open('/workspace/ws.txt', 'w').write('ok')
print('WS', open('/workspace/ws.txt').read())
"""
        result = await sandbox.exec(_py(script))
        assert result.success, result.stderr + result.error
        assert "READ LAYER-DATA" in result.stdout
        assert "WRITE_DENIED" in result.stdout
        assert "WRITE_ALLOWED" not in result.stdout
        assert "WS ok" in result.stdout
        # 同一任务容器、没有该挂载的调用看不到技能层。
        plain = await container.open_call(_scope(task_id, handle, call_id="plain"))
        absent = await plain.exec(_py("import os; print(os.path.exists('/skills/demo/data.txt'))"))
        assert absent.success and "False" in absent.stdout
        await plain.close()
        # 非法挂载声明确认 fail-closed。
        for bad_mount in (
            DirectoryMount(layer, "/workspace", True),
            DirectoryMount(layer, "/etc/resolv.conf", True),
            DirectoryMount(layer, "/skills/../escape", True),
            DirectoryMount(layer, "/skills/demo", False),
        ):
            with pytest.raises(ContainerPolicyError):
                await container.open_call(_scope(task_id, handle, layers=(bad_mount,)))
        with pytest.raises(ContainerPolicyError):
            await container.open_call(_scope(task_id, handle, layers=(mount, mount)))
        link = tmp_path / "layer-link"
        os.symlink(str(layer), link)
        with pytest.raises(ContainerUnavailableError):
            await container.open_call(_scope(task_id, handle, layers=(DirectoryMount(link, "/skills/link", True),)))
        with pytest.raises(ContainerUnavailableError):
            await container.open_call(_scope(task_id, handle, layers=(DirectoryMount(tmp_path / "missing", "/skills/missing", True),)))
        await sandbox.close()
    finally:
        await container.close()


async def test_network_and_dns_policy_per_call_and_missing_sources(tmp_path: Path) -> None:
    workspace_root = tmp_path / "workspaces"
    (workspace_root / "w").mkdir(parents=True)
    handle = DirectoryWorkspaceHandle(workspace_root, "w")
    resolv = tmp_path / "resolv.conf"
    hosts = tmp_path / "hosts"
    resolv.write_text("nameserver 203.0.113.7 # dns-marker\n", encoding="utf-8")
    hosts.write_text("127.0.0.1 localhost # hosts-marker\n", encoding="utf-8")
    server, port = _start_http_server()
    task_id = "task-network"
    base_dir = str(tmp_path / "tasks")
    policy = RuntimePolicy(base_dir=base_dir, resolv_conf=str(resolv), hosts=str(hosts))
    container = TaskContainer(task_id, runtime_policy=policy)
    try:
        await container.start(rootfs_ref=ToolboxRef(archive=ARCHIVE), runtime_policy=policy)
        shared = await container.open_call(_scope(task_id, handle, network=NetworkPolicy.SHARED_BACKEND))
        script = f"""
import os, urllib.request
print('DNS', open('/etc/resolv.conf').read().strip())
print('HOSTS', open('/etc/hosts').read().strip())
print('PASSWD', os.path.exists('/etc/passwd'))
print('HTTP', urllib.request.urlopen('http://127.0.0.1:{port}/', timeout=3).read().decode())
"""
        shared_result = await shared.exec(_py(script))
        assert shared_result.success, shared_result.stderr + shared_result.error
        assert "dns-marker" in shared_result.stdout
        assert "hosts-marker" in shared_result.stdout
        assert "PASSWD False" in shared_result.stdout
        assert "HTTP capture-body-marker" in shared_result.stdout
        capture = await shared.capture_http(CaptureRequest(url=f"http://127.0.0.1:{port}/capture"))
        assert capture.ok and capture.status_code == 200 and capture.body == _HttpHandler.marker
        assert ("Content-Type", "text/plain") in capture.headers
        # 同一任务容器上，逐次切换为 none：独立网络且不继承后端解析文件。
        none = await container.open_call(_scope(task_id, handle, network=NetworkPolicy.NONE, call_id="none"))
        none_script = f"""
import os, urllib.request
try:
    urllib.request.urlopen('http://127.0.0.1:{port}/', timeout=1)
    print('REACHED')
except Exception as exc:
    print('DENIED', type(exc).__name__)
print('RESOLV', open('/etc/resolv.conf').read().strip() if os.path.exists('/etc/resolv.conf') else 'absent')
print('HOSTS', open('/etc/hosts').read().strip() if os.path.exists('/etc/hosts') else 'absent')
"""
        none_result = await none.exec(_py(none_script))
        assert none_result.success, none_result.stderr + none_result.error
        assert "DENIED" in none_result.stdout and "REACHED" not in none_result.stdout
        assert "dns-marker" not in none_result.stdout and "hosts-marker" not in none_result.stdout
        capture_none = await none.capture_http(CaptureRequest(url=f"http://127.0.0.1:{port}/", timeout=1))
        assert capture_none.ok is False and capture_none.status_code is None
        # rootfs 挂载目标被移除后，shared 调用在启动进程前 fail-closed。
        assert container.rootfs_dir is not None
        (container.rootfs_dir / "etc" / "hosts").unlink()
        with pytest.raises(ContainerUnavailableError):
            await container.open_call(_scope(task_id, handle, network=NetworkPolicy.SHARED_BACKEND, call_id="missing-target"))
        await none.close()
        await shared.close()
    finally:
        await container.close()
        server.shutdown()
    # 后端解析文件源缺失：shared 调用 fail-closed，不降级/不跳过 DNS 挂载。
    missing_policy = RuntimePolicy(base_dir=str(tmp_path / "tasks2"), resolv_conf=str(tmp_path / "absent-resolv"), hosts=str(hosts))
    container2 = TaskContainer("task-network-missing", runtime_policy=missing_policy)
    try:
        await container2.start(rootfs_ref=ToolboxRef(archive=ARCHIVE), runtime_policy=missing_policy)
        with pytest.raises(ContainerUnavailableError):
            await container2.open_call(_scope("task-network-missing", handle, network=NetworkPolicy.SHARED_BACKEND))
    finally:
        await container2.close()


async def test_timeout_cancel_output_limit_and_idempotent_cleanup(tmp_path: Path) -> None:
    workspace_root = tmp_path / "workspaces"
    ws = workspace_root / "w"
    ws.mkdir(parents=True)
    handle = DirectoryWorkspaceHandle(workspace_root, "w")
    task_id = "task-cleanup"
    base_dir = str(tmp_path / "tasks")
    container = TaskContainer(task_id, runtime_policy=RuntimePolicy(base_dir=base_dir))
    try:
        await container.start(
            rootfs_ref=ToolboxRef(archive=ARCHIVE),
            runtime_policy=RuntimePolicy(base_dir=base_dir),
        )
        # 超时：必须终止整棵进程树并回收后返回失败，不留下会继续写文件的子进程。
        timeout_limits = _limits(timeout=0.5, max_processes=64)
        sb = await container.open_call(_scope(task_id, handle, limits=timeout_limits))
        spawn_script = """
import os, time
if os.fork() == 0:
    while True:
        open('/workspace/child.log', 'a').write(str(time.time()) + '\\n')
        time.sleep(0.05)
while True:
    time.sleep(0.1)
"""
        timed = await sb.exec(_py(spawn_script))
        assert timed.success is False and "超时" in timed.error
        assert not sb._active_procs
        child_log = ws / "child.log"
        assert child_log.exists()
        after_return = child_log.read_text(encoding="utf-8")
        await asyncio.sleep(0.4)
        assert child_log.read_text(encoding="utf-8") == after_return
        # 输出超限：kill 进程树并返回失败。
        out_sb = await container.open_call(_scope(task_id, handle, limits=_limits(output_limit=1024), call_id="out"))
        over = await out_sb.exec(_py("import sys; sys.stdout.write('x' * 50000)"))
        assert over.success is False and "输出超过大小上限" in over.error
        assert len(over.stdout) <= 1024
        await out_sb.close()
        # 取消：清理完成后再传播取消，子进程停止写入。
        await sb.close()
        cancel_sb = await container.open_call(_scope(task_id, handle, limits=_limits(timeout=10.0), call_id="cancel"))
        cancel_script = """
import os, time
if os.fork() == 0:
    while True:
        open('/workspace/cancel.log', 'a').write(str(time.time()) + '\\n')
        time.sleep(0.05)
while True:
    time.sleep(0.1)
"""
        task = asyncio.create_task(cancel_sb.exec(_py(cancel_script)))
        await _wait_for_file(ws / "cancel.log")
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        cancel_log = ws / "cancel.log"
        snapshot = cancel_log.read_text(encoding="utf-8")
        await asyncio.sleep(0.4)
        assert cancel_log.read_text(encoding="utf-8") == snapshot
        assert not cancel_sb._active_procs
        await cancel_sb.close()
        await cancel_sb.close()
        # close 期间仍在执行的命令必须失败返回，close 幂等。
        close_sb = await container.open_call(_scope(task_id, handle, limits=_limits(timeout=10.0), call_id="closing"))
        running = asyncio.create_task(close_sb.exec(_py("import time; time.sleep(30)")))
        await asyncio.sleep(0.2)
        await close_sb.close()
        killed = await running
        assert killed.success is False
        await close_sb.close()
        with pytest.raises(ContainerNotStartedError):
            await close_sb.exec(_py("print(1)"))
    finally:
        await container.close()
    await container.close()
    assert container.closed is True and container.started is False
    assert list((tmp_path / "tasks").iterdir()) == []
    with pytest.raises(ContainerNotStartedError):
        await container.open_call(_scope(task_id, handle))


async def test_failure_modes_never_fallback_to_host(tmp_path: Path) -> None:
    workspace_root = tmp_path / "workspaces"
    (workspace_root / "w").mkdir(parents=True)
    handle = DirectoryWorkspaceHandle(workspace_root, "w")
    base_dir = tmp_path / "tasks"
    # bwrap 缺失。
    missing_bwrap = TaskContainer("task-missing-bwrap", runtime_policy=RuntimePolicy(base_dir=str(base_dir), bwrap_binary=str(tmp_path / "no-bwrap")))
    with pytest.raises(ContainerUnavailableError):
        await missing_bwrap.start(
            rootfs_ref=ToolboxRef(archive=ARCHIVE),
            runtime_policy=RuntimePolicy(base_dir=str(base_dir), bwrap_binary=str(tmp_path / "no-bwrap")),
        )
    assert not base_dir.exists() or list(base_dir.iterdir()) == []
    # bwrap 可执行但隔离失败（模拟 user namespace 不可用）：探测失败，绝不回退宿主。
    fake_bwrap = tmp_path / "fake-bwrap"
    fake_bwrap.write_text(
        "#!/bin/sh\n"
        "if [ \"$1\" = \"--help\" ]; then echo \"--bind-fd --ro-bind-fd --unshare-user --unshare-pid --unshare-ipc --unshare-uts --unshare-net\"; exit 0; fi\n"
        "exit 23\n",
        encoding="utf-8",
    )
    fake_bwrap.chmod(0o755)
    failed = TaskContainer("task-fake-bwrap", runtime_policy=RuntimePolicy(base_dir=str(tmp_path / "tasks-fake"), bwrap_binary=str(fake_bwrap)))
    with pytest.raises(ContainerUnavailableError):
        await failed.start(
            rootfs_ref=ToolboxRef(archive=ARCHIVE),
            runtime_policy=RuntimePolicy(base_dir=str(tmp_path / "tasks-fake"), bwrap_binary=str(fake_bwrap)),
        )
    assert list((tmp_path / "tasks-fake").iterdir()) == []
    # rootfs 压缩包缺失 / 损坏。
    for name, archive in (("missing", tmp_path / "missing.tar.gz"), ("corrupt", tmp_path / "corrupt.tar.gz")):
        if name == "corrupt":
            archive.write_text("not-a-tar", encoding="utf-8")
        bad = TaskContainer(f"task-{name}", runtime_policy=RuntimePolicy(base_dir=str(tmp_path / f"tasks-{name}")))
        with pytest.raises(ContainerUnavailableError):
            await bad.start(
                rootfs_ref=ToolboxRef(archive=archive),
                runtime_policy=RuntimePolicy(base_dir=str(tmp_path / f"tasks-{name}")),
            )
        assert list((tmp_path / f"tasks-{name}").iterdir()) == []
    # 外部 toolbox 目录缺少固定 python3 helper / 必需挂载点。
    minimal = tmp_path / "minimal-rootfs"
    for rel in ("workspace", "tmp", "proc", "home/sandbox", "dev", "etc"):
        (minimal / rel).mkdir(parents=True, exist_ok=True)
    no_helper = TaskContainer("task-no-helper", runtime_policy=RuntimePolicy(base_dir=str(tmp_path / "tasks-no-helper")))
    with pytest.raises(ContainerUnavailableError):
        await no_helper.start(
            rootfs_ref=ToolboxRef(directory=minimal),
            runtime_policy=RuntimePolicy(base_dir=str(tmp_path / "tasks-no-helper")),
        )
    assert list((tmp_path / "tasks-no-helper").iterdir()) == []
    (minimal / "tmp").rmdir()
    missing_mountpoint = TaskContainer("task-missing-mp", runtime_policy=RuntimePolicy(base_dir=str(tmp_path / "tasks-missing-mp")))
    with pytest.raises(ContainerUnavailableError):
        await missing_mountpoint.start(
            rootfs_ref=ToolboxRef(directory=minimal),
            runtime_policy=RuntimePolicy(base_dir=str(tmp_path / "tasks-missing-mp")),
        )
    # 正常容器上工作区句柄不可用：open_call 在启动进程前拒绝。
    ok_base = str(tmp_path / "tasks-ok")
    container = TaskContainer("task-handle-missing", runtime_policy=RuntimePolicy(base_dir=ok_base))
    try:
        await container.start(
            rootfs_ref=ToolboxRef(archive=ARCHIVE),
            runtime_policy=RuntimePolicy(base_dir=ok_base),
        )
        class MissingHandle:
            handle_id = "missing"
            def identity(self) -> dict[str, str]:
                return {"device": "1", "inode": "1"}
            def open_fd(self) -> int:
                raise FileNotFoundError("gone")
        with pytest.raises(ContainerUnavailableError):
            await container.open_call(_scope("task-handle-missing", MissingHandle()))
        assert not (workspace_root / "w" / "pwn").exists()
    finally:
        await container.close()


async def test_console_and_pty_use_the_same_kernel_boundaries(tmp_path: Path) -> None:
    workspace_root = tmp_path / "workspaces"
    (workspace_root / "w").mkdir(parents=True)
    handle = DirectoryWorkspaceHandle(workspace_root, "w")
    task_id = "task-console-pty"
    base_dir = str(tmp_path / "tasks")
    container = TaskContainer(task_id, runtime_policy=RuntimePolicy(base_dir=base_dir))
    try:
        await container.start(
            rootfs_ref=ToolboxRef(archive=ARCHIVE),
            runtime_policy=RuntimePolicy(base_dir=base_dir),
        )
        pty_scope = await container.open_call(_scope(task_id, handle, pty=True, limits=_limits(timeout=10.0)))
        pty = await pty_scope.open_pty(_py("""
import sys
print('READY', flush=True)
line = sys.stdin.readline()
print('ECHO:' + line.strip(), flush=True)
"""))
        first = await pty.read(timeout=5.0)
        assert b"READY" in first
        await pty.write(b"hello-pty\n")
        collected = first
        while b"ECHO:hello-pty" not in collected:
            collected += await pty.read(timeout=5.0)
        assert b"ECHO:hello-pty" in collected
        code = await pty.wait(timeout=5.0)
        assert code == 0
        pty_pid = pty.pid
        await pty.close()
        await pty.close()
        deadline = time.monotonic() + 2.0
        while Path(f"/proc/{pty_pid}").exists() and time.monotonic() < deadline:
            await asyncio.sleep(0.02)
        assert not Path(f"/proc/{pty_pid}").exists()
        await pty_scope.close()
        # 同一容器上未启用 PTY 的调用不能打开 PTY。
        no_pty = await container.open_call(_scope(task_id, handle, pty=False, call_id="no-pty"))
        with pytest.raises(ContainerPolicyError):
            await no_pty.open_pty(_py("print(1)"))
        await no_pty.close()
        # 受信任操作员控制台绑定任务根工作区，同一内核限制/PTY 生效。
        assert container.task_root is not None
        console = await container.console(
            task_id=task_id, operator_request_ref="op-1", network=NetworkPolicy.NONE,
            limits=_limits(max_processes=48), pty=True,
        )
        console_result = await console.exec(_py("""
import os, resource
print('NPROC', resource.getrlimit(resource.RLIMIT_NPROC))
print('CWD', os.getcwd())
open('/workspace/console.txt', 'w').write('console-data')
"""))
        assert console_result.success, console_result.stderr + console_result.error
        assert "(48, 48)" in console_result.stdout
        assert (container.task_root / "console.txt").read_text(encoding="utf-8") == "console-data"
        console_pty = await console.open_pty(_py("print('CONSOLE-PTY', flush=True)"))
        output = await console_pty.read(timeout=5.0)
        assert b"CONSOLE-PTY" in output
        assert await console_pty.wait(timeout=5.0) == 0
        await console_pty.close()
        await console.close()
        no_console_pty = await container.console(
            task_id=task_id, operator_request_ref="op-2", network=NetworkPolicy.NONE,
            limits=_limits(), pty=False,
        )
        with pytest.raises(ContainerPolicyError):
            await no_console_pty.open_pty(_py("print(1)"))
        await no_console_pty.close()
        with pytest.raises(ContainerPolicyError):
            await container.console(
                task_id="other-task", operator_request_ref="op-3",
                network=NetworkPolicy.NONE, limits=_limits(),
            )
    finally:
        await container.close()
    with pytest.raises(ContainerNotStartedError):
        await container.console(
            task_id=task_id, operator_request_ref="op-4",
            network=NetworkPolicy.NONE, limits=_limits(),
        )


async def test_retryable_close_and_external_rootfs_ownership(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import agent_core.container.kernel as kernel_module

    workspace_root = tmp_path / "workspaces"
    (workspace_root / "w").mkdir(parents=True)
    handle = DirectoryWorkspaceHandle(workspace_root, "w")
    # 清理失败时容器保留引用，close 可重试直到回收成功。
    task_id = "task-close-retry"
    base_dir = tmp_path / "tasks-retry"
    container = TaskContainer(task_id, runtime_policy=RuntimePolicy(base_dir=str(base_dir)))
    await container.start(
        rootfs_ref=ToolboxRef(archive=ARCHIVE),
        runtime_policy=RuntimePolicy(base_dir=str(base_dir)),
    )
    original_rmtree = shutil.rmtree
    failures = {"left": 1}

    def flaky_rmtree(path: Any, *args: Any, **kwargs: Any) -> Any:
        if failures["left"] > 0 and str(path).endswith("task-root"):
            failures["left"] -= 1
            raise OSError("simulated cleanup failure")
        return original_rmtree(path, *args, **kwargs)

    monkeypatch.setattr(kernel_module.shutil, "rmtree", flaky_rmtree)
    with pytest.raises(ContainerUnavailableError):
        await container.close()
    assert container.closed is False and container.started is True
    monkeypatch.setattr(kernel_module.shutil, "rmtree", original_rmtree)
    await container.close()
    await container.close()
    assert container.closed is True and container.started is False
    assert list(base_dir.iterdir()) == []
    # 外部 toolbox 目录由调用方持有：容器不删除它；缺失 DNS 目标时 shared 仍 fail-closed。
    external = tmp_path / "external-rootfs"
    external.mkdir()
    with tarfile.open(ARCHIVE, "r:*") as archive:
        archive.extractall(path=external, filter="data")
    external_base = tmp_path / "tasks-external"
    external_container = TaskContainer("task-external", runtime_policy=RuntimePolicy(base_dir=str(external_base)))
    try:
        await external_container.start(
            rootfs_ref=ToolboxRef(directory=external),
            runtime_policy=RuntimePolicy(base_dir=str(external_base)),
        )
        sandbox = await external_container.open_call(_scope("task-external", handle, network=NetworkPolicy.NONE))
        result = await sandbox.exec(_py("print('EXTERNAL-OK')"))
        assert result.success and "EXTERNAL-OK" in result.stdout
        await sandbox.close()
        with pytest.raises(ContainerUnavailableError):
            await external_container.open_call(_scope("task-external", handle, network=NetworkPolicy.SHARED_BACKEND))
    finally:
        await external_container.close()
    assert external.is_dir() and (external / "usr" / "bin" / "python3").is_file()
    assert list(external_base.iterdir()) == []

