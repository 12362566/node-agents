"""容器内核 t20 回归：真实 toolbox 解包/浏览器层/捕获 cookie jar/外部 task_root。"""
from __future__ import annotations

import asyncio
import hashlib
import http.server
import os
import shutil
import socket
import tarfile
import threading
import time
from pathlib import Path
from typing import Any

import pytest

from agent_core.container import (
    CallScope,
    CaptureRequest,
    ContainerPolicyError,
    ContainerUnavailableError,
    DirectoryWorkspaceHandle,
    NetworkPolicy,
    ResourceLimits,
    RuntimePolicy,
    TaskContainer,
    ToolboxRef,
    extract_toolbox,
    normalize_toolbox_digest,
    prepare_toolbox_directory,
    toolbox_archive_digest,
    verify_toolbox_archive,
    verify_toolbox_digest,
    verify_toolbox_directory,
)

ROOT = Path(__file__).resolve().parents[2]
ARCHIVE = Path(os.environ.get("AGENT_CONTAINER_ROOTFS") or (ROOT / "new" / "toolbox" / "agent-rootfs.tar.gz"))
PRODUCT_ARCHIVE = Path(os.environ.get("AGENT_PRODUCT_ROOTFS") or (ROOT.parent / "haha" / "toolbox-rootfs" / "toolbox-rootfs.tar.gz"))
PYTHON = "/usr/bin/python3"
ENV_NAMES = ("PATH", "HOME", "USER", "LANG", "PWD")

pytestmark = pytest.mark.skipif(
    not (shutil.which("bwrap") and ARCHIVE.is_file()),
    reason="需要真实 bwrap 与 agent-core toolbox rootfs",
)


def _limits(**overrides: Any) -> ResourceLimits:
    values: dict[str, Any] = dict(
        max_processes=64, memory_limit=256 * 1024 * 1024, core_limit=0,
        timeout=10.0, output_limit=200_000,
    )
    values.update(overrides)
    return ResourceLimits(**values)


def _scope(task_id: str, workspace: Any, *, network: NetworkPolicy = NetworkPolicy.NONE,
           limits: ResourceLimits | None = None, pty: bool = False,
           call_id: str = "call-1") -> CallScope:
    return CallScope(
        task_id=task_id, call_id=call_id, node_id="node-1", branch_id="branch-1",
        visit=1, workspace=workspace, readonly_layers=(), network=network,
        limits=limits or _limits(), env_allowlist=ENV_NAMES, pty=pty,
    )


def _py(script: str) -> list[str]:
    return [PYTHON, "-I", "-S", "-c", script]


def _add_dir(bundle: tarfile.TarFile, name: str) -> None:
    info = tarfile.TarInfo(name)
    info.type = tarfile.DIRTYPE
    info.mode = 0o755
    bundle.addfile(info)


def _add_file(bundle: tarfile.TarFile, name: str, data: bytes, mode: int = 0o644) -> None:
    info = tarfile.TarInfo(name)
    info.size = len(data)
    info.mode = mode
    import io
    bundle.addfile(info, io.BytesIO(data))


def _add_symlink(bundle: tarfile.TarFile, name: str, target: str) -> None:
    info = tarfile.TarInfo(name)
    info.type = tarfile.SYMTYPE
    info.linkname = target
    info.mode = 0o777
    bundle.addfile(info)


def _add_hardlink(bundle: tarfile.TarFile, name: str, target: str) -> None:
    info = tarfile.TarInfo(name)
    info.type = tarfile.LNKTYPE
    info.linkname = target
    info.mode = 0o644
    bundle.addfile(info)


def _required_dirs(bundle: tarfile.TarFile) -> None:
    for name in ("workspace", "tmp", "proc", "home", "home/sandbox", "dev", "etc"):
        _add_dir(bundle, name)


class _CaptureHandler(http.server.BaseHTTPRequestHandler):
    def do_GET(self) -> None:  # noqa: N802
        if self.path.startswith("/bigcookie"):
            body = b"small"
            self.send_response(200)
            self.send_header("Set-Cookie", "huge=" + ("v" * 2000) + "; Path=/")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        setattr(self.server, "got_cookie", self.headers.get("Cookie"))
        body = b"capture-ok"
        self.send_response(200)
        self.send_header("Content-Type", "text/plain")
        self.send_header("Set-Cookie", "server=xyz; Path=/; HttpOnly")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args: Any) -> None:
        return


def _start_server() -> tuple[http.server.ThreadingHTTPServer, int]:
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _CaptureHandler)
    port = int(server.server_address[1])
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server, port


def test_extract_toolbox_rewrites_absolute_symlinks_and_digest_entrypoints(tmp_path: Path) -> None:
    archive = tmp_path / "toolbox.tar.gz"
    with tarfile.open(archive, "w:gz") as bundle:
        _required_dirs(bundle)
        _add_dir(bundle, "usr")
        _add_dir(bundle, "usr/bin")
        _add_dir(bundle, "etc/alternatives")
        _add_file(bundle, "usr/bin/target", b"TARGET", 0o755)
        _add_symlink(bundle, "usr/bin/tool", "/usr/bin/target")
        _add_symlink(bundle, "etc/alternatives/tool", "/usr/bin/target")
        _add_hardlink(bundle, "usr/bin/hard", "/usr/bin/target")
    digest = toolbox_archive_digest(archive)
    target = tmp_path / "rootfs"
    assert extract_toolbox(archive, target, digest=digest) == target
    assert os.readlink(target / "usr/bin/tool") == "target"
    assert (target / "usr/bin/tool").read_text(encoding="utf-8") == "TARGET"
    assert os.readlink(target / "etc/alternatives/tool") == "../../usr/bin/target"
    assert (target / "etc/alternatives/tool").read_text(encoding="utf-8") == "TARGET"
    assert (target / "usr/bin/hard").read_text(encoding="utf-8") == "TARGET"
    assert (target / ".rootfs-source-digest").read_text(encoding="utf-8") == digest
    verify_toolbox_archive(archive, digest)
    verify_toolbox_directory(target, digest)
    verify_toolbox_digest(archive, digest)
    verify_toolbox_digest(target, digest)
    wrong = "0" * 64
    with pytest.raises(ContainerUnavailableError):
        verify_toolbox_archive(archive, wrong)
    with pytest.raises(ContainerUnavailableError):
        verify_toolbox_directory(target, wrong)
    with pytest.raises(ContainerPolicyError):
        normalize_toolbox_digest("not-a-digest")
    # 可复用缓存入口：摘要/目录校验通过则复用，不重解包。
    cache = tmp_path / "cache"
    assert prepare_toolbox_directory(archive, cache, digest=digest) == cache
    marker = cache / ".rootfs-source-digest"
    before = (marker.stat().st_ino, marker.stat().st_mtime_ns)
    assert prepare_toolbox_directory(archive, cache, digest=digest) == cache
    assert (marker.stat().st_ino, marker.stat().st_mtime_ns) == before
    with pytest.raises(ContainerUnavailableError):
        prepare_toolbox_directory(archive, tmp_path / "wrong-digest", digest=wrong)
    assert not (tmp_path / "wrong-digest").exists()
    plain = tmp_path / "plain"
    plain.mkdir()
    with pytest.raises(ContainerUnavailableError):
        verify_toolbox_directory(plain, digest)


@pytest.mark.parametrize("kind", [
    "abs-member", "dotdot-member", "abs-link-dotdot", "rel-link-escape", "marker-file",
])
def test_extract_toolbox_rejects_escapes_with_filter_data(tmp_path: Path, kind: str) -> None:
    archive = tmp_path / f"{kind}.tar.gz"
    with tarfile.open(archive, "w:gz") as bundle:
        _required_dirs(bundle)
        if kind == "abs-member":
            _add_file(bundle, "/evil", b"x")
        elif kind == "dotdot-member":
            _add_file(bundle, "../evil", b"x")
        elif kind == "abs-link-dotdot":
            _add_dir(bundle, "usr")
            _add_symlink(bundle, "usr/escape", "/../../outside")
        elif kind == "rel-link-escape":
            _add_dir(bundle, "usr")
            _add_symlink(bundle, "usr/escape", "../../../outside")
        elif kind == "marker-file":
            _add_file(bundle, ".rootfs-source-digest", b"spoof")
    target = tmp_path / "rootfs"
    with pytest.raises(ContainerUnavailableError):
        extract_toolbox(archive, target)
    assert not target.exists()

async def test_percall_browser_layer_dev_shm_and_fixed_env_isolation(tmp_path: Path) -> None:
    rootfs = tmp_path / "rootfs"
    extract_toolbox(ARCHIVE, rootfs)
    browser = rootfs / "home" / "sandbox" / ".cache" / "ms-playwright" / "chromium"
    browser.mkdir(parents=True)
    (browser / "fake.txt").write_text("browser-layer", encoding="utf-8")
    wsroot = tmp_path / "workspaces"
    (wsroot / "a").mkdir(parents=True)
    (wsroot / "b").mkdir()
    (wsroot / "a" / "a.txt").write_text("AAA", encoding="utf-8")
    (wsroot / "b" / "b.txt").write_text("BBB", encoding="utf-8")
    handle_a = DirectoryWorkspaceHandle(wsroot, "a", handle_id="browser-a")
    handle_b = DirectoryWorkspaceHandle(wsroot, "b", handle_id="browser-b")
    task_id = "task-browser-layer"
    base = tmp_path / "tasks"
    container = TaskContainer(task_id, runtime_policy=RuntimePolicy(base_dir=str(base)))
    try:
        await container.start(rootfs_ref=ToolboxRef(directory=rootfs),
                              runtime_policy=RuntimePolicy(base_dir=str(base)))
        sandbox_a = await container.open_call(_scope(task_id, handle_a, call_id="a"))
        script = """
import os
print('BROWSER_ENV', os.environ.get('PLAYWRIGHT_BROWSERS_PATH'))
print('TERM', os.environ.get('TERM'))
print('BROWSER_FILE', open('/home/sandbox/.cache/ms-playwright/chromium/fake.txt').read())
try:
    open('/home/sandbox/.cache/ms-playwright/chromium/probe', 'w').write('x')
    print('BROWSER_WRITE_ALLOWED')
except OSError:
    print('BROWSER_READONLY')
mounts = [line for line in open('/proc/self/mountinfo') if line.split()[4] == '/dev/shm']
print('SHM', os.path.isdir('/dev/shm'), len(mounts), mounts[0].split(' - ', 1)[1].split()[0])
open('/dev/shm/shm.txt', 'w').write('s')
open('/home/sandbox/home.txt', 'w').write('h')
print('SIBLING_B', os.path.exists('/workspace/b.txt'))
"""
        first = await sandbox_a.exec(_py(script))
        assert first.success, first.stderr + first.error
        assert "BROWSER_ENV /home/sandbox/.cache/ms-playwright" in first.stdout
        assert "TERM xterm-256color" in first.stdout
        assert "BROWSER_FILE browser-layer" in first.stdout
        assert "BROWSER_READONLY" in first.stdout and "BROWSER_WRITE_ALLOWED" not in first.stdout
        assert "SHM True 1 tmpfs" in first.stdout
        assert "SIBLING_B False" in first.stdout
        second = await sandbox_a.exec(_py("""
import os
print('HOMEFILE', os.path.exists('/home/sandbox/home.txt'))
print('SHMFILE', os.path.exists('/dev/shm/shm.txt'))
print('BROWSER_AGAIN', open('/home/sandbox/.cache/ms-playwright/chromium/fake.txt').read())
"""))
        assert second.success, second.stderr + second.error
        assert "HOMEFILE False" in second.stdout
        assert "SHMFILE False" in second.stdout
        assert "BROWSER_AGAIN browser-layer" in second.stdout
        sandbox_b = await container.open_call(_scope(task_id, handle_b, call_id="b"))
        other = await sandbox_b.exec(_py("""
import os
print('B', open('/workspace/b.txt').read(), os.path.exists('/workspace/a.txt'))
print('ENV', os.environ.get('PLAYWRIGHT_BROWSERS_PATH'), os.environ.get('TERM'))
"""))
        assert other.success, other.stderr + other.error
        assert "B BBB False" in other.stdout
        assert "ENV /home/sandbox/.cache/ms-playwright xterm-256color" in other.stdout
        pty_scope = await container.open_call(_scope(task_id, handle_a, pty=True, call_id="pty"))
        pty = await pty_scope.open_pty(_py("print('PTYENV', __import__('os').environ.get('PLAYWRIGHT_BROWSERS_PATH'), __import__('os').environ.get('TERM'), flush=True)"))
        output = await pty.read(timeout=5.0)
        while b"PTYENV" not in output:
            chunk = await pty.read(timeout=5.0)
            if not chunk:
                break
            output += chunk
        assert b"/home/sandbox/.cache/ms-playwright xterm-256color" in output
        await pty.close()
        await pty_scope.close()
        # 浏览器工具层在启动后被移除时每次调用 fail-closed。
        shutil.rmtree(rootfs / "home" / "sandbox" / ".cache" / "ms-playwright")
        with pytest.raises(ContainerUnavailableError):
            await sandbox_a.exec(_py("print(1)"))
        await sandbox_a.close()
        await sandbox_b.close()
    finally:
        await container.close()


async def test_capture_cookie_jar_extra_bounds_and_validation(tmp_path: Path) -> None:
    wsroot = tmp_path / "workspaces"
    (wsroot / "w").mkdir(parents=True)
    handle = DirectoryWorkspaceHandle(wsroot, "w", handle_id="capture-handle")
    task_id = "task-capture"
    base = tmp_path / "tasks"
    container = TaskContainer(task_id, runtime_policy=RuntimePolicy(base_dir=str(base)))
    server, port = _start_server()
    try:
        await container.start(rootfs_ref=ToolboxRef(archive=ARCHIVE),
                              runtime_policy=RuntimePolicy(base_dir=str(base)))
        sandbox = await container.open_call(_scope(task_id, handle, network=NetworkPolicy.SHARED_BACKEND))
        cookie = b"# Netscape HTTP Cookie File\n127.0.0.1\tFALSE\t/\tFALSE\t0\tsid\tabc123\n"
        url = f"http://127.0.0.1:{port}/capture"
        captured = await sandbox.capture_http(CaptureRequest(url=url, cookie_snapshot=cookie))
        assert captured.ok and captured.status_code == 200, captured.error
        assert captured.body == b"capture-ok"
        assert ("Content-Type", "text/plain") in captured.headers
        assert getattr(server, "got_cookie", None) == "sid=abc123"
        jar_text = captured.cookiejar.decode("utf-8")
        assert jar_text.startswith("# Netscape HTTP Cookie File\n")
        assert "127.0.0.1\tFALSE\t/\tFALSE\t0\tsid\tabc123" in jar_text
        assert "#HttpOnly_127.0.0.1\tFALSE\t/\tFALSE\t0\tserver\txyz" in jar_text
        identity = handle.identity()
        extra = captured.extra
        assert extra["workspace_handle"] == "capture-handle"
        assert extra["device"] == identity["device"] and extra["inode"] == identity["inode"]
        assert extra["network"] == "shared_backend"
        assert extra["max_processes"] == "64"
        assert extra["memory_limit"] == str(256 * 1024 * 1024)
        assert extra["core_limit"] == "0"
        assert extra["output_limit"] == "200000"
        assert extra["limits_readback"] == "fixed_toolbox_helper"
        assert extra["call_id"] == "call-1"
        assert captured.truncated is False
        # 不可解析的 cookie 快照 fail-closed 且仍带隔离元数据。
        bad_cookie = await sandbox.capture_http(CaptureRequest(url=url, cookie_snapshot=b"not-a-cookie-jar"))
        assert bad_cookie.ok is False and "cookie" in bad_cookie.error.lower()
        assert bad_cookie.extra.get("workspace_handle") == "capture-handle"
        # 连接失败仍返回可审计 extra。
        probe = socket.socket()
        probe.bind(("127.0.0.1", 0))
        closed_port = int(probe.getsockname()[1])
        probe.close()
        failed = await sandbox.capture_http(CaptureRequest(url=f"http://127.0.0.1:{closed_port}/", timeout=1))
        assert failed.ok is False and failed.status_code is None
        assert failed.extra.get("workspace_handle") == "capture-handle"
        # 响应 cookie jar 受输出预算约束并标记 truncated。
        bounded = await container.open_call(_scope(
            task_id, handle, network=NetworkPolicy.SHARED_BACKEND,
            limits=_limits(output_limit=16384), call_id="bounded",
        ))
        limited = await bounded.capture_http(CaptureRequest(url=f"http://127.0.0.1:{port}/bigcookie"))
        assert limited.ok is True, limited.error
        assert limited.truncated is True
        assert len(limited.cookiejar) <= 2048
        assert limited.cookiejar.startswith(b"# Netscape HTTP Cookie File")
        # URL/头/方法/正文/cookie 输入校验。
        bad_requests = [
            CaptureRequest(url="ftp://127.0.0.1/x"),
            CaptureRequest(url="http://user:pw@127.0.0.1/x"),
            CaptureRequest(url="http://127.0.0.1/x y"),
            CaptureRequest(url="http://127.0.0.1/" + "a" * 16_384),
            CaptureRequest(url=url, method="BREW"),
            CaptureRequest(url=url, method="HEAD", body=b"x"),
            CaptureRequest(url=url, headers=(("Bad Header", "v"),)),
            CaptureRequest(url=url, headers=(("X-Ok", "bad\r\nX"),)),
            CaptureRequest(url=url, headers=tuple(("X-%d" % i, "v") for i in range(257))),
            CaptureRequest(url=url, headers=(("X-Large", "a" * 70_000),)),
            CaptureRequest(url=url, cookie_snapshot="not-bytes"),  # type: ignore[arg-type]
            CaptureRequest(url=url, cookie_snapshot=b"x" * 65_537),
            CaptureRequest(url=url, timeout=0),
            CaptureRequest(url=url, timeout=float("nan")),
            CaptureRequest(url=url, tls_verify="yes"),  # type: ignore[arg-type]
        ]
        for bad_request in bad_requests:
            with pytest.raises(ContainerPolicyError):
                await sandbox.capture_http(bad_request)
        with pytest.raises(ContainerPolicyError):
            await bounded.capture_http(CaptureRequest(url=f"http://127.0.0.1:{port}/", body=b"x" * 20_000))
        await bounded.close()
        await sandbox.close()
    finally:
        await container.close()
        server.shutdown()


async def test_external_task_root_console_pty_and_retryable_close(tmp_path: Path,
                                                                monkeypatch: pytest.MonkeyPatch) -> None:
    import agent_core.container.kernel as kernel_module

    task_root = tmp_path / "task-root"
    node_dir = task_root / "nodes" / "n_abc" / "v2"
    node_dir.mkdir(parents=True)
    (node_dir / "artifact.txt").write_text("NODE-ARTIFACT", encoding="utf-8")
    wsroot = tmp_path / "workspaces"
    (wsroot / "w").mkdir(parents=True)
    handle = DirectoryWorkspaceHandle(wsroot, "w")
    task_id = "task-external-root"
    base = tmp_path / "containers"
    policy = RuntimePolicy(base_dir=str(base), task_root=str(task_root))
    container = TaskContainer(task_id, runtime_policy=policy)
    original_rmtree = shutil.rmtree
    failures = {"left": 1}

    def flaky_rmtree(path: Any, *args: Any, **kwargs: Any) -> Any:
        if failures["left"] > 0:
            failures["left"] -= 1
            raise OSError("simulated cleanup failure")
        return original_rmtree(path, *args, **kwargs)

    try:
        await container.start(rootfs_ref=ToolboxRef(archive=ARCHIVE), runtime_policy=policy)
        assert container.task_root == task_root.resolve()
        console = await container.console(
            task_id=task_id, operator_request_ref="op-1", network=NetworkPolicy.NONE,
            limits=_limits(max_processes=48), pty=True,
        )
        result = await console.exec(_py("""
import os, resource
print('NODE', open('/workspace/nodes/n_abc/v2/artifact.txt').read())
print('NPROC', resource.getrlimit(resource.RLIMIT_NPROC))
open('/workspace/console-out.txt', 'w').write('console-output')
"""))
        assert result.success, result.stderr + result.error
        assert "NODE NODE-ARTIFACT" in result.stdout
        assert "(48, 48)" in result.stdout
        assert (task_root / "console-out.txt").read_text(encoding="utf-8") == "console-output"
        pty = await console.open_pty(_py("print(open('/workspace/nodes/n_abc/v2/artifact.txt').read(), flush=True)"))
        output = await pty.read(timeout=5.0)
        while b"NODE-ARTIFACT" not in output:
            chunk = await pty.read(timeout=5.0)
            if not chunk:
                break
            output += chunk
        assert b"NODE-ARTIFACT" in output
        await pty.close()
        await console.close()
        # 外部 task_root 永不删除；清理失败后 close 可重试。
        monkeypatch.setattr(kernel_module.shutil, "rmtree", flaky_rmtree)
        with pytest.raises(ContainerUnavailableError):
            await container.close()
        assert container.closed is False and container.started is True
        assert (node_dir / "artifact.txt").read_text(encoding="utf-8") == "NODE-ARTIFACT"
        monkeypatch.setattr(kernel_module.shutil, "rmtree", original_rmtree)
        await container.close()
        await container.close()
        assert container.closed is True and container.started is False
        assert (node_dir / "artifact.txt").read_text(encoding="utf-8") == "NODE-ARTIFACT"
        assert (task_root / "console-out.txt").read_text(encoding="utf-8") == "console-output"
        assert list(base.iterdir()) == []
    finally:
        monkeypatch.setattr(kernel_module.shutil, "rmtree", original_rmtree)
        if not container.closed:
            await container.close()



@pytest.mark.skipif(
    not (shutil.which("bwrap") and PRODUCT_ARCHIVE.is_file()),
    reason="需要真实 bwrap 与产品 toolbox rootfs",
)
async def test_real_product_toolbox_rootfs_browser_console_capture_nonroot(tmp_path: Path) -> None:
    digest = toolbox_archive_digest(PRODUCT_ARCHIVE)
    wsroot = tmp_path / "workspaces"
    (wsroot / "a").mkdir(parents=True)
    (wsroot / "b").mkdir()
    (wsroot / "a" / "a.txt").write_text("AAA", encoding="utf-8")
    (wsroot / "b" / "b.txt").write_text("BBB", encoding="utf-8")
    handle_a = DirectoryWorkspaceHandle(wsroot, "a", handle_id="product-a")
    handle_b = DirectoryWorkspaceHandle(wsroot, "b", handle_id="product-b")
    task_root = tmp_path / "product-task-root"
    node_dir = task_root / "nodes" / "n_abc" / "v2"
    node_dir.mkdir(parents=True)
    (node_dir / "node.txt").write_text("PRODUCT-NODE", encoding="utf-8")
    task_id = "task-product-real"
    base = tmp_path / "containers"
    policy = RuntimePolicy(base_dir=str(base), task_root=str(task_root))
    container = TaskContainer(task_id, runtime_policy=policy)
    server, port = _start_server()
    try:
        await container.start(
            rootfs_ref=ToolboxRef(archive=PRODUCT_ARCHIVE, digest=digest),
            runtime_policy=policy,
        )
        rootfs_dir = container.rootfs_dir
        assert rootfs_dir is not None
        verify_toolbox_directory(rootfs_dir, digest)
        link = rootfs_dir / "etc/alternatives/awk"
        assert link.is_symlink() and not os.readlink(link).startswith("/")
        assert link.exists()
        assert (rootfs_dir / "home/sandbox/.cache/ms-playwright").is_dir()
        limits = ResourceLimits(
            max_processes=2048, memory_limit=1024 * 1024 * 1024, core_limit=0,
            timeout=20.0, output_limit=2_000_000,
        )
        sandbox = await container.open_call(
            _scope(task_id, handle_a, network=NetworkPolicy.SHARED_BACKEND, limits=limits)
        )
        host_namespace = os.readlink("/proc/self/ns/user")
        script = """
import os
print('PYOK', os.path.realpath('/usr/local/bin/python3'))
print('BROWSER_ENV', os.environ.get('PLAYWRIGHT_BROWSERS_PATH'), os.environ.get('TERM'))
root = '/home/sandbox/.cache/ms-playwright'
print('BROWSER_ENTRIES', os.path.isdir(root), any(n.startswith('chromium') for n in os.listdir(root)))
try:
    open(root + '/probe', 'w').write('x')
    print('BROWSER_WRITE_ALLOWED')
except OSError:
    print('BROWSER_READONLY')
mounts = [line for line in open('/proc/self/mountinfo') if line.split()[4] == '/dev/shm']
print('SHM', os.path.isdir('/dev/shm'), len(mounts), mounts[0].split(' - ', 1)[1].split()[0])
print('WORKSPACE', open('/workspace/a.txt').read(), os.path.exists('/workspace/b.txt'))
print('UID', os.getuid())
print('NS', os.readlink('/proc/self/ns/user'))
open('/home/sandbox/home.txt', 'w').write('h')
open('/dev/shm/shm.txt', 'w').write('s')
"""
        result = await sandbox.exec(["/usr/local/bin/python3", "-I", "-S", "-c", script])
        assert result.success, result.stderr + result.error
        assert "PYOK /usr/local/bin/python3.12" in result.stdout
        assert "BROWSER_ENV /home/sandbox/.cache/ms-playwright xterm-256color" in result.stdout
        assert "BROWSER_ENTRIES True True" in result.stdout
        assert "BROWSER_READONLY" in result.stdout and "BROWSER_WRITE_ALLOWED" not in result.stdout
        assert "SHM True 1 tmpfs" in result.stdout
        assert "WORKSPACE AAA False" in result.stdout
        assert "UID 0" in result.stdout
        ns_line = next(line for line in result.stdout.splitlines() if line.startswith("NS "))
        assert ns_line.split(" ", 1)[1] != host_namespace
        identity = handle_a.identity()
        assert result.extra["workspace_handle"] == "product-a"
        assert result.extra["device"] == identity["device"] and result.extra["inode"] == identity["inode"]
        assert result.extra["network"] == "shared_backend"
        assert result.extra["max_processes"] == "2048"
        assert result.extra["browser_layer"] == "/home/sandbox/.cache/ms-playwright"
        second = await sandbox.exec(["/usr/local/bin/python3", "-I", "-S", "-c", """
import os
print('PERSIST', open('/workspace/a.txt').read())
print('HOMEFILE', os.path.exists('/home/sandbox/home.txt'))
print('SHMFILE', os.path.exists('/dev/shm/shm.txt'))
print('BROWSER_AGAIN', os.path.isdir('/home/sandbox/.cache/ms-playwright'))
"""])
        assert second.success, second.stderr + second.error
        assert "PERSIST AAA" in second.stdout
        assert "HOMEFILE False" in second.stdout and "SHMFILE False" in second.stdout
        assert "BROWSER_AGAIN True" in second.stdout
        sibling = await container.open_call(
            _scope(task_id, handle_b, network=NetworkPolicy.SHARED_BACKEND, limits=limits, call_id="b")
        )
        sibling_result = await sibling.exec(["/usr/local/bin/python3", "-I", "-S", "-c", """
import os
print('SIBLING', open('/workspace/b.txt').read(), os.path.exists('/workspace/a.txt'))
"""])
        assert sibling_result.success and "SIBLING BBB False" in sibling_result.stdout
        cookie = b"# Netscape HTTP Cookie File\n127.0.0.1\tFALSE\t/\tFALSE\t0\tsid\tabc123\n"
        captured = await sandbox.capture_http(CaptureRequest(
            url=f"http://127.0.0.1:{port}/product-capture", cookie_snapshot=cookie,
        ))
        assert captured.ok and captured.status_code == 200, captured.error
        assert captured.body == b"capture-ok"
        assert getattr(server, "got_cookie", None) == "sid=abc123"
        assert b"127.0.0.1\tFALSE\t/\tFALSE\t0\tsid\tabc123" in captured.cookiejar
        assert b"#HttpOnly_127.0.0.1\tFALSE\t/\tFALSE\t0\tserver\txyz" in captured.cookiejar
        assert captured.extra["workspace_handle"] == "product-a"
        assert captured.extra["device"] == identity["device"]
        assert captured.extra["inode"] == identity["inode"]
        assert captured.extra["network"] == "shared_backend"
        assert captured.extra["max_processes"] == "2048"
        assert captured.extra["limits_readback"] == "fixed_toolbox_helper"
        console = await container.console(
            task_id=task_id, operator_request_ref="op-product", network=NetworkPolicy.NONE,
            limits=_limits(max_processes=128, memory_limit=512 * 1024 * 1024), pty=True,
        )
        console_result = await console.exec([
            "/usr/local/bin/python3", "-I", "-S", "-c", """
print('NODE', open('/workspace/nodes/n_abc/v2/node.txt').read())
open('/workspace/console-out.txt', 'w').write('product-console')
""",
        ])
        assert console_result.success, console_result.stderr + console_result.error
        assert "NODE PRODUCT-NODE" in console_result.stdout
        console_pty = await console.open_pty([
            "/usr/local/bin/python3", "-I", "-S", "-c",
            "print(open('/workspace/nodes/n_abc/v2/node.txt').read(), flush=True)",
        ])
        pty_output = await console_pty.read(timeout=5.0)
        while b"PRODUCT-NODE" not in pty_output:
            chunk = await console_pty.read(timeout=5.0)
            if not chunk:
                break
            pty_output += chunk
        assert b"PRODUCT-NODE" in pty_output
        await console_pty.close()
        await console.close()
        await sandbox.close()
        await sibling.close()
    finally:
        await container.close()
        server.shutdown()
    assert (node_dir / "node.txt").read_text(encoding="utf-8") == "PRODUCT-NODE"
    assert (task_root / "console-out.txt").read_text(encoding="utf-8") == "product-console"
    assert list(base.iterdir()) == []

