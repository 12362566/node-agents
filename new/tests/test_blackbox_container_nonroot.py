"""任务容器的宿主身份、命名空间隔离和不可用时的拒绝行为。"""
from __future__ import annotations

import json
import os
import stat
import subprocess
import tempfile
import uuid
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from agent.plugin.types import Plugin
from config import Config
from container.agent.client.client import TaskClient
from container.agent.client.proxy import ClientProxyHandle
from container.agent.server.caller_check import CallerCheck
from container.agent.server.task_server import TaskServer
from container.container import Container
from container.env import Env
from container.errors import ContainerUnavailableError
from container.exec import Exec
from container.types import ContainerConfig, ResourceLimits
from container.user import TaskUser


def test_namespace_ids_are_distinct_and_released(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """相同起始槽的并发任务不共用容器身份，释放后可再次分配。"""
    if os.geteuid() == 0:
        monkeypatch.setattr(os, "geteuid", lambda: 10001)
    users = [TaskUser("same-slot") for _ in range(12)]
    try:
        with ThreadPoolExecutor(max_workers=4) as pool:
            ids = list(pool.map(lambda u: u.create(), users))
        assert len(set(ids)) == len(users)
        for user, uid in zip(users, ids, strict=True):
            assert user.created and user.namespace and user.name is None
            assert user.uid == user.gid == uid and 65536 <= uid < 131072
            assert user.host_uid == os.geteuid() != uid
            assert user.create() == uid
        if os.getuid() == os.geteuid():
            assert users[0].owns(str(tmp_path))
    finally:
        for user in users:
            user.drop()
            user.drop()
    assert all(not u.created and u.host_uid is None for u in users)
    replacement = TaskUser("same-slot")
    try:
        assert replacement.create() in ids
    finally:
        replacement.drop()


def test_system_user_mode_still_creates_and_drops_the_account(monkeypatch: pytest.MonkeyPatch) -> None:
    """只替代系统账户命令，验证系统用户模式的调用；不在宿主机创建用户。"""
    calls: list[list[str]] = []
    monkeypatch.setattr(os, "geteuid", lambda: 0)
    monkeypatch.setattr(subprocess, "run", lambda args, **kw: calls.append(args))
    monkeypatch.setattr(subprocess, "check_output", lambda args, **kw: "941" if args[1] == "-u" else "942")
    user = TaskUser("legacy")
    try:
        assert user.create() == 941 and user.gid == 942
        assert user.name == "agent-legacy" and not user.namespace and user.host_uid == user.uid
    finally:
        user.drop()
    assert [cmd[0] for cmd in calls] == ["useradd", "userdel"]
    assert calls[0][-1] == calls[1][-1] == "agent-legacy"


def test_require_system_user_is_explicit_and_fail_closed(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(os, "geteuid", lambda: 10001)
    env = {"AGENT_LLM_NAME": "test", "AGENT_LLM_BASE_URL": "https://example.invalid"}
    assert Config.load(environ=env).container.require_system_user is False
    key = "AGENT_CONTAINER_REQUIRE_SYSTEM_USER"
    cfg = Config.load(environ={**env, key: "true"}).container
    assert cfg.require_system_user is True
    with pytest.raises(ValueError, match=key):
        Config.load(environ={**env, key: "maybe"})
    with pytest.raises(ContainerUnavailableError, match="系统用户"):
        TaskUser("strict", require_system_user=cfg.require_system_user).create()


def test_namespace_flags_are_explicit_and_do_not_change_root_argv() -> None:
    plain = Exec("/ro", "/rw", 901, 902).build(["true"], ResourceLimits(), Env())
    assert not {"--unshare-user", "--uid", "--gid"}.intersection(plain)
    argv = Exec("/ro", "/rw", 70000, 70001, userns=True).build(["true"], ResourceLimits(), Env())
    assert "--unshare-user" in argv and "--unshare-user-try" not in argv
    assert argv[argv.index("--uid") + 1] == "70000" and argv[argv.index("--gid") + 1] == "70001"
    assert {"--unshare-pid", "--unshare-net", "--unshare-ipc", "--unshare-uts", "--ro-bind"} <= set(argv)


@pytest.fixture
def local_config() -> Iterator[ContainerConfig]:
    archive = os.environ.get("AGENT_CONTAINER_ROOTFS")
    if os.geteuid() == 0 or not archive:
        pytest.skip("需非 root 用户及 AGENT_CONTAINER_ROOTFS")
    # 使用短目录，避免 Unix socket 路径碰到 sun_path 上限。
    with tempfile.TemporaryDirectory(prefix="agent-ns-") as base:
        yield ContainerConfig(user_name="", base_dir=base, rootfs_archive=archive)


def test_start_without_root_and_no_chown(local_config: ContainerConfig, monkeypatch: pytest.MonkeyPatch) -> None:
    def forbid_chown(*args: object, **kwargs: object) -> None:
        raise AssertionError("非 root 模式不得 chown")

    monkeypatch.setattr(os, "chown", forbid_chown)
    passwd = Path("/etc/passwd").read_bytes()
    box = Container(str(uuid.uuid4()), local_config)
    try:
        box.start("")
        assert box.started and box.alive() and box.user.namespace
        assert box.uid is not None and box.task_dir is not None
        assert box.workspace and box.resident and box.proxy_socket and box.proxy_process
        task_dir, proc = box.task_dir, box.proxy_process
        for directory in (task_dir, box.workspace.path):
            assert stat.S_IMODE(directory.stat().st_mode) == 0o700
        for sock in (box.resident.socket_path, box.proxy_socket):
            assert stat.S_IMODE(sock.stat().st_mode) == 0o600
        result = box.run_python(
            "import json,os,resource,subprocess\n"
            "from pathlib import Path\n"
            "assert os.statvfs('/').f_flag & os.ST_RDONLY\n"
            "assert sorted(os.listdir('/tmp/agent')) == ['client.sock']\n"
            "assert os.statvfs('/tmp/agent').f_flag & os.ST_RDONLY\n"
            "assert resource.getrlimit(resource.RLIMIT_NPROC)==(128,128)\n"
            "assert resource.getrlimit(resource.RLIMIT_AS)==(2147483648,2147483648)\n"
            "subprocess.run(['/bin/echo','ok'],capture_output=True,check=True)\n"
            "Path('note').write_text('task')\n"
            "try: os.setuid(0)\n"
            "except OSError: pass\n"
            "else: raise AssertionError('uid 0 可达')\n"
            "print(json.dumps([os.getuid(),os.getgid()]))"
        )
        assert result.success, result.error + result.stderr
        assert json.loads(result.stdout) == [box.uid, box.uid] and box.uid != os.getuid()
        assert (box.workspace.path / "note").stat().st_uid == os.getuid()
        again = box.run(["python3", "-c", "import os;print(os.getuid(),open('note').read())"])
        assert again.success and again.stdout.strip() == f"{box.uid} task"
    finally:
        box.stop()
        box.stop()
    assert proc.poll() is not None and not task_dir.exists() and box.uid is None
    assert Path("/etc/passwd").read_bytes() == passwd


class _Marker(Plugin):
    def __init__(self, label: str):
        self.label = label

    def read(self) -> str:
        return self.label


def test_two_tasks_isolated_and_proxy_auth_rejects_foreign_pid(local_config: ContainerConfig) -> None:
    """同一宿主 UID 的任务只能经自己的代理访问本任务，两个入口都拒绝无关进程。"""
    checks = [CallerCheck(set(), None) for _ in range(2)]
    boxes = [Container(str(uuid.uuid4()), local_config) for _ in checks]
    servers = [TaskServer(box.task_id, check) for box, check in zip(boxes, checks, strict=True)]
    try:
        for label, box, check, server in zip(("A", "B"), boxes, checks, servers, strict=True):
            server.register(_Marker(label), "Marker")
            server.start()
            box.start(server.location, caller_check=check, server_socket=server.socket_path)
            assert check.allowed_uid == os.geteuid()
            assert box.proxy_process and check.allowed_pids == {box.proxy_process.pid}
            assert box.workspace
            box.workspace.write_text("private", label)
        assert boxes[0].uid != boxes[1].uid
        for label, box, server in zip(("A", "B"), boxes, servers, strict=True):
            result = box.run_python(
                "from container.agent.client.proxy import get_client; "
                "print(get_client().plugin('Marker').read(),open('private').read())"
            )
            assert result.success, result.stderr + result.error
            assert result.stdout.strip() == f"{label} {label}"
            with pytest.raises(PermissionError, match="不属于本任务"):
                TaskClient(server.location).call("Marker", "read")
            assert box.proxy_socket is not None
            with pytest.raises(RuntimeError, match="不属于本任务"):
                ClientProxyHandle(box.proxy_socket).call("Marker", "read")
    finally:
        for box, server in zip(boxes, servers, strict=True):
            box.stop()
            server.close()
    assert all(not check.allowed_pids for check in checks)


def test_system_user_required_refuses_before_start(local_config: ContainerConfig) -> None:
    from dataclasses import replace

    box = Container("strict", replace(local_config, require_system_user=True))
    with pytest.raises(ContainerUnavailableError, match="系统用户"):
        box.start("")
    assert not box.started and box.uid is None and not list(Path(local_config.base_dir).iterdir())


def test_failed_start_releases_identity_and_allows_retry(local_config: ContainerConfig) -> None:
    """服务端声明的是普通文件，非 root 不能擅自修改其权限或继续启动。"""
    box = Container("retry", local_config)
    not_socket = Path(local_config.base_dir) / "file"
    not_socket.touch(mode=0o644)
    before = not_socket.stat().st_mode
    with pytest.raises(ContainerUnavailableError, match="套接字"):
        box.start("", server_socket=not_socket)
    assert not_socket.stat().st_mode == before
    assert not box.started and box.uid is None and box.resident is None
    assert not list(Path(local_config.base_dir).glob("agent-retry-*"))
    try:
        box.start("")
        assert box.alive()
    finally:
        box.stop()


def test_workspace_readonly_children_removed_on_stop(local_config: ContainerConfig) -> None:
    """任务创建的不可写目录也必须由非特权后端回收。"""
    box = Container("cleanup", local_config)
    box.start("")
    assert box.workspace is not None and box.task_dir is not None
    root = box.task_dir
    locked = box.workspace.path / "locked"
    outside = Path(local_config.base_dir) / "other"
    outside.mkdir(mode=0o750)
    mode = outside.stat().st_mode
    (box.workspace.path / "elsewhere").symlink_to(outside, target_is_directory=True)
    try:
        result = box.run_python(
            "import os; os.mkdir('locked'); open('locked/entry','w').close(); os.chmod('locked',0)"
        )
        assert result.success, result.stderr + result.error
        box.stop()
        assert not root.exists() and box.uid is None
        assert outside.stat().st_mode == mode
    finally:
        if locked.exists():
            locked.chmod(0o700)
        box.stop()


def test_stop_releases_identity_even_on_cleanup_error(local_config: ContainerConfig,
                                                      monkeypatch: pytest.MonkeyPatch) -> None:
    box = Container("stop", local_config)
    check = CallerCheck(set(), None)
    box.start("", caller_check=check)
    assert box.workspace and check.allowed_pids
    def fail() -> None:
        raise OSError("测试清理失败")

    monkeypatch.setattr(box.workspace, "remove", fail)
    with pytest.raises(OSError, match="测试清理失败"):
        box.stop()
    assert not box.started and not check.allowed_pids and box.uid is None
    box.stop()


def test_probe_is_transient_and_checks_actual_bwrap_on_each_call(
    local_config: ContainerConfig, monkeypatch: pytest.MonkeyPatch,
) -> None:
    from dataclasses import replace

    box = Container("probe", replace(local_config, network=True))
    original = subprocess.run
    calls: list[list[str]] = []

    def recording(argv, *args, **kwargs):
        if Path(argv[0]).name == "bwrap":
            calls.append(argv)
        return original(argv, *args, **kwargs)

    monkeypatch.setattr(subprocess, "run", recording)
    assert box.probe()
    assert len(calls) == 1 and "--unshare-net" in calls[0] and "--unshare-user" in calls[0]
    assert "--bind" not in calls[0] and "/tmp/agent" not in calls[0]
    assert box.uid is None and not box.started and box.task_dir is None
    assert not list(Path(local_config.base_dir).iterdir())
    monkeypatch.setattr(Exec, "BINARY", "/bin/false")
    assert not Exec.available()
    with pytest.raises(ContainerUnavailableError, match="bwrap"):
        box.probe()
    with pytest.raises(ContainerUnavailableError, match="bwrap"):
        box.start("")
    assert not box.started and box.uid is None and box.proxy_process is None
    assert not list(Path(local_config.base_dir).glob("agent-probe-*"))


def test_namespace_denied_stops_before_proxy(local_config: ContainerConfig,
                                            monkeypatch: pytest.MonkeyPatch) -> None:
    """bwrap 存在但内核拒绝 userns 时，既不忽略失败，也不能在外部启动任务。"""
    calls = []

    def denied(argv, **kwargs):
        calls.append(argv)
        return subprocess.CompletedProcess(argv, 1, "", "bwrap: No permissions to create new namespace")

    monkeypatch.setattr(subprocess, "run", denied)
    box = Container("deny", local_config)
    try:
        with pytest.raises(ContainerUnavailableError, match="非 root user namespace"):
            box.start("")
        assert box.uid is None and not box.started and box.proxy_process is None
    finally:
        box.stop()
    assert len(calls) == 1 and "--unshare-user" in calls[0]


def test_probe_rejects_marker_without_executable_toolbox(tmp_path: Path) -> None:
    root = tmp_path / "rootfs"
    root.mkdir()
    (root / ".rootfs-source-digest").write_text("b" * 64, encoding="ascii")
    box = Container("empty", ContainerConfig(user_name="", rootfs_archive=str(root), base_dir=str(tmp_path)))
    with pytest.raises(ContainerUnavailableError):
        box.probe()
    assert list(tmp_path.iterdir()) == [root] and box.uid is None and not box.started


def test_nonroot_cannot_trigger_loop_mount(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    if os.geteuid() == 0:
        monkeypatch.setattr(os, "geteuid", lambda: 10001)
    image = tmp_path / "unmounted.squashfs"
    image.write_bytes(b"not a filesystem")
    box = Container("loop", ContainerConfig(user_name="", rootfs_archive=str(image), base_dir=str(tmp_path)))
    calls = []
    def forbid_mount(argv, **kwargs):
        calls.append(argv)
        return subprocess.CompletedProcess(argv, 1, "", "no mount")

    monkeypatch.setattr(subprocess, "run", forbid_mount)
    with pytest.raises(ContainerUnavailableError, match="squashfs"):
        box.start("")
    assert not calls and not box.started and box.uid is None
