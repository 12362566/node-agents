"""容器：一个任务使用一个，随任务启动而启动，随任务结束而停止"""
import os
import pathlib
import shutil
import stat
import subprocess
import sys
import tempfile
import time
import threading
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager, suppress
from contextvars import ContextVar
from typing import Any, TypedDict
from uuid import UUID

import Pyro5
import serpent

from container.cleanup import Cleanup
from container.errors import ContainerStartError, ContainerUnavailableError
from container.resident import ResidentHandle, ResidentProcess
from container.rootfs import Rootfs
from container.types import ContainerConfig, DirectoryMount, ExecResult, ResourceLimits
from container.user import TaskUser, child_identity
from container.workspace import Workspace

# 仅传给当前脚本；不能把并发节点的凭据写到任务共用的环境或容器属性。
topic_ticket: ContextVar[str | None] = ContextVar("topic_ticket", default=None)
_skill_scope: ContextVar[tuple["Container", object] | None] = ContextVar("skill_scope", default=None)


class _MountOptions(TypedDict, total=False):
    mount_ticket: str


class Container:
    """一个任务对应的容器。"""

    def __init__(self, task_id: str, config: ContainerConfig | None = None):
        self.task_id = task_id
        self.config = config or ContainerConfig(user_name="")
        self.user = TaskUser(task_id, require_system_user=self.config.require_system_user)
        self._caller_check: Any = None
        self._started = False
        self.task_dir: pathlib.Path | None = None
        self.rootfs: Rootfs | None = None
        self.workspace: Workspace | None = None
        self.resident: ResidentProcess | None = None
        self.resident_handle: ResidentHandle | None = None
        self.proxy_socket: pathlib.Path | None = None
        self.proxy_process: subprocess.Popen[str] | None = None
        self._proxy_log: Any = None
        self.process_ids: list[int] = []
        self.skill_mounts: tuple[DirectoryMount, ...] = ()
        self._skill_lock = threading.Lock()
        self._bindings: dict[object, tuple[DirectoryMount, ...]] = {}
        self._skill_views: dict[UUID, tuple[DirectoryMount, ...]] = {}

    @property
    def started(self) -> bool:
        return self._started

    @property
    def uid(self) -> int | None:
        return self.user.uid

    def probe(self) -> bool:
        """使用与正式执行相同的 bwrap 和限制做一次无网检查；失败抛 ContainerUnavailableError。

        不创建系统用户、任务工作区、套接字或常驻服务。不复用探测结果；冷归档仅临时解包。
        """
        identity = TaskUser("probe", require_system_user=self.config.require_system_user)
        try:
            # root 下用非特权数字身份试跑，不为探测创建/销毁系统账户。
            uid = identity.create() if os.geteuid() != 0 else 65534
            with tempfile.TemporaryDirectory(prefix=".agent-probe-", dir=self.config.base_dir) as scratch:
                rootfs = Rootfs(self.config.rootfs_archive, base_dir=self.config.base_dir)
                if rootfs.mounted:
                    if not rootfs.ready:
                        raise ContainerUnavailableError("探测不挂载 squashfs，请先准备只读工具环境")
                    directory = rootfs.target_dir
                else:
                    if not rootfs.directory and not rootfs.ready:
                        if not identity.namespace:
                            os.chmod(scratch, 0o755)
                        rootfs = Rootfs(self.config.rootfs_archive, base_dir=scratch)
                    directory = rootfs.prepare(uid, uid)
                self._probe_exec(directory, uid, uid, userns=identity.namespace)
            return True
        except (OSError, ValueError) as error:
            raise ContainerUnavailableError(f"沙箱预检失败：{error}") from error
        finally:
            identity.drop()

    def _probe_exec(self, directory: pathlib.Path, uid: int, gid: int, *, userns: bool) -> None:
        # 不启动监听器。workspace_dir=None 只挂私有 tmpfs；探测始终无网络、无技能、无 RPC。
        probe = ResidentProcess(self.config.base_dir, str(directory), None, uid, gid, userns=userns)
        probe.probe(self._default_limits())

    def start(self, server_location: str, *, caller_check: Any = None,
              server_socket: str | pathlib.Path | None = None) -> None:
        """启动容器：创建用户、目录、工具环境、工作目录、常驻进程与客户端代理。"""
        if self.started:
            raise ContainerStartError("容器已经启动")
        try:
            uid = self.user.create()
            if self.user.gid is None:
                raise ContainerUnavailableError("专用用户没有组号")
            gid = self.user.gid
            # 目录名带完整 task_id：进程重启后能从 task_id 精确定位 task_dir（恢复 workspace / 诊断），
            # 不必按前缀 glob 猜测。随机后缀仍由 mkdtemp 保证并发/重名不冲突。
            self.task_dir = pathlib.Path(
                tempfile.mkdtemp(prefix=f"agent-{self.task_id}-", dir=self.config.base_dir),
            )
            self.task_dir.chmod(0o700)
            if not self.user.namespace:
                os.chown(self.task_dir, uid, gid)
            # 工具环境按压缩包摘要共享、只读挂载；任务私有的是 workspace 与用户，不是 rootfs。
            self.rootfs = Rootfs(self.config.rootfs_archive, base_dir=self.config.base_dir)
            directory = self.rootfs.prepare(uid, gid)
            if self.user.namespace:
                self._probe_exec(directory, uid, gid, userns=True)
            self.workspace = Workspace(self.task_dir)
            self.workspace.create(uid, gid, userns=self.user.namespace)
            self.resident = ResidentProcess(
                self.task_dir,
                str(self.rootfs.target_dir),
                str(self.workspace.path),
                uid,
                gid,
                self.config.network,
                mounts=self._base_mounts(),
                userns=self.user.namespace,
            )
            self.resident.start()
            if server_socket is not None:
                self._prepare_server_socket(pathlib.Path(server_socket), uid, gid)
            proxy_dir = self._prepare_proxy_runtime(uid, gid)
            channel = self.task_dir
            if self.user.namespace:
                channel = self.task_dir / "rpc"
                channel.mkdir(mode=0o700)
                channel.chmod(0o700)
            self.proxy_socket = channel / "client.sock"
            log_path = self.task_dir / "proxy.log"
            self._proxy_log = open(log_path, "ab")
            self.proxy_process = subprocess.Popen(
                [sys.executable if self.user.namespace else "/usr/bin/python3",
                 str(proxy_dir / "proxy_runner.py"), str(self.proxy_socket), server_location,
                 *([str(uid), str(gid)] if self.user.namespace else [])],
                cwd=str(proxy_dir),
                env={"PYTHONPATH": str(proxy_dir), "PYTHONUNBUFFERED": "1"},
                stdout=self._proxy_log,
                stderr=self._proxy_log,
                text=True,
                **child_identity(uid, gid, userns=self.user.namespace),
            )
            proxy_deadline = time.monotonic() + 5.0
            while not self.proxy_socket.exists():
                if self.proxy_process.poll() is not None:
                    raise ContainerStartError(f"客户端代理退出: {self._proxy_tail(log_path)}")
                if time.monotonic() > proxy_deadline:
                    raise ContainerStartError("客户端代理没有启动")
                time.sleep(0.02)
            self.process_ids = [self.proxy_process.pid]
            if caller_check is not None:
                self._caller_check = caller_check
                caller_check.allowed_uid = self.user.host_uid
                caller_check.allow_pid(self.proxy_process.pid)
            self.resident_handle = ResidentHandle(self.resident.socket_path)
            self._started = True
        except Exception:
            with suppress(Exception):
                self.stop()
            raise

    def run(self, command: list[str], limits: ResourceLimits | None = None,
            env: dict[str, str] | None = None, cwd: str | None = None,
            network: bool | None = None) -> ExecResult:
        """在容器里执行一条命令，返回执行结果。

        ``network`` 为 None 时沿用容器默认（ContainerConfig.network）；显式给出则只对这一次
        执行生效——用于让参数已经 ScopeGuard 校验的传输工具（如 sqlmap）单独出网，而模型
        任意代码（shell / python_script）仍留在无网容器里。调用方负责只对已校验的命令放开。
        """
        self._require_started()
        if self.resident_handle is None:
            raise ContainerStartError("常驻进程没有启动")
        with self._command_options() as options:
            return self.resident_handle.run(command, limits or self._default_limits(), env=env, cwd=cwd,
                                            network=network, **options)

    def run_python(self, code: str, limits: ResourceLimits | None = None) -> ExecResult:
        """在容器里执行一段 Python 代码，返回执行结果。"""
        self._require_started()
        if self.resident_handle is None:
            raise ContainerStartError("常驻进程没有启动")
        env = {"AGENT_CLIENT_SOCKET": "/tmp/agent/client.sock"} if self.proxy_socket is not None else None
        if env is not None and (ticket := topic_ticket.get()) is not None:
            env["AGENT_TOPIC_TICKET"] = ticket
        with self._command_options() as options:
            return self.resident_handle.run_python(code, limits or self._default_limits(), env=env, **options)

    @contextmanager
    def bind_skills(self, mounts: tuple[DirectoryMount, ...]) -> Iterator[None]:
        """工具作用域可跨 to_thread 传递，作用域外的副本不能回退到宿主并集。"""
        self._check_skill_mounts(mounts)
        key = object()
        with self._skill_lock:
            self._bindings[key] = mounts
        token = _skill_scope.set((self, key))
        try:
            yield
        finally:
            _skill_scope.reset(token)
            with self._skill_lock:
                del self._bindings[key]

    @contextmanager
    def _command_options(self) -> Iterator[_MountOptions]:
        scope = _skill_scope.get()
        if scope is not None:
            owner, key = scope
            with owner._skill_lock:
                selected = owner._bindings.get(key)
                # 同一任务恢复后可以沿用旧的无技能句柄，不得把版本路径转交另一容器。
                if selected is None or owner.task_id != self.task_id or (owner is not self and selected):
                    raise ValueError("技能绑定已过期或不属于本任务")
        else:
            with self._skill_lock:
                if self._bindings:
                    raise ValueError("存在活动工具，请显式绑定技能")
                active: dict[str, pathlib.Path] = {}
                for view in self._skill_views.values():
                    for mount in view:
                        if active.setdefault(mount.target, mount.source) != mount.source:
                            raise ValueError(f"技能挂载路径冲突，请显式绑定版本: {mount.target}")
                selected = self.skill_mounts
        # 常驻端默认只有基础挂载。空集不签发票据，兼容原有宿主句柄。
        if not selected:
            yield {}
            return
        if self.resident is None:
            raise ContainerStartError("常驻进程没有启动")
        mounts = tuple((str(m.source), m.target, False) for m in selected)
        with self.resident.mount_ticket(mounts) as ticket:
            yield {"mount_ticket": ticket}

    def _base_mounts(self) -> tuple[tuple[str, str, bool], ...]:
        assert self.task_dir is not None
        # 非 root 任务不能接触 resident.sock、代理代码、日志或任何其他任务目录。
        if self.user.namespace:
            mounts = [(str(self.task_dir / "rpc"), "/tmp/agent", False)]
        else:
            mounts = [(str(self.task_dir), "/tmp/agent", True)]
        return tuple(mounts)

    def stop(self) -> None:
        """先撤销代理权限；即使某一步失败，也继续释放其余资源并重置对象。"""
        with ExitStack() as cleanup:
            # 回调按注册的逆序执行。
            cleanup.callback(self._reset_state)
            cleanup.callback(self.user.drop)
            if self.task_dir is not None:
                cleanup.callback(shutil.rmtree, self.task_dir, ignore_errors=True)
            if self.workspace is not None:
                cleanup.callback(self.workspace.remove)
            if self.rootfs is not None:
                cleanup.callback(self.rootfs.remove)
            if self.resident is not None:
                cleanup.callback(self.resident.stop)
            if self._proxy_log is not None:
                cleanup.callback(self._proxy_log.close)
            if self.proxy_process is not None:
                cleanup.callback(Cleanup.terminate, self.proxy_process)
            if self._caller_check is not None:
                cleanup.callback(self._caller_check.allowed_pids.difference_update, self.process_ids)

    def alive(self) -> bool:
        """常驻进程和客户端代理是否都还在运行。"""
        if self.resident_handle is None:
            return False
        if self.proxy_process is not None and self.proxy_process.poll() is not None:
            return False
        return self.resident_handle.ping()

    def _require_started(self) -> None:
        if not self._started:
            raise RuntimeError("容器还没有启动")

    def _prepare_server_socket(self, path: pathlib.Path, uid: int, gid: int) -> None:
        if self.user.namespace:
            # TaskServer 已用私有目录和 0600 套接字；仅核验，不能改写调用方的父目录。
            parent, entry = path.parent.lstat(), path.lstat()
            if (not stat.S_ISDIR(parent.st_mode) or not stat.S_ISSOCK(entry.st_mode)
                    or parent.st_uid != self.user.host_uid or entry.st_uid != self.user.host_uid
                    or stat.S_IMODE(parent.st_mode) != 0o700 or stat.S_IMODE(entry.st_mode) != 0o600):
                raise ContainerUnavailableError("任务服务端套接字或目录权限不安全")
            return
        os.chown(path.parent, uid, gid)
        os.chmod(path.parent, 0o700)
        os.chown(path, uid, gid)
        os.chmod(path, 0o600)

    def _prepare_proxy_runtime(self, uid: int, gid: int) -> pathlib.Path:
        proxy_dir = self.task_dir / "proxy"  # type: ignore[union-attr]
        proxy_dir.mkdir()
        if not self.user.namespace:
            os.chown(proxy_dir, uid, gid)
        proxy_dir.chmod(0o755)
        shutil.copy2(pathlib.Path(__file__).with_name("credentials.py"), proxy_dir / "credentials.py")
        source = pathlib.Path(__file__).parent / "agent" / "client"
        shutil.copy2(source / "client.py", proxy_dir / "client.py")
        shutil.copy2(source / "proxy_runner.py", proxy_dir / "proxy_runner.py")
        shutil.copytree(pathlib.Path(Pyro5.__file__).parent, proxy_dir / "Pyro5")
        shutil.copy2(pathlib.Path(serpent.__file__), proxy_dir / "serpent.py")
        for path in proxy_dir.rglob("*"):
            os.chmod(path, 0o755 if path.is_dir() else 0o644)
        return proxy_dir

    @staticmethod
    def _proxy_tail(path: pathlib.Path) -> str:
        try:
            return path.read_text(encoding="utf-8")[-500:]
        except OSError:
            return ""

    def _reset_state(self) -> None:
        """清掉指向已回收资源的对象状态；失败或停止后容器对象不留活引用。"""
        self._caller_check = None
        self.resident_handle = None
        self.proxy_socket = None
        self.proxy_process = None
        self._proxy_log = None
        self.process_ids = []
        self.task_dir = None
        self.rootfs = None
        self.workspace = None
        self.resident = None
        self._started = False

    def _default_limits(self) -> ResourceLimits:
        return ResourceLimits(
            max_processes=self.config.max_processes,
            memory_limit=self.config.memory_limit,
            timeout=self.config.timeout,
            output_limit=self.config.output_limit,
        )

    def track_skill_view(self, node_id: UUID, mounts: tuple[DirectoryMount, ...]) -> None:
        """仅供无绑定的宿主调用检测歧义，不把节点目录并入共享挂载。"""
        with self._skill_lock:
            if mounts:
                self._skill_views[node_id] = mounts
            else:
                self._skill_views.pop(node_id, None)

    def set_skill_mounts(self, mounts: tuple[DirectoryMount, ...]) -> None:
        """更新生效技能的只读目录声明，停用后后续执行不再可见。"""
        self._check_skill_mounts(mounts)
        with self._skill_lock:
            self.skill_mounts = mounts

    @staticmethod
    def _check_skill_mounts(mounts: tuple[DirectoryMount, ...]) -> None:
        if not isinstance(mounts, tuple):
            raise TypeError("技能挂载必须是元组")
        for mount in mounts:
            if not isinstance(mount, DirectoryMount):
                raise TypeError("技能挂载必须是 DirectoryMount")
            if not mount.readonly:
                raise ValueError("技能挂载必须是只读")
            name = pathlib.PurePosixPath(mount.target).name
            if not name or name in (".", "..") or mount.target != f"/skills/{name}":
                raise ValueError("技能挂载必须在 /skills 的直接子目录")
