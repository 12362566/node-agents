"""常驻进程：在任务期间一直运行，接收命令并在隔离环境里执行"""
import json
import os
import pathlib
import shutil
import socket
import subprocess
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from uuid import uuid4
from dataclasses import asdict
from typing import Any

from container.credentials import read_peer_credentials
from container.env import Env
from container.errors import ContainerUnavailableError, ResidentProcessError
from container.exec import Exec
from container.kernel import userns_command
from container.types import ExecResult, ResourceLimits
from container.user import child_identity


class ResidentProcess:
    """容器的常驻进程。"""

    MAX_CONCURRENT = 4

    def __init__(self, task_dir: str | pathlib.Path, rootfs_dir: str, workspace_dir: str | None,
                 user_uid: int, user_gid: int, network: bool = False,
                 mounts: tuple[tuple[str, str, bool], ...] = (), *, userns: bool = False):
        self.task_dir = pathlib.Path(task_dir)
        self.userns = userns
        self._thread: threading.Thread | None = None
        self.rootfs_dir = rootfs_dir
        self.workspace_dir = workspace_dir
        self.user_uid = user_uid
        self.user_gid = user_gid
        self.network = network
        self.mounts = mounts
        self._ticket_lock = threading.Lock()
        self._tickets: dict[str, tuple[tuple[str, str, bool], ...]] = {}
        self.socket_path: pathlib.Path = self.task_dir / "resident.sock"
        self._server: socket.socket | None = None
        self._closed = False

    def _listen(self) -> socket.socket:
        """同步完成绑定和监听，避免路径已出现、实际尚未就绪的竞态。"""
        server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            server.bind(str(self.socket_path))
            os.chmod(self.socket_path, 0o600)
            if not self.userns:
                os.chown(self.socket_path, self.user_uid, self.user_gid)
            server.listen()
        except BaseException:
            server.close()
            raise
        self._server = server
        self._closed = False
        return server

    def start(self) -> None:
        """监听成功后才启动接收线程，绑定失败由容器启动流程直接回滚。"""
        server = self._listen()
        thread = threading.Thread(target=self._accept, args=(server,), daemon=True)
        thread.start()
        self._thread = thread

    def serve(self) -> None:
        """阻塞接收命令，直到 stop 被调用。"""
        self._accept(self._listen())

    def _accept(self, server: socket.socket) -> None:
        while not self._closed:
            try:
                connection, _ = server.accept()
            except OSError:
                break
            thread = threading.Thread(target=self._handle, args=(connection,), daemon=True)
            thread.start()

    def stop(self) -> None:
        """停止接收命令。"""
        self._closed = True
        server = self._server
        self._server = None
        if server is not None:
            try:
                server.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            server.close()
        if self._thread is not None:
            self._thread.join(timeout=5)
            self._thread = None
        if self.socket_path.exists():
            try:
                self.socket_path.unlink()
            except OSError:
                pass

    def _handle(self, connection: socket.socket) -> None:
        try:
            # 常驻端口仅供同一宿主进程内的 ResidentHandle 使用，不是沙箱的 RPC 入口。
            if self.userns and read_peer_credentials(connection)[:2] != (os.getpid(), os.geteuid()):
                raise PermissionError("常驻服务只接受宿主进程的命令")
            raw = connection.recv(1_000_000)
            if not raw:
                return
            request = json.loads(raw.decode("utf-8"))
            if request.get("op") == "ping":
                response = {"ok": True, "result": {"pid": os.getpid()}}
            elif request.get("op") == "run":
                response = {"ok": True, "result": asdict(self._run(request))}
            elif request.get("op") == "python":
                request["command"] = ["python3", "-c", str(request.get("code", ""))]
                response = {"ok": True, "result": asdict(self._run(request))}
            else:
                response = {"ok": False, "error": "未知操作"}
            connection.sendall((json.dumps(response, ensure_ascii=False) + "\n").encode("utf-8"))
        except Exception as error:
            try:
                connection.sendall((json.dumps({"ok": False, "error": str(error)}) + "\n").encode("utf-8"))
            except OSError:
                pass
        finally:
            connection.close()

    @staticmethod
    def _with_limits(argv: list[str], limits: ResourceLimits) -> list[str]:
        """用启动器设置 rlimit 后再 exec bwrap，限制会由 bwrap 及子进程继承。"""
        if limits.max_processes <= 0 and limits.memory_limit is None:
            return argv
        bwrap = shutil.which(argv[0]) or argv[0]
        script = "import os,resource,sys;"
        if limits.max_processes > 0:
            script += f"resource.setrlimit(resource.RLIMIT_NPROC, ({limits.max_processes}, {limits.max_processes}));"
        if limits.memory_limit is not None and limits.memory_limit > 0:
            script += f"resource.setrlimit(resource.RLIMIT_AS, ({limits.memory_limit}, {limits.memory_limit}));"
        script += f"os.execv({bwrap!r}, {argv!r})"
        return [shutil.which("python3") or "/usr/bin/python3", "-c", script]

    def probe(self, limits: ResourceLimits) -> None:
        """只允许使用无宿主工作区的临时执行器运行固定程序，回读真实身份与挂载权限。"""
        if self.network or self.mounts or self.workspace_dir is not None:
            raise ContainerUnavailableError("沙箱探测必须无网且不带任务挂载")
        command = [
            "python3", "-I", "-S", "-c",
            "import json, os, resource; "
            "print(os.getuid(), os.getgid(), bool(os.statvfs('/').f_flag & os.ST_RDONLY), "
            "os.access('/workspace',os.W_OK))",
        ]
        result = self._run({"command": command, "limits": asdict(limits)})
        if not result.success or result.stdout.strip() != f"{self.user_uid} {self.user_gid} True True":
            reason = result.error or result.stderr.strip() or "沙箱身份或挂载核验失败"
            mode = "非 root user namespace" if self.userns else "系统用户"
            raise ContainerUnavailableError(f"bwrap {mode} 不可用：{reason[:512]}")

    @contextmanager
    def mount_ticket(self, mounts: tuple[tuple[str, str, bool], ...]) -> Iterator[str]:
        """每条命令一张宿主票据，命令取得不可变元组后不再依赖票据。"""
        ticket = uuid4().hex
        with self._ticket_lock:
            self._tickets[ticket] = mounts
        try:
            yield ticket
        finally:
            with self._ticket_lock:
                self._tickets.pop(ticket, None)

    def _command_mounts(self, request: dict[str, Any]) -> tuple[tuple[str, str, bool], ...]:
        ticket = request.get("mount_ticket")
        if ticket is None:
            return self.mounts
        with self._ticket_lock:
            mounts = self._tickets.pop(ticket, None) if isinstance(ticket, str) else None
        if mounts is None:
            raise ValueError("命令挂载引用无效或已过期")
        return self.mounts + mounts

    def _run(self, request: dict[str, Any]) -> ExecResult:
        limits = ResourceLimits(**request["limits"])
        command = [str(item) for item in request["command"]]
        if self.userns:
            command = userns_command(pathlib.Path(self.rootfs_dir), limits, command)
        executor = Exec(
            self.rootfs_dir, self.workspace_dir, self.user_uid, self.user_gid,
            network=(self.network if request.get("network") is None else bool(request["network"])),
            mounts=self._command_mounts(request), userns=self.userns,
        )
        argv = executor.build(
            command,
            limits,
            Env("/home/sandbox"),
            extra_env=request.get("env"),
            cwd=request.get("cwd"),
        )
        started = time.monotonic()
        limited = argv if self.userns else self._with_limits(argv, limits)
        try:
            completed = subprocess.run(
                limited,
                capture_output=True,
                text=True,
                timeout=limits.timeout,
                check=False,
                **child_identity(self.user_uid, self.user_gid, userns=self.userns),
            )
        except subprocess.TimeoutExpired:
            return ExecResult(False, None, "", "", "命令超时", int((time.monotonic() - started) * 1000))
        except Exception as error:
            return ExecResult(False, None, "", "", str(error), int((time.monotonic() - started) * 1000))
        duration = int((time.monotonic() - started) * 1000)
        if len(completed.stdout) + len(completed.stderr) > limits.output_limit:
            return ExecResult(False, completed.returncode, completed.stdout, completed.stderr,
                              "输出超过大小上限", duration)
        return ExecResult(
            completed.returncode == 0,
            completed.returncode,
            completed.stdout,
            completed.stderr,
            "",
            duration,
        )


class ResidentHandle:
    """宿主机上用来和常驻进程通讯的一端。"""

    def __init__(self, socket_path: str | pathlib.Path):
        self.socket_path = pathlib.Path(socket_path)

    def run(self, command: list[str], limits: ResourceLimits, env: dict[str, str] | None = None,
            cwd: str | None = None, network: bool | None = None, *,
            mount_ticket: str | None = None) -> ExecResult:
        payload = {
            "op": "run",
            "mount_ticket": mount_ticket,
            "command": command,
            "limits": asdict(limits),
            "env": env,
            "cwd": cwd,
            "network": network,
        }
        return ExecResult(**self._request(payload, limits.timeout + 5))

    def run_python(self, code: str, limits: ResourceLimits, env: dict[str, str] | None = None, *,
                   mount_ticket: str | None = None) -> ExecResult:
        payload = {"op": "python", "code": code, "limits": asdict(limits), "env": env, "mount_ticket": mount_ticket}
        return ExecResult(**self._request(payload, limits.timeout + 5))

    def ping(self) -> bool:
        try:
            self._request({"op": "ping"}, 5.0)
            return True
        except Exception:
            return False

    def close(self) -> None:
        return None

    def _request(self, payload: dict[str, Any], timeout: float) -> dict[str, Any]:
        connection = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        connection.settimeout(timeout)
        try:
            connection.connect(str(self.socket_path))
            connection.sendall((json.dumps(payload, ensure_ascii=False) + "\n").encode("utf-8"))
            raw = connection.recv(4_000_000)
        finally:
            connection.close()
        if not raw:
            raise ResidentProcessError("常驻进程没有返回结果")
        response = json.loads(raw.decode("utf-8"))
        if not response.get("ok"):
            raise ResidentProcessError(response.get("error", "常驻进程出错"))
        return response["result"]
