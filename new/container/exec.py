"""命令执行：为一条命令组装隔离环境的启动参数"""
import os
import shutil
import subprocess
from collections.abc import Mapping, Sequence
from pathlib import Path

from container.env import Env
from container.limits import Limits
from container.types import ResourceLimits


class Exec:
    """为一条命令组装 bwrap 的启动参数。

    每次执行命令都新建一个隔离环境：以专用用户运行，根目录是只读的工具环境，
    工作目录可读写，/tmp 和用户目录是临时的，命令结束后隔离环境被回收。
    """

    #: bwrap 程序的名字。
    BINARY = "bwrap"

    def __init__(self, rootfs_dir: str, workspace_dir: str | None, user_uid: int, user_gid: int,
                 network: bool = False, mounts: Sequence[tuple[str, str, bool]] = (), *,
                 userns: bool = False):
        #: 只读的工具环境目录，作为容器的根目录。
        self.rootfs_dir = rootfs_dir
        #: 可读写的工作目录。
        self.workspace_dir = workspace_dir
        #: 容器内进程的用户号和组号。
        self.user_uid = user_uid
        self.user_gid = user_gid
        self.userns = userns
        #: 是否允许访问网络。
        self.network = network
        #: 额外挂载的目录，每项是 (宿主机路径, 容器内路径, 是否可写)。
        self.mounts = tuple(mounts)

    @staticmethod
    def available() -> bool:
        """快速检测 bwrap；非 root 还必须能够真实创建用户命名空间。"""
        binary = shutil.which(Exec.BINARY)
        if binary is None or os.geteuid() == 0:
            return binary is not None
        # 不使用宿主根目录；只读提供固定 true 和其动态加载器。完整工具环境由 Container.probe 验证。
        try:
            result = subprocess.run([
                binary, "--die-with-parent", "--unshare-user", "--uid", "65536", "--gid", "65536",
                "--unshare-pid", "--unshare-net", "--clearenv", "--ro-bind", "/usr/bin/true", "/true",
                "--ro-bind-try", "/lib", "/lib", "--ro-bind-try", "/lib64", "/lib64",
                "--ro-bind-try", "/usr/lib", "/usr/lib", "--", "/true",
            ], capture_output=True, timeout=5, check=False)
        except (OSError, subprocess.SubprocessError):
            return False
        return result.returncode == 0

    def build(self, command: Sequence[str], limits: ResourceLimits, env: Env,
              extra_env: Mapping[str, str] | None = None, cwd: str | None = None) -> list[str]:
        """返回启动隔离环境并执行 command 的完整命令行。

        command 是要在容器里执行的命令。
        limits 是这次执行的资源限制。
        env 用来生成容器内的环境变量，extra_env 是额外要带进去的变量。
        cwd 是命令的工作目录，默认是工作目录。
        """
        if not command:
            raise ValueError("命令不能为空")
        target_cwd = cwd or "/workspace"
        if not target_cwd.startswith("/"):
            raise ValueError("工作目录必须是绝对路径")
        argv = [
            self.BINARY,
            "--die-with-parent",
        ]
        if self.userns:
            if self.user_uid <= 0 or self.user_gid <= 0:
                raise ValueError("非 root 沙箱必须使用非零 uid/gid")
            argv += ["--unshare-user", "--uid", str(self.user_uid), "--gid", str(self.user_gid)]
        argv += [
            "--unshare-pid",
            "--unshare-ipc",
            "--unshare-uts",
        ]
        if not self.network:
            argv.append("--unshare-net")
        argv += [
            "--ro-bind", self.rootfs_dir, "/",
            "--dev", "/dev",
            "--proc", "/proc",
            "--tmpfs", "/tmp",
            "--tmpfs", env.home,
            "--tmpfs", "/skills",
        ]
        if self.network and os.path.isfile("/etc/resolv.conf"):
            # 开网时必须能用宿主的 DNS：rootfs 里的 /etc/resolv.conf 通常是空文件（从镜像解出），
            # 不挂会导致容器内"Could not resolve host"——共享了网络栈却解析不了服务名。
            # 必须排在 `--ro-bind <rootfs> /` 之后：bwrap 按顺序挂载，放前面会被根绑定盖掉。
            # 只读挂载；无网容器不挂，避免对宿主文件产生依赖。
            argv += ["--ro-bind", "/etc/resolv.conf", "/etc/resolv.conf"]
        if self.workspace_dir is None:
            argv += ["--tmpfs", "/workspace"]
        else:
            argv += ["--bind", self.workspace_dir, "/workspace"]
        argv += [
            "--chdir", target_cwd,
            "--hostname", "task",
            "--clearenv",
        ]
        for key, value in env.build(extra_env).items():
            argv += ["--setenv", key, value]
        for host_path, target_path, writable in self.mounts:
            argv += ["--dir", target_path]
            argv += ["--bind" if writable else "--ro-bind", host_path, target_path]
        if extra_env and extra_env.get("AGENT_CLIENT_SOCKET"):
            # 主线 socket 代理与独立内核的能力通道不同。仅只读挂载对应的脚本客户端。
            source = Path(__file__).resolve().parent / "incontainer"
            target = "/tmp/agent-client"
            argv += ["--dir", target, "--ro-bind", str(source), target, "--setenv", "PYTHONPATH", target]
        argv += ["--", *command]
        return argv

    def timeout_seconds(self, limits: ResourceLimits) -> float:
        """这次执行的运行时长上限，单位是秒。"""
        return self._limits(limits).timeout_seconds()

    def output_bytes(self, limits: ResourceLimits) -> int:
        """这次执行的输出大小上限，单位是字节。"""
        return self._limits(limits).output_bytes()

    def _limits(self, limits: ResourceLimits) -> Limits:
        """把资源限制换算成容器能使用的形式。"""
        return Limits(limits)
