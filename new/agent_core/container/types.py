"""类型定义：容器模块共用的数据类型与冻结接口"""
from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from enum import StrEnum
from pathlib import Path
from typing import Protocol


class NetworkPolicy(StrEnum):
    """每次调用生效的网络策略。"""

    NONE = "none"
    SHARED_BACKEND = "shared_backend"


@dataclass(frozen=True)
class DirectoryMount:
    """只读资源的挂载声明；构造时不接触容器。"""

    source: Path
    target: str
    readonly: bool = True


@dataclass(frozen=True)
class ClientChannel:
    """一次 CallSandbox 拥有的私有 Unix socket 目录（只读 FD 挂载到容器固定路径）。"""

    source_dir: Path
    socket_name: str = "client.sock"
    container_dir: str = "/tmp/agent"

    @property
    def container_socket(self) -> str:
        return f"{self.container_dir}/{self.socket_name}"


@dataclass(frozen=True)
class ContainerConfig:
    """创建一个容器时使用的配置。"""

    #: 本任务的专用系统用户的用户名。
    user_name: str
    #: 本任务专用用户的用户号。创建用户之后才能确定。
    uid: int | None = None
    #: 本任务专用用户的组号。创建用户之后才能确定。
    gid: int | None = None
    #: 工具环境的压缩包路径。
    rootfs_archive: str = ""
    #: 任务目录的父目录。默认是 /var/tmp。
    base_dir: str = "/var/tmp"
    #: 是否允许容器访问网络。默认不允许。
    network: bool = False
    #: 单条命令的默认超时时间，单位是秒。
    timeout: float = 60.0
    #: 单条命令的输出大小上限，单位是字节。超过时命令被结束并报错。
    output_limit: int = 1_000_000
    #: 容器内最多能同时运行的进程数。
    max_processes: int = 128
    #: 容器内能使用的内存上限，单位是字节。None 表示不限制。
    memory_limit: int | None = 2 * 1024 * 1024 * 1024
    #: 传统 Container 如需宿主侧每任务一个系统用户，可禁止非 root 模式。
    require_system_user: bool = False


@dataclass(frozen=True)
class ResourceLimits:
    """一次执行的资源限制。"""

    #: 最多能同时运行的进程数（RLIMIT_NPROC 硬上限）。
    max_processes: int = 128
    #: 能使用的内存上限，单位是字节（RLIMIT_AS）。None 或 0 表示不限制。
    memory_limit: int | None = 2 * 1024 * 1024 * 1024
    #: core 文件上限（RLIMIT_CORE）。None 按 0 处理（禁用 core dump）。
    core_limit: int | None = 0
    #: 运行时长上限，单位是秒。
    timeout: float = 60.0
    #: 输出大小上限，单位是字节。
    output_limit: int = 1_000_000


@dataclass(frozen=True)
class ExecResult:
    """一次命令执行的结果。"""

    #: 命令是否正常结束。退出码是 0 时为 True。
    success: bool
    #: 命令的退出码。命令被结束时为 None。
    exit_code: int | None = None
    #: 标准输出。
    stdout: str = ""
    #: 标准错误。
    stderr: str = ""
    #: 出错时的说明。
    error: str = ""
    #: 实际运行的时间，单位是毫秒。
    duration_ms: int = 0
    #: 执行这条命令时的隔离/身份元数据（只读引用，不含正文）。
    extra: dict[str, str] = field(default_factory=dict[str, str])


@dataclass(frozen=True)
class ToolboxRef:
    """任务持有的只读 toolbox rootfs 引用。"""

    #: toolbox 压缩包；由 TaskContainer 解压并持有。
    archive: Path | None = None
    #: 已解压的 toolbox 目录；由调用方持有，TaskContainer 不修改/不删除。
    directory: Path | None = None
    #: 可选 sha256 摘要；提供时在解压前校验。
    digest: str | None = None


@dataclass(frozen=True)
class RuntimePolicy:
    """容器内核的任务级运行策略（不来自模型输入）。"""

    #: 任务目录的父目录。
    base_dir: str = "/var/tmp"
    #: bwrap 程序名或路径；必须存在且支持 --bind-fd/--ro-bind-fd。
    bwrap_binary: str = "bwrap"
    #: 共享后端网络时只读挂载的固定解析文件源。
    resolv_conf: str = "/etc/resolv.conf"
    hosts: str = "/etc/hosts"
    #: 每次调用至少允许的进程数（供产品冻结更高的安全下限）。
    min_processes: int = 1
    #: 可选外部任务根目录（受信任操作员控制台绑定）；为空时由内核创建并回收。
    task_root: str | None = None


@dataclass(frozen=True)
class CallScope:
    """一次调用（命令/脚本/采集/浏览器/控制台）的隔离范围。"""

    task_id: str
    call_id: str
    node_id: str
    branch_id: str
    visit: int
    workspace: OpaqueWorkspaceHandle
    readonly_layers: tuple[DirectoryMount, ...]
    network: NetworkPolicy
    limits: ResourceLimits
    env_allowlist: tuple[str, ...]
    pty: bool = False
    #: 仅允许经容器内 client 调宿主插件：强制无网络、工作区只读，不提供目标侧能力。
    plugin_only: bool = False


@dataclass(frozen=True)
class CaptureRequest:
    """固定 HTTP 采集 helper 的输入（不含命令、环境或输出路径）。"""

    url: str
    method: str = "GET"
    headers: tuple[tuple[str, str], ...] = ()
    body: bytes = b""
    #: 有界的 Netscape cookie 快照字节（请求前加载；超出上限 fail-closed）。
    cookie_snapshot: bytes = b""
    timeout: float | None = None
    tls_verify: bool = True


@dataclass(frozen=True)
class CaptureResult:
    """一次固定 HTTP 采集的结果。"""

    ok: bool
    status_code: int | None = None
    headers: tuple[tuple[str, str], ...] = ()
    body: bytes = b""
    #: 有界的 Netscape cookie jar 字节（含快照与响应 Set-Cookie 更新）。
    cookiejar: bytes = b""
    error: str = ""
    duration_ms: int = 0
    truncated: bool = False
    isolation: str = "native_bwrap_private_workspace"
    #: 本次隔离的只读元数据（workspace handle/device/inode/network/limits 读回等）。
    extra: dict[str, str] = field(default_factory=dict[str, str])


class OpaqueWorkspaceHandle(Protocol):
    """产品提供的不透明 node/visit 工作区句柄。

    open_fd 每次返回一个新的目录 FD，调用方负责关闭；identity 必须提供
    与真实目录一致的 device/inode（owner 可选）用于挂载前只读核对；
    handle_id 是进入收据/事件的稳定不透明引用。
    """

    def open_fd(self) -> int: ...

    def identity(self) -> Mapping[str, str]: ...

    @property
    def handle_id(self) -> str: ...


class PtyHandle(Protocol):
    """同一内核创建的交互 PTY 句柄。"""

    @property
    def pid(self) -> int: ...

    async def write(self, data: bytes) -> None: ...

    async def read(self, timeout: float | None = None) -> bytes: ...

    async def wait(self, timeout: float | None = None) -> int: ...

    async def close(self) -> None: ...


class CallSandbox(Protocol):
    """一次调用的短生命周期执行面；每次 exec/capture/pty 创建新 bwrap 隔离。"""

    async def exec(self, argv: Sequence[str], *, cwd: str = "/workspace",
                   input_text: str | None = None) -> ExecResult: ...

    async def capture_http(self, request: CaptureRequest) -> CaptureResult: ...

    async def open_pty(self, argv: Sequence[str]) -> PtyHandle: ...

    async def close(self) -> None: ...


class TaskContainer(Protocol):
    """任务持有的基础 rootfs/进程；每次调用通过 open_call 取得独立隔离。"""

    async def start(self, *, rootfs_ref: ToolboxRef,
                    runtime_policy: RuntimePolicy) -> None: ...

    async def open_call(self, scope: CallScope) -> CallSandbox: ...

    async def console(self, *, task_id: str, operator_request_ref: str,
                      network: NetworkPolicy, limits: ResourceLimits,
                      pty: bool = False) -> CallSandbox: ...

    async def close(self) -> None: ...
