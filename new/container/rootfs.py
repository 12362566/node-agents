"""工具环境：按内容摘要寻址、跨任务常驻的只读运行环境。

工具环境对所有任务内容相同且只以 ``--ro-bind`` 挂载，因此不需要每个任务各准备一份：
同一产物（按内容 sha256 识别）只准备一次，放在 ``<base_dir>/rootfs-shared/<digest>/`，
所有任务、所有进程只读引用。任务私有的是工作区与用户，不是工具环境。

两种产物形态，按文件名分流：
- ``.squashfs``（推荐）：块压缩、随机访问的只读文件系统。``prepare`` 只做
  ``mount -o ro,loop``（实测 ~0.05s），不预解压；内核按需解压要读的块。运行时零额外磁盘。
- 其他（tar.gz 等）：``prepare`` 经框架安全解包器解压一次（实测 ~30s，其中 gzip 单线程
  解压 ~10s + 写 1.6GB ~10s 为格式/I/O 下限），之后任务只读挂载目录。

- 目录常驻：共享目录不随单个任务释放而删除。任务顺序执行时后一个任务仍能命中——
  引用计数会让串行任务之间共享目录永远不存活（最后一个任务一释放就删，下一个重解压）。
- 发布原子：解压到同级临时目录后 ``os.rename`；squashfs 则先 mount 再对外可见。中途崩溃只留临时残留。
- 不 chown：bwrap 只读挂载不依赖目录属主；共享目录属主保持为启动进程（root）。
- 旧摘要清理：镜像升级后旧目录由 ``prune_stale`` 显式清理，不自动堆积。
- 挂载常驻：squashfs 挂载不随任务卸载；进程退出时由 ``atexit`` 统一卸载，避免残留 loop 设备。
"""
import atexit
import os
import pathlib
import shutil
import subprocess
import threading
import uuid

from container.errors import ContainerUnavailableError
from container.kernel import extract_toolbox, toolbox_archive_digest, toolbox_directory_digest

#: 共享根文件系统存放目录名（位于 ContainerConfig.base_dir 之下）。
SHARED_ROOTFS_DIR = "rootfs-shared"

#: bwrap 以 tmpfs/bind 覆盖的挂载点；只读 rootfs（`--ro-bind <rootfs> /`）必须预先包含
#: 这些目录，否则 bwrap 报 "Can't create file <mnt>: Read-only file system"。
#: toolbox 镜像只保证 /workspace，其余由本模块在发布前补齐。
REQUIRED_MOUNT_POINTS: tuple[str, ...] = ("/skills", "/home/sandbox", "/tmp", "/workspace")

#: 进程内互斥：同一摘要并发首次准备只解压一次。
_lock = threading.Lock()

#: squashfs 产物扩展名。
SQUASHFS_SUFFIX = ".squashfs"

#: 本进程已建立的 squashfs 挂载点 {挂载点: 镜像路径}；退出时统一卸载。
_mounts: dict[str, str] = {}
_mounts_lock = threading.Lock()
_atexit_registered = False


def archive_digest(archive: str | pathlib.Path, *, chunk: int = 1 << 20) -> str:
    """压缩包内容 sha256；作为共享目录名。委托框架 ``toolbox_archive_digest``（同一摘要口径）。"""
    return toolbox_archive_digest(archive)


def is_squashfs(archive: str | pathlib.Path) -> bool:
    return str(archive).endswith(SQUASHFS_SUFFIX)


def is_directory(archive: str | pathlib.Path) -> bool:
    """产物是否已是一个 rootfs 目录（随容器镜像分发的形态）。"""
    return pathlib.Path(archive).is_dir()


class Rootfs:
    """任务引用的共享只读工具环境。

    目录模式（产物本身是目录，推荐容器部署）：直接引用，不解压、不挂载、不复制。
    rootfs 生命周期完全等于镜像生命周期——升级镜像即替换，无数据卷、无旧摘要清理。
    共享模式（传入 ``base_dir``）：目录由 ``archive`` 内容摘要决定，跨任务常驻。
    私有模式（只传 ``target_dir``，旧语义）：在 ``target_dir`` 下解压任务私有的一份。
    """

    def __init__(self, archive: str | pathlib.Path, target_dir: str | pathlib.Path | None = None,
                 *, base_dir: str | pathlib.Path | None = None):
        #: 工具环境产物路径：目录（推荐）、.squashfs 或 tar.gz 等压缩包。
        self.archive = pathlib.Path(archive)
        self._private_dir = pathlib.Path(target_dir) if target_dir is not None else None
        self._base_dir = pathlib.Path(base_dir) if base_dir is not None else None
        #: 解压后（或共享）的目录；prepare 之后可用。
        self._target: pathlib.Path | None = None
        self._digest: str | None = None
        self._shared = False
        self._directory = is_directory(self.archive)

    @property
    def target_dir(self) -> pathlib.Path:
        """工具环境目录。未 prepare 时返回将要使用的路径（不触发解压）。"""
        if self._directory:
            return self.archive
        if self._target is not None:
            return self._target
        if self._base_dir is not None:
            return self._base_dir / SHARED_ROOTFS_DIR / (self._digest or archive_digest(self.archive))
        if self._private_dir is not None:
            return self._private_dir
        return pathlib.Path("/nonexistent")

    @property
    def digest(self) -> str | None:
        """压缩包内容摘要；prepare 之后可用。"""
        return self._digest

    @property
    def directory(self) -> bool:
        """是否为已解包的目录产物（随镜像分发，无需任何准备）。"""
        return self._directory

    @property
    def shared(self) -> bool:
        return self._shared

    @property
    def mounted(self) -> bool:
        """是否为 squashfs 挂载（而非解压目录）。"""
        return not self._directory and is_squashfs(self.archive)

    @property
    def ready(self) -> bool:
        """squashfs 只有确实挂载时才算就绪，不能只看空目录。"""
        if self.mounted:
            return _is_mount_point(self.target_dir)
        return self.target_dir.is_dir()

    def prepare(self, owner_uid: int, owner_gid: int) -> pathlib.Path:
        """确保工具环境就绪并返回目录。

        目录模式：产物已是目录，直接返回；``owner_uid/gid`` 与 ``base_dir`` 均被忽略。
        共享模式：按摘要复用已发布目录；squashfs 产物挂载（~0.05s），其他产物原子解压发布。
        ``owner_uid/gid`` 被忽略。
        私有模式：在 target_dir 下解压一份并把属主设为 owner_uid/owner_gid。
        压缩包不存在或解压失败时抛出 ContainerUnavailableError。
        """
        if self._directory:
            self._digest = toolbox_directory_digest(self.archive)
            self._target = self.archive
            return self.archive
        self._digest = archive_digest(self.archive)
        if self._base_dir is not None:
            self._shared = True
            target = self._base_dir / SHARED_ROOTFS_DIR / self._digest
            self._target = target
            if self.mounted:
                _ensure_mounted(target, self.archive)
            else:
                self._ensure_shared_extracted(target, self.archive)
            return target
        private = self._private_dir
        if private is None:
            raise ContainerUnavailableError("工具环境缺少目标目录")
        self._target = private
        if private.exists():
            raise ContainerUnavailableError(f"工具环境目录已存在: {private}")
        if self.mounted:
            raise ContainerUnavailableError("squashfs 工具环境必须以共享模式（base_dir）使用")
        private.parent.mkdir(parents=True, exist_ok=True)
        try:
            # 走框架安全解包器：真实 toolbox 含 Debian alternatives 的根内绝对符号链接，
            # 裸 tarfile filter="data" 会以 AbsoluteLinkError 拒绝。
            extract_toolbox(self.archive, private, digest=self._digest)
        except ContainerUnavailableError:
            raise
        except (OSError, ValueError) as error:
            raise ContainerUnavailableError(f"工具环境解压失败: {error}") from error
        os.chown(private, owner_uid, owner_gid)
        return private

    @staticmethod
    def _ensure_shared_extracted(target: pathlib.Path, archive: pathlib.Path) -> None:
        """已发布则直接复用；否则在锁内经框架安全解包器解压到临时目录后原子发布。"""
        if target.is_dir():
            _ensure_resolver_mount_point(target)  # 旧版本已解包的缓存可能缺少文件占位。
            return
        with _lock:
            if target.is_dir():
                return
            target.parent.mkdir(parents=True, exist_ok=True)
            staging = target.parent / f".{target.name}.{uuid.uuid4().hex[:8]}.partial"
            try:
                extract_toolbox(archive, staging, digest=target.name)
                _ensure_mount_points(staging)
                _ensure_resolver_mount_point(staging)
                os.chmod(staging, 0o755)
                os.rename(staging, target)
            except ContainerUnavailableError:
                shutil.rmtree(staging, ignore_errors=True)
                raise
            except (OSError, ValueError) as error:
                shutil.rmtree(staging, ignore_errors=True)
                raise ContainerUnavailableError(f"工具环境解压失败: {error}") from error
            except BaseException:
                shutil.rmtree(staging, ignore_errors=True)
                raise

    def remove(self) -> None:
        """释放本任务对工具环境的句柄。

        共享模式：只丢弃句柄，共享目录/挂载常驻供后续任务（含其他进程）复用。
        私有模式：删除解压出来的目录。未解压过时不做任何事。
        """
        target = self._target
        self._target = None
        if self._shared or self._directory:
            return
        private = self._private_dir
        if private is not None and private.exists():
            shutil.rmtree(private)


def _ensure_resolver_mount_point(root: pathlib.Path) -> None:
    """只创建缺失的空挂载点，不复制宿主 DNS，也不修改镜像自带的文件。"""
    etc = root / "etc"
    resolver = etc / "resolv.conf"
    if resolver.exists() or resolver.is_symlink():
        return
    if root.is_symlink() or etc.is_symlink():
        raise ContainerUnavailableError("不能经符号链接创建 DNS 挂载点")
    try:
        etc.mkdir(exist_ok=True)
        try:
            resolver.touch(exist_ok=False)
        except FileExistsError:
            pass  # 另一进程已补齐；不能覆盖或更新它的修改时间。
    except OSError as error:
        raise ContainerUnavailableError(f"无法准备 DNS 挂载点: {error}") from error


def _ensure_mount_points(root: pathlib.Path) -> None:
    """补齐 bwrap 覆盖挂载所需的空目录（已存在则不动）。"""
    for rel in REQUIRED_MOUNT_POINTS:
        path = root / rel.lstrip("/")
        if not path.is_dir():
            path.mkdir(parents=True, exist_ok=True)


def _is_mount_point(path: pathlib.Path) -> bool:
    """按 /proc/mounts 判断（跨进程可靠）；目录存在但未挂载不算。"""
    try:
        wanted = str(path.resolve())
    except OSError:
        return False
    try:
        with open("/proc/mounts", encoding="utf-8") as handle:
            for line in handle:
                if line.split(" ", 2)[1] == wanted:
                    return True
    except OSError:
        return False
    return False


def _ensure_mounted(target: pathlib.Path, image: pathlib.Path) -> None:
    """已挂载则复用；否则在锁内 ``mount -o ro,loop``。挂载常驻，进程退出时卸载。"""
    if _is_mount_point(target):
        return
    if os.geteuid() != 0:
        raise ContainerUnavailableError("非 root 不自动挂载 squashfs，请配置已解包的只读工具环境目录")
    with _lock:
        if _is_mount_point(target):
            return
        target.mkdir(parents=True, exist_ok=True)
        result = subprocess.run(
            ["mount", "-o", "ro,loop,nosuid,nodev", str(image), str(target)],
            capture_output=True, text=True, check=False,
        )
        if result.returncode != 0 or not _is_mount_point(target):
            shutil.rmtree(target, ignore_errors=True)
            raise ContainerUnavailableError(
                f"工具环境挂载失败：{result.stderr.strip() or result.stdout.strip() or '未知错误'}")
        with _mounts_lock:
            _mounts[str(target)] = str(image)
            _register_atexit_once()


def _register_atexit_once() -> None:
    global _atexit_registered
    if _atexit_registered:
        return
    _atexit_registered = True
    atexit.register(unmount_all)


def unmount_all() -> list[str]:
    """卸载本进程建立的 squashfs 挂载（幂等；进程退出时自动调用）。

    只卸载 ``_mounts`` 记录的挂载点——其他进程（如并发的另一个后端实例）建立的挂载
    仍由其自身负责。卸载失败只记录，不抛出：退出路径不得因清理失败而中断。
    """
    with _mounts_lock:
        pending = dict(_mounts)
        _mounts.clear()
    unmounted: list[str] = []
    for mount_point in pending:
        result = subprocess.run(["umount", mount_point], capture_output=True, text=True, check=False)
        if result.returncode == 0:
            unmounted.append(mount_point)
    return unmounted


def prune_stale(base_dir: str | pathlib.Path, keep: set[str]) -> list[str]:
    """删除 ``base_dir/rootfs-shared`` 下摘要不在 ``keep`` 内的旧共享目录。

    镜像升级后调用一次，传入当前 rootfs 的摘要；被并发任务正在使用的目录不由本函数判断，
    调用方应在没有运行中任务时调用。仍是挂载点的条目先卸载再删除。返回被删除的目录名。
    """
    shared_root = pathlib.Path(base_dir) / SHARED_ROOTFS_DIR
    if not shared_root.is_dir():
        return []
    removed: list[str] = []
    for entry in shared_root.iterdir():
        if entry.name in keep or entry.name.startswith("."):
            continue
        if _is_mount_point(entry):
            subprocess.run(["umount", str(entry)], capture_output=True, check=False)
        shutil.rmtree(entry, ignore_errors=True)
        removed.append(entry.name)
    return removed
