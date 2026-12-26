"""不透明工作区句柄：从受信根逐级 O_NOFOLLOW 打开目录并核对身份"""
from __future__ import annotations

import hashlib
import os
import stat
from collections.abc import Mapping
from pathlib import Path, PurePosixPath

from .errors import ContainerUnavailableError

_DIR_OPEN_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC


def _split_ref(storage_ref: str) -> tuple[str, ...]:
    if not isinstance(storage_ref, str) or not storage_ref or "\x00" in storage_ref:
        raise ContainerUnavailableError("工作区存储引用非法")
    posix = PurePosixPath(storage_ref)
    parts = tuple(part for part in posix.parts if part not in ("", "."))
    if posix.is_absolute() or not parts or ".." in parts:
        raise ContainerUnavailableError(f"工作区存储引用非法：{storage_ref!r}")
    return parts


def _open_and_walk(base_path: str, root_flags: int, parts: tuple[str, ...]) -> tuple[int, os.stat_result, os.stat_result]:
    """打开受信根并逐级 O_NOFOLLOW 走到相对目录；失败时关闭中间 FD。"""
    base_fd = os.open(base_path, root_flags)
    root_stat = os.fstat(base_fd)
    cur = base_fd
    try:
        for part in parts:
            next_fd = os.open(part, _DIR_OPEN_FLAGS, dir_fd=cur)
            os.close(cur)
            cur = next_fd
        info = os.fstat(cur)
        result_fd = cur
        cur = -1
        return result_fd, root_stat, info
    finally:
        if cur != -1:
            os.close(cur)


def open_trusted_directory(root: str | Path, storage_ref: str) -> int:
    """从受信根逐级 openat 打开相对目录，任何一级符号链接都拒绝。"""
    parts = _split_ref(storage_ref)
    try:
        base = Path(root).resolve(strict=True)
    except OSError as exc:
        raise ContainerUnavailableError(f"工作区受信根不可用：{root}：{exc}") from exc
    try:
        fd, _root_stat, info = _open_and_walk(str(base), _DIR_OPEN_FLAGS, parts)
    except OSError as exc:
        raise ContainerUnavailableError(
            f"工作区不可安全打开（逐级 O_NOFOLLOW）：{storage_ref}：{exc}",
        ) from exc
    if not stat.S_ISDIR(info.st_mode):
        os.close(fd)
        raise ContainerUnavailableError("工作区不是目录")
    return fd


class DirectoryWorkspaceHandle:
    """框架提供的目录句柄实现：受信根下的相对目录 + 固定 device/inode。"""

    def __init__(self, root: str | Path, storage_ref: str, *, handle_id: str | None = None):
        parts = _split_ref(storage_ref)
        try:
            base = Path(root).resolve(strict=True)
        except OSError as exc:
            raise ContainerUnavailableError(f"工作区受信根不可用：{root}：{exc}") from exc
        try:
            fd, root_stat, info = _open_and_walk(str(base), _DIR_OPEN_FLAGS, parts)
        except OSError as exc:
            raise ContainerUnavailableError(
                f"工作区不可安全打开（逐级 O_NOFOLLOW）：{storage_ref}：{exc}",
            ) from exc
        os.close(fd)
        if not stat.S_ISDIR(info.st_mode):
            raise ContainerUnavailableError("工作区不是目录")
        self._root = base
        self._ref = storage_ref
        self._parts = parts
        self._root_device = root_stat.st_dev
        self._root_inode = root_stat.st_ino
        self._device = info.st_dev
        self._inode = info.st_ino
        self._owner = info.st_uid
        if handle_id is None:
            handle_id = "ws-" + hashlib.sha256(
                f"{base}\x00{storage_ref}".encode("utf-8", "surrogatepass"),
            ).hexdigest()[:16]
        if not isinstance(handle_id, str) or not handle_id:
            raise ContainerUnavailableError("工作区句柄 ID 必须是非空字符串")
        self._handle_id = handle_id

    @property
    def handle_id(self) -> str:
        return self._handle_id

    def identity(self) -> Mapping[str, str]:
        return {
            "device": str(self._device),
            "inode": str(self._inode),
            "owner": str(self._owner),
        }

    def open_fd(self) -> int:
        try:
            fd, root_stat, info = _open_and_walk(
                str(self._root), os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC, self._parts,
            )
        except OSError as exc:
            raise ContainerUnavailableError(
                f"工作区不可安全打开（逐级 O_NOFOLLOW）：{exc}",
            ) from exc
        if (root_stat.st_dev, root_stat.st_ino) != (self._root_device, self._root_inode):
            os.close(fd)
            raise ContainerUnavailableError("工作区受信根身份漂移")
        if not stat.S_ISDIR(info.st_mode):
            os.close(fd)
            raise ContainerUnavailableError("工作区不是目录")
        if (info.st_dev, info.st_ino) != (self._device, self._inode):
            os.close(fd)
            raise ContainerUnavailableError("工作区句柄身份漂移")
        return fd


class PathWorkspaceHandle:
    """绝对路径目录句柄（仅受信任务根/控制台使用）：固定真实路径与 device/inode。"""

    def __init__(self, path: str | Path, *, handle_id: str):
        if not isinstance(handle_id, str) or not handle_id:
            raise ContainerUnavailableError("工作区句柄 ID 必须是非空字符串")
        try:
            resolved = Path(path).resolve(strict=True)
            fd = os.open(resolved, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
        except OSError as exc:
            raise ContainerUnavailableError(f"目录句柄不可用：{path}：{exc}") from exc
        try:
            info = os.fstat(fd)
        finally:
            os.close(fd)
        if not stat.S_ISDIR(info.st_mode):
            raise ContainerUnavailableError("目录句柄不是目录")
        self._path = resolved
        self._root_device = info.st_dev
        self._root_inode = info.st_ino
        self._owner = info.st_uid
        self._handle_id = handle_id

    @property
    def handle_id(self) -> str:
        return self._handle_id

    def identity(self) -> Mapping[str, str]:
        return {
            "device": str(self._root_device),
            "inode": str(self._root_inode),
            "owner": str(self._owner),
        }

    def open_fd(self) -> int:
        try:
            fd = os.open(self._path, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
        except OSError as exc:
            raise ContainerUnavailableError(f"目录句柄不可用：{exc}") from exc
        try:
            info = os.fstat(fd)
            if not stat.S_ISDIR(info.st_mode):
                raise ContainerUnavailableError("目录句柄不是目录")
            if (info.st_dev, info.st_ino) != (self._root_device, self._root_inode):
                raise ContainerUnavailableError("目录句柄身份漂移")
            return fd
        except BaseException:
            os.close(fd)
            raise
