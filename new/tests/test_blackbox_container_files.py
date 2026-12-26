"""容器文件助手与调用方核对：本地文件操作、路径校验与凭据检查。"""
from __future__ import annotations

import os
import struct
import tarfile
from pathlib import Path
from typing import Any, cast

import pytest
from Pyro5.api import current_context

from container.agent.server.caller_check import CallerCheck
from container.container import Container
from container.errors import ContainerUnavailableError
from container.exec import Exec
from container.rootfs import Rootfs
from container.workspace import Workspace


def test_workspace_creates_writes_and_removes(tmp_path: Path) -> None:
    workspace = Workspace(tmp_path / "task")
    path = workspace.create(os.getuid(), os.getgid())
    assert path == tmp_path / "task" / "workspace" and path.is_dir()
    written = workspace.write_text("notes.txt", "内容")
    assert written == path / "notes.txt" and written.read_text(encoding="utf-8") == "内容"
    with pytest.raises(ValueError, match="文件名"):
        workspace.write_text("../escape.txt", "x")
    with pytest.raises(ValueError, match="文件名"):
        workspace.write_text("nested/file.txt", "x")
    workspace.remove()
    assert not path.exists()


def test_rootfs_removes_extracted_directory(tmp_path: Path) -> None:
    rootfs = Rootfs(tmp_path / "archive.tar", tmp_path / "rootfs")
    rootfs.target_dir.mkdir()
    (rootfs.target_dir / "marker").write_text("x", encoding="utf-8")
    assert rootfs.ready is True
    rootfs.remove()
    assert rootfs.ready is False and not rootfs.target_dir.exists()
    rootfs.remove()


def test_rootfs_prepare_extracts_tar_and_rejects_existing_target(tmp_path: Path) -> None:
    payload = tmp_path / "payload"
    payload.mkdir()
    (payload / "file.txt").write_text("内容", encoding="utf-8")
    archive = tmp_path / "rootfs.tar.gz"
    with tarfile.open(archive, "w:gz") as bundle:
        bundle.add(payload, arcname=".")
    rootfs = Rootfs(archive, tmp_path / "rootfs")
    path = rootfs.prepare(os.getuid(), os.getgid())
    assert path == tmp_path / "rootfs" and (path / "file.txt").read_text(encoding="utf-8") == "内容"
    with pytest.raises(ContainerUnavailableError, match="已存在"):
        rootfs.prepare(os.getuid(), os.getgid())
    with pytest.raises(ContainerUnavailableError, match="压缩包"):
        Rootfs(tmp_path / "absent.tar", tmp_path / "missing").prepare(os.getuid(), os.getgid())

def test_exec_availability_and_container_start_guard() -> None:
    assert isinstance(Exec.available(), bool)
    container = Container("task-id")
    with pytest.raises(RuntimeError, match="启动"):
        container._require_started()


class FakeSocket:
    def __init__(self, pid: int, uid: int, gid: int) -> None:
        self.packed = struct.pack("3i", pid, uid, gid)

    def getsockopt(self, level: int, option: int, size: int) -> bytes:
        assert size == 12
        return self.packed


class FakeClient:
    def __init__(self, pid: int, uid: int, gid: int) -> None:
        self.sock: Any = FakeSocket(pid, uid, gid)


def test_caller_check_allows_only_matching_pid_and_uid() -> None:
    current_context.client = FakeClient(123, 456, 789)
    try:
        check = CallerCheck({123}, 456)
        assert check.check() == (123, 456, 789)
        assert check.is_allowed(123, 456) is True
        assert check.is_allowed(999, 456) is False
        check.allow_pid(999)
        assert check.is_allowed(999, 456) is True
        with pytest.raises(PermissionError):
            CallerCheck({999}, 456).check()
        with pytest.raises(PermissionError):
            CallerCheck({123}, 111).check()
        assert CallerCheck({123}, None).check() == (123, 456, 789)
    finally:
        current_context.client = None


def test_caller_check_rejects_unidentified_caller() -> None:
    current_context.client = None
    with pytest.raises(PermissionError, match="识别"):
        CallerCheck({123}, 456).check()
    with pytest.raises(PermissionError, match="识别"):
        CallerCheck({123}, 456)._current_caller()
    assert CallerCheck({123}, 456).is_allowed(0, 0) is False
    assert CallerCheck({123}, 456).is_allowed(123, 0) is False
    assert cast(Any, None) is None

