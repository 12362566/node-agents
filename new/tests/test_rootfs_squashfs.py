"""squashfs 工具环境：按摘要挂载复用、挂载常驻、退出卸载、prune 先卸载。需要 root + mksquashfs。"""
from __future__ import annotations

import os
import pathlib
import shutil
import subprocess

import pytest

from container.errors import ContainerUnavailableError
from container.rootfs import (
    SHARED_ROOTFS_DIR, Rootfs, _is_mount_point, archive_digest, is_squashfs, prune_stale, unmount_all,
)

pytestmark = pytest.mark.skipif(
    os.geteuid() != 0 or shutil.which("mksquashfs") is None,
    reason="squashfs 挂载需要 root 与 mksquashfs",
)


def _make_squashfs(path: pathlib.Path, content: str) -> pathlib.Path:
    src = path.parent / f"src-{content}"
    (src / "usr/bin").mkdir(parents=True)
    (src / "usr/bin/tool").write_text(f"#!/bin/sh\necho {content}\n", encoding="utf-8")
    for rel in ("/skills", "/home/sandbox", "/tmp", "/workspace"):
        (src / rel.lstrip("/")).mkdir(parents=True, exist_ok=True)
    subprocess.run(["mksquashfs", str(src), str(path), "-noappend", "-comp", "zstd",
                    "-no-progress", "-quiet"], check=True, capture_output=True)
    return path


def test_is_squashfs_by_extension() -> None:
    assert is_squashfs("rootfs.squashfs") and not is_squashfs("rootfs.tar.gz")


def test_squashfs_prepare_mounts_and_reuses_across_tasks(tmp_path: pathlib.Path) -> None:
    image = _make_squashfs(tmp_path / "rootfs.squashfs", "A")
    base = tmp_path / "base"
    first = Rootfs(image, base_dir=base)
    assert first.mounted and not first.ready
    p1 = first.prepare(os.getuid(), os.getgid())
    assert p1 == base / SHARED_ROOTFS_DIR / archive_digest(image)
    assert _is_mount_point(p1) and first.ready
    assert (p1 / "usr/bin/tool").read_text(encoding="utf-8").startswith("#!/bin/sh")
    first.remove()
    assert _is_mount_point(p1), "共享挂载不得随任务释放而卸载"
    second = Rootfs(image, base_dir=base)
    assert second.prepare(os.getuid(), os.getgid()) == p1
    second.remove()
    unmount_all()
    assert not _is_mount_point(p1), "unmount_all 必须卸载本进程建立的挂载"


def test_squashfs_requires_shared_mode(tmp_path: pathlib.Path) -> None:
    image = _make_squashfs(tmp_path / "rootfs.squashfs", "B")
    with pytest.raises(ContainerUnavailableError, match="共享模式"):
        Rootfs(image, tmp_path / "private").prepare(os.getuid(), os.getgid())


def test_squashfs_missing_image_is_unavailable(tmp_path: pathlib.Path) -> None:
    with pytest.raises(ContainerUnavailableError):
        Rootfs(tmp_path / "absent.squashfs", base_dir=tmp_path / "base").prepare(os.getuid(), os.getgid())


def test_prune_stale_unmounts_before_remove(tmp_path: pathlib.Path) -> None:
    a = _make_squashfs(tmp_path / "a.squashfs", "A")
    b = _make_squashfs(tmp_path / "b.squashfs", "B")
    base = tmp_path / "base"
    pa = Rootfs(a, base_dir=base).prepare(os.getuid(), os.getgid())
    pb = Rootfs(b, base_dir=base).prepare(os.getuid(), os.getgid())
    keep = archive_digest(a)
    try:
        removed = prune_stale(base, {keep})
        assert archive_digest(b) in removed
        assert _is_mount_point(pa) and not _is_mount_point(pb)
        assert pb.exists() is False or not _is_mount_point(pb)
    finally:
        unmount_all()
