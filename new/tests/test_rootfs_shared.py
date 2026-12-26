"""共享只读工具环境（Rootfs 共享模式）：按摘要复用、目录常驻、不 chown、原子发布、旧摘要清理。"""
from __future__ import annotations

import os
import pathlib
import tarfile

import pytest

from container.errors import ContainerUnavailableError
from container.rootfs import SHARED_ROOTFS_DIR, Rootfs, archive_digest, is_directory, prune_stale


def _make_archive(path: pathlib.Path, content: str) -> pathlib.Path:
    payload = path.parent / f"payload-{content}"
    payload.mkdir()
    (payload / "file.txt").write_text(content, encoding="utf-8")
    with tarfile.open(path, "w:gz") as bundle:
        bundle.add(payload, arcname=".")
    return path


def test_shared_rootfs_reuses_directory_and_persists_across_sequential_tasks(tmp_path: pathlib.Path) -> None:
    archive = _make_archive(tmp_path / "rootfs.tar.gz", "共享内容")
    base = tmp_path / "base"
    first = Rootfs(archive, base_dir=base)
    p1 = first.prepare(os.getuid(), os.getgid())
    assert first.shared
    first.remove()
    # 串行场景：前一个任务已释放，后一个任务仍必须命中同一目录（不重新解压）
    second = Rootfs(archive, base_dir=base)
    p2 = second.prepare(os.getuid(), os.getgid())
    digest = archive_digest(archive)
    assert p1 == p2 == base / SHARED_ROOTFS_DIR / digest
    assert (p1 / "file.txt").read_text(encoding="utf-8") == "共享内容"
    second.remove()
    assert p1.is_dir(), "共享目录不得随任务释放而删除，否则串行任务会重新解压"


@pytest.mark.parametrize("cache", ["fresh", "legacy", "configured"])
def test_shared_resolver_mount_point_preserves_existing_files(tmp_path: pathlib.Path, cache: str) -> None:
    """新归档和旧缓存都要有只读 DNS 挂载点，但不能覆盖已有配置。"""
    from container.kernel import extract_toolbox

    archive = _make_archive(tmp_path / "toolbox.tar.gz", "dns")
    rootfs = Rootfs(archive, base_dir=tmp_path / "base")
    if cache != "fresh":
        root = extract_toolbox(archive, rootfs.target_dir)
        (root / "etc").mkdir(exist_ok=True)
        if cache == "configured":
            (root / "etc/resolv.conf").write_bytes(b"# image DNS\n")
    directory = rootfs.prepare(os.getuid(), os.getgid())
    assert (directory / "etc/resolv.conf").read_bytes() == (b"# image DNS\n" if cache == "configured" else b"")


def test_shared_rootfs_different_digests_use_separate_directories(tmp_path: pathlib.Path) -> None:
    a = _make_archive(tmp_path / "a.tar.gz", "A")
    b = _make_archive(tmp_path / "b.tar.gz", "B")
    base = tmp_path / "base"
    pa = Rootfs(a, base_dir=base).prepare(os.getuid(), os.getgid())
    pb = Rootfs(b, base_dir=base).prepare(os.getuid(), os.getgid())
    assert pa != pb and pa.is_dir() and pb.is_dir()
    assert (pa / "file.txt").read_text(encoding="utf-8") == "A"
    assert (pb / "file.txt").read_text(encoding="utf-8") == "B"


def test_shared_rootfs_is_not_chowned_to_task_user(tmp_path: pathlib.Path) -> None:
    archive = _make_archive(tmp_path / "rootfs.tar.gz", "属主")
    rootfs = Rootfs(archive, base_dir=tmp_path / "base")
    path = rootfs.prepare(12345, 12345)  # 任务专用 uid/gid 不应被写入共享目录
    assert path.stat().st_uid == os.getuid() and path.stat().st_gid == os.getgid()


def test_shared_rootfs_missing_archive_is_unavailable(tmp_path: pathlib.Path) -> None:
    with pytest.raises(ContainerUnavailableError, match="压缩包"):
        Rootfs(tmp_path / "absent.tar", base_dir=tmp_path / "base").prepare(os.getuid(), os.getgid())


def test_shared_rootfs_leaves_no_staging_directory(tmp_path: pathlib.Path) -> None:
    archive = _make_archive(tmp_path / "rootfs.tar.gz", "原子")
    base = tmp_path / "base"
    Rootfs(archive, base_dir=base).prepare(os.getuid(), os.getgid())
    shared_root = base / SHARED_ROOTFS_DIR
    assert [item.name for item in shared_root.iterdir()] == [archive_digest(archive)], \
        "发布后不得残留 .partial 临时目录"


def test_prune_stale_removes_only_unknown_digests(tmp_path: pathlib.Path) -> None:
    a = _make_archive(tmp_path / "a.tar.gz", "A")
    b = _make_archive(tmp_path / "b.tar.gz", "B")
    base = tmp_path / "base"
    Rootfs(a, base_dir=base).prepare(os.getuid(), os.getgid())
    Rootfs(b, base_dir=base).prepare(os.getuid(), os.getgid())
    keep = archive_digest(a)
    removed = prune_stale(base, {keep})
    assert removed == [archive_digest(b)]
    assert [item.name for item in (base / SHARED_ROOTFS_DIR).iterdir()] == [keep]


def test_private_rootfs_keeps_legacy_per_task_semantics(tmp_path: pathlib.Path) -> None:
    archive = _make_archive(tmp_path / "rootfs.tar.gz", "私有")
    rootfs = Rootfs(archive, tmp_path / "rootfs")
    path = rootfs.prepare(os.getuid(), os.getgid())
    assert path == tmp_path / "rootfs" and not rootfs.shared
    assert (path / "file.txt").read_text(encoding="utf-8") == "私有"
    with pytest.raises(ContainerUnavailableError, match="已存在"):
        rootfs.prepare(os.getuid(), os.getgid())
    rootfs.remove()
    assert not path.exists()


def _make_rootfs_dir(path: pathlib.Path, content: str) -> pathlib.Path:
    """经框架解包器产出一个带摘要标记的 rootfs 目录（等价于构建脚本产物）。"""
    archive = _make_archive(path.parent / f"{path.name}.tar.gz", content)
    from container.kernel import extract_toolbox
    return extract_toolbox(archive, path)  # 目标目录须不存在，由解包器创建


def test_directory_rootfs_is_used_as_is_without_prepare_cost(tmp_path: pathlib.Path) -> None:
    root = _make_rootfs_dir(tmp_path / "rootfs", "目录模式")
    r = Rootfs(root)  # 无 base_dir、无 target_dir：目录模式
    assert r.directory and not r.mounted and not r.shared
    assert r.ready, "目录产物无需 prepare 即就绪"
    p = r.prepare(os.getuid(), os.getgid())
    assert p == root and r.digest is not None
    assert (p / "file.txt").read_text(encoding="utf-8") == "目录模式"
    r.remove()
    assert root.is_dir(), "目录模式 remove 只丢弃句柄，不得删除随镜像分发的目录"


def test_directory_rootfs_wins_over_base_dir(tmp_path: pathlib.Path) -> None:
    root = _make_rootfs_dir(tmp_path / "rootfs", "优先")
    r = Rootfs(root, base_dir=tmp_path / "base")
    assert r.prepare(os.getuid(), os.getgid()) == root
    assert not (tmp_path / "base").exists(), "目录模式不得在 base_dir 下再解压一份"


def test_directory_rootfs_requires_digest_marker(tmp_path: pathlib.Path) -> None:
    bare = tmp_path / "bare"; bare.mkdir(); (bare / "x").write_text("y", encoding="utf-8")
    with pytest.raises(ContainerUnavailableError, match="摘要标记"):
        Rootfs(bare).prepare(os.getuid(), os.getgid())


def test_is_directory_detects_dir_vs_file(tmp_path: pathlib.Path) -> None:
    d = tmp_path / "d"; d.mkdir()
    f = tmp_path / "f.tar.gz"; f.write_bytes(b"x")
    assert is_directory(d) and not is_directory(f)
