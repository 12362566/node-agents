"""任务私有的技能内容库。已发布的包永远不原地写入。"""
from __future__ import annotations

import asyncio
import hashlib
import json
import os
import stat
import tempfile
from dataclasses import replace
from pathlib import Path

from agent.skills.loader import SkillLoader
from agent.skills.types import Skill, SkillKind, valid_name


def _raise(error: OSError) -> None:
    raise error


def manifest(src: Path, copy_to: Path | None = None) -> str:
    """用目录描述符打开普通文件，拒绝跟随链接。复制时只保留读和执行权限。"""
    if not stat.S_ISDIR(src.lstat().st_mode):
        raise ValueError(f"技能目录不是普通目录: {src}")
    rows: list[tuple[str, str, bool, str]] = []
    for directory, dirs, files, fd in os.fwalk(src, onerror=_raise, follow_symlinks=False):
        rel = Path(directory).relative_to(src)
        if copy_to is not None:
            (copy_to / rel).mkdir(mode=0o755)
            (copy_to / rel).chmod(0o755)
        for name in dirs:
            if not stat.S_ISDIR(os.stat(name, dir_fd=fd, follow_symlinks=False).st_mode):
                raise ValueError(f"技能不允许目录链接: {rel / name}")
        rows.append((rel.as_posix(), "dir", True, ""))
        for name in files:
            child = rel / name
            if not stat.S_ISREG(os.stat(name, dir_fd=fd, follow_symlinks=False).st_mode):
                raise ValueError(f"技能不允许链接或特殊文件: {child}")
            flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
            with os.fdopen(os.open(name, flags, dir_fd=fd), "rb") as f:
                mode = os.fstat(f.fileno()).st_mode
                if not stat.S_ISREG(mode):
                    raise ValueError(f"技能资源类型已变更: {child}")
                executable = bool(mode & 0o111)
                h = hashlib.sha256()
                if copy_to is None:
                    h = hashlib.file_digest(f, "sha256")
                else:
                    with (copy_to / child).open("xb") as out:
                        while data := f.read(131072):
                            h.update(data)
                            out.write(data)
                        os.fchmod(out.fileno(), 0o555 if executable else 0o444)
            rows.append((child.as_posix(), "file", executable, h.hexdigest()))
    if not rows:
        raise ValueError(f"无法读取技能目录: {src}")
    return hashlib.sha256(json.dumps(sorted(rows)).encode()).hexdigest()


type Catalog = tuple[tuple[str, str, int], ...]


def catalog_id(catalog: Catalog) -> str:
    return hashlib.sha256(json.dumps(catalog).encode()).hexdigest() if catalog else ""


def read_catalog(root: Path, ref: str) -> Catalog:
    if not ref:
        return ()
    path = root / (ref + ".json")
    try:
        if path.is_symlink():
            raise ValueError
        data = path.read_bytes()
        if hashlib.sha256(data).hexdigest() != ref:
            raise ValueError
        entries = json.loads(data)
        if not isinstance(entries, list):
            raise ValueError
        catalog: Catalog = tuple((name, desc, seq) for name, desc, seq in entries)
        if any(not valid_name(key) or not isinstance(desc, str) or type(seq) is not int or seq < 0
               for key, desc, seq in catalog):
            raise ValueError
        if [key for key, _, _ in catalog] != sorted({key for key, _, _ in catalog}):
            raise ValueError
        return catalog
    except (OSError, ValueError, TypeError) as exc:
        raise ValueError(f"skills: 目录清单缺失或损坏 {ref}") from exc


def verified_path(root: Path, name: str, digest: str) -> Path:
    path = root / digest / name
    try:
        if path.parent.is_symlink() or manifest(path) != digest:
            raise ValueError
        return path
    except (OSError, ValueError) as exc:
        raise ValueError(f"skills: 技能快照缺失或损坏 {name} {digest}") from exc


class VersionStore:
    def __init__(self, root: Path, loader: SkillLoader):
        self.root = root
        self.loader = loader
        self._catalogs: set[str] = set()

    async def ensure_catalog(self, catalog: Catalog) -> None:
        ref = catalog_id(catalog)
        if ref and ref not in self._catalogs:
            await asyncio.to_thread(self._write_catalog, ref, catalog)
            self._catalogs.add(ref)

    def _write_catalog(self, ref: str, catalog: Catalog) -> None:
        self.root.mkdir(mode=0o700, parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=self.root) as tmp:
            path = Path(tmp) / "catalog.json"
            path.write_bytes(json.dumps(catalog).encode())
            path.replace(self.root / (ref + ".json"))

    def load(self, kind: SkillKind, name: str, digest: str) -> Skill:
        path = verified_path(self.root, name, digest)
        return replace(self.loader.parse(path, kind), digest=digest)

    def freeze(self, path: Path, kind: SkillKind) -> Skill:
        self.root.mkdir(mode=0o700, parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=self.root) as tmp:
            staged = Path(tmp) / path.name
            digest = manifest(path, staged)
            if digest != manifest(path):
                raise BlockingIOError(f"技能仍在写入: {path}")
            skill = self.loader.parse(staged, kind)
            target = self.root / digest / skill.name
            target.parent.mkdir(exist_ok=True)
            if target.exists():
                if manifest(target) != digest:
                    raise ValueError(f"技能快照损坏: {skill.name} {digest}")
            else:
                staged.rename(target)
        return replace(skill, digest=digest, path=target)
