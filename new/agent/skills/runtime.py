"""目录发布与节点选择分离；文件事件不会写节点或对话。"""
from __future__ import annotations

import hashlib
import json
import stat
import threading
from dataclasses import dataclass, replace
from pathlib import Path

from agent.skills.loader import SkillLoader
from agent.skills.registry import SkillRegistry
from agent.skills.types import Skill, SkillKind
from agent.skills.versions import VersionStore
from agent.skills.watcher import SkillWatcher


@dataclass(frozen=True)
class SkillSelection:
    declared: tuple[str, ...] = ()
    role: tuple[str, ...] = ()
    picks: tuple[tuple[str, int], ...] = ()
    allowed: bool = False


@dataclass(frozen=True)
class SkillView:
    generation: int
    catalog: tuple[tuple[str, str, int], ...]
    active: tuple[Skill, ...]
    picks: tuple[tuple[str, int], ...]
    allowed: bool

    @property
    def view_id(self) -> str:
        versions = [(s.kind, s.name, s.digest or s.instructions) for s in self.active]
        data = json.dumps((self.catalog, versions, self.allowed, self.picks))
        return hashlib.sha256(data.encode()).hexdigest()


def select(registry: SkillRegistry, selection: SkillSelection) -> SkillView:
    with registry.changed:
        skills = registry.resolve(selection.declared, selection.role)
        seen = {s.name for s in skills}
        users = {name: s for name in registry.names()
                 if (s := registry.get(name)).kind is SkillKind.USER and s.enabled}
        picks = tuple((name, seq) for name, seq in selection.picks
                      if name in users and registry.epoch(name) == seq)
        for name, _ in picks:
            if name not in seen:
                seen.add(name)
                skills.append(users[name])
        catalog = tuple((name, s.description, registry.epoch(name))
                        for name, s in users.items() if selection.allowed and name not in seen)
        return SkillView(registry.generation, catalog, tuple(skills), picks, selection.allowed)


class SkillRuntime:
    def __init__(self, registry: SkillRegistry, store: Path, *, system: Path | None = None,
                 user: Path | None = None):
        self.registry = registry
        self.roots: dict[SkillKind, Path] = {}
        self.store = VersionStore(store.resolve(), SkillLoader(registry, system or store, user or store))
        for kind, path in ((SkillKind.SYSTEM, system), (SkillKind.USER, user)):
            if path is not None:
                root = Path(path).absolute()
                if root.is_symlink() or root.resolve().is_relative_to(self.store.root) or self.store.root.is_relative_to(root.resolve()):
                    raise ValueError(f"技能源不能是链接或与快照区重叠: {root}")
                self.roots[kind] = root
        self._writer = threading.Lock()
        self.errors: dict[Path, str] = {}
        registry.runtime = self
        self.watcher: SkillWatcher | None = None

    def start(self) -> None:
        if self.watcher is not None or not self.roots:
            return
        self.watcher = SkillWatcher(tuple(self.roots.values()), self.refresh)
        try:
            self.watcher.start()
        except BaseException:
            self.stop()
            raise

    def stop(self) -> None:
        if self.watcher is not None:
            self.watcher.stop()
            self.watcher = None

    def freeze_manual(self, skill: Skill) -> Skill:
        frozen = self.store.freeze(skill.path, skill.kind)
        if (skill.name, skill.instructions, skill.description) != (frozen.name, frozen.instructions, frozen.description):
            raise ValueError(f"登记数据与磁盘技能不一致: {skill.name}")
        return replace(frozen, enabled=skill.enabled)

    def acquire(self, selection: SkillSelection) -> SkillView:
        if self.watcher is not None:
            self.watcher.check()
        return select(self.registry, selection)

    def refresh(self, dirty: set[str] | None = None) -> None:
        """None 对账全部；普通事件只读取变化的一级目录。"""
        with self._writer:
            changes: dict[tuple[SkillKind, str], Skill | None] = {}
            errors = self.errors.copy()
            for kind, root in self.roots.items():
                errors.pop(root, None)
                try:
                    if not stat.S_ISDIR(root.lstat().st_mode):
                        raise ValueError("技能根不是普通目录")
                    names = dirty if dirty is not None else (self.registry.managed(kind) |
                            {p.name for p in root.iterdir()} | {p.name for p in errors if p.parent == root})
                except (OSError, ValueError) as exc:
                    errors[root] = str(exc)
                    continue
                for name in sorted(names):
                    if not name or name in (".", "..") or Path(name).name != name:
                        continue
                    path = root / name
                    errors.pop(path, None)
                    try:
                        try:
                            mode = path.lstat().st_mode
                            if stat.S_ISLNK(mode):
                                raise ValueError("技能目录不能是符号链接")
                            if not stat.S_ISDIR(mode):
                                continue
                            (path / "SKILL.md").lstat()
                        except FileNotFoundError:
                            root.stat()  # 根失联不能解释成全部删除
                            changes[kind, name] = None
                            continue
                        changes[kind, name] = self.store.freeze(path, kind)
                    except Exception as exc:
                        errors[path] = str(exc)
            with self.registry.changed:
                for (kind, name), reason in self.registry.publish(changes).items():
                    errors[self.roots[kind] / name] = reason
                self.errors = errors
                self.registry.changed.notify_all()
