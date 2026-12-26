"""技能目录/索引与按需加载端口：仅进入上下文，不授予工具或权限，不依赖容器/RPC/PyYAML。"""
from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, replace
from enum import StrEnum
from pathlib import Path
from typing import Any

from .contracts import ContentRef
from .context_sources import ContextSourceContribution
from .errors import PluginContractError, SkillValidationError
from .events import MESSAGE_REFERENCE_KINDS
from .task_store import TaskStore

_NAME_RE = re.compile(r"[a-z0-9][a-z0-9-]{0,63}")


class SkillKind(StrEnum):
    SYSTEM = "system"
    USER = "user"


class SystemSkillProtectedError(PermissionError):
    """不允许关闭或删除 system 技能。"""


@dataclass(frozen=True)
class SkillIndexEntry:
    """轻量目录项：仅名称、描述、类型与路径；不携带完整正文。"""

    name: str
    description: str
    kind: SkillKind
    path: Path
    metadata: Mapping[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class Skill:
    """按需加载后的 SKILL.md 内容与资源路径；只作文本参考，不携带执行权限。"""

    name: str
    description: str
    instructions: str
    path: Path
    kind: SkillKind
    enabled: bool = True
    metadata: Mapping[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class SkillIndex:
    entries: tuple[SkillIndexEntry, ...]

    def names(self) -> tuple[str, ...]:
        return tuple(entry.name for entry in self.entries)

    def get(self, name: str) -> SkillIndexEntry:
        for entry in self.entries:
            if entry.name == name:
                return entry
        raise KeyError(f"技能索引中没有 {name!r}")


def _unquote(value: str) -> str:
    stripped = value.strip()
    if len(stripped) >= 2 and stripped[0] == stripped[-1] and stripped[0] in ("'", '"'):
        inner = stripped[1:-1]
        if stripped[0] == '"':
            inner = inner.replace('\\"', '"').replace("\\\\", "\\")
        else:
            inner = inner.replace("''", "'")
        return inner
    return stripped


def parse_skill_markdown(text: str) -> tuple[dict[str, str], str]:
    """用标准库解析 SKILL.md YAML frontmatter 子集（标量/引号/|与>块），不依赖 PyYAML。"""
    lines = text.splitlines()
    if not lines or lines[0].strip() != "---":
        raise SkillValidationError("SKILL.md 必须以 --- 开头")
    closing = next((index for index in range(1, len(lines)) if lines[index].strip() == "---"), None)
    if closing is None:
        raise SkillValidationError("SKILL.md 缺少元数据结束标记")
    metadata: dict[str, str] = {}
    current_key: str | None = None
    block_style: str | None = None
    block_lines: list[str] = []

    def flush_block() -> None:
        nonlocal current_key, block_style, block_lines
        if current_key is not None and block_style is not None:
            if block_style == "|":
                metadata[current_key] = "\n".join(block_lines)
            else:
                metadata[current_key] = " ".join(line.strip() for line in block_lines if line.strip())
        current_key = None
        block_style = None
        block_lines = []

    for raw_line in lines[1:closing]:
        stripped = raw_line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        if raw_line[0].isspace():
            if current_key is None:
                raise SkillValidationError("SKILL.md 元数据出现无键缩进行")
            block_lines.append(raw_line)
            continue
        flush_block()
        key, separator, value = raw_line.partition(":")
        key = key.strip()
        if not separator or not key:
            raise SkillValidationError("SKILL.md 元数据行缺少 key: value")
        value = value.strip()
        if value in ("|", ">"):
            current_key = key
            block_style = value
            block_lines = []
        else:
            metadata[key] = _unquote(value)
    flush_block()
    instructions = "\n".join(lines[closing + 1:]).strip()
    return metadata, instructions


def validate_skill_metadata(name: Any, description: Any, path: Path) -> tuple[str, str]:
    if type(name) is not str or _NAME_RE.fullmatch(name) is None:
        raise SkillValidationError(f"技能名称不合法: {name!r}")
    if path.name != name:
        raise SkillValidationError(f"技能目录名 {path.name!r} 与名称 {name!r} 不一致")
    if type(description) is not str or not description.strip():
        raise SkillValidationError("技能 description 不能为空")
    return name, description


def _skill_from_text(text: str, path: Path, kind: SkillKind) -> Skill:
    metadata, instructions = parse_skill_markdown(text)
    name, description = validate_skill_metadata(metadata.get("name"), metadata.get("description"), path)
    extra = {str(key): str(value) for key, value in metadata.items() if key not in ("name", "description")}
    return Skill(name=name, description=description, instructions=instructions, path=path, kind=kind,
                 metadata=extra)


class SkillRegistry:
    """已加载技能注册表；resolve 只返回已开启技能，技能不改变工具/权限。"""

    def __init__(self) -> None:
        self._skills: dict[str, Skill] = {}

    def register(self, skill: Skill) -> None:
        if not isinstance(skill, Skill):
            raise TypeError("技能必须是 Skill")
        validate_skill_metadata(skill.name, skill.description, skill.path)
        if skill.name in self._skills:
            raise SkillValidationError(f"技能 {skill.name!r} 已经登记过")
        self._skills[skill.name] = skill

    def get(self, name: str) -> Skill:
        try:
            return self._skills[name]
        except KeyError:
            raise KeyError(f"没有登记名为 {name!r} 的技能") from None

    def names(self) -> list[str]:
        return sorted(self._skills)

    def index(self) -> SkillIndex:
        entries = tuple(
            SkillIndexEntry(name=skill.name, description=skill.description, kind=skill.kind,
                            path=skill.path, metadata=dict(skill.metadata))
            for skill in sorted(self._skills.values(), key=lambda item: item.name)
            if skill.enabled
        )
        return SkillIndex(entries=entries)

    def load_instructions(self, name: str) -> str:
        """按名称读取已登记技能正文（只读文本，不执行脚本、不授予权限）。"""
        return self.get(name).instructions

    def enable(self, name: str) -> None:
        self._skills[name] = replace(self.get(name), enabled=True)

    def disable(self, name: str) -> None:
        skill = self.get(name)
        if skill.kind is SkillKind.SYSTEM:
            raise SystemSkillProtectedError(f"system 技能 {name!r} 不能关闭")
        self._skills[name] = replace(skill, enabled=False)

    def remove(self, name: str) -> None:
        skill = self.get(name)
        if skill.kind is SkillKind.SYSTEM:
            raise SystemSkillProtectedError(f"system 技能 {name!r} 不能删除")
        self._skills.pop(name, None)

    def resolve(self, node_skills: Sequence[str], role_skills: Sequence[str] = ()) -> list[Skill]:
        """合并节点/角色声明技能；system 始终保留，user 关闭项跳过。"""
        resolved: list[Skill] = []
        seen: set[str] = set()
        for name in list(node_skills) + list(role_skills):
            if name in seen:
                continue
            skill = self._skills.get(name)
            if skill is None:
                raise KeyError(f"节点或角色指定的技能 {name!r} 没有登记")
            if skill.kind is SkillKind.USER and not skill.enabled:
                continue
            seen.add(name)
            resolved.append(skill)
        for name in sorted(self._skills):
            skill = self._skills[name]
            if skill.kind is SkillKind.SYSTEM and name not in seen and skill.enabled:
                seen.add(name)
                resolved.append(skill)
        return resolved


class SkillLoader:
    """目录扫描 -> 轻量索引 -> 按需 load_skill 正文；不执行脚本、不触碰容器挂载。"""

    def __init__(self, registry: SkillRegistry, system_dir: str | Path, user_dir: str | Path) -> None:
        self.registry = registry
        self.system_dir = Path(system_dir)
        self.user_dir = Path(user_dir)
        self.errors: list[tuple[Path, str]] = []
        self._entries: dict[str, SkillIndexEntry] = {}

    def _iter_skill_dirs(self, base: Path, kind: SkillKind) -> list[tuple[Path, SkillKind]]:
        if not base.is_dir():
            return []
        found: list[tuple[Path, SkillKind]] = []
        for directory in sorted(path for path in base.iterdir() if path.is_dir()):
            found.append((directory, kind))
        return found

    def scan(self) -> SkillIndex:
        """只解析 frontmatter 建立索引；正文不载入注册表，后续 load_skill 按需读取。"""
        self.errors = []
        entries: dict[str, SkillIndexEntry] = {}
        for base, kind in ((self.system_dir, SkillKind.SYSTEM), (self.user_dir, SkillKind.USER)):
            for directory, entry_kind in self._iter_skill_dirs(base, kind):
                skill_file = directory / "SKILL.md"
                if not skill_file.is_file():
                    continue
                try:
                    if directory.is_symlink() or skill_file.is_symlink():
                        raise SkillValidationError("技能目录/文件不允许符号链接")
                    resolved = skill_file.resolve()
                    if not resolved.is_relative_to(base.resolve()):
                        raise SkillValidationError("技能路径越界")
                    metadata, _instructions = parse_skill_markdown(skill_file.read_text(encoding="utf-8"))
                    name, description = validate_skill_metadata(
                        metadata.get("name"), metadata.get("description"), directory)
                    if name in entries:
                        raise SkillValidationError(f"技能名称重复: {name!r}")
                    extra = {str(key): str(value) for key, value in metadata.items()
                             if key not in ("name", "description")}
                    entries[name] = SkillIndexEntry(name=name, description=description, kind=entry_kind,
                                                    path=directory, metadata=extra)
                except Exception as error:
                    self.errors.append((directory, str(error)))
        self._entries = entries
        return SkillIndex(entries=tuple(entries[name] for name in sorted(entries)))

    def index(self) -> SkillIndex:
        if not self._entries:
            return self.scan()
        return SkillIndex(entries=tuple(self._entries[name] for name in sorted(self._entries)))

    def load_skill(self, name: str) -> Skill:
        """按需读取并登记一个已索引技能；未索引时先扫描。"""
        if not self._entries:
            self.scan()
        entry = self._entries.get(name)
        if entry is None:
            raise KeyError(f"技能索引中没有 {name!r}")
        try:
            return self.registry.get(name)
        except KeyError:
            pass
        text = (entry.path / "SKILL.md").read_text(encoding="utf-8")
        skill = _skill_from_text(text, entry.path, entry.kind)
        self.registry.register(skill)
        return skill

    def load_all(self) -> list[Skill]:
        """扫描并加载全部技能，单项错误记入 errors 不阻断其他项。"""
        index = self.scan()
        loaded: list[Skill] = []
        for entry in index.entries:
            try:
                loaded.append(self.load_skill(entry.name))
            except Exception as error:
                self.errors.append((entry.path, str(error)))
        return loaded

    def load(self, directory: str | Path, kind: SkillKind) -> Skill:
        """直接加载单个目录（兼容旧调用）；校验失败抛 SkillValidationError。"""
        path = Path(directory)
        if not isinstance(kind, SkillKind):
            raise SkillValidationError("kind 必须是 SkillKind")
        skill = _skill_from_text((path / "SKILL.md").read_text(encoding="utf-8"), path, kind)
        self.registry.register(skill)
        self._entries[skill.name] = SkillIndexEntry(
            name=skill.name, description=skill.description, kind=skill.kind, path=skill.path,
            metadata=dict(skill.metadata),
        )
        return skill


async def skill_catalog_contribution(store: TaskStore, entries: Sequence[SkillIndexEntry], *,
                                     policy_decision_id: str, message_id: str = "skill-catalog",
                                     kind: str = "skill_catalog",
                                     source_refs: tuple[str, ...] = ()) -> ContextSourceContribution:
    """把技能索引（仅 name/description）写成运行时参考；不携带正文或任何权限。"""
    if kind not in MESSAGE_REFERENCE_KINDS:
        raise PluginContractError(f"未知 reference kind: {kind!r}")
    text = "\n".join(f"{entry.name}: {entry.description}" for entry in entries)
    ref = await store.put_content(text.encode("utf-8"), encoding="utf-8",
                                  media_type="text/plain; charset=utf-8")
    return ContextSourceContribution(
        message_id=message_id, kind=kind, content_ref=ref,
        source_refs=tuple(source_refs), policy_decision_id=policy_decision_id,
    )


async def skill_instruction_contribution(store: TaskStore, skill: Skill, *,
                                         policy_decision_id: str, message_id: str | None = None,
                                         kind: str = "skill_instructions",
                                         source_refs: tuple[str, ...] = ()) -> ContextSourceContribution:
    """按需加载后的技能正文写成运行时参考；只读文本，不授予工具/权限。"""
    if kind not in MESSAGE_REFERENCE_KINDS:
        raise PluginContractError(f"未知 reference kind: {kind!r}")
    ref = await store.put_content(skill.instructions.encode("utf-8"), encoding="utf-8",
                                  media_type="text/plain; charset=utf-8")
    return ContextSourceContribution(
        message_id=message_id or f"skill-instructions:{skill.name}", kind=kind, content_ref=ref,
        source_refs=tuple(source_refs) + (f"skill:{skill.name}",), policy_decision_id=policy_decision_id,
    )


__all__ = [
    "Skill", "SkillIndex", "SkillIndexEntry", "SkillKind", "SkillLoader", "SkillRegistry",
    "SkillValidationError", "SystemSkillProtectedError", "parse_skill_markdown",
    "skill_catalog_contribution", "skill_instruction_contribution", "validate_skill_metadata",
]
