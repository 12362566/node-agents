"""技能管理接口：system 必须保留，user 可以添加、关闭或删除。"""
from __future__ import annotations

from collections.abc import Sequence
from dataclasses import replace
from threading import Condition
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from agent.skills.runtime import SkillRuntime
    from task_mgr.checkpoint import CheckpointValue

from agent.skills.types import Skill, SkillKind, valid_name
from container.types import DirectoryMount


class SystemSkillProtectedError(PermissionError):
    """不允许关闭或删除库运行必需的 system 技能。"""


class SkillRegistry:
    def __init__(self) -> None:
        self._skills: dict[str, Skill] = {}
        self._managed: dict[str, SkillKind] = {}
        self._removed: set[str] = set()
        self._disabled: set[str] = set()
        self._epochs: dict[str, int] = {}
        self.changed = Condition()
        self.generation = 0
        self.runtime: SkillRuntime | None = None

    def _commit(self, items: dict[str, Skill]) -> None:
        if items != self._skills:
            self._skills = items
            self.generation += 1
            self.changed.notify_all()

    def controls(self, node_ids: tuple[str, ...] = ()) -> dict[str, CheckpointValue]:
        with self.changed:
            disabled: list[CheckpointValue] = [*sorted(self._disabled)]
            removed: list[CheckpointValue] = [*sorted(self._removed)]
            return {"schema_version": 1, "disabled": disabled, "removed": removed,
                    "epochs": dict(self._epochs), "nodes": node_ids}

    def restore_controls(self, data: dict[str, CheckpointValue]) -> None:
        """仅在自动扫描之前恢复开关；空字典兼容未配置目录的旧档。"""
        if data == {}:
            return
        if (not isinstance(data, dict) or set(data) != {"schema_version", "disabled", "removed", "epochs", "nodes"}
                or not isinstance(data["nodes"], tuple)
                or type(data["schema_version"]) is not int or data["schema_version"] != 1):
            raise ValueError("skill_controls: 未知格式")
        epochs = data["epochs"]
        if not isinstance(epochs, dict) or any(not valid_name(k) or type(v) is not int or v <= 0
                                              for k, v in epochs.items()):
            raise ValueError("skill_controls: 选用序号无效")

        def names(key: str) -> set[str]:
            raw = data[key]
            if not isinstance(raw, list) or any(not valid_name(x) for x in raw):
                raise ValueError(f"skill_controls: {key} 无效")
            result = {str(x) for x in raw}
            if len(result) != len(raw):
                raise ValueError(f"skill_controls: {key} 重复")
            return result

        disabled, removed = names("disabled"), names("removed")
        if disabled & removed or not removed.issubset(epochs):
            raise ValueError("skill_controls: 开关冲突")
        with self.changed:
            if self._skills:
                raise ValueError("skill_controls: 必须在登记技能前恢复")
            self._disabled, self._removed = disabled, removed
            self._epochs = {k: v for k, v in epochs.items() if type(v) is int}

    def revoked(self, name: str) -> bool:
        with self.changed:
            return name in self._disabled or name in self._removed

    def epoch(self, name: str) -> int:
        with self.changed:
            return self._epochs.get(name, 0)

    def _invalidate(self, name: str) -> None:
        self._epochs[name] = self.epoch(name) + 1

    def register(self, skill: Skill) -> None:
        """手动登记不抢占已有名称，显式登记才允许撤销移除标记。"""
        if not isinstance(skill, Skill):
            raise TypeError("技能必须是 Skill")
        if self.runtime is not None:
            skill = self.runtime.freeze_manual(skill)
        with self.changed:
            if skill.name in self._skills:
                raise ValueError(f"技能 {skill.name!r} 已经登记过")
            self._removed.discard(skill.name)
            if skill.kind is SkillKind.USER:
                if not skill.enabled:
                    self._disabled.add(skill.name)
                elif skill.name in self._disabled:
                    skill = replace(skill, enabled=False)
            self._commit({**self._skills, skill.name: skill})

    def publish(self, changes: dict[tuple[SkillKind, str], Skill | None]) -> dict[tuple[SkillKind, str], str]:
        """只替换同一目录来源。File I/O 不在此锁内执行。"""
        errors: dict[tuple[SkillKind, str], str] = {}
        with self.changed:
            items = self._skills.copy()
            for (kind, name), candidate in changes.items():
                if candidate is None:
                    if self._managed.get(name) != kind:
                        continue
                    if kind is SkillKind.SYSTEM:
                        errors[kind, name] = "系统技能缺失，保留上一版本"
                        continue
                    del items[name], self._managed[name]
                    self._invalidate(name)
                elif name in items and self._managed.get(name) != kind:
                    errors[kind, name] = f"重名，已登记来源为 {items[name].kind.value}: {items[name].path}"
                elif kind is SkillKind.SYSTEM or name not in self._removed:
                    items[name] = replace(candidate, enabled=kind is SkillKind.SYSTEM or name not in self._disabled)
                    self._managed[name] = kind
            self._commit(items)
        return errors

    def managed(self, kind: SkillKind) -> set[str]:
        with self.changed:
            return {k for k, v in self._managed.items() if v == kind}

    def get(self, name: str) -> Skill:
        try:
            return self._skills[name]
        except KeyError:
            raise KeyError(f"没有登记名为 {name!r} 的技能") from None

    def names(self) -> list[str]:
        return sorted(self._skills)

    def enable(self, name: str) -> None:
        with self.changed:
            skill = self.get(name)
            self._disabled.discard(name)
            self._commit({**self._skills, name: replace(skill, enabled=True)})

    def disable(self, name: str) -> None:
        with self.changed:
            skill = self.get(name)
            if skill.kind is SkillKind.SYSTEM:
                raise SystemSkillProtectedError(f"system 技能 {name!r} 不能关闭")
            if skill.enabled:
                self._invalidate(name)
                self._disabled.add(name)
                self._commit({**self._skills, name: replace(skill, enabled=False)})

    def remove(self, name: str) -> None:
        with self.changed:
            if self.get(name).kind is SkillKind.SYSTEM:
                raise SystemSkillProtectedError(f"system 技能 {name!r} 不能删除")
            self._managed.pop(name, None)
            self._removed.add(name)
            self._disabled.discard(name)
            self._invalidate(name)
            self._commit({k: v for k, v in self._skills.items() if k != name})

    def resolve(self, node_skills: Sequence[str], role_skills: Sequence[str] = ()) -> list[Skill]:
        """合并节点和角色声明的已开启 user 技能，并保留全部 system 技能。"""
        items = self._skills
        resolved: list[Skill] = []
        seen: set[str] = set()
        for name in list(node_skills) + list(role_skills):
            if name in seen:
                continue
            skill = items.get(name)
            if skill is None:
                raise KeyError(f"节点或角色指定的技能 {name!r} 没有登记")
            if skill.kind is SkillKind.USER and not skill.enabled:
                continue
            seen.add(name)
            resolved.append(skill)
        for name in sorted(items):
            skill = items[name]
            if skill.kind is SkillKind.SYSTEM and name not in seen:
                seen.add(name)
                resolved.append(skill)
        return resolved

    def mounts_for(self, skills: Sequence[Skill]) -> tuple[DirectoryMount, ...]:
        """返回 /skills/<name> 的只读挂载声明；不执行挂载或脚本。"""
        return tuple(
            DirectoryMount(source=skill.path, target=f"/skills/{skill.name}", readonly=True)
            for skill in skills
        )
