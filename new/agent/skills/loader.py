"""Agent Skills 目录加载接口；只有显式调用时才读 SKILL.md。"""
from __future__ import annotations

from pathlib import Path

import yaml

from agent.skills.registry import SkillRegistry
from agent.skills.types import Skill, SkillKind, valid_name


class SkillLoader:
    """两类技能都遵循 SKILL.md 元数据及 Markdown 正文规范。"""

    def __init__(self, registry: SkillRegistry, system_dir: str | Path, user_dir: str | Path):
        self.registry = registry
        self.system_dir = Path(system_dir)
        self.user_dir = Path(user_dir)
        self.errors: list[tuple[Path, str]] = []

    def load_all(self) -> list[Skill]:
        """启动阶段统一加载两类目录，报告每项失败原因。"""
        self.errors = []
        loaded: list[Skill] = []
        for base, kind in ((self.system_dir, SkillKind.SYSTEM), (self.user_dir, SkillKind.USER)):
            if not base.is_dir():
                continue
            for directory in sorted(path for path in base.iterdir() if path.is_dir()):
                if not (directory / "SKILL.md").is_file():
                    continue
                try:
                    loaded.append(self.load(directory, kind))
                except Exception as error:
                    self.errors.append((directory, str(error)))
        return loaded

    def load(self, directory: str | Path, kind: SkillKind) -> Skill:
        """读取元数据和正文，保留脚本/参考资料路径；不导入或执行脚本。"""
        skill = self.parse(directory, kind)
        self.registry.register(skill)
        return skill

    def parse(self, directory: str | Path, kind: SkillKind) -> Skill:
        """校验候选包，不改变已发布的目录。"""
        path = Path(directory)
        text = (path / "SKILL.md").read_text(encoding="utf-8")
        lines = text.splitlines()
        if not lines or lines[0].strip() != "---":
            raise ValueError("SKILL.md 必须以 --- 开头")
        closing = next((index for index in range(1, len(lines)) if lines[index].strip() == "---"), None)
        if closing is None:
            raise ValueError("SKILL.md 缺少元数据结束标记")
        separator = chr(10)
        metadata = yaml.safe_load(separator.join(lines[1:closing])) or {}
        if not isinstance(metadata, dict):
            raise ValueError("SKILL.md 的元数据必须是映射")
        name = metadata.get("name")
        description = metadata.get("description")
        instructions = separator.join(lines[closing + 1:]).strip()
        extra = {str(key): str(value) for key, value in metadata.items() if key not in ("name", "description")}
        skill = Skill(
            name=name if isinstance(name, str) else "",
            description=description if isinstance(description, str) else "",
            instructions=instructions,
            path=path,
            kind=kind,
            metadata=extra,
        )
        self.validate(skill)
        return skill

    def validate(self, skill: Skill) -> None:
        """按 Agent Skills 规范检查 name、description 和目录结构。"""
        if not valid_name(skill.name):
            raise ValueError(f"技能名称不合法: {skill.name!r}")
        if skill.path.name != skill.name:
            raise ValueError(f"技能目录名 {skill.path.name!r} 与名称 {skill.name!r} 不一致")
        if not skill.description.strip():
            raise ValueError("技能 description 不能为空")
