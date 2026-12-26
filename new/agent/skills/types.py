"""技能数据：来自标准技能目录，不是用户继承的执行类。"""
import re
from dataclasses import dataclass, field
from enum import StrEnum
from pathlib import Path

_NAME = re.compile(r"[a-z0-9][a-z0-9-]{0,63}")


def valid_name(name: object) -> bool:
    return isinstance(name, str) and _NAME.fullmatch(name) is not None


class SkillKind(StrEnum):
    SYSTEM = "system"
    USER = "user"


@dataclass(frozen=True)
class Skill:
    """SKILL.md 的内容与资源位置；脚本只允许在任务容器中执行。"""

    name: str
    description: str
    instructions: str
    path: Path
    kind: SkillKind
    enabled: bool = True
    metadata: dict[str, str] = field(default_factory=dict)
    digest: str = ""
