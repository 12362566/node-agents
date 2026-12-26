"""技能状态只记录选择和内容引用；磁盘校验在节点锁外执行。"""
from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

from agent.skills.runtime import SkillView
from agent.skills.types import SkillKind, valid_name
from agent.skills.versions import catalog_id, read_catalog, verified_path

if TYPE_CHECKING:
    from agent.nodes.nodes import Node
    from agent.skills.registry import SkillRegistry
    from task_mgr.checkpoint import CheckpointValue, TaskCheckpoint

type Picks = tuple[tuple[str, int], ...]


def role_key(role: object) -> str:
    return f"{type(role).__module__}:{type(role).__qualname__}" if role is not None else ""


def _digest(value: Any) -> str:
    if not isinstance(value, str) or not re.fullmatch("[a-f0-9]{64}", value):
        raise ValueError("skills: 版本摘要无效")
    return value


def _entries(raw: Any) -> list[tuple[str, str, Any]]:
    if not isinstance(raw, list):
        raise ValueError("skills: 必须是列表")
    seen: set[str] = set()
    entries = []
    for row in raw:
        if (not isinstance(row, tuple) or len(row) != 3 or row[0] not in ("user", "system")
                or not valid_name(row[1]) or row[1] in seen):
            raise ValueError("skills: 来源、名称或记录无效")
        seen.add(row[1])
        entries.append(row)
    return entries


def _picks(data: Any) -> Picks:
    rows = _entries(data)
    if any(kind != "user" or type(seq) is not int or seq < 0 for kind, _, seq in rows):
        raise ValueError("skills: 选用序号无效")
    return tuple((name, seq) for _, name, seq in rows)


def choices(picks: Picks) -> list[CheckpointValue]:
    return [("user", name, epoch) for name, epoch in picks]


def pin(view: SkillView, number: int) -> dict[str, CheckpointValue]:
    return {"round": number, "view_id": view.view_id, "allowed": view.allowed,
            "catalog": catalog_id(view.catalog), "picks": choices(view.picks),
            "active": [(s.kind.value, s.name, s.digest) for s in view.active]}


@dataclass(frozen=True)
class Pin:
    number: int
    identity: str
    allowed: bool
    catalog: str
    picks: Picks
    active: tuple[tuple[SkillKind, str, str], ...]

    @classmethod
    def parse(cls, data: Any) -> Pin:
        fields = {"round", "view_id", "allowed", "catalog", "picks", "active"}
        if (not isinstance(data, dict) or set(data) != fields or type(data["round"]) is not int
                or data["round"] <= 0 or type(data["allowed"]) is not bool):
            raise ValueError("skills: 未完视图格式无效")
        ref = data["catalog"]
        active = tuple((SkillKind(kind), name, _digest(digest)) for kind, name, digest in _entries(data["active"]))
        return cls(data["round"], _digest(data["view_id"]), data["allowed"],
                   "" if ref == "" else _digest(ref), _picks(data["picks"]), active)

    def restore(self, node: Node, registry: SkillRegistry) -> SkillView:
        runtime = registry.runtime
        if runtime is None:
            raise ValueError("skills: 未配置原任务的技能目录")
        if (self.allowed or self.picks) and "load_skill" not in node.contract.allowed_tools:
            raise ValueError("skills: 节点选用权限已失效")
        authorized = set(node.skills) | set(getattr(node.role, "skills", ())) | set(dict(self.picks))
        active = []
        for kind, name, digest in self.active:
            if (kind not in runtime.roots or (name in registry.names() and registry.get(name).kind != kind)
                    or kind is SkillKind.USER and (name not in authorized or registry.revoked(name))):
                raise ValueError(f"skills: 不再允许使用 {name} {digest}")
            active.append(runtime.store.load(kind, name, digest))
        catalog = read_catalog(runtime.store.root, self.catalog)
        view = SkillView(registry.generation, catalog, tuple(active), self.picks, self.allowed)
        if view.view_id != self.identity:
            raise ValueError("skills: 视图标识不匹配")
        if any(registry.epoch(name) != seq for name, seq in self.picks):
            raise ValueError("skills: 本轮选用序号失效")
        return view


@dataclass(frozen=True)
class SavedSkills:
    role: str
    picks: Picks
    pinned: Pin | None

    @classmethod
    def parse(cls, state: Mapping[str, Any], number: int, unfinished: bool) -> SavedSkills | None:
        if "skills" not in state:
            return None
        data = state["skills"]
        fields = {"schema_version", "role", "picks"}
        if unfinished:
            fields.add("pinned_view")
        if (not isinstance(data, dict) or set(data) != fields or type(data["schema_version"]) is not int
                or data["schema_version"] != 1 or not isinstance(data["role"], str)):
            raise ValueError("skills: 版本、角色或未完状态无效")
        pinned = Pin.parse(data["pinned_view"]) if unfinished else None
        picks = _picks(data["picks"])
        if pinned and (pinned.number != number or picks[:len(pinned.picks)] != pinned.picks):
            raise ValueError("skills: 轮次或选用状态与游标不符")
        return cls(data["role"], picks, pinned)


def verify_files(checkpoint: TaskCheckpoint, save_dir: Path) -> None:
    """发布之前校验每个引用的文件，不能让新档指向残缺的版本包。"""
    checkpoint.verify_skill_nodes()
    root = save_dir / ".skill-versions" / str(checkpoint.task_id)
    checked: set[tuple[str, str]] = set()
    for node in checkpoint.nodes:
        state = (node.runtime_data or {}).get("skills")
        if not isinstance(state, dict) or "pinned_view" not in state:
            continue
        pinned = Pin.parse(state["pinned_view"])
        read_catalog(root, pinned.catalog)
        for _, name, digest in pinned.active:
            if (name, digest) not in checked:
                verified_path(root, name, digest)
                checked.add((name, digest))
