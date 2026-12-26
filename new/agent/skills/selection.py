"""技能正文只在请求固定区渲染，选用和版本绑定属于节点而非共享工具表。"""
from __future__ import annotations

import json
from typing import TYPE_CHECKING

from agent.skills.checkpoint import SavedSkills, choices, pin, role_key
from agent.skills.registry import SkillRegistry
from agent.skills.runtime import SkillSelection, SkillView, select
from agent.skills.types import SkillKind
from llm.tools.registry import Tool, make_spec

if TYPE_CHECKING:
    from agent.nodes.nodes import Node
    from container.types import DirectoryMount
    from task_mgr.checkpoint import CheckpointValue


def render(view: SkillView) -> tuple[str, tuple[tuple[str, int, int], ...]]:
    blocks: list[tuple[str, str]] = []
    if view.catalog:
        entries = {name: description for name, description, _ in view.catalog}
        blocks.append(("skill_catalog", "可选技能（用 load_skill 按名称选用，下轮生效）：\n"
                       + json.dumps(entries, ensure_ascii=False)))
    blocks.extend(("skill:" + s.name, s.instructions) for s in view.active if s.instructions)
    spans: list[tuple[str, int, int]] = []
    start = 0
    for key, body in blocks:
        end = start + len(body) + (2 if start else 0)
        spans.append((key, start, end))
        start = end
    return "\n\n".join(body for _, body in blocks), tuple(spans)


class NodeSkills:
    def __init__(self, node: Node):
        self.node = node
        self.view: SkillView | None = None
        self.mounts: tuple[DirectoryMount, ...] = ()
        self.bound_round: int | None = None
        self._last_id: str | None = None
        self._role = node.role
        self.picks: tuple[tuple[str, int], ...] = ()
        self.pending: tuple[str, int] | None = None
        self.saved: SavedSkills | None = None
        self.restoring = False

    def export(self) -> dict[str, CheckpointValue]:
        n, registry = self.node, self.node.skill_registry
        if registry is None or registry.runtime is None:
            return {}
        state: dict[str, CheckpointValue] = {
            "schema_version": 1, "role": role_key(self._role), "picks": choices(self.picks),
        }
        if self.bound_round and self.view and self._unfinished():
            state["pinned_view"] = pin(self.view, self.bound_round)
        return {"skills": state}

    def _unfinished(self) -> bool:
        n = self.node
        return bool(n.cursor.pending_tool_calls) or n._compression.ledger.post_round_through < n.cursor.model_round

    def rebind(self) -> None:
        if not self.restoring:
            return
        n, registry, saved = self.node, self.node.skill_registry, self.saved
        self._role = n.role
        if saved is None:
            if n.cursor.pending_tool_calls and (n.skills or getattr(n.role, "skills", ())
                    or (registry and registry.resolve(()))
                    or "load_skill" in n.tool_receipts
                    or any(c.name == "load_skill" for c in n.cursor.pending_tool_calls)):
                raise ValueError(f"skills: 节点 {n.node_id} 未完工具缺少原技能版本")
        else:
            same_role = saved.role == role_key(n.role)
            if registry is not None and same_role and "load_skill" in n.contract.allowed_tools:
                if any(seq > registry.epoch(name) for name, seq in saved.picks):
                    raise ValueError("skills: 选用序号超出当前记录")
                self.picks = saved.picks
            if saved.pinned:
                try:
                    if not same_role or registry is None:
                        raise ValueError("技能注册表缺失或角色已变更")
                    view = saved.pinned.restore(n, registry)
                    offered = {(name, seq) for name, _, seq in view.catalog}
                    if not offered.issuperset(saved.picks[len(view.picks):]):
                        raise ValueError("选用记录不属于本轮目录")
                    self._install(view, registry)
                    self._last_id = view.view_id
                    self.bound_round = saved.pinned.number
                except ValueError as exc:
                    raise ValueError(f"skills: 节点 {n.node_id} 第 {n.cursor.model_round} 轮: {exc}") from exc
        self.saved, self.restoring = None, False

    def tool(self) -> Tool:
        return Tool(self.load_skill, make_spec(self.load_skill))

    def role_changed(self) -> bool:
        return self._role is not self.node.role

    def _selection(self) -> SkillSelection:
        n = self.node
        if self._role is not n.role:
            self.picks = ()
            self._role = n.role
        role = tuple(getattr(n.role, "skills", ()) or ())
        return SkillSelection(tuple(n.skills), role, self.picks, "load_skill" in n._available_tools())

    async def prepare(self) -> None:
        n = self.node
        while True:
            with n.checkpoint_lock:
                registry, role, selection = n.skill_registry, n.role, self._selection()
            if not isinstance(registry, SkillRegistry):
                self.release()
                return
            try:
                runtime = registry.runtime
                view = runtime.acquire(selection) if runtime else select(registry, selection)
                if runtime and view.catalog:
                    await runtime.store.ensure_catalog(view.catalog)
            except KeyError as exc:
                raise KeyError(f"节点 {n.node_id}：{exc}") from exc
            identity = view.view_id
            with n.checkpoint_lock:
                if registry is not n.skill_registry or role is not n.role or selection != self._selection():
                    continue
                if self._last_id != identity:
                    n._compression.ledger.revision += 1
                    self._last_id = identity
                self._install(view, registry)
                self.picks = view.picks
                return

    def _install(self, view: SkillView, registry: SkillRegistry) -> None:
        self.view = view
        self.mounts = registry.mounts_for(view.active)
        if self.node.task is not None and registry.runtime is not None:
            self.node.task.container.track_skill_view(self.node.node_id, self.mounts)

    def release(self) -> None:
        with self.node.checkpoint_lock:
            if self.mounts and self.node.task is not None:
                self.node.task.container.track_skill_view(self.node.node_id, ())
            self.mounts = ()
            self.view = self.pending = self.bound_round = None

    def text(self, registry: SkillRegistry | None) -> tuple[str, tuple[tuple[str, int, int], ...]]:
        if self.view is not None:
            return render(self.view)
        # 兼容直接构建上下文的静态调用，不给节点安装跨轮视图。
        selection = self._selection()
        if isinstance(registry, SkillRegistry):
            return render(select(registry, selection))
        names = selection.declared + selection.role
        if not names:
            return "", ()
        if registry is None:
            raise ValueError("节点声明了技能但没有技能注册表: " + ", ".join(names))
        return "\n\n".join(s.instructions for s in registry.resolve(selection.declared, selection.role)), ()

    async def load_skill(self, name: str) -> dict[str, str]:
        """选用可选目录里的用户技能，正文和只读资源从下一轮开始生效。"""
        n = self.node
        with n.checkpoint_lock:
            self.pending = None
            view, registry = self.view, n.skill_registry
            if (not isinstance(name, str) or view is None or not view.allowed or registry is None
                    or self._role is not n.role or "load_skill" not in n._available_tools()):
                return {"error": "本轮不能选用该技能"}
            offered = {key: epoch for key, _, epoch in view.catalog}
            active = any(s.name == name and s.kind is SkillKind.USER for s in view.active)
            if name not in offered and not active:
                return {"error": "不在本轮用户技能目录中"}
            with registry.changed:
                try:
                    skill = registry.get(name)
                except KeyError:
                    return {"error": "技能已下线"}
                epoch = registry.epoch(name)
                expected = offered.get(name, dict(view.picks).get(name, epoch))
                if skill.kind is not SkillKind.USER or not skill.enabled or epoch != expected:
                    return {"error": "技能已下线或已停用"}
                if not active:
                    self.pending = (name, epoch)
            return {"selected": name, "status": "已生效" if active else "下轮生效"}

    def commit(self) -> None:
        # 与成功回执和工具游标在同一临界区内提交。
        if self.pending and self._role is self.node.role and self.pending not in self.picks:
            self.picks += (self.pending,)
        self.pending = None
