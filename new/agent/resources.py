"""Agent 启动时可选加载的目录与注册表资源。"""
from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .nodes.nodes import Node


@dataclass(frozen=True)
class AgentResources:
    """声明要扫描的目录；字段为 None 时不加载对应资源。

    ``node_classes`` 让调用方直接传入节点类（不经目录扫描），与 ``nodes_dir`` 可并用；
    ``initialize`` 与 ``from_file`` 都会把它们登记进编排可见的注册表，这样已推进到
    非首节点的检查点也能通过 hash 验证并恢复。
    """

    nodes_dir: Path | None = None
    node_classes: Sequence[type["Node"]] = field(default_factory=tuple)
    roles_dir: Path | None = None
    gates_dir: Path | None = None
    system_skills_dir: Path | None = None
    user_skills_dir: Path | None = None
    watch_skills: bool = True
