"""兼容入口：不透明工作区句柄定义在 agent_core.container.handles。"""
from __future__ import annotations

from agent_core.container.handles import (
    DirectoryWorkspaceHandle,
    PathWorkspaceHandle,
    open_trusted_directory,
)

__all__ = ["DirectoryWorkspaceHandle", "PathWorkspaceHandle", "open_trusted_directory"]
