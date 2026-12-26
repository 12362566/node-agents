"""兼容入口：容器类型定义在 agent_core.container.types。"""
from __future__ import annotations

from agent_core.container.types import (
    CallSandbox,
    CallScope,
    CaptureRequest,
    CaptureResult,
    ContainerConfig,
    DirectoryMount,
    ExecResult,
    NetworkPolicy,
    OpaqueWorkspaceHandle,
    PtyHandle,
    ResourceLimits,
    RuntimePolicy,
    TaskContainer,
    ToolboxRef,
)

__all__ = [
    "CallSandbox",
    "CallScope",
    "CaptureRequest",
    "CaptureResult",
    "ContainerConfig",
    "DirectoryMount",
    "ExecResult",
    "NetworkPolicy",
    "OpaqueWorkspaceHandle",
    "PtyHandle",
    "ResourceLimits",
    "RuntimePolicy",
    "TaskContainer",
    "ToolboxRef",
]
