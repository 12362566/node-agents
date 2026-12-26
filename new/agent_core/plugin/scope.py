"""插件方法调用上下文：CallScope、TaskStore、claim WriteFence 与 generation。"""
from __future__ import annotations

from ..plugin_rpc import (
    current_call_scope, current_claim_generation, current_task_store, current_write_fence,
)

__all__ = [
    "current_call_scope", "current_claim_generation", "current_task_store", "current_write_fence",
]
