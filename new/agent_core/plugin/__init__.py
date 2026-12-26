"""agent_core.plugin 兼容/插件作用域入口（与 agent_core.plugin_rpc 同源）。"""
from __future__ import annotations

from ..plugin_rpc import (
    CallerCheck, ClientProxy, ClientProxyHandle, Mount, Plugin, PluginCallRequest,
    PluginRegistry, ScopeCallerCheck, TaskServer, current_call_scope,
    current_claim_generation, current_task_store, current_write_fence, diff_plugins,
    get_client, missing_plugins, read_peer_credentials, recover_plugin_calls, resolve_plugins,
)
from .scope import current_call_scope, current_claim_generation, current_task_store, current_write_fence

__all__ = [
    "CallerCheck", "ClientProxy", "ClientProxyHandle", "Mount", "Plugin", "PluginCallRequest",
    "PluginRegistry", "ScopeCallerCheck", "TaskServer", "current_call_scope",
    "current_claim_generation", "current_task_store", "current_write_fence", "diff_plugins",
    "get_client", "missing_plugins", "read_peer_credentials", "recover_plugin_calls",
    "resolve_plugins",
]
