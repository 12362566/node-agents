"""插件声明解析兼容入口。"""
from __future__ import annotations

from ..plugin_rpc import diff_plugins, missing_plugins, resolve_plugins

__all__ = ["diff_plugins", "missing_plugins", "resolve_plugins"]
