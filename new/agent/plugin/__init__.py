"""插件挂载：把用户编写的插件挂到当前运行上，一个插件可提供提示词、数据提交与数据查询"""
from agent.plugin.types import Plugin, plugin_method

__all__ = ["Plugin", "plugin_method"]
