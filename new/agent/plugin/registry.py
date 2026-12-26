"""插件注册表：登记可用的插件类，按插件名取出

这里登记的是"有哪些插件可以用"，由使用这个库的人在自己的代码里登记。
一个插件是否挂载到某个任务上，由 Mount 负责。
"""


class PluginRegistry:
    """登记可用的插件类，按插件名取出。"""

    def __init__(self):
        self._plugins: dict[str, type] = {}

    def register(self, plugin_cls: type) -> type:
        """登记一个插件类。类名就是插件名，重复的名字会报错。"""
        name = plugin_cls.__name__
        if name in self._plugins:
            raise ValueError(f"插件 {name!r} 已经登记过")
        if getattr(plugin_cls, "compression_triggers", ()):
            from agent.context.compression.manager import plugin_owner

            plugin_owner(plugin_cls)
        self._plugins[name] = plugin_cls
        return plugin_cls

    def unregister(self, name: str) -> None:
        """取消登记一个插件类。没有这个名字时不做任何事。"""
        self._plugins.pop(name, None)

    def get(self, name: str) -> type:
        """按名称取出插件类，找不到时报错。"""
        try:
            return self._plugins[name]
        except KeyError:
            raise KeyError(f"没有登记名为 {name!r} 的插件") from None

    def names(self) -> list[str]:
        """所有已登记的插件名。"""
        return sorted(self._plugins)

    def is_registered(self, plugin_cls: type) -> bool:
        """判断一个插件类是否已登记。"""
        return self._plugins.get(plugin_cls.__name__) is plugin_cls

    def __contains__(self, name: str) -> bool:
        return name in self._plugins
