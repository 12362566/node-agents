"""角色注册表：登记可用的角色类，按角色名取出"""
from collections.abc import Callable

from agent.role.base import Role


class RoleRegistry:
    """登记可用的角色类。

    登记时会检查角色引用的每个插件类是否已在插件注册表中登记，
    没有登记的会报错，并指出是哪个角色引用了哪个插件。
    """

    def __init__(self, plugin_registered: Callable[[type], bool]):
        # 判断一个插件类是否已登记的函数。
        self._plugin_registered = plugin_registered
        self._roles: dict[str, type] = {}

    def register(self, role_cls: type) -> type:
        """登记一个角色类。类名就是角色名，重复的名字会报错。

        角色引用的插件类如果没有登记，同样会报错。
        """
        if not isinstance(role_cls, type) or not issubclass(role_cls, Role):
            raise TypeError("角色必须是 Role 的子类")
        name = role_cls.__name__
        if name in self._roles:
            raise ValueError(f"角色 {name!r} 已经登记过")
        for plugin_cls in getattr(role_cls, "plugins", None) or ():
            if not self._plugin_registered(plugin_cls):
                plugin_name = getattr(plugin_cls, "__name__", repr(plugin_cls))
                raise ValueError(f"角色 {name!r} 引用的插件 {plugin_name!r} 没有登记")
        self._roles[name] = role_cls
        return role_cls

    def unregister(self, name: str) -> None:
        """取消登记一个角色类。没有这个名字时不做任何事。"""
        self._roles.pop(name, None)

    def get(self, name: str) -> type:
        """按角色名取出角色类，找不到时报错。"""
        try:
            return self._roles[name]
        except KeyError:
            raise KeyError(f"没有登记名为 {name!r} 的角色") from None

    def names(self) -> list[str]:
        """所有已登记的角色名。"""
        return sorted(self._roles)

    def __contains__(self, name: str) -> bool:
        return name in self._roles
