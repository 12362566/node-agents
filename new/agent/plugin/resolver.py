"""挂载解析：合并节点和角色声明的插件，重复的只算一次

节点和角色的 plugins 里写的都是插件类。合并按插件类进行，返回的顺序是节点声明的在前，
角色声明的在后。
"""
from collections.abc import Iterable


def resolve_plugins(node_plugins: Iterable[type] | None, role_plugins: Iterable[type] | None) -> list[type]:
    """合并节点和角色声明的插件类，同一个插件类只算一次。"""
    merged: list[type] = []
    for group in (node_plugins, role_plugins):
        for plugin_cls in group or ():
            if plugin_cls not in merged:
                merged.append(plugin_cls)
    return merged


def diff_plugins(current: Iterable[type], target: Iterable[type]) -> tuple[list[type], list[type]]:
    """比较当前已挂载的插件类和要挂载的插件类。

    返回 (需要新增的插件类, 需要移除的插件类)。
    """
    current_list = list(current)
    target_list = list(target)
    added = [plugin_cls for plugin_cls in target_list if plugin_cls not in current_list]
    removed = [plugin_cls for plugin_cls in current_list if plugin_cls not in target_list]
    return added, removed


def missing_plugins(declared: Iterable[type], registered: Iterable[type]) -> list[type]:
    """找出声明了但没有登记的插件类。

    declared 是节点或角色声明的插件类，registered 是已登记的插件类。
    """
    registered_list = list(registered)
    return [plugin_cls for plugin_cls in declared if plugin_cls not in registered_list]
