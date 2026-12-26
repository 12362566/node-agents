"""挂载：把插件登记到一个任务的服务端上，并记录该任务当前挂载了哪些插件

一个任务对应一个 Mount。它接收节点和角色，完成两件事：

- 合并节点和角色声明，按任务共享实例，仅将非纯原生插件登记到服务端。
- 把角色的提示词拼在节点提示词的后面，得到本次运行使用的提示词。

切换角色时再次调用 apply，只补挂尚未登记的插件。节点不卸载插件，任务结束时统一清理。
"""
import inspect
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any
from uuid import UUID
from weakref import WeakValueDictionary

from agent.context.types import CompressionNotice
from events.bus import EventBus, Handler
from events.contracts import EventTypes
from events.envelope import Event, Verdict

from agent.role.base import Role
from agent.plugin.resolver import resolve_plugins
from agent.plugin.topics import TopicBus
from container.agent.server.task_server import TaskServer
from agent.plugin.registry import PluginRegistry
from agent.plugin.types import Plugin
from llm.tools.registry import Tool, ToolRegistry, make_spec

if TYPE_CHECKING:
    from agent.nodes.nodes import Node


def has_host_methods(cls: type[Plugin]) -> bool:
    """原生工具和分块压缩都可以不依赖容器。"""
    return bool(cls._plugin_method_names("native") or getattr(cls, "compression_triggers", ()))


def requires_server(cls: type[Plugin]) -> bool:
    """纯宿主插件免登记；没有业务方法的旧插件也保留原有登记行为。"""
    return not has_host_methods(cls) or bool(cls._plugin_method_names("container"))


class Mount:
    """一个任务的插件挂载状态。"""

    def __init__(self, server: TaskServer | None, registry: PluginRegistry, *, bus: EventBus | None = None, task_id: UUID | None = None):
        self.server = server
        self.registry = registry
        self.bus = bus
        self.task_id = task_id
        #: 当前已挂载的插件类，顺序与挂载时一致。
        self.mounted: list[type] = []
        #: 最近一次 apply 得到的提示词。
        self.prompt: str = ""
        #: 已挂载插件的实例，按插件名索引。
        self._instances: dict[str, Any] = {}
        #: 压缩事件订阅，供 unbind 解除。
        self._node_handlers: dict[UUID, list[tuple[EventBus, Handler]]] = {}
        self._nodes: WeakValueDictionary[UUID, Node] = WeakValueDictionary()

    def apply(self, node: "Node", role: Role | None) -> list[type]:
        """按节点和角色的声明补挂插件，返回任务当前已挂载的插件类。

        node 是节点对象，role 是角色对象，可以为 None。
        已经挂载的插件保留，不因节点切换角色或结束而取消登记。
        """
        declared = resolve_plugins(getattr(node, "plugins", None), getattr(role, "plugins", None))
        for plugin_cls in declared:
            if not self.registry.is_registered(plugin_cls):
                raise ValueError(f"插件 {plugin_cls.__name__!r} 没有登记")
            if plugin_cls in self.mounted:
                continue
            instance = plugin_cls()
            # 原生工具只传关键字；绑定后再检查，避免误拒绝仅位置的 self。
            for method in plugin_cls._plugin_method_names("native"):
                for param in inspect.signature(getattr(instance, method)).parameters.values():
                    if param.kind is inspect.Parameter.POSITIONAL_ONLY:
                        raise TypeError(f"原生插件方法 {plugin_cls.__name__}.{method} 不支持仅位置参数 {param.name}")
            if self.server is not None and requires_server(plugin_cls):
                self.server.register(instance, plugin_cls.__name__)
            self.mounted.append(plugin_cls)
            self._instances[plugin_cls.__name__] = instance
            if self.bus is not None and self.task_id is not None:
                self.bus.publish(Event(EventTypes.PLUGIN_MOUNTED, {"task_id": self.task_id, "plugin": plugin_cls.__name__}, task_id=self.task_id))
        if TopicBus in declared:
            node.topic_bus = self._instances[TopicBus.__name__]
        elif getattr(node, "topic_bus", None) is not None:
            node.topic_bus = None
            node.mailbox = None
        node_prompt = str(getattr(node, "prompt", "") or "")
        role_prompt = getattr(role, "prompt", None) if role is not None else None
        self.prompt = self.build_prompt(node_prompt, role_prompt)
        self._unsubscribe(node.node_id)
        self._nodes[node.node_id] = node
        node._bind_plugins(self, role, tuple(declared))
        return list(self.mounted)

    def compression_plugins(self, declared: tuple[type[Plugin], ...]) -> tuple[Plugin, ...]:
        """只取本节点当前生效的实例，不遍历任务累计的 mounted。"""
        return tuple(self._instances[cls.__name__] for cls in declared
                     if getattr(cls, "compression_triggers", ())
                     and type(self._instances.get(cls.__name__)) is cls)

    def native_tools(self, declared: tuple[type[Plugin], ...]) -> list[Tool]:
        """只给当前节点构造绑定方法，复用登记逻辑读取方法 IO。"""
        tools = []
        for cls in declared:
            instance = self._instances[cls.__name__]
            local = ToolRegistry()
            for method in cls._plugin_method_names("native"):
                name = f"{cls.__name__}__{method}"
                func = getattr(instance, method)
                tools.append(local.register(func, make_spec(func, name), name))
        return tools

    def unmount_all(self) -> None:
        """仅在任务结束时统一取消该任务已挂载的插件。"""
        for node in list(self._nodes.values()):
            if node.mount is self:
                node._bind_plugins(None, node.role, ())
        self._nodes.clear()
        for key in list(self._node_handlers):
            self._unsubscribe(key)
        for plugin_cls in self.mounted:
            if self.server is not None and requires_server(plugin_cls):
                self.server.unregister(plugin_cls.__name__)
            if self.bus is not None and self.task_id is not None:
                self.bus.publish(Event(EventTypes.PLUGIN_UNMOUNTED, {"task_id": self.task_id, "plugin": plugin_cls.__name__}, task_id=self.task_id))
        self.mounted = []
        self._instances = {}
        self.prompt = ""

    def build_prompt(self, node_prompt: str, role_prompt: str | None) -> str:
        """把角色的提示词拼在节点提示词的后面。

        两段之间空一行。角色没有提示词时，结果就是节点的提示词。
        """
        if role_prompt and node_prompt:
            return f"{node_prompt}\n\n{role_prompt}"
        return role_prompt or node_prompt

    def plugin_prompt(self, declared: tuple[type[Plugin], ...] | None = None) -> str:
        """把已挂载插件的提示词合并成一段，没有提示词时返回空字符串。"""
        classes = self.mounted if declared is None else declared
        prompts = [str(getattr(plugin_cls, "prompt", "") or "") for plugin_cls in classes]
        return "\n\n".join(prompt for prompt in prompts if prompt)

    def plugin_docs(self, declared: tuple[type[Plugin], ...] | None = None) -> str:
        """把已挂载插件的使用文档合并成一段，作为上下文里挂载部分的内容。

        每个插件的文档前面标上插件名。没有文档的插件不出现在结果里。
        """
        blocks = []
        for plugin_cls in self.mounted if declared is None else declared:
            docs = str(getattr(plugin_cls, "docs", "") or "")
            if docs:
                blocks.append(f"[{plugin_cls.__name__}]\n{docs}")
        return "\n\n".join(blocks)


    def bind_compression_handlers(self, bus: EventBus, *, task_id: UUID, node_id: UUID,
                                  wait: bool = False, priority: int = 0) -> tuple[Handler, ...]:
        """把插件固定回调按任务/节点绑定到压缩事件，不把回调当成 RPC。

        插件未覆盖的回调不绑定。节点切换角色或结束时，只解除该节点原绑定的回调。
        """
        handlers: list[Handler] = []
        pairs = (
            ("before_compress", EventTypes.CONTEXT_COMPRESS_STARTED),
            ("after_compress", EventTypes.CONTEXT_COMPRESS_FINISHED),
        )
        node = self._nodes.get(node_id)
        classes = self.mounted if node is None else node._mounted_plugins or ()
        for plugin_cls in classes:
            instance = self._instances[plugin_cls.__name__]
            for method_name, event_type in pairs:
                if method_name not in type(instance).__dict__:
                    continue
                method = getattr(instance, method_name)

                def handler(event: Event, *, _method: Any = method) -> Verdict | None:
                    if event.task_id != task_id or event.node_id != node_id:
                        return None
                    data = event.data
                    if not isinstance(data, Mapping):
                        return None
                    notice = data.get("notice")
                    if isinstance(notice, CompressionNotice):
                        _method(notice)
                    return None

                bus.subscribe(handler, event_type, priority=priority, wait=wait)
                handlers.append(handler)
        self._node_handlers.setdefault(node_id, []).extend((bus, h) for h in handlers)
        return tuple(handlers)

    def unbind_compression_handlers(self, bus: EventBus, *, node_id: UUID | None = None) -> None:
        """解除指定节点或整个任务的插件压缩事件订阅。"""
        for key in list(self._node_handlers) if node_id is None else [node_id]:
            self._unsubscribe(key)

    def _unsubscribe(self, node_id: UUID) -> None:
        for source, handler in self._node_handlers.pop(node_id, []):
            source.unsubscribe(handler)
