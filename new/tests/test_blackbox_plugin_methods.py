"""插件方法的入口声明、继承与真实本地 RPC 边界。"""
import asyncio
import os
from pathlib import Path
from typing import Any
from unittest.mock import Mock

import pytest
from Pyro5.api import Proxy, expose

from agent.agent import Agent
from agent.arrange.auto_node.main import AutoNode
from agent.arrange.tree import TreeArrange, TreeRoot
from agent.arrange.tree.state import Branch, NodeMode
from agent.context.types import CompressionNotice
from agent.nodes.nodes import Node, NodeContract
from agent.plugin import Plugin, plugin_method
from agent.plugin.mount import Mount
from agent.plugin.registry import PluginRegistry
from agent.plugin.types import Plugin as LegacyPlugin
from agent.role.base import Role
from container.agent.server.caller_check import CallerCheck
from container.agent.server.task_server import TaskServer
from container.container import Container
from container.types import ContainerConfig
from events import Event, EventBus, EventTypes
from llm.reply import ToolCall
from llm.tools.io.tool_interceptor import IOInterceptor
from llm.tools.io.tool_processor import io
from llm.tools.registry import Tool, ToolConflictError, ToolRegistry, make_spec


class Notes(Plugin):
    @plugin_method("container")
    def submit(self, text: str) -> str:
        return text

    def legacy(self) -> str:
        return "旧入口"

    @plugin_method("native")
    def query(self) -> str:
        return "原生"


def test_effective_definitions() -> None:
    class Child(Notes):
        def query(self) -> str:
            return "重写"

        @plugin_method("native")
        def legacy(self) -> str:
            return "新入口"

    assert Plugin is LegacyPlugin
    assert Child._plugin_method_names("native") == ("legacy",)
    assert Child._plugin_method_names("container") == ("query", "submit")
    assert Notes._plugin_method_names("native") == ("query",)
    assert Notes._plugin_method_names("container") == ("legacy", "submit")


def test_identity_and_invalid_modes() -> None:
    def business(self: Any) -> None:
        pass

    assert plugin_method("native")(business) is business
    with pytest.raises(ValueError):
        plugin_method("container")(business)
    with pytest.raises(ValueError):
        plugin_method("other")  # type: ignore[arg-type]


@pytest.mark.parametrize("name", ["_private", "before_compress", "after_compress"])
def test_reserved(name: str) -> None:
    def method(self: Any) -> None:
        pass

    method.__name__ = name
    with pytest.raises(ValueError):
        plugin_method("native")(method)


@pytest.mark.parametrize("alias", ["_private", "before_compress", "after_compress"])
def test_reject_reserved_binding(alias: str) -> None:
    def callback(self: Any) -> None:
        pass

    with pytest.raises(ValueError):
        type("BadAlias", (Plugin,), {alias: plugin_method("native")(callback)})


@pytest.mark.parametrize("descriptor", [staticmethod, classmethod, property])
def test_only_instance_methods(descriptor: Any) -> None:
    def method(self: Any) -> None:
        pass

    with pytest.raises(TypeError):
        plugin_method("native")(descriptor(method))
    with pytest.raises(TypeError):
        type("Bad", (Plugin,), {"method": descriptor(plugin_method("native")(method))})


@pytest.mark.parametrize("invalid_descriptor", [True, False])
def test_failed_definition_keeps_mixin_local(invalid_descriptor: bool) -> None:
    class Helpers:
        def local_only(self) -> None:
            pass

    def business(self: Any) -> None:
        pass

    def _hidden(self: Any) -> None:
        pass

    invalid = staticmethod(plugin_method("native")(business)) if invalid_descriptor else _hidden
    with pytest.raises(TypeError if invalid_descriptor else AttributeError):
        type("Bad", (Plugin,), {"public": Helpers.local_only, "invalid": invalid})

    class Example(Plugin, Helpers):
        pass

    assert "local_only" not in Example._plugin_method_names("container")


def test_real_rpc() -> None:
    class Helpers:
        def local_only(self) -> str:
            return "仅本地"

        @plugin_method("container")
        def shared(self) -> str:
            return "显式容器"

    class Mixed(Notes, Helpers):
        @staticmethod
        @expose
        def old_static(key: str, /) -> str:
            return key

        @staticmethod
        def local_static() -> str:
            return "仅本地"

        @expose
        @plugin_method("native")
        def explicit(self) -> str:
            return "仍然仅限原生"

    class Plain:
        @expose
        def ping(self) -> str:
            return "pong"

    server = TaskServer("methods", CallerCheck({os.getpid()}, os.getuid()))
    try:
        server.register(Mixed(), "Mixed")
        server.register(Plain(), "Plain")
        server.start()
        with Proxy(server.uri_for("Mixed")) as proxy:
            assert proxy.submit("记录") == "记录"
            assert proxy.legacy() == "旧入口"
            assert proxy.shared() == "显式容器"
            with pytest.raises(AttributeError):
                proxy.local_only()
            assert proxy.old_static("兼容") == "兼容"
            assert Mixed._plugin_method_names("container") == ("legacy", "old_static", "shared", "submit")
            for name in ("local_static", "query", "explicit", "before_compress", "after_compress"):
                with pytest.raises(AttributeError):
                    getattr(proxy, name)()
        with Proxy(server.uri_for("Plain")) as proxy:
            assert proxy.ping() == "pong"
    finally:
        server.close()


class Reader(Node):
    contract = NodeContract("查询", (), "记录", ("Notes__query", "board"), "提交", ("Notes__query",))


class Counter(Plugin):
    count = 0

    @plugin_method("native")
    def next(self) -> int:
        self.count += 1
        return self.count


class CountNode(Node):
    plugins = [Counter]
    contract = NodeContract("计数", (), "次数", ("Counter__next",), "提交")


def test_native_agent_restore_rebinds_fresh_instance(tmp_path: Path) -> None:
    agent = Agent(llm=Mock(), tools=ToolRegistry(), first_node=CountNode, save_dir=tmp_path, plugins=[Counter])
    agent.initialize()
    assert isinstance(agent.arrangement, AutoNode)
    key = agent.arrangement.start_node(CountNode).node_id
    node = agent.arrangement.nodes[key]
    assert agent.mount is not None and node.mount is agent.mount
    assert node.task is not None
    assert agent.server is None and not node.task.container.started
    node.tool_view = node.resolve_tools()
    assert asyncio.run(node._execute_tool(ToolCall("1", "Counter__next"))) == 1
    agent.initialize()
    assert agent.mount is node.mount
    assert asyncio.run(node._execute_tool(ToolCall("2", "Counter__next"))) == 2
    path = agent.save()
    restored = Agent.from_file(path, llm=Mock(), tools=ToolRegistry(), first_node=CountNode,
                               save_dir=tmp_path, plugins=[Counter])
    assert restored.task is not None
    other = restored.task.nodes[key]
    assert other.mount is restored.mount and other.mount is not agent.mount
    other.tool_view = other.resolve_tools()
    assert asyncio.run(other._execute_tool(ToolCall("3", "Counter__next"))) == 1
    restored.terminate()
    agent.terminate()
    assert other.mount is node.mount is None


def test_mixed_tree_refreshes_prebound_view_without_container(tmp_path: Path) -> None:
    class MixedReader(Reader):
        plugins = [Notes]

    agent = Agent(llm=Mock(), tools=ToolRegistry(), first_node=MixedReader, save_dir=tmp_path,
                  plugins=[Notes], arrange=TreeArrange)
    agent.initialize()
    tree = agent.arrangement
    assert isinstance(tree, TreeArrange)
    root = tree.create(TreeRoot, {"input": "查询"}, Branch(None, NodeMode.MANAGER))
    key = tree.create(MixedReader, {}, Branch(root, NodeMode.WORKER))
    node = tree.nodes[key]
    assert node.tool_view is not None
    assert {"tree_report", "Notes__query"} <= set(node.tool_view.names())
    node.cursor.pending_tool_calls = (ToolCall("1", "Notes__query"),)
    asyncio.run(node._execute_pending_tools())
    assert node.tool_receipts == {"Notes__query": 1}
    assert node.task is not None
    assert agent.server is None and not node.task.container.started
    agent.terminate()


def test_configured_container_without_rpc_and_failed_restore_cleanup(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    starts: list[str] = []
    stops: list[Container] = []

    def start(box: Container, location: str, **kwargs: Any) -> None:
        starts.append(location)
        box._started = True

    def stop(box: Container) -> None:
        stops.append(box)
        box._started = False

    monkeypatch.setattr(Container, "start", start)
    monkeypatch.setattr(Container, "stop", stop)
    config = ContainerConfig(user_name="")
    agent = Agent(llm=Mock(), tools=ToolRegistry(), first_node=CountNode, save_dir=tmp_path,
                  plugins=[Counter], container_config=config)
    agent.initialize()
    assert isinstance(agent.arrangement, AutoNode)
    agent.arrangement.start_node(CountNode)
    path = agent.save()
    agent.terminate()
    assert starts == [""] and agent.server is None and len(stops) == 1

    class CounterReplacement(Counter):
        pass

    with pytest.raises(ValueError, match="没有登记"):
        Agent.from_file(path, llm=Mock(), tools=ToolRegistry(), first_node=CountNode, save_dir=tmp_path,
                        plugins=[CounterReplacement], container_config=config)
    assert starts == ["", ""] and len(stops) == 2


def test_mixed_without_server_only_offers_native_methods() -> None:
    class MixedReader(Node):
        contract = NodeContract("查询", (), "记录", ("Notes__query", "Notes__submit", "Notes__legacy"), "提交")

    registry = PluginRegistry()
    registry.register(Notes)
    node = MixedReader(plugins=[Notes])
    mount = Mount(None, registry)
    mount.apply(node, None)
    node.tool_view = node.resolve_tools()
    assert node.tool_view.names() == ["Notes__query"]
    assert asyncio.run(node._execute_tool(ToolCall("1", "Notes__query"))) == "原生"
    for name in ("Notes__submit", "Notes__legacy"):
        assert "error" in asyncio.run(node._execute_tool(ToolCall("2", name)))
    mount.unmount_all()


class Prefix(IOInterceptor):
    def __init__(self, text: str):
        self.text = text

    def before_call(self, tool_name: str, arguments: dict[str, Any]) -> dict[str, Any]:
        return arguments

    def after_call(self, tool_name: str, result: Any) -> Any:
        return self.text + result

    def on_error(self, tool_name: str, error: BaseException) -> Any:
        raise error


def test_native_rejects_positional_only_business_parameter() -> None:
    class Notes(Plugin):
        @plugin_method("native")
        def query(self, key: str, /) -> str:
            return key

    registry = PluginRegistry()
    registry.register(Notes)
    mount = Mount(None, registry)
    with pytest.raises(TypeError, match=r"Notes.*query.*key"):
        mount.apply(Reader(plugins=[Notes]), None)
    assert not mount.mounted


def test_mixed_instance_schema_io_and_receipt() -> None:
    class Notes(Plugin):
        text = ""

        @plugin_method("container")
        def submit(self, text: str, /) -> None:
            self.text = text

        @plugin_method("native")
        @io(Prefix("方法:"))
        def query(self, /, suffix: str) -> str:
            """读取记录。"""
            return self.text + suffix

    registry = PluginRegistry()
    registry.register(Notes)
    server = TaskServer("mixed", CallerCheck({os.getpid()}, os.getuid()))
    mount = Mount(server, registry)
    shared = ToolRegistry()
    shared.use(Prefix("全局:"))
    node = Reader(plugins=[Notes], shared_tools=shared)
    role = Role()
    role.plugins = [Notes]
    try:
        mount.apply(node, role)
        server.start()
        with Proxy(server.uri_for("Notes")) as proxy:
            proxy.submit("记录")
        assert not node.tool_receipts
        node.tool_view = node.resolve_tools()
        schema, = node.build_context(tool_view=node.tool_view).tools
        assert schema["function"]["name"] == "Notes__query"
        assert schema["function"]["description"] == "读取记录。"
        assert list(schema["function"]["parameters"]["properties"]) == ["suffix"]
        node.cursor.pending_tool_calls = (ToolCall("1", "Notes__query", {"suffix": "!"}),)
        asyncio.run(node._execute_pending_tools())
        assert node.context[-1]["content"] == "全局:方法:记录!"
        assert node.tool_receipts == {"Notes__query": 1}
        assert not node.build_context(tool_view=node.tool_view).tools
        assert shared.names() == []
        shared.register(lambda: None, name="Notes__query")
        with pytest.raises(ToolConflictError):
            node.resolve_tools()
    finally:
        mount.unmount_all()
        server.close()


def test_role_refresh_is_local_and_unmount_revokes_cached_tools() -> None:
    calls = []

    class Notes(Plugin):
        prompt = "记录提示"
        docs = "记录文档"

        @plugin_method("native")
        def query(self) -> str:
            return str(id(self))

        @plugin_method("native")
        def hidden(self) -> None:
            pass

        def before_compress(self, notice: CompressionNotice) -> None:
            calls.append(notice.node_id)

    def board() -> None:
        pass

    role = Role()
    role.plugins = [Notes]
    registry = PluginRegistry()
    registry.register(Notes)
    mount = Mount(None, registry)
    first, second = Reader(), Reader(plugins=[Notes])
    first.arrangement_tools = (Tool(board, make_spec(board)),)
    first.tool_view = first.resolve_tools()
    mount.apply(first, role)
    assert set(first.tool_view.names()) == {"board", "Notes__query"}
    mount.apply(second, None)
    second.tool_view = second.resolve_tools()
    identity = asyncio.run(second.tool_view.get("Notes__query")())
    assert asyncio.run(first.tool_view.get("Notes__query")()) == identity
    separate = Mount(None, registry)
    third = Reader(plugins=[Notes])
    separate.apply(third, None)
    assert asyncio.run(third.resolve_tools().get("Notes__query")()) != identity
    separate.unmount_all()
    mount.apply(first, None)
    assert first.tool_view.names() == ["board"]
    context = first.build_context(tool_view=first.tool_view)
    assert not context.mount_prompt and not context.mount_docs
    assert "error" in asyncio.run(first._execute_tool(ToolCall("2", "Notes__query")))
    other = second.build_context(tool_view=second.tool_view)
    assert other.mount_prompt == "记录提示" and other.mount_docs == "[Notes]\n记录文档"
    assert second.tool_view.names() == ["Notes__query"]
    bus = EventBus()
    assert not mount.bind_compression_handlers(bus, task_id=first.node_id, node_id=first.node_id)
    for key in (second.node_id, third.node_id):  # third 未在此 mount 上 apply，沿用旧接口。
        assert len(mount.bind_compression_handlers(bus, task_id=first.node_id, node_id=key, wait=True)) == 1
    for key in (first.node_id, second.node_id, third.node_id):
        notice = CompressionNotice(first.node_id, key, 10)
        bus.publish(Event(EventTypes.CONTEXT_COMPRESS_STARTED, {
            "task_id": first.node_id, "node_id": key, "tokens_before": 10,
            "summarized_range": None, "notice": notice,
        }, task_id=first.node_id, node_id=key))
    assert calls == [second.node_id, third.node_id]
    mount.unmount_all()
    assert second.tool_view is None or not second.tool_view.names()
    assert not second.resolve_tools().names()
