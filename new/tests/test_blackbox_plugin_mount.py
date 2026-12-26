"""插件合并、挂载簿记、提示词文档与压缩订阅。"""
from __future__ import annotations

from typing import cast
from uuid import uuid4

import pytest

from agent.context.types import CompressionNotice
from agent.nodes.nodes import Node, NodeContract
from agent.plugin.mount import Mount
from agent.plugin.registry import PluginRegistry
from agent.plugin.resolver import diff_plugins, missing_plugins, resolve_plugins
from agent.plugin.types import Plugin
from agent.role.base import Role
from container.agent.server.task_server import TaskServer
from events import Event, EventBus, EventTypes, Verdict


class notes(Plugin):
    prompt = "记录提示"
    docs = "调用 notes.submit"

    def submit(self, task_id: str, data: str) -> str:
        return data


class judge(Plugin):
    prompt = "判定提示"

    def submit(self, task_id: str, data: str) -> str:
        return data


class audit(Plugin):
    prompt = "审计提示"


class ghost(Plugin):
    """没有登记到插件注册表的插件。"""


class collect(Node):
    contract = NodeContract("收集信息", (), "记录", (), "交付记录")
    prompt = "节点提示"


class reviewer(Role):
    prompt = "审查角色"
    plugins = [judge]


class audit_role(Role):
    plugins = [audit]


CALLS: list[tuple[str, int]] = []


class chatty(Plugin):
    def before_compress(self, notice: CompressionNotice) -> None:
        CALLS.append(("before", notice.tokens_before))

    def after_compress(self, notice: CompressionNotice) -> None:
        CALLS.append(("after", notice.tokens_after or 0))


class FakeServer:
    def __init__(self) -> None:
        self.registered: dict[str, object] = {}

    def register(self, plugin: object, name: str) -> None:
        if name in self.registered:
            raise ValueError(f"重复登记 {name}")
        self.registered[name] = plugin

    def unregister(self, name: str) -> None:
        self.registered.pop(name, None)


def _mount(*plugins: type[Plugin]) -> tuple[Mount, FakeServer, PluginRegistry]:
    registry = PluginRegistry()
    for plugin_cls in plugins:
        registry.register(plugin_cls)
    server = FakeServer()
    return Mount(cast(TaskServer, server), registry), server, registry


def test_resolver_merges_by_class_and_reports_differences() -> None:
    assert resolve_plugins([notes], [notes, judge]) == [notes, judge]
    assert diff_plugins([notes], [notes, judge]) == ([judge], [])
    assert diff_plugins([notes, judge], [judge]) == ([], [notes])
    assert missing_plugins([notes, ghost], [notes, judge]) == [ghost]


def test_apply_mounts_new_plugins_once_and_builds_prompt() -> None:
    mount, server, _ = _mount(notes, judge)
    node = collect(plugins=[notes])
    role = reviewer()
    assert mount.apply(node, role) == [notes, judge]
    assert set(server.registered) == {"notes", "judge"}
    assert mount.prompt == "节点提示\n\n审查角色"
    assert mount.apply(node, role) == [notes, judge]
    assert mount.plugin_prompt() == "记录提示\n\n判定提示"
    assert mount.plugin_docs() == "[notes]\n调用 notes.submit"


def test_apply_rejects_unregistered_plugins_and_mounts_new_role_plugins() -> None:
    mount, server, _ = _mount(notes, judge)
    with pytest.raises(ValueError, match="ghost"):
        mount.apply(collect(plugins=[ghost]), None)
    assert server.registered == {}
    mount, server, _ = _mount(notes, judge, audit)
    mount.apply(collect(plugins=[notes]), reviewer())
    mounted = mount.apply(collect(plugins=[notes]), audit_role())
    assert mounted == [notes, judge, audit]
    assert set(server.registered) == {"notes", "judge", "audit"}
    assert mount.plugin_prompt() == "记录提示\n\n判定提示\n\n审计提示"


def test_build_prompt_handles_empty_parts_and_unmount_all() -> None:
    mount, _, _ = _mount(notes)
    assert mount.build_prompt("节点", None) == "节点"
    assert mount.build_prompt("", "角色") == "角色"
    assert mount.build_prompt("", None) == ""
    mount.apply(collect(plugins=[notes]), None)
    mount.unmount_all()
    assert mount.mounted == [] and mount.prompt == ""


def test_compression_handlers_are_scoped_and_unbindable() -> None:
    CALLS.clear()
    mount, _, _ = _mount(notes, chatty)
    mount.apply(collect(plugins=[notes, chatty]), None)
    bus = EventBus()
    task_id, node_id = uuid4(), uuid4()
    handlers = mount.bind_compression_handlers(bus, task_id=task_id, node_id=node_id, wait=True)
    assert len(handlers) == 2
    notice = CompressionNotice(task_id, node_id, 10)
    bus.publish(
        Event(
            EventTypes.CONTEXT_COMPRESS_STARTED,
            {"task_id": task_id, "node_id": node_id, "tokens_before": 10, "summarized_range": None, "notice": notice},
            task_id=task_id,
            node_id=node_id,
        ),
    )
    assert CALLS == [("before", 10)]
    finished = CompressionNotice(task_id, node_id, 10, tokens_after=4)
    bus.publish(
        Event(
            EventTypes.CONTEXT_COMPRESS_FINISHED,
            {"task_id": task_id, "node_id": node_id, "tokens_before": 10, "tokens_after": 4,
             "summarized_range": (0, 2), "trimmed_range": None, "notice": finished},
            task_id=task_id,
            node_id=node_id,
        ),
    )
    assert CALLS[-1] == ("after", 4)
    bus.publish(
        Event(
            EventTypes.CONTEXT_COMPRESS_STARTED,
            {"task_id": task_id, "node_id": uuid4(), "tokens_before": 10, "summarized_range": None, "notice": notice},
            task_id=task_id,
            node_id=uuid4(),
        ),
    )
    assert CALLS == [("before", 10), ("after", 4)]
    mount.unbind_compression_handlers(bus)
    bus.publish(
        Event(
            EventTypes.CONTEXT_COMPRESS_STARTED,
            {"task_id": task_id, "node_id": node_id, "tokens_before": 10, "summarized_range": None, "notice": notice},
            task_id=task_id,
            node_id=node_id,
        ),
    )
    assert CALLS == [("before", 10), ("after", 4)]
