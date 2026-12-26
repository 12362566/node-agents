"""工具定义、说明生成、拦截器链、bind 参数、范围与破坏性检查。"""
from __future__ import annotations

from typing import Any
from uuid import uuid4

import pytest

from agent.context.types import CompressionNotice
from events import Event, EventBus, EventTypes, Verdict
from llm.tools.bind.tool_interceptor import BoundArgument, BoundProcessor
from llm.tools.bind.tool_processor import BoundTool, bind
from llm.tools.destructive import DestructiveCheck, DestructiveCommandError
from llm.tools.io.tool_interceptor import IOInterceptor
from llm.tools.io.tool_processor import IOChain, io
from llm.tools.registry import ToolRegistry, make_spec, register
from llm.tools.scope import ScopeCheck, ScopeViolation


def lookup(query: str, limit: int = 3) -> str:
    """按名称查询。"""
    return query


def test_make_spec_uses_docstring_annotations_and_defaults() -> None:
    spec = make_spec(lookup)
    function = spec["function"]
    assert spec["type"] == "function" and function["name"] == "lookup"
    assert function["description"] == "按名称查询。"
    properties = function["parameters"]["properties"]
    assert properties["query"]["type"] == "string"
    assert properties["limit"]["type"] == "integer" and properties["limit"]["default"] == 3
    assert function["parameters"]["required"] == ["query"]
    custom = make_spec(lookup, name="other", description="自定义")
    assert custom["function"]["name"] == "other" and custom["function"]["description"] == "自定义"


def test_register_decorator_and_direct_call_return_the_function() -> None:
    registry = ToolRegistry()

    @register(registry=registry)
    def alpha(value: str) -> str:
        return value

    assert callable(alpha) and registry.names() == ["alpha"]

    def beta(value: str) -> str:
        return value

    assert register(beta, registry=registry) is beta
    assert registry.names() == ["alpha", "beta"]


def test_registry_keeps_specs_and_rejects_duplicates() -> None:
    registry = ToolRegistry()
    registry.register(lookup, make_spec(lookup))
    assert registry.specs_for_model() == [make_spec(lookup)]

    def other(value: str) -> str:
        return value

    registered = registry.register(other)
    assert registered.has_spec() is False and registry.specs_for_model() == [make_spec(lookup)]
    with pytest.raises(KeyError):
        registry.get("missing")
    with pytest.raises(ValueError):
        registry.register(lookup)


class Recorder(IOInterceptor):
    def __init__(self, label: str, log: list[str], *, fail: bool = False) -> None:
        self.label = label
        self.log = log
        self.fail = fail

    def before_call(self, tool_name: str, arguments: dict[str, Any]) -> dict[str, Any]:
        self.log.append(f"{self.label}-before")
        return arguments | {"seen": self.label}

    def after_call(self, tool_name: str, result: Any) -> Any:
        self.log.append(f"{self.label}-after")
        return result

    def on_error(self, tool_name: str, error: BaseException) -> Any:
        self.log.append(f"{self.label}-error")
        if self.fail:
            raise error
        return self.label


async def test_io_chain_runs_before_in_order_after_in_reverse() -> None:
    log: list[str] = []
    chain = IOChain([Recorder("a", log), Recorder("b", log)])
    arguments = await chain.before_call("tool", {"value": 1})
    assert log == ["a-before", "b-before"] and arguments["seen"] == "b"
    await chain.after_call("tool", "result")
    assert log[-2:] == ["b-after", "a-after"]


async def test_io_chain_error_handling_and_propagation() -> None:
    log: list[str] = []
    error = RuntimeError("失败")
    handled = IOChain([Recorder("a", log), Recorder("b", log)])
    assert await handled.on_error("tool", error) == "b"
    assert log == ["b-error"]
    failing = IOChain([Recorder("a", log, fail=True), Recorder("b", log, fail=True)])
    with pytest.raises(RuntimeError):
        await failing.on_error("tool", error)
    assert log[-2:] == ["b-error", "a-error"]


def test_io_decorator_attaches_interceptor_to_tool() -> None:
    log: list[str] = []
    marker = Recorder("io", log)

    @io(marker)
    def gamma(value: str) -> str:
        return value

    registry = ToolRegistry()
    tool = registry.register(gamma)
    assert tool.interceptors.interceptors == [marker]


class Limit(BoundProcessor):
    def arguments(self) -> tuple[BoundArgument, ...]:
        return (BoundArgument("limit", 100, True, "integer", "数量上限"),)

    async def before_call(self, arguments: dict[str, Any]) -> dict[str, Any]:
        return arguments

    async def after_call(self, arguments: dict[str, Any], result: Any) -> Any:
        return result


def test_bind_exposes_model_arguments_in_spec() -> None:
    @bind(Limit())
    def search(query: str) -> str:
        return query

    registry = ToolRegistry()
    tool = registry.register(
        search,
        {"type": "function", "function": {"name": "search", "parameters": {"type": "object", "properties": {"query": {"type": "string"}}}}},
    )
    spec = tool.spec_for_model()
    properties = spec["function"]["parameters"]["properties"]
    assert properties["limit"]["type"] == "integer" and properties["limit"]["default"] == 100
    assert spec["function"]["parameters"].get("required", []) == []
    assert isinstance(search, BoundTool) and search.name == "search"
    assert [argument.name for argument in search.model_arguments()] == ["limit"]


def test_scope_check_matches_hosts_and_subdomains() -> None:
    check = ScopeCheck(["example.com", "10.0.0.1"])
    assert check.before_call("fetch", {"url": "https://example.com/a"}) == {"url": "https://example.com/a"}
    assert check.before_call("fetch", {"url": "https://sub.example.com/a"})
    assert check.before_call("fetch", {"note": "不是目标"})
    with pytest.raises(ScopeViolation):
        check.before_call("fetch", {"url": "https://evil.com/a"})
    with pytest.raises(ScopeViolation):
        check.before_call("fetch", {"host": "10.0.0.2"})


def test_destructive_check_rejects_denied_commands_in_nested_values() -> None:
    check = DestructiveCheck()
    assert check.before_call("shell", {"command": "ls -la"})
    with pytest.raises(DestructiveCommandError):
        check.before_call("shell", {"command": "rm -rf /tmp/x"})
    with pytest.raises(DestructiveCommandError):
        check.before_call("shell", {"items": ["echo ok", "dd if=a of=b"]})


def test_tool_compression_callbacks_are_scoped_and_unbindable() -> None:
    calls: list[str] = []

    def before(notice: CompressionNotice) -> None:
        calls.append("before")

    def after(notice: CompressionNotice) -> None:
        calls.append("after")

    def worker(value: str) -> str:
        return value

    registry = ToolRegistry()
    registry.register(worker, before_compress=before, after_compress=after)
    bus = EventBus()
    task_id, node_id = uuid4(), uuid4()
    handlers = registry.bind_compression_handlers(bus, task_id=task_id, node_id=node_id, wait=True)
    assert len(handlers) == 2
    notice = CompressionNotice(task_id, node_id, 10)
    bus.publish(Event(EventTypes.CONTEXT_COMPRESS_STARTED, {"task_id": task_id, "node_id": node_id, "tokens_before": 10, "summarized_range": None, "notice": notice}, task_id=task_id, node_id=node_id))
    assert calls == ["before"]
    bus.publish(Event(EventTypes.CONTEXT_COMPRESS_FINISHED, {"task_id": task_id, "node_id": node_id, "tokens_before": 10, "tokens_after": 5, "summarized_range": (0, 1), "trimmed_range": None, "notice": CompressionNotice(task_id, node_id, 10, tokens_after=5)}, task_id=task_id, node_id=node_id))
    assert calls == ["before", "after"]
    registry.unbind_compression_handlers(bus)
    bus.publish(Event(EventTypes.CONTEXT_COMPRESS_STARTED, {"task_id": task_id, "node_id": node_id, "tokens_before": 10, "summarized_range": None, "notice": notice}, task_id=task_id, node_id=node_id))
    assert calls == ["before", "after"]

