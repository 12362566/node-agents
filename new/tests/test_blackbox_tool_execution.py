"""工具执行：统一与工具级 io、bind 处理器、批量执行与 python_script 说明。"""
from __future__ import annotations

import asyncio
from typing import Any, cast

import pytest

from container.container import Container
from container.types import ExecResult
from llm.tools.base import PythonScriptTool, run_tool, run_tools
from llm.tools.bind.tool_interceptor import BoundArgument, BoundProcessor
from llm.tools.bind.tool_processor import BoundTool, bind
from llm.tools.destructive import DestructiveCheck, DestructiveCommandError
from llm.tools.io.tool_interceptor import IOInterceptor
from llm.tools.io.tool_processor import io
from llm.tools.registry import ToolRegistry
from llm.tools.scope import ScopeCheck, ScopeViolation


class Log(IOInterceptor):
    def __init__(self, label: str, log: list[str]) -> None:
        self.label = label
        self.log = log

    def before_call(self, tool_name: str, arguments: dict[str, Any]) -> dict[str, Any]:
        self.log.append(f"{self.label}-before")
        return arguments

    def after_call(self, tool_name: str, result: Any) -> Any:
        self.log.append(f"{self.label}-after")
        return result

    def on_error(self, tool_name: str, error: BaseException) -> Any:
        raise error


class Fallback(IOInterceptor):
    def __init__(self, value: str) -> None:
        self.value = value

    def before_call(self, tool_name: str, arguments: dict[str, Any]) -> dict[str, Any]:
        return arguments

    def after_call(self, tool_name: str, result: Any) -> Any:
        return result

    def on_error(self, tool_name: str, error: BaseException) -> Any:
        return self.value


async def echo(value: str) -> str:
    return value


async def lookup(query: str) -> str:
    return query


async def test_tool_executes_global_and_tool_interceptors_in_order() -> None:
    log: list[str] = []
    registry = ToolRegistry()
    registry.use(Log("global", log))

    @io(Log("tool", log))
    async def target(value: str) -> str:
        return value

    registry.register(target)
    result = await registry.get("target")(value="x")
    assert result == "x"
    assert log == ["global-before", "tool-before", "tool-after", "global-after"]


async def test_tool_error_can_be_handled_by_interceptors() -> None:
    async def broken(value: str) -> str:
        raise ValueError("失败")

    registry = ToolRegistry()
    registry.register(broken)
    tool = registry.get("broken")
    tool.interceptors.add(Fallback("工具处理"))
    assert await tool(value="x") == "工具处理"

    global_registry = ToolRegistry()
    global_registry.use(Fallback("统一处理"))
    global_registry.register(broken)
    assert await global_registry.get("broken")(value="x") == "统一处理"


async def test_scope_and_destructive_checks_run_before_tools() -> None:
    async def fetch(url: str) -> str:
        return url

    scope = ToolRegistry()
    scope.use(ScopeCheck(["example.com"]))
    scope.register(fetch)
    assert await scope.get("fetch")(url="https://example.com/a") == "https://example.com/a"
    with pytest.raises(ScopeViolation):
        await scope.get("fetch")(url="https://evil.com/a")

    async def shell(command: str) -> str:
        return command

    destructive = ToolRegistry()
    destructive.use(DestructiveCheck())
    destructive.register(shell)
    assert await destructive.get("shell")(command="ls -la") == "ls -la"
    with pytest.raises(DestructiveCommandError):
        await destructive.get("shell")(command="rm -rf /tmp/x")


class Limit(BoundProcessor):
    def arguments(self) -> tuple[BoundArgument, ...]:
        return (BoundArgument("limit", 10, True, "integer", "数量上限"),)

    async def before_call(self, arguments: dict[str, Any]) -> dict[str, Any]:
        arguments["limit"] = int(arguments["limit"])
        return arguments

    async def after_call(self, arguments: dict[str, Any], result: Any) -> Any:
        return f"{result}:{arguments['limit']}"


async def test_bound_tool_fills_defaults_and_keeps_extra_arguments_out_of_function() -> None:
    @bind(Limit())
    async def search(query: str) -> str:
        return query

    assert isinstance(search, BoundTool)
    assert await search(query="x") == "x:10"
    assert await search(query="x", limit=3) == "x:3"
    registry = ToolRegistry()
    registry.register(search)
    assert await registry.get("search")(query="y", limit=5) == "y:5"


async def test_run_tool_and_run_tools_keep_order_and_cancel_on_error() -> None:
    async def first() -> str:
        return "a"

    async def second() -> str:
        return "b"

    assert await run_tool(first) == "a"
    assert await run_tools([first, second]) == ["a", "b"]

    async def failing() -> str:
        raise RuntimeError("失败")

    async def slow() -> str:
        await asyncio.sleep(10)
        return "slow"

    with pytest.raises(RuntimeError, match="失败"):
        await run_tools([failing, slow])


class FakeContainer:
    def run_python(self, code: str, limits: Any) -> ExecResult:
        return ExecResult(True, 0, code, "", "", 1)


async def test_python_script_calls_container_and_maps_result() -> None:
    tool = PythonScriptTool(cast(Container, FakeContainer()))
    result = await tool(code="print(1)")
    assert result == {"success": True, "exit_code": 0, "stdout": "print(1)", "stderr": "", "error": "", "duration_ms": 1}


def test_python_script_spec_and_result_mapping() -> None:
    tool = PythonScriptTool(cast(Container, None))
    spec = tool.spec()["function"]
    assert spec["name"] == "python_script"
    assert spec["parameters"]["required"] == ["code"]
    result = ExecResult(success=True, exit_code=0, stdout="out", stderr="", duration_ms=7)
    mapped = tool._to_result(result)
    assert mapped == {"success": True, "exit_code": 0, "stdout": "out", "stderr": "", "error": "", "duration_ms": 7}


async def test_merged_registry_uses_its_own_global_interceptors() -> None:
    log: list[str] = []
    shared = ToolRegistry()
    shared.use(Log("shared", log))
    shared.register(echo)
    view = shared.merged([lookup])
    view.use(Log("view", log))
    assert await view.get("echo")(value="x") == "x"
    assert log == ["shared-before", "view-before", "view-after", "shared-after"]
    log.clear()
    assert await shared.get("echo")(value="x") == "x"
    assert log == ["shared-before", "shared-after"]
