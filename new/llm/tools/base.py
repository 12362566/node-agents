"""基础工具：异步执行单个工具、并发执行多个工具，以及 python_script 工具"""
import asyncio
import inspect
from collections.abc import Callable, Sequence
from dataclasses import replace
from typing import Any

from container.container import Container
from container.types import ExecResult, ResourceLimits


async def run_tool(tool: Callable[..., Any], /, *args: Any, **kwargs: Any) -> Any:
    """同步工具在普通工作线程中执行，协程和返回的可等待对象仍由任务循环驱动。"""
    if inspect.iscoroutinefunction(tool) or inspect.iscoroutinefunction(getattr(tool, "__call__", None)):
        result = tool(*args, **kwargs)
    else:
        result = await asyncio.to_thread(tool, *args, **kwargs)
    if inspect.isawaitable(result):
        return await result
    return result


async def run_tools(tools: Sequence[Callable[..., Any]], *args: Any, **kwargs: Any) -> list[Any]:
    """同时执行多个工具，等全部结束后按传入的顺序返回结果。

    其中一个工具出错时，不等待其他工具，直接抛出这个错误。
    """
    tasks = [asyncio.create_task(run_tool(tool, *args, **kwargs)) for tool in tools]
    if not tasks:
        return []
    done, pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_EXCEPTION)
    error: BaseException | None = None
    for task in done:
        exception = task.exception()
        if exception is not None:
            error = exception
            break
    if error is not None:
        for task in pending:
            task.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)
        raise error
    return [task.result() for task in tasks]

class PythonScriptTool:
    """python_script 工具：在任务的容器里执行一段 Python 代码。

    模型调用这个工具时，给出要执行的代码。工具把代码交给任务容器的常驻进程，
    在隔离环境里执行，再把输出返回给模型。代码需要调用插件时，使用容器内的客户端。

    容器没有启动时，调用这个工具会报错，不会改在宿主机上执行。
    """

    #: 工具的名称。模型通过它调用这个工具。
    NAME = "python_script"

    def __init__(self, container: Container, limits: ResourceLimits | None = None):
        #: 执行代码的容器。
        self.container = container
        #: 执行时的资源限制。没有传入时使用容器的默认限制。
        self.limits = limits

    def spec(self) -> dict[str, Any]:
        """这个工具的说明，交给模型用。包括名称、用途和参数格式。"""
        return {
            "type": "function",
            "function": {
                "name": self.NAME,
                "description": "在任务容器中执行一段 Python 代码，返回标准输出、标准错误和退出码。",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "code": {"type": "string", "description": "要执行的 Python 代码"},
                        "timeout": {"type": "number", "description": "本次执行的最长运行时间，单位秒"},
                    },
                    "required": ["code"],
                },
            },
        }

    async def __call__(self, code: str, timeout: float | None = None) -> dict[str, Any]:
        """执行一段 Python 代码，返回标准输出、标准错误和退出码。

        code 是要执行的 Python 代码。
        timeout 是这次执行的最长运行时间，单位是秒。没有传入时使用默认限制。
        """
        limits = self.limits or ResourceLimits()
        if timeout is not None:
            limits = replace(limits, timeout=timeout)
        result = await asyncio.to_thread(self.container.run_python, code, limits)
        return self._to_result(result)

    def _to_result(self, result: ExecResult) -> dict[str, Any]:
        """把容器的执行结果整理成返回给模型的内容。"""
        return {
            "success": result.success,
            "exit_code": result.exit_code,
            "stdout": result.stdout,
            "stderr": result.stderr,
            "error": result.error,
            "duration_ms": result.duration_ms,
        }
