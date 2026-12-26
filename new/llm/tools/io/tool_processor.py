"""io 装饰器：在工具执行前后插入处理

io 装饰器支持两种配置方式：

- 写在工具上：@io(my_interceptor)，只对这个工具生效。
- 统一配置：Tools.use(my_interceptor)，对之后调用的所有工具生效。

一次工具调用的执行顺序：统一配置的 io 装饰器，写在工具上的 io 装饰器，工具本身。
工具返回时，结果沿相反的顺序返回。
"""
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

from llm.tools.io.tool_interceptor import IOInterceptor


@dataclass(frozen=True)
class IOSummary:
    """after_call 返回此值时，只替换发给模型的回执正文，不改变工具结果。"""

    text: str

    def __post_init__(self) -> None:
        if not isinstance(self.text, str) or not self.text.strip():
            raise ValueError("工具 IO 摘要必须为非空文本")


class IOChain:
    """把几个 io 装饰器按顺序串起来，依次处理一次工具调用。"""

    def __init__(self, interceptors: Sequence[IOInterceptor] = ()):
        #: 按执行顺序排列的 io 装饰器。
        self.interceptors: list[IOInterceptor] = list(interceptors)

    def add(self, interceptor: IOInterceptor) -> None:
        """在末尾追加一个 io 装饰器。"""
        self.interceptors.append(interceptor)

    async def before_call(self, tool_name: str, arguments: dict[str, Any]) -> dict[str, Any]:
        """按顺序调用每个 io 装饰器的 before_call，返回处理之后的参数。

        其中一个抛出异常时，立即停止，不再调用后面的 io 装饰器。
        """
        for interceptor in self.interceptors:
            arguments = interceptor.before_call(tool_name, arguments)
        return arguments

    async def after_call(self, tool_name: str, result: Any, *, summaries: list[str] | None = None) -> Any:
        """按相反的顺序调用每个 io 装饰器的 after_call，返回处理之后的结果。"""
        for interceptor in reversed(self.interceptors):
            updated = interceptor.after_call(tool_name, result)
            if isinstance(updated, IOSummary):
                if summaries is not None:
                    summaries.append(updated.text)
            else:
                result = updated
        return result

    async def on_error(self, tool_name: str, error: BaseException) -> Any:
        """按相反的顺序调用每个 io 装饰器的 on_error。

        其中一个返回了值，表示错误已经处理，用这个值作为工具的结果。
        全部都抛出异常时，把最后一个异常传出去。
        """
        last: BaseException = error
        for interceptor in reversed(self.interceptors):
            if not getattr(interceptor, "handles_errors", True):
                continue
            try:
                return interceptor.on_error(tool_name, error)
            except BaseException as raised:
                last = raised
        raise last


def io(interceptor: IOInterceptor):
    """io 装饰器，写在工具上，只对这个工具生效。

    用法：

        @io(scope_check)
        def fetch_page(url):
            ...
    """
    def decorate(func: Any) -> Any:
        existing = tuple(getattr(func, "_io_interceptors", ()))
        setattr(func, "_io_interceptors", existing + (interceptor,))
        return func

    return decorate
