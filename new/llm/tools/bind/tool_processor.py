"""bind 装饰器：在工具外面再套一层函数，可以给工具添加参数

bind 在定义工具时执行。套在工具外面的函数可以在工具执行前后进行处理。

例如，一个工具返回很多条数据，用 bind 给它加上一个 limit 参数，对结果做数量限制：

    @bind(Limit(100))
    def search_records(query):
        ...

只有原生的工具可以使用 bind，插件不使用。
"""
import inspect
from collections.abc import Callable
from copy import copy
from typing import Any

from llm.tools.base import run_tool
from llm.tools.bind.tool_interceptor import BoundArgument, BoundProcessor


class BoundTool:
    """被 bind 处理之后的工具。

    它保存原来的工具，以及套在它外面的所有处理。
    """

    def __init__(self, func: Callable[..., Any], processors: list[BoundProcessor]):
        #: 原来的工具函数。
        self.func = func
        #: 套在工具外面的处理，按执行的先后顺序排列。
        self.processors = processors

    @property
    def name(self) -> str:
        """工具的名称，即原来函数的名称。"""
        return getattr(self.func, "__name__", "")

    def added_arguments(self) -> tuple[BoundArgument, ...]:
        """bind 给这个工具添加的全部参数。"""
        return tuple(argument for processor in self.processors for argument in processor.arguments())

    def model_arguments(self) -> tuple[BoundArgument, ...]:
        """bind 添加的参数里，模型可以指定的那些。"""
        return tuple(argument for argument in self.added_arguments() if argument.visible_to_model)

    async def __call__(self, **arguments: Any) -> Any:
        """执行这个工具。

        先按顺序执行每个处理的 before_call，然后执行原来的工具，
        最后按相反的顺序执行每个处理的 after_call。
        """
        arguments = dict(arguments)
        for argument in self.added_arguments():
            arguments.setdefault(argument.name, argument.default)
        for processor in self.processors:
            arguments = await processor.before_call(arguments)
        signature = inspect.signature(self.func)
        accepts_kwargs = any(
            parameter.kind is inspect.Parameter.VAR_KEYWORD
            for parameter in signature.parameters.values()
        )
        call_arguments = arguments if accepts_kwargs else {
            name: value for name, value in arguments.items() if name in signature.parameters
        }
        result = await run_tool(self.func, **call_arguments)
        for processor in reversed(self.processors):
            result = await processor.after_call(arguments, result)
        return result

def bind(processor: BoundProcessor):
    """bind 装饰器，写在工具上。

    用法：

        @bind(Limit(100))
        def search_records(query):
            ...
    """
    def decorate(func: Any) -> BoundTool:
        if isinstance(func, BoundTool):
            # 保留两层 bind 之间的 @io，不改动可被复用的内层工具。
            wrapped = copy(func)
            wrapped.processors = [*func.processors, processor]
            return wrapped
        return BoundTool(func, [processor])

    return decorate
