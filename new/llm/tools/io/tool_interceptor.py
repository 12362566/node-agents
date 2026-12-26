"""io 装饰器的接口：一个 io 装饰器可以处理的三个时机

io 装饰器在模型调用工具时执行。它可以修改传给工具的参数，修改工具返回的结果，
也可以在工具出错时处理错误。

只有原生的工具可以使用 io 装饰器，插件不使用。
"""
from abc import ABC, abstractmethod
from typing import Any


class IOInterceptor(ABC):
    """io 装饰器的接口。所有的 io 装饰器都继承这个类。

    三个方法都必须实现。不处理某一环节时，显式原样返回参数或结果，或继续抛出原异常。
    """

    #: 仅提供成功后处理配置的拦截器可退出异常分发，避免覆盖其他拦截器转换的异常。
    handles_errors: bool = True

    @abstractmethod
    def before_call(self, tool_name: str, arguments: dict[str, Any]) -> dict[str, Any]:
        """工具执行之前调用。

        tool_name 是工具的名称，arguments 是模型给出的参数。
        返回处理之后的参数。要拒绝这次调用时，抛出异常。
        """
        raise NotImplementedError

    @abstractmethod
    def after_call(self, tool_name: str, result: Any) -> Any:
        """工具执行成功之后调用。返回处理之后的结果。"""
        raise NotImplementedError

    @abstractmethod
    def on_error(self, tool_name: str, error: BaseException) -> Any:
        """工具执行出错时调用。

        返回一个值表示用这个值代替工具的结果；抛出异常表示把错误继续传出去。
        """
        raise NotImplementedError
