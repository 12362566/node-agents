"""bind 添加的参数：一个参数的名称、默认值，以及模型能否指定它"""
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class BoundArgument:
    """bind 给工具添加的一个参数。"""

    #: 参数的名称。
    name: str
    #: 模型没有指定时使用的值。
    default: Any = None
    #: 模型能否指定这个参数。为 True 时，它出现在工具的说明里，模型可以指定。
    #: 为 False 时，模型看不到它，只使用 default 的值。
    visible_to_model: bool = True
    #: 参数的类型说明，写进工具的说明里。
    type_name: str = "string"
    #: 参数的用途说明，写进工具的说明里。
    description: str = ""


class BoundProcessor:
    """bind 套在工具外面的函数要做的事。

    写 bind 装饰器时继承这个类，并说明要给工具添加哪些参数。
    """

    def arguments(self) -> tuple[BoundArgument, ...]:
        """这个 bind 装饰器要给工具添加的参数。"""
        raise NotImplementedError

    async def before_call(self, arguments: dict[str, Any]) -> dict[str, Any]:
        """工具执行之前调用，返回处理之后的参数。

        arguments 里包含工具原有的参数，以及这个 bind 添加的参数。
        """
        raise NotImplementedError

    async def after_call(self, arguments: dict[str, Any], result: Any) -> Any:
        """工具执行成功之后调用，返回处理之后的结果。

        arguments 是经过 before_call 处理之后的参数。
        """
        raise NotImplementedError
