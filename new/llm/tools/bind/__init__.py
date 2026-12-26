"""bind 装饰器：定义工具时在工具外面再套一层函数，可以给工具添加参数

- BoundArgument：bind 添加的一个参数，见 tool_interceptor.py
- BoundProcessor：bind 装饰器的接口，写 bind 装饰器时继承它，见 tool_interceptor.py
- BoundTool：被 bind 处理之后的工具，见 tool_processor.py
- bind：bind 装饰器，见 tool_processor.py

只有原生的工具可以使用 bind，插件不使用。
"""
from llm.tools.bind.tool_interceptor import BoundArgument, BoundProcessor
from llm.tools.bind.tool_processor import BoundTool, bind

__all__ = ["BoundArgument", "BoundProcessor", "BoundTool", "bind"]
