"""io 装饰器：在工具被模型调用时，于工具执行前后插入处理

- IOInterceptor：io 装饰器的接口，见 tool_interceptor.py
- IOChain：把几个 io 装饰器串起来依次处理，见 tool_processor.py
- io：写在工具上的 io 装饰器，见 tool_processor.py

只有原生的工具可以使用 io 装饰器，插件不使用。
"""
from llm.tools.io.tool_interceptor import IOInterceptor
from llm.tools.io.tool_processor import IOChain, IOSummary, io

__all__ = ["IOChain", "IOInterceptor", "IOSummary", "io"]
