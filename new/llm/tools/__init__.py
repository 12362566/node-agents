"""工具包：登记工具，以及 bind 和 io 两类工具装饰器

- register、ToolRegistry、make_spec：登记工具和工具的说明，见 registry.py
- bind、BoundProcessor、BoundTool：bind 装饰器，定义工具时给工具套一层函数，见 bind/
- io、IOInterceptor、IOChain：io 装饰器，模型调用工具时在前后插入处理，见 io/
- ScopeCheck：范围校验，见 scope.py
- DestructiveCheck：破坏性命令检查，见 destructive.py
- ToolOutputSummary：按关注点提取工具输出或自动压缩长输出，见 summary.py
- PythonScriptTool、run_tool、run_tools：基础工具，见 base.py

只有原生的工具使用这些装饰器，插件不使用。
"""
from llm.tools.bind import BoundArgument, BoundProcessor, BoundTool, bind
from llm.tools.destructive import DestructiveCheck, DestructiveCommandError
from llm.tools.io import IOChain, IOInterceptor, io
from llm.tools.registry import Tool, ToolRegistry, make_spec, register
from llm.tools.scope import ScopeCheck, ScopeViolation
from llm.tools.summary import ToolOutputSummary

__all__ = [
    "BoundArgument",
    "BoundProcessor",
    "BoundTool",
    "DestructiveCheck",
    "DestructiveCommandError",
    "IOChain",
    "IOInterceptor",
    "ScopeCheck",
    "ScopeViolation",
    "Tool",
    "ToolOutputSummary",
    "ToolRegistry",
    "bind",
    "io",
    "make_spec",
    "register",
]
