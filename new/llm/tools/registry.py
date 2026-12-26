"""注册装饰器：把工具登记到工具列表

register 把一个函数登记为工具。登记后，这个工具出现在工具列表里，可以交给模型调用。

工具的说明默认不自动生成，由写工具的人提供。需要时可以调用 make_spec，从函数自动生成说明。

只有原生的工具需要登记，插件不登记为工具。
"""
from __future__ import annotations

import inspect
from collections.abc import Callable, Mapping, Sequence
from copy import deepcopy
from typing import Any, get_origin
from uuid import UUID
from agent.context.types import CompressionNotice
from events.bus import EventBus, Handler
from events.contracts import EventTypes
from events.envelope import Event, Verdict

from llm.tools.base import run_tool
from llm.tools.bind.tool_processor import BoundTool
from llm.tools.io.tool_interceptor import IOInterceptor
from llm.tools.io.tool_processor import IOChain
from llm.tools.summary import ToolOutputSummary


CompressionCallback = Callable[[CompressionNotice], None]


class ToolConflictError(ValueError):
    """通用和专用工具出现同名不同定义的冲突。"""


def _declares_argument(func: Callable[..., Any], name: str) -> bool:
    try:
        return name in inspect.signature(func).parameters
    except (TypeError, ValueError):
        # 部分内置函数没有可检查的签名，此时只能核对显式说明和绑定参数。
        return False


class Tool:
    """一个登记后的工具。"""

    def __init__(self, func: Callable[..., Any], spec: dict[str, Any] | None = None,
                 name: str | None = None, interceptors: Sequence[IOInterceptor] | None = None, *,
                 before_compress: CompressionCallback | None = None,
                 after_compress: CompressionCallback | None = None,
                 global_interceptors: IOChain | None = None):
        #: 模型调用这个工具时执行的函数。
        self.func = func
        #: 工具的说明，交给模型用。没有时为 None，这时不能把工具交给模型。
        self.spec = spec
        #: 工具的名称。没有指定时使用函数名。
        self.name = name or getattr(func, "name", None) or getattr(func, "__name__", "")
        #: 写在这个工具上的 io 装饰器。
        if interceptors is None:
            interceptors = tuple(getattr(func, "_io_interceptors", ()))
            if isinstance(func, BoundTool):
                interceptors = (*getattr(func.func, "_io_interceptors", ()), *interceptors)
        self.interceptors = IOChain(interceptors)
        #: 工具列表统一配置的 io 装饰器。
        self.global_interceptors = global_interceptors if global_interceptors is not None else IOChain()
        #: 可选的压缩事件处理；只声明配置，不在构造时执行或订阅。
        self.compression_before = before_compress
        self.compression_after = after_compress

    def clone_with(self, global_interceptors: IOChain) -> Tool:
        """复制工具并绑定另一套统一 io 配置。"""
        return Tool(
            self.func,
            deepcopy(self.spec),
            self.name,
            self.interceptors.interceptors,
            before_compress=self.compression_before,
            after_compress=self.compression_after,
            global_interceptors=global_interceptors,
        )

    def has_spec(self) -> bool:
        """这个工具是否有说明。"""
        return self.spec is not None

    @property
    def output_summary(self) -> ToolOutputSummary | None:
        """按返回顺序只选一个摘要配置：局部优先，同层后配置的优先。"""
        for chain in (self.interceptors, self.global_interceptors):
            for interceptor in reversed(chain.interceptors):
                if isinstance(interceptor, ToolOutputSummary):
                    return interceptor
        return None

    def spec_for_model(self) -> dict[str, Any]:
        """仅在说明副本中加入可见的绑定参数和可选的摘要关注点。"""
        if self.spec is None:
            raise ValueError(f"工具 {self.name!r} 没有说明")
        spec = deepcopy(self.spec)
        summary = self.output_summary
        bound = self.func if isinstance(self.func, BoundTool) else None
        if summary is None and bound is None:
            return spec
        # 仅摘要需扩展简写说明；未启用时保留 bind 原有的说明格式。
        function = spec.get("function", spec if summary is not None else None)
        defaults = {"type": "object"} if summary is not None else {}
        parameters = function.setdefault("parameters", defaults) if isinstance(function, dict) else None
        if not isinstance(parameters, dict):
            if summary is not None:
                raise ValueError(f"工具 {self.name!r} 的 parameters 无法添加 {summary.argument.name}")
            return spec
        properties = parameters.setdefault("properties", {})
        required = parameters.setdefault("required", [])
        if summary is not None and isinstance(required, tuple):
            # 手写说明可用元组表示 JSON 数组，只在送给模型的副本中规范化。
            parameters["required"] = required = list(required)
        if not isinstance(properties, dict) or not isinstance(required, list):
            if summary is not None:
                raise ValueError(f"工具 {self.name!r} 的 properties 或 required 无法添加 {summary.argument.name}")
            return spec

        arguments = bound.added_arguments() if bound else ()
        if summary is not None:
            name = summary.argument.name
            func = bound.func if bound else self.func
            if (name in properties or name in required or any(arg.name == name for arg in arguments)
                    or _declares_argument(func, name)):
                raise ValueError(f"工具 {self.name!r} 的参数 {name!r} 与摘要参数重名")
            arguments = (*arguments, summary.argument)
        for argument in arguments:
            if not argument.visible_to_model:
                continue
            entry: dict[str, Any] = {"type": argument.type_name}
            if argument.description:
                entry["description"] = argument.description
            if argument.default is None:
                if argument.name not in required:
                    required.append(argument.name)
            else:
                entry["default"] = argument.default
            properties[argument.name] = entry
        return spec

    async def __call__(self, **arguments: Any) -> Any:
        """执行这个工具，供节点在模型要求调用它时使用。

        执行顺序：工具列表上统一配置的 io 装饰器，写在工具上的 io 装饰器，工具本身。
        """
        return await self.call_with_io(None, **arguments)

    async def call_with_io(self, summaries: list[str] | None, /, **arguments: Any) -> Any:
        """用本次调用独有的列表收集显式 IO 摘要，避免并发调用串用结果。"""
        # **arguments 已是本次调用的副本。模型元数据不参与普通 IO 的业务参数校验。
        summary = self.output_summary
        if summary is not None:
            arguments.pop(summary.argument.name, None)
        args = await self.global_interceptors.before_call(self.name, arguments)
        args = await self.interceptors.before_call(self.name, args)
        try:
            result = await run_tool(self.func, **args)
        except Exception as error:
            try:
                return await self.interceptors.on_error(self.name, error)
            except BaseException as raised:
                return await self.global_interceptors.on_error(self.name, raised)
        result = await self.interceptors.after_call(self.name, result, summaries=summaries)
        result = await self.global_interceptors.after_call(self.name, result, summaries=summaries)
        return result

    def before_compress(self, notice: CompressionNotice) -> None:
        """固定方法调用登记的 compression_before；由事件绑定，不由 IO 自动调用。"""
        if self.compression_before is not None:
            self.compression_before(notice)

    def after_compress(self, notice: CompressionNotice) -> None:
        """固定方法调用 compression_after；绑定时决定 wait 与优先级。"""
        if self.compression_after is not None:
            self.compression_after(notice)

class ToolRegistry:
    """工具列表：保存登记的工具，并管理统一配置的 io 装饰器。"""

    def __init__(self):
        self._tools: dict[str, Tool] = {}
        #: 统一配置的 io 装饰器，对之后调用的所有工具生效。
        self.global_interceptors = IOChain()
        #: 压缩事件订阅，供 unbind 解除。
        self._compression_handlers: list[Handler] = []

    def register(self, func: Callable[..., Any], spec: dict[str, Any] | None = None,
                 name: str | None = None, *, before_compress: CompressionCallback | None = None,
                 after_compress: CompressionCallback | None = None) -> Tool:
        """把一个函数登记为工具。名称重复时报错。

        func 可以是普通的函数，也可以是被 bind 处理之后的 BoundTool。
        """
        if isinstance(func, Tool):
            tool = func.clone_with(self.global_interceptors)
        else:
            tool = Tool(
                func,
                spec,
                name,
                before_compress=before_compress,
                after_compress=after_compress,
                global_interceptors=self.global_interceptors,
            )
        if tool.name in self._tools:
            raise ValueError(f"工具 {tool.name!r} 已经登记过")
        self._tools[tool.name] = tool
        return tool

    def use(self, interceptor: IOInterceptor) -> None:
        """统一配置一个 io 装饰器，对之后调用的所有工具生效。"""
        self.global_interceptors.add(interceptor)

    def get(self, name: str) -> Tool:
        """按名称取出一个工具，没有登记时报错。"""
        try:
            return self._tools[name]
        except KeyError:
            raise KeyError(f"没有登记名为 {name!r} 的工具") from None

    def names(self) -> list[str]:
        """所有已登记的工具名称。"""
        return sorted(self._tools)

    def specs_for_model(self, *, allowed_tools: tuple[str, ...] | None = None) -> list[dict[str, Any]]:
        """按登记名过滤并校验，避免用另一个工具的名称描述可执行工具。"""
        specs: list[dict[str, Any]] = []
        for name in self.names():
            tool = self._tools[name]
            if not tool.has_spec() or (allowed_tools is not None and name not in allowed_tools):
                continue
            spec = tool.spec_for_model()
            function = spec.get("function", spec)
            if not isinstance(function, dict) or function.get("name") != name:
                raise ValueError(f"工具名 {name!r} 与模型说明不一致")
            specs.append(spec)
        return specs

    def merged(self, node_tools: Sequence[Tool | Callable[..., Any]], *,
               allowed_tools: tuple[str, ...] | None = None) -> ToolRegistry:
        """生成通用与节点专用工具的合并视图，不改共享注册表。

        先公共、后节点声明；同一声明引用保留首次。同名的独立定义抛出
        ToolConflictError，不按覆盖顺序选择；不自动生成说明。
        视图保留统一 IO 配置，并同等约束两种来源；视图的注册与 IO 配置集合独立。
        """
        merged = ToolRegistry()
        merged.global_interceptors = IOChain(self.global_interceptors.interceptors)
        for tool in self._tools.values():
            merged._tools[tool.name] = tool.clone_with(merged.global_interceptors)
        for declared in node_tools:
            candidate = declared if isinstance(declared, Tool) else Tool(declared, global_interceptors=merged.global_interceptors)
            existing = merged._tools.get(candidate.name)
            if existing is None:
                merged._tools[candidate.name] = candidate.clone_with(merged.global_interceptors)
            elif existing.func is candidate.func and existing.spec == candidate.spec:
                continue
            else:
                raise ToolConflictError(f"工具 {candidate.name!r} 有不同定义")
        if allowed_tools is not None:
            merged._tools = {k: v for k, v in merged._tools.items() if k in allowed_tools}
        return merged

    def bind_compression_handlers(self, bus: EventBus, *, task_id: UUID, node_id: UUID,
                                  wait: bool = False, priority: int = 0) -> tuple[Handler, ...]:
        """把工具固定回调按任务和节点绑定到压缩事件，只绑定已提供的处理。"""
        handlers: list[Handler] = []
        pairs = (
            ("compression_before", EventTypes.CONTEXT_COMPRESS_STARTED),
            ("compression_after", EventTypes.CONTEXT_COMPRESS_FINISHED),
        )
        for tool in self._tools.values():
            for attribute, event_type in pairs:
                callback = getattr(tool, attribute)
                if callback is None:
                    continue

                def handler(event: Event, *, _callback: CompressionCallback = callback) -> Verdict | None:
                    if event.task_id != task_id or event.node_id != node_id:
                        return None
                    data = event.data
                    if not isinstance(data, Mapping):
                        return None
                    notice = data.get("notice")
                    if isinstance(notice, CompressionNotice):
                        _callback(notice)
                    return None

                bus.subscribe(handler, event_type, priority=priority, wait=wait)
                handlers.append(handler)
        self._compression_handlers.extend(handlers)
        return tuple(handlers)

    def unbind_compression_handlers(self, bus: EventBus) -> None:
        """释放压缩事件订阅，避免节点结束后继续处理别的节点的事件。"""
        for handler in self._compression_handlers:
            bus.unsubscribe(handler)
        self._compression_handlers = []

    def __contains__(self, name: str) -> bool:
        return name in self._tools


DEFAULT_REGISTRY = ToolRegistry()


def register(func: Callable[..., Any] | None = None, *, spec: dict[str, Any] | None = None,
             name: str | None = None, registry: ToolRegistry | None = None,
             before_compress: CompressionCallback | None = None,
             after_compress: CompressionCallback | None = None) -> Any:
    """注册装饰器，把一个函数登记为工具。

    用法：

        @register
        def fetch_page(url):
            ...

    可以指定工具的说明和名称，也可以指定登记到哪个工具列表。
    没有指定工具列表时，登记到默认的工具列表。

    也支持不带括号的写法，直接修饰函数。
    """
    target = DEFAULT_REGISTRY if registry is None else registry

    def decorate(function: Callable[..., Any]) -> Callable[..., Any]:
        target.register(function, spec, name, before_compress=before_compress, after_compress=after_compress)
        return function

    if func is None:
        return decorate
    return decorate(func)


def make_spec(func: Callable[..., Any], name: str | None = None,
              description: str | None = None) -> dict[str, Any]:
    """从函数自动生成工具的说明。

    名称取自函数名，用途说明取自函数的文档字符串，参数格式取自参数的名称和类型标注。
    可以用 name 和 description 指定名称和用途说明，覆盖自动生成的内容。

    默认不会自动调用这个方法，需要写工具的人主动调用。
    """
    signature = inspect.signature(func)
    properties: dict[str, Any] = {}
    required: list[str] = []
    for parameter in signature.parameters.values():
        if parameter.kind in (inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD):
            continue
        entry: dict[str, Any] = {"type": _param_type(parameter.annotation)}
        if parameter.default is inspect.Parameter.empty:
            required.append(parameter.name)
        else:
            default = parameter.default
            entry["default"] = default if isinstance(default, (str, int, float, bool)) or default is None else str(default)
        properties[parameter.name] = entry
    return {
        "type": "function",
        "function": {
            "name": name or getattr(func, "__name__", ""),
            "description": (inspect.getdoc(func) or "") if description is None else description,
            "parameters": {"type": "object", "properties": properties, "required": required},
        },
    }

def _param_type(annotation: Any) -> str:
    """把一个参数的类型标注换算成模型服务认识的类型名。"""
    if annotation is inspect.Parameter.empty:
        return "string"
    if annotation is str:
        return "string"
    if annotation is int:
        return "integer"
    if annotation is float:
        return "number"
    if annotation is bool:
        return "boolean"
    origin = get_origin(annotation)
    if origin in (list, tuple, set):
        return "array"
    if origin is dict:
        return "object"
    if isinstance(annotation, str):
        normalized = annotation.strip().lower()
        if normalized in {"int", "integer"}:
            return "integer"
        if normalized in {"float", "number"}:
            return "number"
        if normalized in {"bool", "boolean"}:
            return "boolean"
        if normalized in {"list", "tuple", "set"}:
            return "array"
        if normalized in {"dict", "mapping"}:
            return "object"
    return "string"
