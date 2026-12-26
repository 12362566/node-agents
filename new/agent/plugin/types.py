"""插件接口：提示词、使用文档、数据提交、数据查询四个功能的接口定义

插件是一个类，类名即插件名，提交与查询是类里的方法，调用时写作「插件名.方法」。

用户编写插件时继承 Plugin，类名就是插件名：

    class findings(Plugin):
        prompt = "把发现的漏洞记录下来。"
        docs = "提交漏洞：client.plugin('findings').submit(task_id, {...})"

        def submit(self, task_id, data):
            ...

        def query(self, task_id, key):
            ...

仅容器入口的公开业务实例方法自动开放 RPC；未标注时默认选择容器。
"""
from __future__ import annotations

import inspect
from collections.abc import Callable
from typing import Any, Literal, TypeVar, cast

from agent.context.types import CompressionNotice
from agent.context.compression.policy import triggers_for

from Pyro5.api import expose
from Pyro5.server import is_private_attribute

_Mode = Literal["native", "container"]
_F = TypeVar("_F", bound=Callable[..., Any])


def _business(name: str) -> bool:
    return not name.startswith("_") and name not in {"before_compress", "after_compress"}


def plugin_method(mode: _Mode) -> Callable[[_F], _F]:
    """声明业务实例方法的唯一入口，保留原函数及签名。"""
    if mode not in ("native", "container"):
        raise ValueError(f"无效插件方法入口：{mode!r}")

    def declare(method: _F) -> _F:
        if not inspect.isfunction(method):
            raise TypeError("只能标注插件实例方法")
        if not _business(method.__name__):
            raise ValueError(f"不能标注私有方法或压缩回调：{method.__name__}")
        if hasattr(method, "_plugin_mode"):
            raise ValueError(f"重复标注插件方法：{method.__name__}")
        setattr(method, "_plugin_mode", mode)
        return cast(_F, method)

    return declare


class Plugin:
    """插件的基类。用户编写插件时继承它，类名就是插件名。

    子类可以提供四类内容，都是可选的：
    - prompt：一段提示词，挂载后合并进上下文的挂载部分。
    - docs：使用文档，补充原生工具或容器客户端的用法，进入当前声明它的节点上下文。
    - submit：向宿主机提交数据的方法。
    - query：从宿主机查询数据的方法。
    """

    #: 提示词，挂载后提供给 AI。没有提示词时为 None。
    prompt: str | None = None

    #: 使用文档。容器方法应写明客户端用法；原生方法另有自动生成的工具说明。
    docs: str | None = None

    compression_priority: int = 0
    allow_recompress_own: bool = False

    @classmethod
    def _compression_hook(cls, name: str) -> bool:
        return name in ("match_compression", "compress") and hasattr(cls, "compression_triggers")

    @classmethod
    def _plugin_method_names(cls, mode: _Mode) -> tuple[str, ...]:
        """按属性解析顺序取有效定义，不调用描述符。"""
        names = []
        for name, member in inspect.getmembers_static(cls):
            if isinstance(member, staticmethod):
                # 旧 RPC 筛选能看到静态方法的底层函数，只兼容已公开且未标注入口的函数。
                member = member.__func__
                if hasattr(member, "_plugin_mode"):
                    continue
            if not inspect.isfunction(member):
                continue
            # 普通混入类的未公开方法不能因继承变成 RPC。显式入口优先于 Pyro 标记。
            default = "container" if getattr(member, "_pyroExposed", False) else None
            if _business(name) and not cls._compression_hook(name) and getattr(member, "_plugin_mode", default) == mode:
                names.append(name)
        return tuple(names)

    def __init_subclass__(cls, **kwargs: Any) -> None:
        super().__init_subclass__(**kwargs)
        if hasattr(cls, "compression_triggers"):
            triggers = triggers_for(getattr(cls, "compression_triggers"))
            setattr(cls, "compression_triggers", triggers)
            if type(cls.compression_priority) is not int or type(cls.allow_recompress_own) is not bool:
                raise ValueError(f"{cls.__name__}: compression_priority 必须为整数，allow_recompress_own 必须为布尔值")
            for name in ("match_compression", "compress"):
                hook = inspect.getattr_static(cls, name, None)
                if hook is None and not triggers:
                    continue
                if not inspect.isfunction(hook) or inspect.iscoroutinefunction(hook) != (name == "compress"):
                    raise TypeError(f"{cls.__name__}.{name} 须为实例方法（匹配同步，压缩异步）")
                inspect.signature(hook).bind(None, None)
                if hasattr(hook, "_plugin_mode") or getattr(hook, "_pyroExposed", False):
                    raise ValueError(f"{cls.__name__}.{name} 是宿主回调，不能开放为插件业务方法")
        pending = []
        for name, member in vars(cls).items():
            if inspect.isfunction(member):
                mode = getattr(member, "_plugin_mode", None)
                if not _business(name) or cls._compression_hook(name):
                    if mode is not None:
                        raise ValueError(f"不能标注私有方法或压缩回调：{name}")
                elif mode != "native":
                    if not member.__name__ or is_private_attribute(member.__name__):
                        raise AttributeError(f"无法公开插件方法：{member.__name__!r}")
                    pending.append(member)
                continue
            if isinstance(member, (staticmethod, classmethod)):
                functions = (member.__func__,)
            elif isinstance(member, property):
                functions = (member.fget, member.fset, member.fdel)
            else:
                continue
            if any(hasattr(fn, "_plugin_mode") for fn in functions):
                raise TypeError(f"只能标注插件实例方法：{name}")
        # expose 会原地修改共享函数；全部声明和函数名通过校验后再写入。
        for method in pending:
            expose(method)
        setattr(cls, "_pyroExposed", True)

    @property
    def name(self) -> str:
        """插件名，即类名。"""
        return type(self).__name__

    def before_compress(self, notice: CompressionNotice) -> None:
        """固定压缩前回调；仅覆盖时由挂载模块绑定到 started 事件。

        是否等待由事件绑定的 wait 参数决定；该方法不是插件数据 RPC。
        """
        raise NotImplementedError

    def after_compress(self, notice: CompressionNotice) -> None:
        """固定压缩后回调；通过 finished 事件通知，不是 bind/io 装饰器。"""
        raise NotImplementedError
