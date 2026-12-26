"""宿主机服务端：每个任务一个，通过 Unix 套接字使用 Pyro5 接收该任务的容器内客户端的请求，只提供该任务已挂载的插件

Pyro5 的服务端可以运行在主进程里，每个任务一个，互相隔离：在一个任务的服务端上没有登记的插件无法被调用。
服务端启动后会把套接字文件的权限改为 600，Pyro5 创建时默认是 755，所有用户都能连接。
登记插件时，每个方法都会被包上一层调用方检查，不属于本任务的调用会被拒绝并返回明确的错误。
"""
import functools
import inspect
import os
import tempfile
import threading

from collections.abc import Callable
from typing import Any

from Pyro5.api import Daemon, URI, expose

from container.agent.server.caller_check import CallerCheck


class TaskServer:
    """一个任务的服务端。它在后台线程里运行，直到调用 close。"""

    #: 服务端内部对象的名字，客户端探测服务端是否可用时使用。
    DAEMON_OBJECT = "Pyro.Daemon"

    def __init__(self, task_id: str, caller_check: CallerCheck, socket_dir: str | None = None):
        self.task_id = task_id
        self.caller_check = caller_check
        self._dir = tempfile.mkdtemp(prefix=f"task-{task_id[:8]}-", dir=socket_dir)
        self.socket_path = os.path.join(self._dir, "s.sock")
        self._daemon = Daemon(unixsocket=self.socket_path)
        self._thread: threading.Thread | None = None
        self._closed = False
        # 只允许属主连接和读写。
        os.chmod(self.socket_path, 0o600)

    @property
    def location(self) -> str:
        """客户端连接这个服务端用的地址模板。

        这是 Pyro5 的完整地址格式，客户端把其中的对象名换成插件名后使用。
        """
        return str(self._daemon.uriFor(self.DAEMON_OBJECT))

    def uri_for(self, plugin: str) -> URI:
        """某个插件的完整调用地址。"""
        uri = URI(self.location)
        uri.object = plugin
        return uri

    def start(self) -> None:
        """开始接收调用。"""
        if self._thread is not None:
            return
        self._thread = threading.Thread(target=self._daemon.requestLoop, daemon=True)
        self._thread.start()

    def register(self, plugin: Any, name: str) -> None:
        """把一个插件对象以插件名登记。重复的名字会报错。

        登记时给插件的每个可远程调用的方法包上一层调用方检查。
        """
        self._daemon.register(self._guarded(plugin), name)

    def unregister(self, name: str) -> None:
        """取消登记一个插件。没有这个名字时不做任何事。"""
        self._daemon.unregister(name)

    def registered(self) -> list[str]:
        """当前已登记的插件名，不包括服务端自己的内部对象。"""
        return sorted(k for k in self._daemon.objectsById if k != self.DAEMON_OBJECT)

    def close(self) -> None:
        """停止服务端并删除套接字文件。"""
        if self._closed:
            return
        self._closed = True
        self._daemon.shutdown()
        try:
            os.remove(self.socket_path)
        except OSError:
            pass
        try:
            os.rmdir(self._dir)
        except OSError:
            pass

    def _guarded(self, plugin: Any) -> Any:
        """为这次登记生成只属于本任务服务端的受检包装对象。"""
        namespace: dict[str, Any] = {}
        server = self
        # 插件按有效声明开放，不能因额外的 @expose 开放原生方法。
        method_names = getattr(type(plugin), "_plugin_method_names", None)
        if method_names is not None:
            names = method_names("container")
        else:
            names = tuple(
                attr for attr, member in inspect.getmembers(type(plugin), inspect.isfunction)
                if not attr.startswith("_") and getattr(member, "_pyroExposed", False)
            )
        for attr in names:
            method = getattr(plugin, attr)

            def guarded(_instance: Any, *args: Any, _method: Callable[..., Any] = method, **kwargs: Any) -> Any:
                server.caller_check.check()
                return _method(*args, **kwargs)

            guarded.__name__ = attr
            expose(guarded)
            namespace[attr] = guarded
        return type(f"Guarded{type(plugin).__name__}", (), namespace)()
