"""容器内客户端：通过 Unix 套接字使用 Pyro5 连接本任务的服务端，按「插件名.方法」调用该任务已挂载的插件"""
import os
import sys
import time
from typing import Any

from Pyro5.api import Proxy, URI


class PluginProxy:
    """一个插件的调用入口。调用它的方法就是调用宿主机上插件的方法。

    用法：client.plugin("findings").submit("task-a", {...})
    """

    def __init__(self, client: "TaskClient", name: str):
        self._client = client
        self._name = name

    def __getattr__(self, method: str):
        def call(*args: Any, **kwargs: Any) -> Any:
            return self._client.call(self._name, method, *args, **kwargs)
        return call


class TaskClient:
    """连接本任务服务端的客户端。"""

    def __init__(self, location: str, timeout: float = 30.0):
        self._location = location
        self.timeout = timeout
        # 连接和探测服务端时使用的内部对象名。
        self._daemon_object = "Pyro.Daemon"

    def _uri(self, plugin: str) -> URI:
        uri = URI(self._location)
        uri.object = plugin
        return uri

    def connect(self, timeout: float = 10.0) -> None:
        """等待服务端可以连接。"""
        deadline = time.monotonic() + timeout
        while True:
            try:
                with Proxy(self._uri(self._daemon_object)) as p:
                    p._pyroTimeout = 2
                    p.ping()
                return
            except Exception:
                if time.monotonic() > deadline:
                    raise
                time.sleep(0.05)

    def call(self, plugin: str, method: str, /, *args: Any, **kwargs: Any) -> Any:
        """调用一个插件的方法；plugin/method 仅位置，业务 kwargs 原样透传。"""
        return self.call_with_timeout(plugin, method, self.timeout, *args, **kwargs)

    def call_with_timeout(self, plugin: str, method: str, timeout: float | None = None,
                          /, *args: Any, **kwargs: Any) -> Any:
        """带传输层超时的内部调用入口；timeout 仅位置，不与业务 kwargs 冲突。"""
        with Proxy(self._uri(plugin)) as p:
            p._pyroTimeout = timeout if timeout is not None else self.timeout
            return getattr(p, method)(*args, **kwargs)

    def plugin(self, name: str) -> PluginProxy:
        """取出一个插件的调用入口。"""
        return PluginProxy(self, name)


if __name__ == "__main__":
    # 容器内直接运行本文件：连接服务端，把自己的身份打印出来。
    # 用法：python client.py <服务端地址>
    location = sys.argv[1]
    client = TaskClient(location)
    client.connect()
    client.call_with_timeout(client._daemon_object, "ping", 5)
    print(os.getpid(), os.getuid(), os.getgid())
