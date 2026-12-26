"""脚本与宿主共用的轻量客户端。仅依赖标准库和本包值类型。"""
from __future__ import annotations

import json
import os
import pathlib
import socket
from collections.abc import Callable
from typing import Any, Literal, overload

from .views import TopicMessage


class ClientProxyHandle:
    """容器里的工具代码用来调用插件的入口。"""

    def __init__(self, socket_path: str | pathlib.Path):
        self.socket_path = pathlib.Path(socket_path)

    def call(self, plugin: str, method: str, /, *args: Any, **kwargs: Any) -> Any:
        """通过客户端代理调用一个插件的方法；plugin/method 仅位置，业务 kwargs 原样透传。"""
        payload = {
            "plugin": plugin,
            "method": method,
            "args": list(args),
            "kwargs": kwargs,
        }
        connection = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        connection.settimeout(35.0)
        try:
            connection.connect(str(self.socket_path))
            connection.sendall((json.dumps(payload, ensure_ascii=False, default=str) + "\n").encode("utf-8"))
            # 满收件箱可能跨多个 socket 分片，按代理的换行协议读取整帧。
            with connection.makefile("rb") as stream:
                raw = stream.readline(4_000_001)
            if len(raw) > 4_000_000:
                raise RuntimeError("客户端代理响应超过上限")
        finally:
            connection.close()
        if not raw:
            raise RuntimeError("客户端代理没有返回结果")
        response = json.loads(raw.decode("utf-8"))
        if not response.get("ok"):
            raise RuntimeError(response.get("error", "客户端代理出错"))
        return response.get("result")

    @overload
    def plugin(self, name: Literal["TopicBus"]) -> TopicClient: ...

    @overload
    def plugin(self, name: str) -> _PluginHandle: ...

    def plugin(self, name: str) -> _PluginHandle:
        return TopicClient(self, name) if name == "TopicBus" else _PluginHandle(self, name)


class _PluginHandle:
    def __init__(self, handle: ClientProxyHandle, name: str):
        self._handle = handle
        self._name = name

    def __getattr__(self, method: str) -> Callable[..., Any]:
        def call(*args: Any, **kwargs: Any) -> Any:
            return self._handle.call(self._name, method, *args, **kwargs)
        return call


class TopicClient(_PluginHandle):
    """脚本端的主题接口。只有显式方法调用跨越 RPC，读取消息属性无需请求。"""

    def subscribe(self, topic: str, *, ticket: str) -> bool:
        return self._handle.call(self._name, "subscribe", topic, ticket=ticket)

    def unsubscribe(self, topic: str, *, ticket: str) -> bool:
        return self._handle.call(self._name, "unsubscribe", topic, ticket=ticket)

    def publish(self, topic: str, message: str, *, ticket: str) -> int:
        return self._handle.call(self._name, "publish", topic, message, ticket=ticket)

    def wait_message(self, *, ticket: str) -> bool:
        return self._handle.call(self._name, "wait_message", ticket=ticket)

    def messages(self, *, ticket: str) -> tuple[TopicMessage, ...]:
        batch = self._handle.call(self._name, "messages", ticket=ticket)
        if not isinstance(batch, list):
            raise ValueError("无效的主题消息批次")
        return tuple(TopicMessage.from_dict(item) for item in batch)


def get_client() -> ClientProxyHandle:
    """取得容器内客户端的调用入口。"""
    location = os.environ.get("AGENT_CLIENT_SOCKET")
    if not location:
        raise RuntimeError("客户端代理没有运行")
    return ClientProxyHandle(location)
