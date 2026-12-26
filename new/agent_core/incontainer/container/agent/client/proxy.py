"""容器内插件客户端：保持 get_client()/.plugin(...).method(...) API 不变，首帧携带作用域能力。"""
from __future__ import annotations

import json
import os
import socket
from typing import Any

_MAX_RESPONSE = 4_000_000
_ERROR_TYPES = {
    "PermissionError": PermissionError, "ValueError": ValueError, "TypeError": TypeError,
    "RuntimeError": RuntimeError, "KeyError": KeyError, "AttributeError": AttributeError,
    "LookupError": LookupError, "TimeoutError": TimeoutError, "OSError": OSError,
    "Exception": Exception,
}


def _raise_response_error(response: dict[str, Any]) -> None:
    error_type = str(response.get("error_type") or "RuntimeError")
    message = str(response.get("error") or "客户端代理出错")
    cls = _ERROR_TYPES.get(error_type, RuntimeError)
    try:
        raise cls(message)
    except TypeError:
        raise RuntimeError(message) from None


class ClientProxyHandle:
    """容器里的工具代码用来调用插件的入口。"""

    def __init__(self, socket_path: str | os.PathLike[str]):
        self.socket_path = os.fspath(socket_path)

    def call(self, plugin: str, method: str, /, *args: Any, **kwargs: Any) -> Any:
        """插件/方法分发参数仅位置；业务 kwargs（含 method/plugin/timeout）原样透传。"""
        payload = {
            "plugin": plugin, "method": method, "args": list(args), "kwargs": kwargs,
            "capability": os.environ.get("AGENT_CALL_CAPABILITY", ""),
        }
        connection = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        connection.settimeout(35.0)
        try:
            connection.connect(self.socket_path)
            connection.sendall((json.dumps(payload, ensure_ascii=False, default=str) + "\n").encode("utf-8"))
            chunks: list[bytes] = []
            total = 0
            while True:
                chunk = connection.recv(65536)
                if not chunk:
                    break
                chunks.append(chunk)
                total += len(chunk)
                if total > _MAX_RESPONSE:
                    raise RuntimeError("客户端代理响应超过上限")
                if b"\n" in chunk:
                    break
            raw = b"".join(chunks)
        finally:
            connection.close()
        if not raw.strip():
            raise RuntimeError("客户端代理没有返回结果")
        try:
            response = json.loads(raw.decode("utf-8").strip())
        except Exception as exc:
            raise RuntimeError(f"客户端代理返回非法数据：{exc}") from None
        if not isinstance(response, dict):
            raise RuntimeError("客户端代理返回格式错误")
        if not response.get("ok"):
            _raise_response_error(response)
        return response.get("result")

    def plugin(self, name: str) -> Any:
        return _PluginHandle(self, name)


class _PluginHandle:
    def __init__(self, handle: ClientProxyHandle, name: str):
        self._handle = handle
        self._name = name

    def __getattr__(self, method: str) -> Any:
        def call(*args: Any, **kwargs: Any) -> Any:
            # timeout 也是业务方法可自然使用的形参名：客户端包装层不占用它，全部 kwargs 透传。
            return self._handle.call(self._name, method, *args, **kwargs)
        return call


def get_client() -> ClientProxyHandle:
    location = os.environ.get("AGENT_CLIENT_SOCKET")
    if not location:
        raise RuntimeError("客户端代理没有运行")
    return ClientProxyHandle(location)


__all__ = ["ClientProxy", "ClientProxyHandle", "get_client"]
