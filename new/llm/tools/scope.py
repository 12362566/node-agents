"""范围校验装饰器：工具被调用前，检查要访问的目标是否在授权范围内

它是一个 io 装饰器，通常用统一配置的方式使用，让它对所有的工具生效：

    tools.use(ScopeCheck(allowed_hosts))

只有原生的工具会经过它，插件不经过。
"""
import re
from typing import Any
from urllib.parse import urlsplit

from llm.tools.io.tool_interceptor import IOInterceptor

_HOST = re.compile(r"[A-Za-z0-9_.:-]+")


def _strings(arguments: Any) -> list[str]:
    values: list[str] = []
    stack: list[Any] = [arguments]
    while stack:
        item = stack.pop()
        if isinstance(item, dict):
            stack.extend(item.values())
        elif isinstance(item, (list, tuple)):
            stack.extend(item)
        elif isinstance(item, str):
            values.append(item)
    return values


def _host_of(value: str) -> str | None:
    parts = urlsplit(value)
    if parts.scheme in ("http", "https") and parts.hostname:
        return parts.hostname.lower()
    if _HOST.fullmatch(value) and ("." in value or value.lower() == "localhost"):
        host = value.split(":", 1)[0] if value.count(":") == 1 else value
        return host.lower()
    return None


def _allowed(host: str, allowed_hosts: list[str]) -> bool:
    for entry in allowed_hosts:
        clean = entry.strip().lower()
        if clean and (host == clean or host.endswith("." + clean)):
            return True
    return False

class ScopeViolation(PermissionError):
    """要访问的目标不在授权范围内。"""


class ScopeCheck(IOInterceptor):
    """检查工具要访问的目标是否在授权范围内。"""

    def __init__(self, allowed_hosts: list[str]):
        #: 允许访问的主机名和 IP 地址。
        self.allowed_hosts = allowed_hosts

    def before_call(self, tool_name: str, arguments: dict[str, Any]) -> dict[str, Any]:
        """在工具执行前检查参数里的目标。

        参数里有目标地址时，检查它是否在允许的范围内。不在范围内时抛出 ScopeViolation。
        """
        for value in _strings(arguments):
            host = _host_of(value)
            if host is not None and not _allowed(host, self.allowed_hosts):
                raise ScopeViolation(f"{tool_name}: 目标 {host!r} 不在授权范围内")
        return arguments
    def after_call(self, tool_name: str, result: Any) -> Any:
        return result

    def on_error(self, tool_name: str, error: BaseException) -> Any:
        raise error
