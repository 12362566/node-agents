"""破坏性命令检查装饰器：工具被调用前，拒绝会造成破坏的命令

它是一个 io 装饰器，通常用统一配置的方式使用，让它对所有的工具生效：

    tools.use(DestructiveCheck())

只有原生的工具会经过它，插件不经过。
"""
import re
from typing import Any

from llm.tools.io.tool_interceptor import IOInterceptor

_SEPARATORS = re.compile(r"[;&|]")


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

class DestructiveCommandError(PermissionError):
    """命令会被破坏性检查拒绝。"""


class DestructiveCheck(IOInterceptor):
    """检查工具要执行的命令，拒绝会造成破坏的命令。"""

    #: 会被拒绝的命令。这些命令会删除、覆盖或格式化数据。
    DENIED_COMMANDS: frozenset[str] = frozenset({
        "rm", "rmdir", "mkfs", "dd", "shred", "wipefs",
    })

    def before_call(self, tool_name: str, arguments: dict[str, Any]) -> dict[str, Any]:
        """在工具执行前检查参数里的命令。

        参数里有命令时，检查它是否包含会被拒绝的命令。包含时抛出 DestructiveCommandError。
        """
        for value in _strings(arguments):
            for segment in _SEPARATORS.split(value):
                tokens = segment.split()
                if not tokens:
                    continue
                command = tokens[0].rsplit("/", 1)[-1]
                if command in self.DENIED_COMMANDS:
                    raise DestructiveCommandError(f"{tool_name}: 拒绝执行 {command!r}")
        return arguments
    def after_call(self, tool_name: str, result: Any) -> Any:
        return result

    def on_error(self, tool_name: str, error: BaseException) -> Any:
        raise error
