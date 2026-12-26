"""环境变量：容器内只保留指定的环境变量，其余清空"""
from collections.abc import Mapping


class Env:
    """为容器内的命令生成环境变量。

    宿主机的密钥、认证套接字、Python 路径等变量不会带进容器，
    避免容器里的代码借它们读取宿主机上的内容。
    """

    #: 容器内固定保留的几项。
    BASE: Mapping[str, str] = {
        "PATH": "/usr/local/bin:/usr/bin:/bin",
        "LANG": "C.UTF-8",
    }

    #: 不允许带进容器的变量。
    DENYLIST: frozenset[str] = frozenset({
        "SSH_AUTH_SOCK", "XDG_RUNTIME_DIR", "XDG_DATA_HOME", "XDG_CONFIG_HOME",
        "XDG_CACHE_HOME", "DBUS_SESSION_BUS_ADDRESS", "LD_PRELOAD", "LD_LIBRARY_PATH",
        "LD_AUDIT", "BASH_ENV", "ENV", "PYTHONSTARTUP", "PYTHONPATH", "NODE_OPTIONS",
    })

    def __init__(self, home: str = "/home/sandbox"):
        self.home = home

    def build(self, extra: Mapping[str, str] | None = None) -> dict[str, str]:
        """生成容器内的环境变量。

        extra 是这次执行额外要带进去的变量。命中 DENYLIST 的变量会被丢弃。
        """
        built = dict(self.BASE)
        built["HOME"] = self.home
        for key, value in (extra or {}).items():
            if key in self.DENYLIST:
                continue
            built[key] = value
        return built