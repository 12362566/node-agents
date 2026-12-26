"""开网沙箱必须能解析宿主 DNS 服务名：rootfs 的 /etc/resolv.conf 是空文件，需在根绑定之后只读挂宿主的。

回归背景：curl_capture / sqlmap 迁入容器后，开网容器共享宿主网络栈却"Could not resolve host"，
因为 `--ro-bind <rootfs> /` 盖掉了先挂的 resolv.conf——挂载顺序错了也会静默失败。
"""
from __future__ import annotations

import os
import pathlib

import pytest

from container.exec import Exec
from container.types import ResourceLimits

from container.env import Env  # type: ignore


def _argv(network: bool) -> list[str]:
    return Exec("/ro", "/rw", 70000, 70001, network=network, userns=True).build(["true"], ResourceLimits(), Env("/home/sandbox"))


def test_networked_sandbox_binds_host_resolv_conf_after_root() -> None:
    if not os.path.isfile("/etc/resolv.conf"):
        pytest.skip("宿主无 /etc/resolv.conf")
    argv = _argv(network=True)
    assert "--unshare-net" not in argv
    assert "--ro-bind" in argv
    i_root = next(i for i, a in enumerate(argv) if a == "--ro-bind" and argv[i + 1] == "/ro")
    i_resolv = next(i for i, a in enumerate(argv) if a == "--ro-bind" and argv[i + 1] == "/etc/resolv.conf")
    assert i_resolv > i_root, "resolv.conf 必须挂在根绑定之后，否则被 --ro-bind <rootfs> / 盖掉"
    assert argv[i_resolv + 2] == "/etc/resolv.conf", "必须只读挂到容器同名路径"


def test_networkless_sandbox_does_not_touch_host_resolv_conf() -> None:
    argv = _argv(network=False)
    assert "--unshare-net" in argv
    assert "/etc/resolv.conf" not in argv, "无网容器不依赖宿主文件"
