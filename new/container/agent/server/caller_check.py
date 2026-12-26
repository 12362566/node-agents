"""调用方检查：服务端读取调用方的进程号和用户号，拒绝不属于本任务的调用

一个任务有两个常驻进程：常驻进程和客户端代理，都以任务的专用系统用户运行。
服务端只接受这两个进程发起的调用。
"""
from Pyro5.api import current_context

from container.credentials import read_peer_credentials


class CallerCheck:
    """核对一次调用是否来自本任务允许的调用方。"""

    def __init__(self, allowed_pids: set[int], allowed_uid: int | None):
        # 允许发起调用的进程号：本任务的常驻进程和客户端代理。
        self.allowed_pids = allowed_pids
        # 本任务专用用户的用户号。None 表示不检查用户号。
        self.allowed_uid = allowed_uid

    def check(self) -> tuple[int, int, int]:
        """检查当前这次调用。通过时返回调用方的进程号、用户号和组号。

        调用方不属于本任务时抛出 PermissionError，这个异常会原样传到调用方。
        这里使用 Python 自带的异常，因为自定义的异常类在容器内不存在，无法传回去。
        """
        pid, uid, gid = self._current_caller()
        if not self.is_allowed(pid, uid):
            raise PermissionError(f"调用方进程 {pid} 不属于本任务")
        return pid, uid, gid
    def allow_pid(self, pid: int) -> None:
        """增加一个允许发起调用的进程号。"""
        self.allowed_pids.add(pid)

    def is_allowed(self, pid: int, uid: int) -> bool:
        """判断一组进程号和用户号是否被允许，不抛出异常。"""
        if pid not in self.allowed_pids:
            return False
        if self.allowed_uid is not None and uid != self.allowed_uid:
            return False
        return True
    def _current_caller(self) -> tuple[int, int, int]:
        """读取当前这次调用的进程号、用户号和组号。无法识别调用方时抛出 PermissionError。"""
        client = getattr(current_context, "client", None)
        sock = getattr(client, "sock", None) if client is not None else None
        if sock is None:
            raise PermissionError("无法识别调用方")
        return read_peer_credentials(sock)
