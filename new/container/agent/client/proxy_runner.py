"""独立客户端代理进程：以任务用户运行，转发插件调用。"""
import json
import os
import socket
import sys
import threading

from client import TaskClient
from credentials import read_peer_credentials

SOCKET_PATH = sys.argv[1]
SERVER_LOCATION = sys.argv[2]


def _check_peer(connection: socket.socket) -> None:
    """第一跳也要鉴权：不能让宿主上的同 UID 进程借代理的白名单 PID 调用插件。"""
    if len(sys.argv) == 3:  # 系统用户模式依赖本任务专有的宿主 uid
        return
    pid, uid, gid = read_peer_credentials(connection)
    try:
        mapped = []
        for name in ("uid_map", "gid_map"):
            with open(f"/proc/{pid}/{name}", encoding="ascii") as mapping:
                mapped.append(mapping.read().split())
    except OSError as error:
        raise PermissionError("无法核对客户端命名空间") from error
    if ((uid, gid) != (os.geteuid(), os.getegid())
            or mapped != [[sys.argv[3], str(uid), "1"], [sys.argv[4], str(gid), "1"]]):
        raise PermissionError("客户端进程不属于本任务")


class Proxy:
    def __init__(self, socket_path: str, server_location: str):
        self.socket_path = socket_path
        self.server_location = server_location
        self._client = TaskClient(server_location)

    def serve(self) -> None:
        server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        server.bind(self.socket_path)
        os.chmod(self.socket_path, 0o600)
        server.listen()
        while True:
            connection, _ = server.accept()
            threading.Thread(target=self._handle, args=(connection,), daemon=True).start()

    def _handle(self, connection: socket.socket) -> None:
        try:
            raw = connection.recv(4_000_000)
            _check_peer(connection)
            request = json.loads(raw.decode("utf-8"))
            try:
                result = self._client.call_with_timeout(
                    str(request["plugin"]),
                    str(request["method"]),
                    request.get("timeout"),
                    *request.get("args", []),
                    **request.get("kwargs", {}),
                )
                response = {"ok": True, "result": result}
            except Exception as error:
                response = {"ok": False, "error": str(error)}
            connection.sendall((json.dumps(response, ensure_ascii=False, default=str) + "\n").encode("utf-8"))
        except Exception as error:
            try:
                connection.sendall((json.dumps({"ok": False, "error": str(error)}) + "\n").encode("utf-8"))
            except OSError:
                pass
        finally:
            connection.close()


if __name__ == "__main__":
    Proxy(SOCKET_PATH, SERVER_LOCATION).serve()
