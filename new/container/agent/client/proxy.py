"""客户端代理：在容器内一直运行，把插件调用转发给宿主机上本任务的服务端"""
import json
import os
import pathlib
import socket
import threading

from container.agent.client.client import TaskClient
from container.incontainer.container.agent.client.proxy import (
    ClientProxyHandle as ClientProxyHandle,
    TopicClient as TopicClient,
    get_client as get_client,
)


class ClientProxy:
    """容器的客户端代理。"""

    def __init__(self, socket_path: str | pathlib.Path, server_location: str,
                 *, owner_uid: int | None = None, owner_gid: int | None = None):
        self.socket_path = pathlib.Path(socket_path)
        self.server_location = server_location
        self.owner_uid = owner_uid
        self.owner_gid = owner_gid
        self._server: socket.socket | None = None
        self._closed = False

    def serve(self) -> None:
        """开始接收插件调用，一直运行到 stop 被调用。"""
        if self.socket_path.exists():
            self.socket_path.unlink()
        server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        server.bind(str(self.socket_path))
        os.chmod(self.socket_path, 0o600)
        if self.owner_uid is not None and self.owner_gid is not None:
            os.chown(self.socket_path, self.owner_uid, self.owner_gid)
        server.listen()
        self._server = server
        self._closed = False
        while not self._closed:
            try:
                connection, _ = server.accept()
            except OSError:
                break
            thread = threading.Thread(target=self._handle, args=(connection,), daemon=True)
            thread.start()

    def stop(self) -> None:
        """停止接收插件调用。"""
        self._closed = True
        server = self._server
        self._server = None
        if server is not None:
            try:
                server.close()
            except OSError:
                pass
        if self.socket_path.exists():
            try:
                self.socket_path.unlink()
            except OSError:
                pass

    def _client(self) -> TaskClient:
        return TaskClient(self.server_location)

    def _handle(self, connection: socket.socket) -> None:
        try:
            raw = connection.recv(4_000_000)
            request = json.loads(raw.decode("utf-8"))
            try:
                result = self._client().call_with_timeout(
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
