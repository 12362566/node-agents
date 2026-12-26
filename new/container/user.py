"""任务身份：root 使用独立系统用户，非 root 只分配 bwrap 内的 uid/gid。"""
import os
import subprocess
import threading
from typing import TypedDict

from container.errors import ContainerUnavailableError

_FIRST_UID = 65536
_UID_COUNT = 65536
_allocated: set[int] = set()
_lock = threading.Lock()


class _ChildIdentity(TypedDict, total=False):
    user: int
    group: int
    extra_groups: list[int]


def child_identity(uid: int, gid: int, *, userns: bool) -> _ChildIdentity:
    """非 root 不能 setuid/setgroups，空的 extra_groups 也会触发 setgroups。"""
    if userns:
        return {}
    return {"user": uid, "group": gid, "extra_groups": []}


class TaskUser:
    """uid/gid 在沙箱内使用；宿主文件和 SO_PEERCRED 用 host_uid。"""

    def __init__(self, task_id: str, *, require_system_user: bool = False):
        self.task_id = task_id
        self.require_system_user = require_system_user
        self.name: str | None = None
        self.uid: int | None = None
        self.gid: int | None = None
        self.host_uid: int | None = None

    @property
    def namespace(self) -> bool:
        return self.created and self.name is None

    @property
    def created(self) -> bool:
        return self.uid is not None

    def create(self) -> int:
        """在本次生命周期中只选一次模式；绝不从失败的系统用户模式降级。"""
        if self.uid is not None:
            return self.uid
        if os.geteuid() != 0:
            if self.require_system_user:
                raise ContainerUnavailableError("配置要求每个任务使用独立系统用户，需要 root 权限")
            return self._create_namespace_identity()
        return self._create_system_user()

    def _create_namespace_identity(self) -> int:
        # 仅用于区分本进程中的活跃任务。重启可重新分配，宿主文件属主始终是服务用户。
        start = hash(self.task_id) % _UID_COUNT
        host_uid, host_gid = os.geteuid(), os.getegid()
        with _lock:
            for offset in range(_UID_COUNT):
                uid = _FIRST_UID + (start + offset) % _UID_COUNT
                if uid in _allocated or uid in (host_uid, host_gid):
                    continue
                _allocated.add(uid)
                self.uid = self.gid = uid
                self.host_uid = host_uid
                return uid
        raise ContainerUnavailableError("任务命名空间身份已用尽")

    def _create_system_user(self) -> int:
        name = "agent-" + self.task_id.replace("-", "")[:12]
        try:
            subprocess.run(
                ["useradd", "--no-create-home", "--shell", "/usr/sbin/nologin", "--user-group", name],
                check=True,
                capture_output=True,
                text=True,
            )
            uid = int(subprocess.check_output(["id", "-u", name], text=True).strip())
            gid = int(subprocess.check_output(["id", "-g", name], text=True).strip())
        except (subprocess.CalledProcessError, ValueError) as error:
            raise ContainerUnavailableError(f"创建专用用户失败: {error}") from error
        self.name = name
        self.uid = self.host_uid = uid
        self.gid = gid
        return uid

    def drop(self) -> None:
        """释放任务身份。命名空间模式不操作宿主账户。"""
        try:
            if self.namespace and self.uid is not None:
                with _lock:
                    _allocated.discard(self.uid)
            elif self.name is not None and os.geteuid() == 0:
                subprocess.run(["userdel", self.name], capture_output=True, text=True, check=False)
        finally:
            self.name = None
            self.uid = self.gid = self.host_uid = None

    def owns(self, path: str) -> bool:
        """只检查宿主属主；同一服务用户的任务之间不能用它鉴权。"""
        return self.host_uid is not None and os.stat(path).st_uid == self.host_uid
