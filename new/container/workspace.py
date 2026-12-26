"""工作目录：为本任务准备一个可读写的目录"""
import os
import pathlib
import shutil
import stat


class Workspace:
    """本任务的工作目录。

    容器里执行的命令可以读写这个目录。任务运行期间内容一直保留，任务结束后删除。
    """

    def __init__(self, task_dir: str | pathlib.Path):
        #: 本任务的目录。
        self.task_dir = pathlib.Path(task_dir)

    @property
    def path(self) -> pathlib.Path:
        """工作目录的路径。"""
        return self.task_dir / "workspace"

    def create(self, owner_uid: int, owner_gid: int, *, userns: bool = False) -> pathlib.Path:
        """命名空间模式保留宿主属主；系统用户模式切换为任务属主。"""
        path = self.path
        path.mkdir(mode=0o700, parents=True, exist_ok=True)
        os.chmod(path, 0o700)
        if not userns:
            os.chown(path, owner_uid, owner_gid)
        return path

    def write_text(self, name: str, content: str) -> pathlib.Path:
        """在工作目录里写入一个文本文件，返回文件路径。"""
        if not isinstance(name, str) or not name.strip() or "/" in name or "\\" in name or name in {".", ".."}:
            raise ValueError("文件名必须是不含路径分隔符的非空名称")
        path = self.path / name
        path.write_text(content, encoding="utf-8")
        return path

    def remove(self) -> None:
        """删除工作目录及其内容。目录不存在时不做任何事。"""
        if not self.path.exists():
            return
        try:
            shutil.rmtree(self.path)
        except PermissionError:
            # 非 root 不能直接删除任务改成只读的子目录。仅恢复真实目录的属主权限，
            # 不跟随工作区内的链接，也不修改链接目标或文件。
            os.chmod(self.path, 0o700, follow_symlinks=False)
            for _, dirs, _, fd in os.fwalk(self.path):
                for name in dirs:
                    if stat.S_ISDIR(os.stat(name, dir_fd=fd, follow_symlinks=False).st_mode):
                        os.chmod(name, 0o700, dir_fd=fd, follow_symlinks=False)
            shutil.rmtree(self.path)
