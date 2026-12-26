"""pickle 保存与读取接口；保存目录必须由调用方指定。"""
from __future__ import annotations

import os
import pickle
import tempfile
from dataclasses import replace
from datetime import datetime
from os.path import lexists
from pathlib import Path
from typing import TYPE_CHECKING

from agent.skills.checkpoint import verify_files
from task_mgr.checkpoint import TaskCheckpoint

if TYPE_CHECKING:
    from task_mgr.task import Task


class TaskStore:
    """节点结束后保存一个一致快照；不负责创建容器或重放工具。"""

    def __init__(self, save_dir: str | Path):
        self.save_dir = Path(save_dir)

    def save(self, task: Task, *, saved_at: datetime | None = None) -> Path:
        """导出快照并保存，写入失败不得留下半个文件。"""
        checkpoint = task.checkpoint()
        if saved_at is not None:
            checkpoint = replace(checkpoint, saved_at=saved_at)
        return self.save_checkpoint(checkpoint)

    def save_checkpoint(self, checkpoint: TaskCheckpoint) -> Path:
        """保存一个已经带编排状态的快照，原子提交且不覆盖旧文件。"""
        if not self.save_dir.is_dir():
            raise FileNotFoundError(f"保存目录不存在: {self.save_dir}")
        verify_files(checkpoint, self.save_dir)
        payload = pickle.dumps(checkpoint, protocol=pickle.HIGHEST_PROTOCOL)
        while True:
            path = self.path_for(checkpoint)
            descriptor, temporary = tempfile.mkstemp(dir=self.save_dir, prefix=".task-", suffix=".tmp")
            try:
                with os.fdopen(descriptor, "wb") as stream:
                    stream.write(payload)
                    stream.flush()
                    os.fsync(stream.fileno())
                try:
                    os.link(temporary, path)
                    return path
                except FileExistsError:
                    continue
            finally:
                try:
                    os.unlink(temporary)
                except FileNotFoundError:
                    pass

    def load(self, path: str | Path) -> TaskCheckpoint:
        """读取调用方提供的可信保存文件；不自动执行恢复流程。"""
        with Path(path).open("rb") as stream:
            loaded = pickle.load(stream)
        if not isinstance(loaded, TaskCheckpoint):
            raise ValueError("保存文件的内容不是任务检查点")
        if not hasattr(loaded, "skill_controls"):
            return replace(loaded, skill_controls={})
        return loaded

    def path_for(self, checkpoint: TaskCheckpoint) -> Path:
        """返回尚未占用的候选文件名，重名时在 .save 前依次加 _1、_2 等。

        只选名，不创建、保留或写入文件。
        """
        base = f"task_{checkpoint.saved_at:%Y-%m-%d %H：%M：%S}_{checkpoint.task_id}"
        path = self.save_dir / f"{base}.save"
        suffix = 0
        while lexists(path):
            suffix += 1
            path = self.save_dir / f"{base}_{suffix}.save"
        return path
