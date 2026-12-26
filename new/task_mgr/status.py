"""任务状态与控制方式；节点状态仍由编排模块维护。"""
from enum import StrEnum


class TaskStatus(StrEnum):
    """强行停止也进入 TERMINATED，不增加隐式的失败/结算状态。"""

    CREATED = "created"
    RUNNING = "running"
    PAUSED = "paused"
    COMPLETED = "completed"
    TERMINATED = "terminated"


class PauseMode(StrEnum):
    """安全边界暂停与立即暂停请求；不把已发生的工具效果当成未执行。"""

    SAFE = "safe"
    IMMEDIATE = "immediate"
