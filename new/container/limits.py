"""资源限制：把配置里的资源限制换算成容器能使用的形式"""
from container.types import ResourceLimits


class Limits:
    """一次执行的资源限制，以及它们对应的系统限制值。"""

    def __init__(self, limits: ResourceLimits):
        self.limits = limits

    def max_processes(self) -> int:
        """容器内最多能同时运行的进程数。"""
        return self.limits.max_processes

    def memory_bytes(self) -> int | None:
        """内存上限，单位是字节。None 表示不限制。"""
        return self.limits.memory_limit

    def timeout_seconds(self) -> float:
        """运行时长上限，单位是秒。"""
        return self.limits.timeout

    def output_bytes(self) -> int:
        """输出大小上限，单位是字节。"""
        return self.limits.output_limit
