"""可替换编排类的统一接口；不实现调度或运行控制。"""
from __future__ import annotations

from abc import ABC, abstractmethod
from typing import TYPE_CHECKING, Any
from uuid import UUID

from llm.llm import LLMClient
from llm.tools.registry import ToolRegistry

if TYPE_CHECKING:
    from agent.nodes.nodes import Node
    from task_mgr.task import Task


class Arrangement(ABC):
    """使用者可选择编排类；构造只接收依赖，不开始任务。"""

    def __init__(self, llm: LLMClient, first_node: type[Node], max_concurrent: int = 4, *, tools: ToolRegistry | None = None):
        self.llm = llm
        self.first_node = first_node
        self.max_concurrent = max_concurrent
        self.tools = tools
        self.task: Task | None = None
        self.nodes: dict[UUID, Node] = {}
        self.records: dict[UUID, Any] = {}

    def bind_task(self, task: Task) -> None:
        """绑定任务的节点与记录集合，不另存一份执行事实。"""
        self.task = task
        self.nodes = task.nodes
        self.records = task.records
    @abstractmethod
    async def run(self, task_id: UUID) -> Any:
        """推进任务，等待最后一次模型选择后才决定是否结束。"""
        raise NotImplementedError

    def pause(self, *, immediate: bool = False) -> None:
        """默认在安全边界暂停；immediate=True 请求立即中断在途操作。"""
        raise NotImplementedError

    def resume(self) -> None:
        """外部指令恢复；不重放已完成或结果未知的工具调用。"""
        raise NotImplementedError

    def terminate(self) -> None:
        """请求有序终止，不再派发后继节点。"""
        raise NotImplementedError

    def force_stop(self) -> None:
        """请求强行停止任务及在途工作，不表示外部效果已回滚。"""
        raise NotImplementedError

