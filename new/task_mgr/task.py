"""一个任务持有容器对象、节点对象与编排记录；构造不启动运行时。"""
from __future__ import annotations

from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any
from uuid import UUID, uuid4

from agent.arrange.auto_node.node_state import NodeState
from agent.arrange.views import NodeView
from container.container import Container
from task_mgr.checkpoint import NodeCheckpoint, TaskCheckpoint, skill_node_ids
from task_mgr.status import PauseMode, TaskStatus

_ALLOWED_TRANSITIONS: dict[TaskStatus, frozenset[TaskStatus]] = {
    TaskStatus.CREATED: frozenset({TaskStatus.RUNNING, TaskStatus.TERMINATED}),
    TaskStatus.RUNNING: frozenset({TaskStatus.PAUSED, TaskStatus.COMPLETED, TaskStatus.TERMINATED}),
    TaskStatus.PAUSED: frozenset({TaskStatus.RUNNING, TaskStatus.TERMINATED}),
    TaskStatus.COMPLETED: frozenset(),
    TaskStatus.TERMINATED: frozenset(),
}
if TYPE_CHECKING:
    from agent.arrange.auto_node.node_state import NodeRecord
    from agent.nodes.nodes import Node


class Task:
    """并发任务使用节点集合，不以单个 current_node 表示全部执行进度。"""

    def __init__(self, task_id: UUID | None = None, *, save_dir: str | Path | None = None, container: Container | None = None):
        self.task_id = task_id if task_id is not None else uuid4()
        self.save_dir = Path(save_dir) if save_dir is not None else None
        self.status = TaskStatus.CREATED
        self.container = container if container is not None else Container(str(self.task_id))
        self.nodes: dict[UUID, Node] = {}
        self.records: dict[UUID, NodeRecord] = {}
        self.pause_mode: PauseMode | None = None
        self.agent: object | None = None

    def node_view(self, node_id: UUID) -> NodeView | None:
        record = self.records.get(node_id)
        return record.view() if record else None

    def transition(self, status: TaskStatus) -> None:
        """请求状态转换；完成与终止为终态。"""
        if status not in _ALLOWED_TRANSITIONS[self.status]:
            raise ValueError(f"任务不能从 {self.status.value} 变到 {status.value}")
        self.status = status

    def checkpoint(self, *, arrange_state: dict[str, Any] | None = None) -> TaskCheckpoint:
        """收集所有节点的一致运行快照，不保存活资源或挂载插件内部数据。"""
        entries: list[NodeCheckpoint] = []
        hashes: dict[str, str] = {}
        for node_id, record in self.records.items():
            node = self.nodes.get(node_id)
            name = record.node_cls.__name__
            entries.append(
                NodeCheckpoint(
                    node_id=node_id,
                    node_name=name,
                    state=record.state,
                    inputs=record.inputs,
                    result=record.result,
                    completion_summary=record.completion_summary,
                    abort_reason=record.abort_reason,
                    runtime_data=node.export_state() if node is not None else None,
                ),
            )
            hashes[name] = record.source_hash
        registry = getattr(self.agent, "skill_registry", None)
        return TaskCheckpoint(
            task_id=self.task_id,
            status=self.status,
            saved_at=datetime.now().astimezone(),
            nodes=tuple(entries),
            node_hashes=hashes,
            arrange_state=arrange_state or {},
            skill_controls=registry.controls(skill_node_ids(entries)) if registry is not None else {},
        )

    def restore(self, checkpoint: TaskCheckpoint) -> None:
        """接入核验后的运行数据；资源由 Agent 重新注入，不自动启动任务。"""
        checkpoint.verify_skill_nodes()
        if checkpoint.status in (TaskStatus.RUNNING, TaskStatus.PAUSED):
            self.status = TaskStatus.PAUSED
        else:
            self.status = checkpoint.status
        for entry in checkpoint.nodes:
            node = self.nodes.get(entry.node_id)
            record = self.records.get(entry.node_id)
            if node is None or record is None:
                raise ValueError(f"任务中没有节点 {entry.node_id}")
            node.restore_state(entry.runtime_data or {})
            record.state = NodeState.PAUSED if entry.state is NodeState.RUNNING else entry.state
            record.inputs = entry.inputs
            record.result = entry.result
            record.completion_summary = entry.completion_summary
            record.abort_reason = entry.abort_reason
            record.source_hash = checkpoint.node_hashes.get(entry.node_name, record.source_hash)

    def __repr__(self) -> str:
        return f"Task(task_id={self.task_id!s}, status={self.status.value!r})"
