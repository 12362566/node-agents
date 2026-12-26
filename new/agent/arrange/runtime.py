"""内置编排共用的节点装配、游标交接、通知和保存，不包含后继或调度策略。"""
from __future__ import annotations

import asyncio
import threading
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import TYPE_CHECKING, Any
from uuid import UUID

from agent.arrange.auto_node.node_state import NodeRecord
from agent.arrange.base import Arrangement
from agent.nodes.nodes import Node, NodeOutcome, NodeResult
from agent.nodes.registry import NodeDefinition, NodeRegistry
from container.types import DirectoryMount
from events.bus import EventBus
from events.envelope import Event, Verdict
from llm.llm import LLMClient
from llm.pool import pool_for
from llm.tools.registry import ToolRegistry

if TYPE_CHECKING:
    from task_mgr.task import Task


class _NodeRuntime(Arrangement):
    """两种内置策略只共享执行设施，不互相继承决策或数据视图。"""

    def __init__(self, llm: LLMClient, first_node: type[Node], max_concurrent: int = 4, *,
                 tools: ToolRegistry | None = None, registry: NodeRegistry | None = None,
                 bus: EventBus | None = None):
        super().__init__(llm, first_node, max_concurrent, tools=tools)
        self.node_registry = registry if registry is not None else NodeRegistry()
        try:
            if self.node_registry.get(first_node.__name__) is not first_node:
                raise ValueError("首节点与注册定义不一致")
        except KeyError:
            self.node_registry.register(
                NodeDefinition(first_node.__name__, first_node, Path("<first_node>"), ""),
            )
        self.records: dict[uuid.UUID, NodeRecord] = {}
        self.task_id: uuid.UUID | None = None
        self.signal_lock = threading.RLock()
        self.bus = bus
        self.initial_inputs: Any = None
        self.save_callback: Callable[[], None] | None = None
        self.save_errors: list[str] = []
        self.mount: Any = None
        self.skill_registry: Any = None
        self.gate_manager: Any = None
        self.compressor: Any = None
        self.context_limit: int | None = None
        self.counter: Any = None
        self._skill_mounts: dict[uuid.UUID, tuple[DirectoryMount, ...]] = {}

    def bind_task(self, task: Task) -> None:
        super().bind_task(task)
        for record in self.records.values():
            record.bind_directory(self.records, self.nodes)
        if self.bus is not None:
            self.bus.bind_nodes(task)

    def _new_record(self, node_cls: type, inputs: Any) -> NodeRecord:
        name = node_cls.__name__
        try:
            definition = self.node_registry.definition(name)
            if definition.node_cls is not node_cls:
                raise ValueError(f"节点 {name!r} 与注册定义不一致")
        except KeyError:
            definition = NodeDefinition(name, node_cls, Path(f"<{name}>"), "")
            self.node_registry.register(definition)
        node_id = uuid.uuid4()
        record = NodeRecord(node_id, node_cls, inputs)
        record.bind_directory(self.records, self.nodes)
        record.source_path = str(definition.source_path)
        record.source_hash = definition.source_hash
        return record

    def _prepare_node(self, node_cls: type, node_id: UUID, bind: Callable[[Node], None]) -> Node:
        try:
            node = node_cls(shared_tools=self.tools)
        except TypeError:
            node = node_cls()
            node.shared_tools = self.tools
        node.node_id = node_id
        node.llm = self.llm
        node.task = self.task
        bind(node)
        node.bus = self.bus
        node.skill_registry = self.skill_registry
        node.gate_manager = self.gate_manager
        node.compressor = self.compressor
        self._update_node_skill_mounts(node)
        node.context_limit = self.context_limit
        node.counter = self.counter
        mount = getattr(self, "mount", None)
        if mount is not None:
            mount.apply(node, node.role)
        node._compression.policy()
        return node

    @staticmethod
    def _deliver_inputs(record: NodeRecord, node: Any) -> Any:
        """只投递尚未消费的记录输入；恢复或重复唤醒时不重复追加。"""
        cursor = getattr(node, "cursor", None)
        if cursor is not None and getattr(cursor, "inputs_delivered", False):
            return None
        return record.inputs

    async def _run_node(self, record: NodeRecord, node: Node) -> NodeResult:
        return await node.run(self._deliver_inputs(record, node))

    async def _execute_node(self, record: NodeRecord, node: Node) -> NodeResult:
        """业务结果先落盘。交接完成前仍为 RUNNING，事件和 Join 看不到半成品。"""
        try:
            if record.pending_outcome is None:
                result = node.check_result(await self._run_node(record, node))
                with self.signal_lock:
                    if result.outcome is NodeOutcome.FINISHED:
                        record.result = result.content
                        if (signal := record.external) is not None:
                            record.external = {"kind": signal["kind"], "phase": "consumed"}
                    elif result.outcome is NodeOutcome.LIMITED:
                        record.limit_proposal = result.content
                    else:
                        return result
                    record.pending_outcome = result.outcome.value
                self._save()
            else:
                outcome = NodeOutcome(record.pending_outcome)
                content = record.result if outcome is NodeOutcome.FINISHED else record.limit_proposal
                result = NodeResult(outcome, content)
            if record.completion_summary is None:
                record.completion_summary = await pool_for(self.llm).run(node.summarize, result)
            return result
        except asyncio.CancelledError:
            raise
        except Exception as error:
            return NodeResult(NodeOutcome.ABORTED, reason=str(error))

    def _update_node_skill_mounts(self, node: Any) -> None:
        registry = self.skill_registry
        if registry is None or self.task is None:
            return
        try:
            skills = registry.resolve(getattr(node, "skills", []), getattr(getattr(node, "role", None), "skills", []))
            mounts = registry.mounts_for(skills)
        except Exception as error:
            self.save_errors.append(f"技能挂载失败: {error}")
            return
        self._skill_mounts[node.node_id] = tuple(mounts)
        self._apply_skill_mounts()

    def _apply_skill_mounts(self) -> None:
        merged: dict[str, DirectoryMount] = {}
        for mounts in self._skill_mounts.values():
            for mount in mounts:
                existing = merged.get(mount.target)
                if existing is not None and existing.source != mount.source:
                    # 仅供宿主静态调用。节点工具总是绑定自己本轮的版本。
                    registry = self.skill_registry
                    if registry is not None and registry.runtime is not None:
                        current = registry.get(mount.target.rsplit("/", 1)[-1])
                        merged[mount.target] = registry.mounts_for((current,))[0]
                        continue
                    raise ValueError(f"技能挂载路径冲突: {mount.target}")
                merged[mount.target] = mount
        if self.task is not None:
            self.task.container.set_skill_mounts(tuple(sorted(merged.values(), key=lambda item: item.target)))

    def _save(self) -> None:
        if self.save_callback is None:
            return
        try:
            self.save_callback()
        except Exception as error:
            self.save_errors.append(str(error))

    def _emit(self, event_type: Any, data: dict[str, Any], node_id: uuid.UUID | None = None) -> Verdict:
        if self.bus is None or self.task_id is None:
            return Verdict.CONTINUE
        return self.bus.publish(Event(event_type, data, task_id=self.task_id, node_id=node_id))
