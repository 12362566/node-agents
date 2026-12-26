"""单根树调度。模型只决定动作；就绪、权限和生命周期由运行时维护。"""
from __future__ import annotations

import asyncio
from copy import deepcopy
from typing import Any
from uuid import UUID

from agent.arrange.auto_node.node_state import NodeRecord, NodeState
from agent.arrange.runtime import _NodeRuntime
from agent.arrange.tree.checkpoint import export_tree, validate_tree
from agent.arrange.tree.policy import RESERVED, TreePolicy, selected_result
from agent.arrange.tree.state import Branch, NodeMode, TreeRoot, register_root
from agent.arrange.tree.trigger import TRIGGER_KINDS, TreeTrigger
from agent.nodes.nodes import TOPIC_WAIT, Node, NodeOutcome, NodeResult
from agent.nodes.registry import NodeRegistry
from container.agent.client import NodeRef
from events.bus import EventBus
from events.contracts import EventTypes
from events.envelope import Verdict
from llm.llm import LLMClient
from llm.tools.registry import ToolRegistry
from task_mgr.checkpoint import CheckpointValue, _validate_checkpoint_value
from task_mgr.status import TaskStatus


class TreeArrange(_NodeRuntime):
    """每次只调度就绪节点；没有活跃调用时返回，等待 Agent 再驱动。"""

    def __init__(self, llm: LLMClient, first_node: type[Node], max_concurrent: int = 4, *,
                 tools: ToolRegistry | None = None, registry: NodeRegistry | None = None,
                 bus: EventBus | None = None):
        super().__init__(llm, first_node, max_concurrent, tools=tools, registry=registry, bus=bus)
        if max_concurrent < 1 or issubclass(first_node, TreeRoot):
            raise ValueError("必须提供业务节点和正并发数")
        if tools is not None and not RESERVED.isdisjoint(tools.names()):
            raise ValueError("公共工具占用编排保留名")
        register_root(self.node_registry)
        self.root_id: UUID | None = None
        self.branches: dict[UUID, Branch] = {}
        self._triggers: dict[UUID, TreeTrigger] = {}
        self.consumed_trigger_ids: set[UUID] = set()
        self.ready: dict[UUID, None] = {}
        self._tasks: dict[UUID, asyncio.Task[NodeResult]] = {}
        self._wakeup: asyncio.Future[None] | None = None
        self._paused = False
        # 任务级暂停尚未在节点安全点落定；提前 resume 不能把它误判为人工暂停。
        self._pausing: set[UUID] = set()
        self.stopped = False

    def create(self, cls: type[Node], inputs: Any, branch: Branch, sources: tuple[UUID, ...] = ()) -> UUID:
        """兼容原有的 UUID 返回值。需要节点摘要时使用 create_node。"""
        return self.create_node(cls, inputs, branch, sources).id

    def create_node(self, cls: type[Node], inputs: Any, branch: Branch, sources: tuple[UUID, ...] = ()) -> NodeRef:
        if branch.parent is None and (self.records or cls is not TreeRoot or branch.mode is not NodeMode.MANAGER):
            raise ValueError("只能创建一个内置管理根")
        record = self._new_record(cls, inputs)
        key = record.node_id
        record.create_parent = branch.parent
        record.join_sources = sources
        node = self._prepare_node(cls, key, lambda n: TreePolicy(self, n, branch).bind())
        self.branches[key] = branch
        self.nodes[key] = node
        self.records[key] = record
        if branch.parent is None:
            self.root_id = key
        else:
            self.branches[branch.parent].children.append(key)
        self._enqueue(key)
        return record.ref

    def describe(self, key: UUID) -> dict[str, Any]:
        branch = self.branches[key]
        view = self.records[key].for_model()
        view.update(self.records[key].ref.to_dict())
        view["mode"] = branch.mode.value
        if branch.partial:
            view["status"] = "partial"
        elif branch.held:
            view["status"] = "paused"
        elif branch.waiting:
            view["status"] = "waiting"
        view["rounds_used"] = self.nodes[key].cursor.model_round
        return view

    def settled(self, key: UUID) -> bool:
        return all(not self.records[c].active for c in self.branches[key].children)

    def is_done(self) -> bool:
        return self.root_id is not None and self.records[self.root_id].finished

    def export_state(self) -> dict[str, Any]:
        return export_tree(self)

    def restore_state(self, state: dict[str, Any]) -> None:
        validate_tree(self, state)
        self._paused = self.task is not None and self.task.status is TaskStatus.PAUSED

    def has_queued_work(self) -> bool:
        return bool(self.ready) and not (self._paused or self.stopped)

    def _notify(self) -> None:
        future = self._wakeup
        if future is not None and not future.done():
            future.get_loop().call_soon_threadsafe(lambda: None if future.done() else future.set_result(None))

    def _enqueue(self, key: UUID) -> None:
        self.ready[key] = None
        self._notify()

    def post(self, key: UUID, kind: str, sender: UUID | None, data: Any = None) -> None:
        """调用者持有 signal_lock。先入箱再判定，防止等待注册期间丢失通知。"""
        if not self.records[key].active:
            return
        branch = self.branches[key]
        branch.post(kind, sender, data)
        self._wake_if_ready(key)

    def _wake_if_ready(self, key: UUID) -> None:
        b = self.branches[key]
        if not b.waiting or b.held or self.records[key].state is not NodeState.PAUSED:
            return
        if b.waiting == "topic":
            box = self.nodes[key].mailbox
            if not box or not box.inbox:
                return
        elif not b.satisfied(self.settled(key)):
            return
        b.waiting = None
        self._enqueue(key)

    def _report(self, key: UUID, event: str) -> None:
        parent = self.branches[key].parent
        if parent is not None:
            self.post(parent, "child." + event, key)

    def _trigger_live(self, trigger: TreeTrigger) -> bool:
        # 已选定交付或进入最终交接后，节点不再有机会读取消息。
        if self.stopped:
            return False
        for key in (trigger.creator_id, trigger.target_id):
            record = self.records.get(key)
            if not record or not record.active or record.pending_outcome == "finished" or self.branches[key].selected:
                return False
        return True

    def register_trigger(self, address: UUID, creator: UUID, target: UUID, mode: str) -> TreeTrigger:
        """创建工具和恢复共用校验；运行时调用者持有 signal_lock。"""
        if creator not in self.records or target not in self.records:
            raise ValueError("触发器引用了本树以外的节点")
        trigger = TreeTrigger(address, self.records[creator].ref, self.records[target].ref, mode)
        if trigger.creator_id not in (self.root_id, trigger.target_id):
            raise ValueError("只有根节点能为其他节点创建触发器")
        if not isinstance(trigger.mode, str) or trigger.mode not in TRIGGER_KINDS or not self._trigger_live(trigger):
            raise ValueError("触发器模式无效或节点已不能接收消息")
        if (trigger.trigger_id in self.records or trigger.trigger_id in self._triggers
                or trigger.trigger_id in self.consumed_trigger_ids):
            raise ValueError("触发器标识冲突")
        self._triggers[trigger.trigger_id] = trigger
        return trigger

    def pending_triggers(self) -> tuple[TreeTrigger, ...]:
        with self.signal_lock:
            return tuple(TreeTrigger(t.id, self.records[t.creator_id].ref, self.records[t.target_id].ref, t.mode)
                         for t in self._triggers.values() if self._trigger_live(t))

    def accept_signal(self, node_id: UUID, kind: str, value: CheckpointValue) -> None:
        _validate_checkpoint_value(value, path="signal")
        # 先拒绝自定义对象；载荷也可能被调用方并发修改，入箱前核对真正持有的副本。
        if isinstance(value, (list, tuple, dict)):
            value = deepcopy(value)
            _validate_checkpoint_value(value, path="signal")
        with self.signal_lock:
            trigger = self._triggers.get(node_id)
            if trigger is not None:
                if kind != "trigger" or not self._trigger_live(trigger):
                    raise ValueError("无效的信号或触发器已失效")
                data = {"trigger_id": str(node_id), "payload": value}
                self.post(trigger.target_id, TRIGGER_KINDS[trigger.mode], trigger.creator_id, data)
                del self._triggers[node_id]
                self.consumed_trigger_ids.add(node_id)
                return
            if (node_id not in self.branches or not self.records[node_id].active or self.stopped
                    or kind not in ("trigger", "goal") or (kind == "goal" and value is not True)):
                raise ValueError("无效的外部信号或目标节点")
            self.post(node_id, "external." + kind, None, value)

    def wake_node(self, node_id: UUID) -> None:
        with self.signal_lock:
            if node_id not in self.branches or not self.branches[node_id].held:
                raise ValueError("节点没有被暂停")
            self.control(node_id, "resume", "", None)

    def control(self, key: UUID, action: str, message: str, rounds: int | None) -> None:
        record, b = self.records[key], self.branches[key]
        if not record.active or record.pending_outcome or (b.selected and action not in ("resume", "terminate")):
            raise ValueError("节点已结算或正在交接")
        if rounds is not None and (action != "resume" or record.state is not NodeState.LIMITED):
            raise ValueError("只能为到限节点续租")
        if action in ("message", "update_goal", "request_report"):
            self.post(key, "parent." + action, b.parent, message)
        elif action == "pause":
            if b.held or record.state is NodeState.LIMITED:
                raise ValueError("节点已暂停或到限")
            b.held = True
            self.ready.pop(key, None)
            if record.state is NodeState.RUNNING:
                self.nodes[key].pause()
            else:
                self._report(key, "paused")
        elif action == "resume":
            if record.state is NodeState.LIMITED:
                if type(rounds) is not int or rounds <= 0:
                    raise ValueError("到限节点需要正整数续租轮次")
                self.nodes[key].extend_rounds(rounds)
                record.limit_proposal = record.completion_summary = None
            elif not b.held or record.state is NodeState.RUNNING:
                raise ValueError("节点尚未到达暂停点")
            b.held = False
            b.waiting = None
            self._enqueue(key)
        elif action in ("finish_early", "terminate"):
            self._abort(key, message or action, partial=action == "finish_early")
        else:
            raise ValueError("未知控制指令")

    async def _run_node(self, record: NodeRecord, node: Node) -> NodeResult:
        key = record.node_id
        b = self.branches[key]
        if not b.selected:
            result = await super()._run_node(record, node)
            # 调度器收集结果前其他节点也可能保存，先让暂停原因对快照可见。
            if result.outcome is NodeOutcome.PAUSED:
                with self.signal_lock:
                    if record.active and result.reason == "tool_gate":
                        b.held = True
                    elif record.active and result is TOPIC_WAIT:
                        b.waiting = "topic"
            if result.outcome is NodeOutcome.ABORTED or (
                    result.outcome is NodeOutcome.PAUSED and result.reason != "arrangement_yield"):
                return result
            if not b.selected:
                if result.outcome is NodeOutcome.FINISHED:
                    if b.mode is NodeMode.MANAGER:
                        return NodeResult(NodeOutcome.ABORTED, reason="管理者必须用 tree_finish 选择子交付")
                    if not self.settled(key):
                        return NodeResult(NodeOutcome.ABORTED, reason="不能遗留未结算的子节点")
                return result
        return NodeResult(NodeOutcome.FINISHED, selected_result(self, b.selected))

    def _release(self, key: UUID, event: str) -> None:
        b = self.branches[key]
        for trigger_id, trigger in list(self._triggers.items()):
            if key in (trigger.creator_id, trigger.target_id):
                del self._triggers[trigger_id]
        b.held = False
        b.waiting = None
        self.ready.pop(key, None)
        self.nodes[key].close()
        self._skill_mounts.pop(key, None)
        self._apply_skill_mounts()
        self._report(key, event)

    def _publish_finished(self, key: UUID) -> None:
        self._emit(EventTypes.NODE_FINISHED, {"task_id": self.task_id, "node_id": key,
                                             "status": self.records[key].state.value}, key)

    def _abort(self, key: UUID, reason: str, *, partial: bool = False, failed: bool = False) -> None:
        """终止整个分支；祖先并未获得后代的地址。未确认工具按未知处理。"""
        stack = [key]
        ended = []
        while stack:
            current = stack.pop()
            record, node, b = self.records[current], self.nodes[current], self.branches[current]
            if not record.active:
                continue
            stack.extend(b.children)
            node.terminate()
            node.mark_pending_unknown()
            running = self._tasks.get(current)
            if running is not None and not running.done():
                running.cancel()
            b.partial = partial and current == key
            record.result = ({"partial": True, "progress": b.progress, "summary": node.summary,
                              "proposal": record.limit_proposal} if b.partial else None)
            record.pending_outcome = None
            record.abort_reason = reason if current == key else "上级分支终止"
            record.transition(NodeState.ABORTED)
            event = "failed" if current == key and failed else "terminated"
            self._release(current, "partial" if b.partial else event)
            ended.append(current)
        # 根结束与任务终态须一同可见，包括空闲时同步执行的显式终止。
        if (key == self.root_id and self.task is not None
                and self.task.status in (TaskStatus.RUNNING, TaskStatus.PAUSED)):
            self.task.transition(TaskStatus.TERMINATED)
        # 同步订阅方可以在首个结束事件中保存，不能让它看到只清理了一半的分支。
        for current in ended:
            self._publish_finished(current)

    def _start(self, key: UUID) -> None:
        record, node = self.records[key], self.nodes[key]
        record.transition(NodeState.RUNNING)
        node.resume()
        if record.pending_outcome is None:
            verdict = self._emit(EventTypes.NODE_STARTED, {"task_id": self.task_id, "node_id": key}, key)
            if self.stopped or not record.active:
                return
            if verdict is Verdict.ABORT:
                self._abort(key, "节点启动事件终止", failed=True)
                return
            if verdict is Verdict.PAUSE or self._paused:
                self.branches[key].held = verdict is Verdict.PAUSE
                self._settle(key, NodeResult(NodeOutcome.PAUSED))
                return
            self._report(key, "started")
        self._tasks[key] = asyncio.create_task(self._execute_node(record, node))

    def _settle(self, key: UUID, result: NodeResult) -> None:
        task_pause = self._paused or key in self._pausing
        self._pausing.discard(key)
        record, branch = self.records[key], self.branches[key]
        if not record.active:
            return
        info = {"task_id": self.task_id, "node_id": key}
        if result.outcome is NodeOutcome.PAUSED:
            record.transition(NodeState.PAUSED)
            if result.reason != "arrangement_yield" and branch.waiting != "topic" and not task_pause:
                branch.held = True
            if branch.held:
                self._report(key, "paused")
            elif branch.waiting:
                self._wake_if_ready(key)
            else:
                self._enqueue(key)
            self._emit(EventTypes.NODE_PAUSED, info, key)
        elif result.outcome is NodeOutcome.LIMITED:
            record.pending_outcome = None
            record.transition(NodeState.LIMITED)
            self._report(key, "limited")
            self._emit(EventTypes.NODE_LIMITED, info, key)
        elif result.outcome is NodeOutcome.FINISHED:
            record.pending_outcome = None
            record.transition(NodeState.FINISHED)
            self._release(key, "finished")
            self._publish_finished(key)
        else:
            self._abort(key, result.reason or "节点失败", failed=True)

    def _collect(self) -> bool:
        changed = False
        for key, running in list(self._tasks.items()):
            if not running.done():
                continue
            del self._tasks[key]
            changed = True
            if running.cancelled():
                self.nodes[key].mark_pending_unknown(inflight_only=True)
                paused = self._paused or key in self._pausing
                result = NodeResult(NodeOutcome.PAUSED if paused else NodeOutcome.ABORTED)
            else:
                result = running.result()
            self._settle(key, result)
        return changed

    async def run(self, task_id: UUID) -> Any:
        if self.task is None or self.task.task_id != task_id:
            raise RuntimeError("编排未绑定当前任务")
        self.task_id = task_id
        with self.signal_lock:
            if not self.records and not self.stopped:
                self.create(TreeRoot, {"input": deepcopy(self.initial_inputs)}, Branch(None, NodeMode.MANAGER))
        try:
            while True:
                with self.signal_lock:
                    if self.stopped and self.root_id is not None:
                        self._abort(self.root_id, "任务终止")
                    changed = self._collect()
                    while self.has_queued_work() and len(self._tasks) < self.max_concurrent:
                        key = next(iter(self.ready))
                        del self.ready[key]
                        self._start(key)
                    if not self._tasks:
                        break
                    # 先注册等待，再释放锁。外部线程投信也不会错过这次唤醒。
                    wakeup = asyncio.get_running_loop().create_future()
                    self._wakeup = wakeup
                    pending = [*self._tasks.values(), wakeup]
                if changed:
                    self._save()
                await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
                with self.signal_lock:
                    self._wakeup = None
                    wakeup.cancel()
        finally:
            self._wakeup = None
            if self._tasks:
                for running in self._tasks.values():
                    running.cancel()
                await asyncio.gather(*self._tasks.values(), return_exceptions=True)
                with self.signal_lock:
                    self._paused = True
                    self._collect()
        self._save()
        return self.records[self.root_id].result if self.root_id is not None else None

    def pause(self, *, immediate: bool = False) -> None:
        with self.signal_lock:
            self._paused = True
            for key, running in self._tasks.items():
                self._pausing.add(key)
                self.nodes[key].pause(immediate=immediate)
                if immediate:
                    running.get_loop().call_soon_threadsafe(running.cancel)
            self._notify()

    def resume(self) -> None:
        with self.signal_lock:
            if self.stopped or (self.task and self.task.status in (TaskStatus.COMPLETED, TaskStatus.TERMINATED)):
                raise ValueError("已结束任务不能恢复")
            self._paused = False
            self._notify()

    def terminate(self) -> None:
        with self.signal_lock:
            self.stopped = True
            for key, running in self._tasks.items():
                self.nodes[key].terminate()
                running.get_loop().call_soon_threadsafe(running.cancel)
            if not self._tasks and self.root_id is not None and self.records[self.root_id].active:
                self._abort(self.root_id, "任务终止")
            self._notify()

    def force_stop(self) -> None:
        self.terminate()
