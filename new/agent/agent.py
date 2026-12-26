"""Agent 入口骨架：一个对象管理一个任务，只接收依赖，不启动运行时。"""
from __future__ import annotations

import asyncio
import threading
import uuid
from collections.abc import Callable, Sequence
from dataclasses import replace
from datetime import datetime
from pathlib import Path
from typing import Any

from agent.arrange.auto_node.node_state import NodeRecord
from agent.arrange.gate_conditions import GateManager, GateRegistry
from agent.arrange.gates import GateCondition, GateSource, SourceKind
from agent.arrange.auto_node.gate_loader import GateLoader
from agent.context.compression.compressor import Compressor, TokenCounter
from agent.nodes.contract import require_contract
from agent.nodes.loader import NodeLoader
from agent.resources import AgentResources
from agent.role.loader import RoleLoader
from agent.role.registry import RoleRegistry
from agent.skills.runtime import SkillRuntime
from agent.skills.registry import SkillRegistry
from agent.context.summary.summarizer import Summarizer
from agent.nodes.registry import NodeDefinition, NodeRegistry
from agent.plugin.mount import Mount, has_host_methods, requires_server
from agent.plugin.registry import PluginRegistry
from agent.plugin.topics import TopicBus
from agent.plugin.types import Plugin
from container.agent.server.caller_check import CallerCheck
from container.agent.server.task_server import TaskServer
from container.container import Container
from container.types import ContainerConfig
from task_mgr.checkpoint import CheckpointValue, CheckpointVerifier
from task_mgr.status import TaskStatus

from agent.arrange.auto_node.main import AutoNode
from agent.arrange.base import Arrangement
from agent.arrange.tree import TreeArrange, TreeTrigger
from agent.arrange.tree.checkpoint import check_header, prepare_tree
from agent.arrange.tree.state import register_root
from agent.nodes.nodes import Node
from config import Config
from events.bus import EventBus, validate_event_types
from events.contracts import EventTypes
from events.envelope import Event, EventType, Verdict, merge_verdicts
from llm.llm import LLMClient, task_event_bus
from llm.pool import pool_for
from llm.tools.registry import ToolRegistry
from task_mgr.store import TaskStore
from task_mgr.task import Task

ExternalHandler = Callable[[EventType, Any], Verdict | None]

#: Agent 为这些任务级事件生成 GateSource；门控意见在任务控制边界统一执行。
TASK_GATE_EVENTS: tuple[EventType, ...] = (EventTypes.TASK_STARTED, EventTypes.TASK_FINISHED)


class Agent:
    """创建、运行、暂停、恢复和停止的入口，方法仍是待实现合同。"""

    def __init__(self, *, llm: LLMClient, tools: ToolRegistry, first_node: type[Node],
                 save_dir: str | Path, arrange: type[Arrangement] = AutoNode,
                 config: Config | None = None, bus: EventBus | None = None,
                 plugins: Sequence[type[Plugin]] = (),
                 gates: Sequence[GateCondition] = (),
                 tokenizer: Callable[[str], int] | None = None,
                 resources: AgentResources | None = None,
                 container_config: ContainerConfig | None = None):
        self.llm = llm
        self.tools = tools
        self.first_node = first_node
        self.save_dir = Path(save_dir)
        self.arrange_class = arrange
        self.config = config if config is not None else Config()
        self.bus = bus if bus is not None else EventBus()
        self.task: Task | None = None
        self.arrangement: Arrangement | None = None
        self.plugins = list(plugins)
        self.gates = list(gates)
        self.resources = resources
        self._resources_loaded = False
        self.gate_registry = GateRegistry()
        for gate in self.gates:
            self.gate_registry.register(gate)
        self.gate_manager = GateManager(self.gate_registry, self.bus)
        self.plugin_registry = PluginRegistry()
        for plugin_cls in self.plugins:
            self.plugin_registry.register(plugin_cls)
        self.node_registry: NodeRegistry | None = None
        self.role_registry: RoleRegistry | None = None
        self.skill_registry: SkillRegistry | None = None
        self.skill_runtime: SkillRuntime | None = None
        self.load_errors: list[str] = []
        self.tokenizer = tokenizer
        self.counter: TokenCounter | None = None
        self.compressor: Compressor | None = None
        self.container_config = container_config
        self.server: TaskServer | None = None
        self.mount: Mount | None = None
        self._runner_thread: threading.Thread | None = None
        self._runner_task: asyncio.Task[Task] | None = None
        self._runner_error: BaseException | None = None
        self._runner_lock = threading.RLock()
        self._running = False

    def _make_arrangement(self, task: Task) -> Arrangement:
        """首次启动和读档走同一条装配路径，第三方编排保留原构造签名。"""
        cls = self.arrange_class
        limit = self.config.arrange.max_concurrent
        if isinstance(cls, type) and issubclass(cls, (AutoNode, TreeArrange)):
            arrangement = cls(self.llm, self.first_node, limit, tools=self.tools,
                              bus=self.bus, registry=self.node_registry)
        else:
            arrangement = cls(self.llm, self.first_node, limit, tools=self.tools)
        arrangement.bind_task(task)
        if isinstance(arrangement, (AutoNode, TreeArrange)):
            arrangement.signal_lock = self._runner_lock
        if isinstance(arrangement, AutoNode):
            arrangement.board.lock = self._runner_lock
        return arrangement

    def initialize(self) -> None:
        """装配任务与编排；目录加载由调用方显式完成。"""
        pool_for(self.llm, self.config.llm.max_concurrent)
        if self.task is None:
            require_contract(self.first_node)
            task_id = uuid.uuid4()
            container = Container(str(task_id), self.container_config) if self.container_config is not None else None
            self.task = Task(task_id, save_dir=self.save_dir, container=container)
        self.task.agent = self
        self._load_resources()
        if self.arrangement is None:
            self.arrangement = self._make_arrangement(self.task)
        # 运行期依赖不随「本次是否新建编排」决定：从存档重建的实例同样要接线。
        setattr(self.arrangement, "save_callback", self.save)
        setattr(self.arrangement, "gate_manager", self.gate_manager)
        if self.counter is None:
            if self.config.compression.count_mode == "exact" and self.tokenizer is None:
                raise ValueError("exact 计量模式需要提供 tokenizer")
            self.counter = TokenCounter(self.config.compression.count_mode, tokenizer=self.tokenizer)
        if self.compressor is None:
            self.compressor = Compressor(Summarizer(self.llm), self.counter, self.config.compression, self.bus)
        setattr(self.arrangement, "compressor", self.compressor)
        setattr(self.arrangement, "context_limit", self.config.llm.max_tokens)
        setattr(self.arrangement, "counter", self.counter)
        setattr(self.arrangement, "skill_registry", self.skill_registry)
        start_container = self.container_config is not None and not self.task.container.started
        try:
            if start_container:
                if any(requires_server(cls) for cls in self.plugins):
                    self.server = TaskServer(str(self.task.task_id), CallerCheck(set(), None))
                    self.task.container.start(
                        self.server.location,
                        caller_check=self.server.caller_check,
                        server_socket=self.server.socket_path,
                    )
                    self.server.start()
                else:
                    self.task.container.start("")
            if self.mount is None and self.plugins and (
                self.container_config is not None or any(has_host_methods(cls) for cls in self.plugins)
            ):
                self.mount = Mount(self.server, self.plugin_registry, bus=self.bus, task_id=self.task.task_id)
                setattr(self.arrangement, "mount", self.mount)
        except Exception:
            self._discard_startup_runtime()
            raise
        if start_container:
            self._emit(EventTypes.CONTAINER_STARTED, {"task_id": self.task.task_id})

    def _discard_startup_runtime(self) -> None:
        """启动中途失败时回收已经创建的服务端、挂载与容器，不留引用或套接字。"""
        if self.mount is not None:
            try:
                self.mount.unmount_all()
            except Exception:
                pass
            self.mount = None
        if self.server is not None:
            try:
                self.server.close()
            except Exception:
                pass
            self.server = None
        if self.task is not None and self.task.container.started:
            self.task.container.stop()
        if self.arrangement is not None:
            setattr(self.arrangement, "mount", None)

    def _load_resources(self) -> None:
        if self.resources is None or self._resources_loaded:
            return
        if self.node_registry is None:
            self.node_registry = NodeRegistry()
            self.node_registry.register(NodeDefinition(self.first_node.__name__, self.first_node, Path("<first_node>"), ""))
            for node_cls in self.resources.node_classes or ():
                if node_cls.__name__ not in self.node_registry.names():
                    self.node_registry.register(NodeDefinition(node_cls.__name__, node_cls, Path("<node_classes>"), ""))
            if self.resources.nodes_dir is not None:
                loader = NodeLoader(self.node_registry, self.resources.nodes_dir)
                loader.load_all()
                self.load_errors.extend(f"{failure.path}: {failure.reason}" for failure in loader.errors)
        if self.role_registry is None:
            self.role_registry = RoleRegistry(self.plugin_registry.is_registered)
            if self.resources.roles_dir is not None:
                loader = RoleLoader(self.role_registry, self.resources.roles_dir)
                loader.load_all()
                self.load_errors.extend(f"{path}: {reason}" for path, reason in loader.errors)
        if self.resources.gates_dir is not None:
            loader = GateLoader(self.gate_registry, self.resources.gates_dir)
            loader.load_all()
            self.load_errors.extend(f"{path}: {reason}" for path, reason in loader.errors)
        if self.skill_registry is None:
            self.skill_registry = SkillRegistry()
        if self.resources.system_skills_dir is not None or self.resources.user_skills_dir is not None:
            if self.task is None:
                raise RuntimeError("任务没有初始化")
            self.skill_runtime = SkillRuntime(
                self.skill_registry, self.save_dir / ".skill-versions" / str(self.task.task_id),
                system=self.resources.system_skills_dir, user=self.resources.user_skills_dir,
            )
            self.skill_runtime.refresh()
            self.load_errors.extend(f"{path}: {reason}" for path, reason in self.skill_runtime.errors.items())
        self._resources_loaded = True

    def run(self, inputs: Any = None) -> Task:
        """后台启动任务并立即返回；async_run 等待任务结束或暂停。"""
        self.initialize()
        if self.task is None:
            raise RuntimeError("任务没有初始化")
        with self._runner_lock:
            if self._running:
                raise RuntimeError("任务已经在运行")
            self._launch(inputs)
        return self.task

    def _runner_active(self) -> bool:
        with self._runner_lock:
            return self._running

    def _launch(self, inputs: Any = None, *, detached: bool = False) -> None:
        """调用方持锁预占执行权，不依赖旧线程是否已经退出。"""
        self._running = True
        try:
            try:
                loop = None if detached else asyncio.get_running_loop()
            except RuntimeError:
                loop = None
            if loop is None:
                self._runner_thread = threading.Thread(target=self._run_thread, args=(inputs,), daemon=True)
                self._runner_thread.start()
            else:
                self._runner_task = loop.create_task(self._drive(inputs))
        except BaseException:
            self._running = False
            raise

    def _run_thread(self, inputs: Any) -> None:
        self._runner_error = None
        try:
            asyncio.run(self._drive(inputs))
        except BaseException as error:
            self._runner_error = error

    async def async_run(self, inputs: Any = None) -> Task:
        """异步入口，负责生命周期；不内置审查、证据或具体业务节点。"""
        self.initialize()
        with self._runner_lock:
            if self._running:
                raise RuntimeError("任务已经在运行")
            self._running = True
        return await self._drive(inputs)

    async def _drive(self, inputs: Any) -> Task:
        try:
            while True:
                runtime = self.skill_runtime if self.resources and self.resources.watch_skills else None
                try:
                    if runtime is not None:
                        # 取消等待不会取消线程，必须等启动收尾后再停监听。
                        starting = asyncio.create_task(asyncio.to_thread(runtime.start))
                        try:
                            await asyncio.shield(starting)
                        except asyncio.CancelledError:
                            await starting
                            raise
                    task = await self._run_once(inputs)
                finally:
                    if runtime is not None:
                        runtime.stop()
                # 收尾事件也可能同步投递。复查队列与交还执行权必须不可分割。
                with self._runner_lock:
                    if (task.status is TaskStatus.RUNNING and isinstance(self.arrangement, (AutoNode, TreeArrange))
                            and self.arrangement.has_queued_work()):
                        inputs = None
                        continue
                    self._running = False
                    return task
        except BaseException:
            with self._runner_lock:
                self._running = False
            raise

    async def _run_once(self, inputs: Any) -> Task:
        if self.task is None or self.arrangement is None:
            raise RuntimeError("任务或编排没有初始化")
        self.task.agent = self
        if self.task.status is TaskStatus.CREATED:
            self.task.transition(TaskStatus.RUNNING)
        if inputs is not None:
            setattr(self.arrangement, "initial_inputs", inputs)
        started = self._emit(EventTypes.TASK_STARTED, {"task_id": self.task.task_id})
        if self._apply_task_verdict(started):
            self._stop_runtime_if_terminal()
            return self.task
        with task_event_bus(self.task.task_id, self.bus):
            await self.arrangement.run(self.task.task_id)
        next_status = self.task.status
        if next_status is TaskStatus.RUNNING:
            probe = getattr(self.arrangement, "is_done", None)
            done = bool(probe()) if callable(probe) else True
            if done:
                next_status = TaskStatus.COMPLETED
        self.save()
        finished = self._emit(
            EventTypes.TASK_FINISHED,
            {"task_id": self.task.task_id, "status": next_status.value},
        )
        if (not self._apply_task_verdict(finished) and self.task.status is TaskStatus.RUNNING
                and next_status is TaskStatus.COMPLETED):
            self.task.transition(next_status)
            self.save()
        self._stop_runtime_if_terminal()
        return self.task

    def _gate_source(self, event_type: EventType, data: dict[str, Any]) -> GateSource:
        """为一个任务级事件生成 node_id 为空的判断依据。"""
        if self.task is None:
            raise RuntimeError("任务没有初始化")
        return GateSource(
            kind=SourceKind.EVENT,
            name=event_type,
            task_id=self.task.task_id,
            node_id=None,
            payload=dict(data),
            time=datetime.now().astimezone(),
        )

    def _emit(self, event_type: EventType, data: dict[str, Any]) -> Verdict:
        """发出任务级事件：任务控制事件先评估门控，再发布，最后合并两边的意见。"""
        task_id = self.task.task_id if self.task else None
        gate_verdict = Verdict.CONTINUE
        if task_id is not None and event_type in TASK_GATE_EVENTS:
            gate_verdict = self.gate_manager.evaluate(self._gate_source(event_type, data)).verdict
        bus_verdict = self.bus.publish(Event(event_type, data, task_id=task_id))
        return merge_verdicts((gate_verdict, bus_verdict))

    def _apply_task_verdict(self, verdict: Verdict) -> bool:
        """统一执行任务级意见：PAUSE 暂停整个任务，ABORT 终止整个任务。

        终态不可回退；返回 True 表示任务状态已经因这个意见改变。
        """
        if self.task is None or verdict is Verdict.CONTINUE:
            return False
        if verdict is Verdict.PAUSE:
            if self.task.status is not TaskStatus.RUNNING:
                return False
            if self.arrangement is not None:
                self.arrangement.pause()
            self.task.transition(TaskStatus.PAUSED)
            self.save()
            return True
        if verdict is Verdict.ABORT and self._terminate_task():
            self.save()
            return True
        return False

    def _stop_runtime_if_terminal(self) -> None:
        if self.task is not None and self.task.status in (TaskStatus.COMPLETED, TaskStatus.TERMINATED):
            self._shutdown_runtime()

    def _shutdown_runtime(self) -> None:
        if self.mount is not None:
            try:
                self.mount.unmount_all()
            except Exception:
                pass
        if self.server is not None:
            try:
                self.server.close()
            except Exception:
                pass
        if self.task is not None and self.task.container.started:
            self.task.container.stop()
            self._emit(EventTypes.CONTAINER_STOPPED, {"task_id": self.task.task_id})

    def event(self, type: EventType | Sequence[EventType] | None = None, *,
              priority: int = 0, wait: bool = False) -> Callable[[ExternalHandler], ExternalHandler]:
        """按 EventType 对象订阅一个、多个或全部类型；回调参数为类型对象与 data。

        不接受字符串。只采纳 wait=True 的处理函数返回的 Verdict 对象。
        """
        validate_event_types(type)

        def decorator(handler: ExternalHandler) -> ExternalHandler:
            def adapter(event: Event) -> Verdict | None:
                return handler(event.type, event.data)

            self.bus.subscribe(adapter, type, priority, wait)
            return handler

        return decorator

    def pending_triggers(self) -> tuple[TreeTrigger, ...]:
        """按创建顺序列出树形编排中尚可投递的触发器；其他编排返回空元组。"""
        return self.arrangement.pending_triggers() if isinstance(self.arrangement, TreeArrange) else ()

    def trigger(self, node_id: uuid.UUID | TreeTrigger, payload: CheckpointValue) -> None:
        """向触发器投递一次载荷；树形编排也保留按业务节点 UUID 直接投递的入口。"""
        self._signal(node_id.id if isinstance(node_id, TreeTrigger) else node_id, "trigger", payload)

    def update_goal(self, node_id: uuid.UUID, *, achieved: bool) -> None:
        """确认指定目标已达成，不改变任务的全局目标。"""
        self._signal(node_id, "goal", achieved)

    def _signal(self, node_id: uuid.UUID, kind: str, value: CheckpointValue) -> None:
        if not isinstance(self.arrangement, (AutoNode, TreeArrange)) or self.task is None:
            raise ValueError("当前任务没有等待外部信号的编排")
        self.arrangement.accept_signal(node_id, kind, value)
        with self._runner_lock:
            if not self._running and self.task.status is TaskStatus.RUNNING and self.arrangement.has_queued_work():
                # 投递方的事件循环可能随调用立即退出，不能让它托管续跑任务。
                self._launch(detached=True)

    def pause(self, *, immediate: bool = False) -> None:
        """默认请求安全边界暂停，immediate=True 请求立即暂停。"""
        self.initialize()
        if self.arrangement is None:
            raise RuntimeError("编排没有初始化")
        self.arrangement.pause(immediate=immediate)
        if self.task is not None and self.task.status is TaskStatus.RUNNING:
            self.task.transition(TaskStatus.PAUSED)
        try:
            self.save()
        except Exception as error:
            raise RuntimeError(f"暂停已生效，但保存失败: {error}") from error

    def resume(self) -> Task:
        """清除暂停并从暂停处继续，返回任务对象。"""
        self.initialize()
        if self.arrangement is None:
            raise RuntimeError("编排没有初始化")
        if self.task is None:
            raise RuntimeError("任务没有初始化")
        with self._runner_lock:
            self.arrangement.resume()
            if self.task.status is TaskStatus.PAUSED:
                self.task.transition(TaskStatus.RUNNING)
            if not self._running:
                self._launch()
        return self.task

    def resume_node(self, node_id: Any) -> None:
        """只唤醒指定暂停节点；任务级暂停时不解除。"""
        self.initialize()
        if self.task is None or self.arrangement is None:
            raise RuntimeError("任务或编排没有初始化")
        if self.task.status is TaskStatus.PAUSED:
            raise RuntimeError("任务处于暂停，不能单独恢复节点")
        wake = getattr(self.arrangement, "wake_node", None)
        if not callable(wake):
            raise RuntimeError("编排不支持唤醒节点")
        wake(node_id)
        with self._runner_lock:
            if not self._running:
                self._launch()

    def _terminate_task(self, *, force: bool = False) -> bool:
        """编排可在同步结束通知前结算任务，调用方只补齐尚未发生的转换。"""
        with self._runner_lock:
            task = self.task
            if task is None or task.status not in (TaskStatus.CREATED, TaskStatus.RUNNING, TaskStatus.PAUSED):
                return False
            if self.arrangement is not None:
                if force:
                    self.arrangement.force_stop()
                else:
                    self.arrangement.terminate()
            if task.status is not TaskStatus.TERMINATED:
                task.transition(TaskStatus.TERMINATED)
            return True

    def terminate(self) -> None:
        """请求有序终止。"""
        self.initialize()
        if self._terminate_task():
            self._shutdown_runtime()

    def force_stop(self) -> None:
        """强行停止任务，不宣称外部效果已回滚。"""
        self.initialize()
        if self._terminate_task(force=True):
            self._shutdown_runtime()

    def save(self) -> Path:
        """节点结束时自动保存，也允许调用方显式请求保存。"""
        if self.task is None:
            raise RuntimeError("任务还没有创建")
        export = getattr(self.arrangement, "export_state", None) if self.arrangement is not None else None
        # 收信和交付使用同一把锁；文件写入不阻塞信号。
        with self._runner_lock:
            state = export() if callable(export) else {}
            checkpoint = replace(self.task.checkpoint(), arrange_state=state)
        return TaskStore(self.save_dir).save_checkpoint(checkpoint)
    @classmethod
    def from_file(cls, path: str | Path, *, llm: LLMClient, tools: ToolRegistry,
                  first_node: type[Node], save_dir: str | Path, arrange: type[Arrangement] = AutoNode,
                  config: Config | None = None, bus: EventBus | None = None,
                  resources: AgentResources | None = None,
                  tokenizer: Callable[[str], int] | None = None,
                  plugins: Sequence[type[Plugin]] = (),
                  gates: Sequence[GateCondition] = (),
                  container_config: ContainerConfig | None = None) -> Agent:
        """读取可信检查点并验证节点 hash，重新注入依赖；不重放已完成调用。"""
        bus = bus if bus is not None else EventBus()
        config = config if config is not None else Config()
        checkpoint = TaskStore(save_dir).load(path)
        tree_mode = isinstance(arrange, type) and issubclass(arrange, TreeArrange)
        auto_mode = isinstance(arrange, type) and issubclass(arrange, AutoNode)
        state = checkpoint.arrange_state
        if tree_mode:
            check_header(state, first_node)
        elif state.get("mode") == "tree" or (auto_mode and ("mode" in state or "branches" in state)):
            # 老 AutoNode 存档不带模式，不能把损坏或版本未知的树档当成旧档。
            raise ValueError("编排模式不匹配：请核对存档及所选编排")
        registry = NodeRegistry()
        registry.register(NodeDefinition(first_node.__name__, first_node, Path("<first_node>"), ""))
        if resources is not None:
            for node_cls in resources.node_classes or ():
                if node_cls.__name__ not in registry.names():
                    registry.register(NodeDefinition(node_cls.__name__, node_cls, Path("<node_classes>"), ""))
        if tree_mode:
            register_root(registry)
        load_errors: list[str] = []
        if resources is not None and resources.nodes_dir is not None:
            loader = NodeLoader(registry, resources.nodes_dir)
            loader.load_all()
            load_errors.extend(f"{failure.path}: {failure.reason}" for failure in loader.errors)
        CheckpointVerifier(registry).verify(checkpoint)
        if config.compression.count_mode == "exact" and tokenizer is None:
            raise ValueError("exact 计量模式需要提供 tokenizer")
        container = Container(str(checkpoint.task_id), container_config) if container_config is not None else None
        task = Task(checkpoint.task_id, save_dir=save_dir, container=container)
        for entry in checkpoint.nodes:
            node_cls = registry.get(entry.node_name)
            node = node_cls()
            node.node_id = entry.node_id
            node.llm = llm
            node.task = task
            node.shared_tools = tools
            task.nodes[entry.node_id] = node
            task.records[entry.node_id] = NodeRecord(entry.node_id, node_cls, entry.inputs)
        if not tree_mode:
            task.restore(checkpoint)
        instance = cls(
            llm=llm,
            tools=tools,
            first_node=first_node,
            save_dir=save_dir,
            arrange=arrange,
            config=config,
            bus=bus,
            tokenizer=tokenizer,
            resources=resources,
            plugins=plugins,
            gates=gates,
            container_config=container_config,
        )
        instance.node_registry = registry
        if checkpoint.skill_controls:
            instance.skill_registry = SkillRegistry()
            instance.skill_registry.restore_controls(checkpoint.skill_controls)
        instance.task = task
        instance.arrangement = instance._make_arrangement(task)
        if isinstance(instance.arrangement, TreeArrange):
            prepare_tree(instance.arrangement, checkpoint)
            task.restore(checkpoint)
        restore = getattr(instance.arrangement, "restore_state", None)
        if callable(restore):
            restore(checkpoint.arrange_state)
        instance.load_errors.extend(load_errors)
        task.agent = instance
        if checkpoint.status not in (TaskStatus.COMPLETED, TaskStatus.TERMINATED):
            if (any(node.mailbox is not None for node in task.nodes.values())
                    and (container_config is None or TopicBus not in plugins)):
                raise ValueError("恢复主题收件箱需要登记 TopicBus 并提供容器配置")
            instance.initialize()
            try:
                for node in task.nodes.values():
                    node.bus = instance.bus
                    node.skill_registry = instance.skill_registry
                    node.gate_manager = instance.gate_manager
                    node.compressor = instance.compressor
                    node.counter = instance.counter
                    node.context_limit = config.llm.max_tokens
                    if instance.mount is not None:
                        instance.mount.apply(node, node.role)
                    node._skills.rebind()
                    node._compression.policy()
                    update = getattr(instance.arrangement, "_update_node_skill_mounts", None)
                    if callable(update):
                        update(node)
            except Exception:
                instance._discard_startup_runtime()
                raise
        return instance
