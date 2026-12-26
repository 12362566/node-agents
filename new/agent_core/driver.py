"""框架任务驱动：TaskDriver 负责 claim/心跳/恢复/唤醒，ArrangementLoop 负责事件驱动编排步骤。

业务规则只经 TaskDriverPorts（插件/宿主端口）提供；框架不写产品领域判断、补证/认证状态机。
"""
from __future__ import annotations

import asyncio
import hashlib
import inspect
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from typing import Any

from .arrange.contracts import ArrangementError, BranchRef
from .arrange.state import ACTIVE_NODE_STATUSES, ArrangementState, BranchRecord, NodeRecord
from .arrange.tree import TreeArrange
from .arrange.runtime import TaskRuntime
from .contracts import ClaimLease, EventDraft, JsonValue, NodeOutcome, NodeRef, TaskView, WriteFence
from .component_state import component_call, has_component_state
from .errors import ComponentStateError, PluginContractError, StaleClaimError
from .plugins import DeterministicPluginRunner, HostNodeCatalog, enforce_node_contract_tools
from .session import recover_task


class TaskDriverError(RuntimeError):
    """任务驱动装配/运行错误。"""


@dataclass(frozen=True)
class ControlTurnResult:
    decisions: tuple[Mapping[str, JsonValue], ...] = ()
    close_request: bool = False
    review_requests: tuple[Mapping[str, JsonValue], ...] = ()


class TaskDriverPorts:
    """框架循环与宿主/插件之间的窄端口；业务判断全部在实现方。"""

    async def initial_stage(self, view: TaskView) -> str:
        for event in view.history:
            if event.type == "task.created":
                value = event.payload.get("initial_stage")
                if isinstance(value, str) and value:
                    return value
        return "recon"

    async def targets(self, view: TaskView) -> tuple[str, ...]:
        for event in view.history:
            if event.type == "task.created":
                values = event.payload.get("target_urls")
                if isinstance(values, (list, tuple)):
                    return tuple(dict.fromkeys(str(item) for item in values
                                               if isinstance(item, str) and item))
        return ()

    async def target_spec(self, view: TaskView, *, target_url: str, stage: str,
                          inputs_ref: Any) -> Mapping[str, Any]:
        return {
            "node_type": "worker_node", "role": "worker", "stage": stage,
            "owner_scope": "target", "subject": {}, "source_refs": (),
            "operation_id": "target:" + hashlib.sha256(target_url.encode("utf-8")).hexdigest()[:24],
        }

    async def prepare_node_ref(self, node_ref: NodeRef, view: TaskView) -> NodeRef:
        return node_ref

    async def node_concurrency(self, view: TaskView, state: ArrangementState) -> int:
        return 4

    async def run_services(self, fence: WriteFence, view: TaskView,
                           state: ArrangementState) -> bool:
        return False

    async def finalize_join(self, view: TaskView, state: ArrangementState, *,
                            branch: BranchRecord, node: NodeRecord,
                            task_input_ref: Any) -> bool:
        return False

    async def satisfy_ready(self, fence: WriteFence, view: TaskView,
                            state: ArrangementState) -> bool:
        return False

    async def should_materialize_obligation(self, view: TaskView, state: ArrangementState,
                                           record: Any) -> bool:
        return True

    async def should_run_obligation_node(self, view: TaskView, state: ArrangementState,
                                         ref: NodeRef, record: Any) -> bool:
        return True

    async def control_decision(self, *, node_ref: NodeRef, branch_target: str,
                               view: TaskView) -> Any | None:
        return None

    async def apply_review_request(self, fence: WriteFence, *, caller_node: NodeRecord,
                                   branch: BranchRecord, target_url: str,
                                   entry: Mapping[str, Any], model_request_id: str) -> bool:
        return False

    async def apply_close_request(self, fence: WriteFence, *, target_url: str) -> bool:
        return False

    async def finish_request(self, view: TaskView, state: ArrangementState, *,
                             branch: BranchRecord) -> str | None:
        if branch.kind != "target" or branch.finished:
            return None
        if state.active_materialized_nodes(branch.branch_id):
            return None
        nodes = [node for node in state.branch_nodes(branch.branch_id)
                 if node.status == "finished" and node.outcome in ("completed", "no_model_completed")
                 and node.role == "worker" and node.stage != "cleanup"
                 and dict(node.subject or {}).get("operation") in (None, "investigate", "report")]
        return nodes[-1].node_id if nodes else None

    async def apply_operator_route(self, view: TaskView, state: ArrangementState, *,
                                   request_id: str, info: Any) -> bool | None:
        return None

    async def root_targets(self, view: TaskView) -> tuple[str, ...]:
        return await self.targets(view)

    async def root_outcome(self, view: TaskView, state: ArrangementState,
                           completed: Sequence[str], targets: Sequence[str]) -> str:
        return "completed" if len(completed) == len(targets) else "blocked"


def _node_ref_from_record(node: NodeRecord, task_id: str, *, task_input_ref: Any) -> NodeRef:
    return NodeRef(
        task_id=task_id, node_id=node.node_id, branch_id=node.branch_id, visit=node.visit,
        node_type=node.node_type, role=node.role, stage=node.stage,
        owner_scope=node.owner_scope, target_url=node.target_url,
        subject=dict(node.subject or {}), inputs_ref=node.inputs_ref or task_input_ref,
        source_refs=tuple(node.source_refs or ()), allowed_tools=None, max_model_rounds=None,
    )


def _event_node_id(event: Any) -> str:
    payload = event.payload
    value = payload.get("node_id") if isinstance(payload.get("node_id"), str) else None
    return value or (event.node_id or "")


def _control_result_fields(result: Any) -> tuple[tuple[Mapping[str, Any], ...], bool, tuple[Mapping[str, Any], ...]]:
    if result is None:
        return (), False, ()
    if isinstance(result, Mapping):
        decisions = result.get("decisions") or ()
        close = bool(result.get("close_request"))
        reviews = result.get("review_requests") or ()
    else:
        decisions = getattr(result, "decisions", ()) or ()
        close = bool(getattr(result, "close_request", False))
        reviews = getattr(result, "review_requests", ()) or ()
    return tuple(decisions), close, tuple(reviews)


class ArrangementLoop:
    """事件驱动的单一 Task 编排循环：所有尝试状态从 TaskStore 规范日志重建。"""

    def __init__(
        self, runtime: TaskRuntime, tree: TreeArrange, *, ports: TaskDriverPorts | Any | None = None,
        model_port: Any = None,
        node_session_factory: Callable[[Any], Any] | None = None,
        deterministic_runner: Any | None = None,
        deterministic_nodes: Mapping[str, Any] | None = None,
        plugin: Any | None = None,
        services: Mapping[str, object] | None = None,
        wait_timeout: float = 0.05,
    ) -> None:
        self.runtime = runtime
        self.tree = tree
        self.ports = ports if ports is not None else TaskDriverPorts()
        self.model_port = model_port
        self.node_session_factory = node_session_factory
        self.wait_timeout = max(0.01, float(wait_timeout))
        if deterministic_nodes is not None:
            self._deterministic_nodes = dict(deterministic_nodes)
        elif plugin is not None and hasattr(plugin, "deterministic_nodes"):
            self._deterministic_nodes = {
                str(getattr(node, "node_type")): node for node in plugin.deterministic_nodes()
            }
        else:
            self._deterministic_nodes = {}
        if deterministic_runner is not None:
            self.deterministic_runner = deterministic_runner
        elif plugin is not None:
            self.deterministic_runner = DeterministicPluginRunner(
                runtime.task_store, runtime.committer, plugin, services=dict(services or {}),
            )
        else:
            self.deterministic_runner = None
        self._running_nodes: dict[tuple[str, int], asyncio.Task[Any]] = {}
        self._yielding_nodes: set[str] = set()
        self._step_event = asyncio.Event()

    # ------------------------------------------------------------ task lifecycle helpers
    def request_step(self) -> None:
        self._step_event.set()

    def set_yielding(self, node_id: str, yielding: bool) -> None:
        if yielding:
            self._yielding_nodes.add(node_id)
            self.request_step()
        else:
            self._yielding_nodes.discard(node_id)
            self.request_step()

    def is_node_running(self, node_id: str) -> bool:
        return any(key[0] == node_id and not task.done()
                   for key, task in self._running_nodes.items())

    def pending_tasks(self) -> set[asyncio.Task[Any]]:
        return {task for task in self._running_nodes.values() if not task.done()}

    def step_requested(self) -> bool:
        return self._step_event.is_set()

    async def wait_for_activity(self, pending: set[asyncio.Task[Any]], *, timeout: float | None = None) -> None:
        if self._step_event.is_set():
            self._step_event.clear()
            return
        waiters: set[asyncio.Task[Any]] = set(pending)
        step_task = asyncio.create_task(self._step_event.wait())
        waiters.add(step_task)
        done: set[Any] = set()
        try:
            done, _ = await asyncio.wait(waiters, timeout=timeout or self.wait_timeout,
                                         return_when=asyncio.FIRST_COMPLETED)
        finally:
            if not step_task.done():
                step_task.cancel()
                try:
                    await step_task
                except (asyncio.CancelledError, Exception):
                    pass
            elif step_task in done:
                self._step_event.clear()

    def harvest_completed_tasks(self) -> None:
        completed: list[tuple[tuple[str, int], asyncio.Task[Any]]] = []
        for key, task in list(self._running_nodes.items()):
            if task.done():
                self._running_nodes.pop(key, None)
                completed.append((key, task))
        for _key, task in completed:
            if task.cancelled():
                continue
            exc = task.exception()
            if exc is not None:
                raise exc
            _ = task.result()

    async def cancel_running_tasks(self) -> None:
        tasks = list(self._running_nodes.values())
        self._running_nodes.clear()
        for task in tasks:
            if not task.done():
                task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    async def _run_session(self, ref: NodeRef) -> NodeOutcome:
        if self.node_session_factory is None:
            raise TaskDriverError("模型节点缺少 node_session_factory")
        session = self.node_session_factory(self.model_port)
        fence = self._require_fence()
        async with component_call(self.runtime.task_store, fence, "node", ref.node_id, session, task_id=ref.task_id):
            return await session.run(ref, fence)

    def _start_node_task(self, key: tuple[str, int], ref: NodeRef) -> None:
        async def _run() -> NodeOutcome:
            deterministic = self._deterministic_nodes.get(ref.node_type)
            if deterministic is not None:
                if self.deterministic_runner is None:
                    raise TaskDriverError("确定性节点缺少 deterministic_runner")
                return await self.deterministic_runner.run(deterministic, ref, self._require_fence())
            return await self._run_session(ref)
        self._running_nodes[key] = asyncio.create_task(_run())

    def _require_fence(self) -> WriteFence:
        fence = self.runtime.fence
        if fence is None or fence.kind != "claim":
            raise TaskDriverError("编排循环需要当前 claim 栅栏")
        if fence.task_id != self.runtime.task_id:
            raise StaleClaimError("编排租约不属于当前任务")
        return fence

    async def _port_call(self, name: str, *args: Any, **kwargs: Any) -> Any:
        method = getattr(self.ports, name, None)
        if method is None:
            method = getattr(TaskDriverPorts(), name, None)
        if method is None:
            return None
        result = method(*args, **kwargs)
        if inspect.isawaitable(result):
            result = await result
        return result

    # ------------------------------------------------------------ event-derived guards
    @staticmethod
    def _control_event_exists(view: TaskView, node_id: str) -> bool:
        for event in view.history:
            if event.type in ("orchestration.selected", "orchestration.rejected"):
                if event.payload.get("orchestrator_node_id") == node_id:
                    return True
        return False

    @staticmethod
    def _tail_commit(view: TaskView, event: Any) -> bool:
        if not view.history:
            return False
        last = view.history[-1]
        return last.commit_id == event.commit_id and last.seq >= event.seq

    @classmethod
    def _tail_rejection(cls, view: TaskView, *, kind: str | None = None,
                         branch_id: str | None = None) -> bool:
        for event in reversed(view.history):
            if event.type != "orchestration.rejected":
                continue
            payload = event.payload
            if kind is not None and payload.get("kind") != kind:
                continue
            if branch_id is not None and payload.get("branch_id") != branch_id:
                continue
            return cls._tail_commit(view, event)
        return False

    @classmethod
    def _tail_completion_denial(cls, view: TaskView, *, prefix: str) -> bool:
        for event in reversed(view.history):
            if event.type != "policy.decision":
                continue
            payload = event.payload
            if payload.get("hook") != "completion":
                continue
            subject = str(payload.get("subject_ref") or "")
            if not subject.startswith(prefix):
                continue
            return payload.get("decision") == "deny" and cls._tail_commit(view, event)
        return False

    @staticmethod
    def _tail_obligation_denied(view: TaskView, obligation_id: str) -> bool:
        if not view.history:
            return False
        event = view.history[-1]
        if event.type != "policy.decision":
            return False
        payload = event.payload
        return (payload.get("hook") == "node_result"
                and payload.get("decision") == "deny"
                and payload.get("subject_ref") == f"obligation:{obligation_id}:proof")

    # ------------------------------------------------------------ node preparation
    async def _prepare_ref(self, ref: NodeRef, view: TaskView) -> NodeRef:
        prepared = ref
        candidate = await self._port_call("prepare_node_ref", ref, view)
        if isinstance(candidate, NodeRef):
            prepared = candidate
        if self.runtime.catalog is not None:
            effective = enforce_node_contract_tools(
                self.runtime.catalog, node_type=prepared.node_type,
                requested=prepared.allowed_tools,
            )
            if effective != prepared.allowed_tools:
                prepared = replace(prepared, allowed_tools=effective)
        return prepared

    async def _obligation_allowed(self, view: TaskView, state: ArrangementState,
                                  ref: NodeRef) -> bool:
        record = next((item for item in state.ledger.records
                       if item.node_id == ref.node_id and item.status != "satisfied"), None)
        if record is None:
            return True
        return (await self._port_call("should_run_obligation_node", view, state, ref, record)) is not False

    @staticmethod
    def _node_runnable(state: ArrangementState, node: NodeRecord | None, *,
                       node_id: str | None = None, visit: int | None = None) -> bool:
        if node is not None:
            node_id = node.node_id
            visit = node.visit
        if node_id is not None and visit is not None and state.node_is_stopped(node_id, visit):
            return False
        return node is None or node.status in ("created", "started")

    # ------------------------------------------------------------ main step ordering
    async def step(self) -> bool:
        self.harvest_completed_tasks()
        view, state = await self.runtime.load_state()
        controls = await self.tree.apply_pending_controls()
        if controls:
            return True
        view, state = await self.runtime.load_state()
        if state.task_terminal:
            return False
        if state.controls.stopped or state.controls.paused:
            return False
        if await self._spawn_targets(view, state):
            return True
        if await self._materialize_obligation_branches(view, state):
            return True
        if await self._run_pending_deterministic(view, state):
            return True
        if await self._run_pending_model_obligations(view, state):
            return True
        if await self._run_branch_nodes(view, state):
            return True
        if await self._run_services(view, state):
            return True
        if await self._finalize_joins(view, state):
            return True
        if await self._satisfy_ready(view, state):
            return True
        if await self._apply_operator_routes(view, state):
            return True
        if await self._run_control_turns(view, state):
            return True
        if await self._retry_finishes(view, state):
            return True
        if await self._advance_root_completion(view, state):
            return True
        return False

    async def _spawn_targets(self, view: TaskView, state: ArrangementState) -> bool:
        targets = tuple(await self._port_call("targets", view) or ())
        existing = {str(branch.target_url) for branch in state.branches.values()
                    if branch.kind == "target"}
        inputs_ref = self.runtime.task_input_ref(view)
        initial_stage = str(await self._port_call("initial_stage", view) or "recon")
        progressed = False
        for target in targets:
            if target in existing:
                continue
            spec_raw = await self._port_call(
                "target_spec", view, target_url=target, stage=initial_stage, inputs_ref=inputs_ref,
            )
            spec = dict(spec_raw or {})
            stage = str(spec.get("stage") or initial_stage)
            await self.tree.spawn_target_branch(
                target, stage, inputs_ref,
                initial_node_type=spec.get("node_type"),
                role=spec.get("role"),
                owner_scope=str(spec.get("owner_scope") or "target"),
                subject=spec.get("subject"),
                source_refs=tuple(spec.get("source_refs") or ()),
                operation_id=spec.get("operation_id"),
                reason=str(spec.get("reason") or "target_branch"),
            )
            progressed = True
        return progressed

    async def _materialize_obligation_branches(self, view: TaskView, state: ArrangementState) -> bool:
        progressed = False
        for record in state.ledger.records:
            if record.status != "scheduled" or record.kind not in ("review", "cleanup"):
                continue
            node = state.nodes.get(record.node_id) if record.node_id else None
            if node is not None and node.materialized:
                continue
            allowed = await self._port_call("should_materialize_obligation", view, state, record)
            if allowed is False:
                continue
            try:
                branch = await self.tree.materialize_obligation(record.obligation_id)
            except Exception:
                continue
            if branch is not None:
                progressed = True
        return progressed

    async def _run_pending_deterministic(self, view: TaskView, state: ArrangementState) -> bool:
        if not self._deterministic_nodes or self.deterministic_runner is None:
            return False
        for ref in self.runtime.pending_obligation_nodes(state):
            node_type = ref.node_type
            deterministic = self._deterministic_nodes.get(node_type)
            if deterministic is None:
                continue
            node = state.nodes.get(ref.node_id)
            if not self._node_runnable(state, node, node_id=ref.node_id, visit=ref.visit):
                continue
            if not await self._obligation_allowed(view, state, ref):
                continue
            key = (ref.node_id, ref.visit)
            if key in self._running_nodes:
                continue
            prepared = await self._prepare_ref(ref, view)
            await self.deterministic_runner.run(deterministic, prepared, self._require_fence())
            return True
        return False

    async def _run_pending_model_obligations(self, view: TaskView, state: ArrangementState) -> bool:
        for ref in self.runtime.pending_obligation_nodes(state):
            if ref.node_type in self._deterministic_nodes:
                continue
            node = state.nodes.get(ref.node_id)
            if not self._node_runnable(state, node, node_id=ref.node_id, visit=ref.visit):
                continue
            if not await self._obligation_allowed(view, state, ref):
                continue
            key = (ref.node_id, ref.visit)
            if key in self._running_nodes:
                continue
            prepared = await self._prepare_ref(ref, view)
            await self._run_session(prepared)
            return True
        return False

    async def _run_branch_nodes(self, view: TaskView, state: ArrangementState) -> bool:
        limit = int(await self._port_call("node_concurrency", view, state) or 1)
        if limit <= 0:
            return False
        running_keys = [key for key, task in self._running_nodes.items() if not task.done()]
        obligation_node_ids = {
            record.node_id for record in state.ledger.records
            if record.status != "satisfied" and record.node_id is not None
        }
        for branch in state.branches.values():
            if branch.finished:
                continue
            active_count = 0
            for key in running_keys:
                if key[0] in self._yielding_nodes:
                    continue
                running_node = state.nodes.get(key[0])
                if running_node is not None and running_node.branch_id == branch.branch_id:
                    active_count += 1
            for node in state.active_materialized_nodes(branch.branch_id):
                if not node.materialized or node.node_id in obligation_node_ids:
                    continue
                key = (node.node_id, node.visit)
                if key in self._running_nodes:
                    continue
                if node.status not in ("created", "started") or state.node_is_stopped(node.node_id, node.visit):
                    continue
                if active_count >= limit:
                    break
                ref = _node_ref_from_record(node, self.runtime.task_id, task_input_ref=self.runtime.task_input_ref(view))
                ref = await self._prepare_ref(ref, view)
                self._start_node_task(key, ref)
                return True
        return False

    async def _run_services(self, view: TaskView, state: ArrangementState) -> bool:
        return bool(await self._port_call("run_services", self._require_fence(), view, state))

    async def _finalize_joins(self, view: TaskView, state: ArrangementState) -> bool:
        task_input_ref = self.runtime.task_input_ref(view)
        for branch in state.branches.values():
            for node in state.branch_nodes(branch.branch_id):
                if node.stage != "join" or node.status != "finished":
                    continue
                if node.outcome not in ("completed", "no_model_completed"):
                    continue
                if any(event.type == "join.committed" and event.payload.get("node_id") == node.node_id
                       for event in view.history):
                    continue
                progressed = await self._port_call(
                    "finalize_join", view, state, branch=branch, node=node,
                    task_input_ref=task_input_ref,
                )
                if progressed:
                    return True
        return False

    async def _satisfy_ready(self, view: TaskView, state: ArrangementState) -> bool:
        return bool(await self._port_call("satisfy_ready", self._require_fence(), view, state))

    async def _apply_operator_routes(self, view: TaskView | None = None,
                                     state: ArrangementState | None = None) -> bool:
        if view is None or state is None:
            view, state = await self.runtime.load_state()
        for request_id, info in sorted(state.control_requests.items(),
                                       key=lambda item: item[1].requested_seq):
            if info.applied != "applied" or info.kind not in ("continue", "wake", "deepen"):
                continue
            operation_id = f"operator_control:{request_id}"
            if any(event.type == "node.created" and event.payload.get("operation") == operation_id
                   for event in view.history):
                continue
            progressed = await self._port_call(
                "apply_operator_route", view, state, request_id=request_id, info=info,
            )
            if progressed is True:
                return True
            if progressed is False:
                continue
            if await self._apply_generic_operator_route(
                    view, state, request_id=request_id, info=info):
                return True
        return False

    async def _apply_generic_operator_route(self, view: TaskView, state: ArrangementState, *,
                                            request_id: str, info: Any) -> bool:
        if info.kind not in ("continue", "wake") or info.scope != "node":
            return False
        if not info.scope_refs or not info.stage:
            return False
        node_id = info.scope_refs[-1]
        node = state.nodes.get(node_id)
        if node is None:
            return False
        if info.visit is not None and node.visit != info.visit:
            return False
        if info.kind == "continue" and node.status != "finished":
            return False
        if info.kind == "wake" and node.status not in ("finished", "paused"):
            return False
        branch = state.branches.get(node.branch_id)
        if branch is None or branch.kind != "target" or branch.finished:
            return False
        inputs_ref = info.payload_ref or node.inputs_ref or branch.inputs_ref
        if inputs_ref is None:
            inputs_ref = self.runtime.task_input_ref(view)
        decision: dict[str, Any] = {
            "kind": info.kind, "operation_id": f"operator_control:{request_id}",
            "stage": info.stage, "source_node_ids": [node_id],
            "node_type": node.node_type, "role": node.role, "owner_scope": node.owner_scope,
            "target_url": node.target_url, "subject": dict(node.subject or {}),
            "inputs_ref": inputs_ref, "source_refs": [f"control:{request_id}"],
        }
        try:
            outcome = await self.tree.auto_node.choose_next(
                branch.branch_id, [decision], orchestrator_node_id=f"control:{request_id}",
            )
        except Exception:
            return False
        return outcome.accepted == 1

    async def _run_control_turns(self, view: TaskView, state: ArrangementState) -> bool:
        task_input_ref = self.runtime.task_input_ref(view)
        for branch in state.branches.values():
            if branch.kind != "target" or branch.finished:
                continue
            if state.active_materialized_nodes(branch.branch_id):
                continue
            target = str(branch.target_url or "")
            finished_nodes = [node for node in state.branch_nodes(branch.branch_id)
                              if node.status == "finished" and node.role == "worker"
                              and node.stage != "cleanup"
                              and dict(node.subject or {}).get("operation") == "investigate"]
            for node in reversed(finished_nodes):
                if self._control_event_exists(view, node.node_id):
                    continue
                if node.outcome not in ("completed", "no_model_completed"):
                    continue
                ref = _node_ref_from_record(node, self.runtime.task_id, task_input_ref=task_input_ref)
                ref = await self._prepare_ref(ref, view)
                result = await self._port_call(
                    "control_decision", node_ref=ref, branch_target=target, view=view,
                )
                if result is None:
                    continue
                decisions, close_request, review_requests = _control_result_fields(result)
                if not decisions and not close_request and not review_requests:
                    continue
                progressed = False
                for entry in review_requests:
                    if not isinstance(entry, Mapping):
                        continue
                    model_request_id = str(entry.get("model_request_id") or "")
                    applied = await self._port_call(
                        "apply_review_request", self._require_fence(), caller_node=node,
                        branch=branch, target_url=target, entry=entry,
                        model_request_id=model_request_id,
                    )
                    progressed = progressed or bool(applied)
                if close_request:
                    applied_close = await self._port_call(
                        "apply_close_request", self._require_fence(), target_url=target,
                    )
                    progressed = progressed or (True if applied_close is None else bool(applied_close))
                if decisions:
                    outcome = await self.tree.auto_node.choose_next(
                        branch.branch_id, decisions, orchestrator_node_id=node.node_id,
                    )
                    progressed = True
                    _ = outcome
                if progressed:
                    return True
        return False

    async def _retry_finishes(self, view: TaskView, state: ArrangementState) -> bool:
        for branch in state.branches.values():
            if branch.finished:
                continue
            if state.active_materialized_nodes(branch.branch_id):
                continue
            if self._tail_rejection(view, kind="finish", branch_id=branch.branch_id):
                continue
            if branch.kind != "target":
                materialized = [node for node in state.branch_nodes(branch.branch_id)
                                if node.materialized]
                if not materialized or any(node.status != "finished" for node in materialized):
                    continue
                if any(node.outcome == "stopped" for node in materialized):
                    continue
                outcome_value = ("completed" if all(
                    node.outcome in ("completed", "no_model_completed") for node in materialized
                ) else "failed")
                before = view.last_seq
                try:
                    await self.tree.auto_node.finish_branch(branch.branch_id, outcome=outcome_value)
                except Exception:
                    pass
                after = await self.runtime.load_view()
                return after.last_seq != before
            orchestrator = await self._port_call("finish_request", view, state, branch=branch)
            if not isinstance(orchestrator, str) or not orchestrator:
                continue
            if state.ledger.blocking_open("branch"):
                continue
            before = view.last_seq
            await self.tree.auto_node.choose_next(
                branch.branch_id, [{"kind": "finish"}], orchestrator_node_id=orchestrator,
            )
            after = await self.runtime.load_view()
            return after.last_seq != before
        return False

    async def _advance_root_completion(self, view: TaskView, state: ArrangementState) -> bool:
        targets = tuple(await self._port_call("root_targets", view) or ())
        if not targets:
            return False
        target_branches = [branch for branch in state.branches.values() if branch.kind == "target"]
        by_target = {str(branch.target_url): branch for branch in target_branches}
        if any(target not in by_target for target in targets):
            return False
        if any(not by_target[target].finished for target in targets):
            return False
        completed = [by_target[target].branch_id for target in targets
                     if by_target[target].outcome == "completed"]
        if state.delivery is None:
            if not completed:
                return False
            if self._tail_completion_denial(view, prefix=f"delivery:{self.runtime.task_id}:"):
                return False
            before = view.last_seq
            operation_id = "delivery:" + hashlib.sha256(
                ("|".join(sorted(completed))).encode("utf-8")
            ).hexdigest()[:24]
            try:
                await self.tree.select_delivery(completed, operation_id=operation_id)
            except Exception:
                after = await self.runtime.load_view()
                return after.last_seq != before
            after = await self.runtime.load_view()
            return after.last_seq != before
        if self._tail_rejection(view, kind="finish_root"):
            return False
        before = view.last_seq
        outcome = str(await self._port_call("root_outcome", view, state, completed, targets)
                      or ("completed" if len(completed) == len(targets) else "blocked"))
        try:
            await self.tree.finish_root(outcome=outcome)
        except Exception:
            pass
        after = await self.runtime.load_view()
        return after.last_seq != before


class TaskDriver:
    """基于 TaskStore claim_next_task/claim 的单任务执行驱动（通用循环）。"""

    def __init__(
        self, store: Any, task_id: str, *, runtime: TaskRuntime | None = None,
        tree: TreeArrange | None = None, loop: ArrangementLoop | None = None,
        ports: TaskDriverPorts | Any | None = None,
        plugin: Any | None = None,
        policy: Any | None = None,
        catalog: Any | None = None,
        actor: Mapping[str, JsonValue] | None = None,
        concurrency: Any | None = None,
        fence: WriteFence | None = None,
        model_port: Any = None,
        node_session_factory: Callable[[Any], Any] | None = None,
        deterministic_runner: Any | None = None,
        deterministic_nodes: Mapping[str, Any] | None = None,
        services: Mapping[str, object] | None = None,
        owner: str = "task-driver", ttl_seconds: int = 120,
        wait_timeout: float = 1.0,
        wakeup_hub: Any | None = None,
        resume_error_provider: Callable[[str, str], str] | None = None,
        on_fence: Callable[[WriteFence], Any] | None = None,
        on_release: Callable[[], Any] | None = None,
        on_close: Callable[[], Any] | None = None,
    ) -> None:
        self.store = store
        self.task_id = task_id
        self._owner = owner
        self._ttl = ttl_seconds
        self.wait_timeout = wait_timeout
        self.wakeup_hub = wakeup_hub
        self.resume_error_provider = resume_error_provider
        self.on_fence = on_fence
        self.on_release = on_release
        self.on_close = on_close
        self.lease: Any = None
        self.fence: WriteFence | None = None
        self.lease_lost = False
        self._heartbeat_task: asyncio.Task[None] | None = None
        self._hub_queue: Any = None
        if runtime is None and (plugin is not None or policy is not None):
            resolved_policy = policy if policy is not None else plugin.policy()
            resolved_catalog = catalog if catalog is not None else (
                HostNodeCatalog(plugin) if plugin is not None else None
            )
            runtime = TaskRuntime(
                task_id, store, policy=resolved_policy, catalog=resolved_catalog,
                fence=fence, concurrency=concurrency, actor=actor,
            )
        self.runtime = runtime
        self.store = runtime.task_store if runtime is not None else store
        if runtime is not None:
            if tree is None:
                tree = TreeArrange(runtime)
            self.tree = tree
            if loop is None:
                loop = ArrangementLoop(
                    runtime, tree, ports=ports, model_port=model_port,
                    node_session_factory=node_session_factory,
                    deterministic_runner=deterministic_runner,
                    deterministic_nodes=deterministic_nodes, plugin=plugin, services=services,
                    wait_timeout=min(max(0.01, wait_timeout), 0.05),
                )
            self.loop = loop
            if self.loop.runtime is not runtime:
                self.loop.runtime = runtime
            if self.loop.tree is not tree:
                self.loop.tree = tree
        else:
            self.tree = tree
            self.loop = loop
        if fence is not None and self.runtime is not None:
            self.runtime.set_fence(fence)
            self.fence = fence

    # ------------------------------------------------------------ claim/heartbeat/wakeup
    def _bind_fence(self, lease: ClaimLease) -> WriteFence:
        token = lease.token
        if not isinstance(token, str) or not token:
            raise TaskDriverError("claim lease 缺少明文令牌")
        fence = WriteFence(kind="claim", task_id=self.task_id, generation=lease.generation,
                           claim_token=token)
        self.lease = lease
        self.fence = fence
        self.lease_lost = False
        if self.runtime is not None:
            self.runtime.set_fence(fence)
        if self.on_fence is not None:
            result = self.on_fence(fence)
            if inspect.isawaitable(result):
                # on_fence 正常为同步；异步回调由调用方自行处理不阻塞绑定
                pass
        return fence

    def adopt_claim(self, lease: ClaimLease) -> WriteFence:
        if lease.task_id != self.task_id:
            raise TaskDriverError("claim lease 与当前 task_id 不一致")
        if self.lease is not None and not self.lease_lost:
            raise TaskDriverError("driver 已有活跃租约")
        fence = self._bind_fence(lease)
        self._heartbeat_task = asyncio.create_task(self._heartbeat())
        return fence

    async def claim(self) -> WriteFence:
        if self.lease is not None and not self.lease_lost and self.fence is not None:
            return self.fence
        lease = await self.store.acquire_claim(self.task_id, self._owner, ttl_seconds=self._ttl)
        fence = self._bind_fence(lease)
        self._heartbeat_task = asyncio.create_task(self._heartbeat())
        return fence

    async def _heartbeat(self) -> None:
        interval = max(0.05, float(self._ttl) / 3.0)
        while True:
            await asyncio.sleep(interval)
            if self.lease is None or self.lease_lost:
                return
            try:
                self.lease = await self.store.renew_claim(self.lease, ttl_seconds=self._ttl)
            except StaleClaimError:
                self.lease_lost = True
                return
            except asyncio.CancelledError:
                raise
            except Exception:
                continue

    def subscribe_wakeup(self) -> Any:
        hub = self.wakeup_hub
        if hub is None:
            return None
        self._hub_queue = hub.subscribe(self.task_id)
        return self._hub_queue

    def unsubscribe_wakeup(self) -> None:
        if self._hub_queue is None:
            return
        hub = self.wakeup_hub
        if hub is not None:
            hub.unsubscribe(self.task_id, self._hub_queue)
        self._hub_queue = None

    async def wait_for_wakeup(self, timeout: float | None = None) -> bool:
        if self._hub_queue is None:
            self.subscribe_wakeup()
        if self._hub_queue is None:
            await asyncio.sleep(timeout if timeout and timeout > 0 else self.wait_timeout)
            return False
        try:
            await asyncio.wait_for(self._hub_queue.get(), timeout=timeout or self.wait_timeout)
            return True
        except asyncio.TimeoutError:
            return False

    async def _release(self) -> None:
        if self.loop is not None:
            await self.loop.cancel_running_tasks()
        if self._heartbeat_task is not None:
            self._heartbeat_task.cancel()
            try:
                await self._heartbeat_task
            except (asyncio.CancelledError, Exception):
                pass
            self._heartbeat_task = None
        lease, self.lease = self.lease, None
        if lease is not None and not self.lease_lost:
            try:
                await self.store.release_claim(lease)
            except Exception:
                pass
        self.fence = None
        if self.on_release is not None:
            result = self.on_release()
            if inspect.isawaitable(result):
                await result

    # ------------------------------------------------------------ loop helpers
    @staticmethod
    def _finished_event(view: TaskView) -> Any | None:
        return next((event for event in reversed(view.history) if event.type == "task.finished"), None)

    def request_step(self) -> None:
        if self.loop is not None:
            self.loop.request_step()

    def set_yielding(self, node_id: str, yielding: bool) -> None:
        if self.loop is not None:
            self.loop.set_yielding(node_id, yielding)

    def is_node_running(self, node_id: str) -> bool:
        return self.loop is not None and self.loop.is_node_running(node_id)

    async def step(self) -> bool:
        if self.loop is None:
            return False
        return await self.loop.step()

    async def _apply_operator_routes(self) -> bool:
        if self.loop is None:
            return False
        return await self.loop._apply_operator_routes()

    # ------------------------------------------------------------ main runner loop
    async def run_until_terminal(self, *, max_idle_cycles: int = 2,
                                 timeout: float | None = None) -> dict[str, Any]:
        await self.claim()
        if self.loop is None or self.runtime is None:
            await self._release()
            raise TaskDriverError("TaskDriver 缺少 runtime/tree/loop")
        self.subscribe_wakeup()
        try:
            await recover_task(self.store, self.task_id, self.fence,
                               resume_error_provider=self.resume_error_provider)
        except Exception as exc:
            await self._release()
            self.unsubscribe_wakeup()
            raise TaskDriverError(f"任务恢复失败：{exc}") from exc
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout if timeout is not None else None
        idle = 0
        try:
            while True:
                if self.lease_lost:
                    raise TaskDriverError("任务租约已被接管，停止旧 runner")
                if deadline is not None and loop.time() >= deadline:
                    break
                self.loop.harvest_completed_tasks()
                view = await self.runtime.load_view()
                if self._finished_event(view) is not None:
                    break
                progressed = await self.loop.step()
                self.loop.harvest_completed_tasks()
                view = await self.runtime.load_view()
                if self._finished_event(view) is not None:
                    break
                if progressed:
                    idle = 0
                    continue
                pending = self.loop.pending_tasks()
                if pending or self.loop.step_requested():
                    wait_budget = self.wait_timeout if self.wait_timeout > 0 else 0.05
                    if deadline is not None:
                        wait_budget = min(wait_budget, max(0.01, deadline - loop.time()))
                    await self.loop.wait_for_activity(pending, timeout=wait_budget)
                    continue
                idle += 1
                if deadline is not None and loop.time() >= deadline:
                    break
                if idle > max_idle_cycles:
                    break
                remaining = (deadline - loop.time()) if deadline is not None else self.wait_timeout
                await self.wait_for_wakeup(timeout=max(0.05, min(self.wait_timeout, remaining)))
            view = await self.runtime.load_view()
            finished = self._finished_event(view)
            status = str(finished.payload.get("status")) if finished is not None else "waiting"
            terminal_flag = finished is not None
            try:
                await self.runtime.save_snapshot(status=status)
            except ComponentStateError:
                raise
            except Exception:
                if has_component_state(self.store, self.fence, view):
                    raise
            return {"task_id": self.task_id, "terminal": terminal_flag, "status": status,
                    "last_seq": view.last_seq,
                    "reasons": list(finished.payload.get("reasons") or []) if finished is not None else []}
        finally:
            self.unsubscribe_wakeup()
            await self._release()
            if self.on_close is not None:
                try:
                    result = self.on_close()
                    if inspect.isawaitable(result):
                        await result
                except Exception:
                    pass


__all__ = [
    "ArrangementLoop", "ControlTurnResult", "TaskDriver", "TaskDriverError", "TaskDriverPorts",
]
