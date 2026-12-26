"""TaskRuntime：每 Task 唯一编排属主，共享 TaskStore、事件序号、并发额度、快照与硬策略端口。"""
from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Mapping, Sequence
from typing import Any, TypeVar
from uuid import uuid4

from ..component_state import snapshot_components
from ..contracts import (
    CommittedEvent, ContentRef, EventDraft, JsonValue, NodeRef, TaskSnapshot, TaskView, WriteFence,
    content_ref_from_dict, content_ref_to_dict, digest_json, make_snapshot, normalize_json, sha256_hex,
)
from ..errors import IdempotencyConflictError, SnapshotValidationError
from ..events import NotificationBus
from ..guard import PolicyCommitter
from ..obligations import ObligationConflictError, ObligationLedger, ObligationRecord, build_satisfaction_draft
from ..policy import (
    ControlRequest, Decision, HostPolicy, NodeCatalog, NodeResultRequest, PolicyEngine, PolicyResult,
)
from ..task_store import TaskStore
from .contracts import (
    ALLOWED_STAGES, CONTROL_KINDS, CONTROL_SCOPES, ArrangementError, ArrangementRecovery,
    ControlOutcome, ControlRequestRecord, ObligationSatisfaction,
)
from .policy_batch import ArrangementPolicy
from ..node_protocol import (
    NodeMessageRecord, build_node_stopped_draft, build_operator_message_draft,
    find_message_event, operator_message_event_id, operator_message_sequence,
    project_node_conversation,
)
from .state import ACTIVE_NODE_STATUSES, ArrangementState, arrangement_snapshot_state

T = TypeVar("T")


class EventSequencer:
    """事件 id/操作身份派生辅助；事件序号只由 TaskStore 提交分配，本对象不保存 seq 游标。"""

    @staticmethod
    def digest(value: object) -> str:
        return digest_json(value)

    @staticmethod
    def short(*parts: object) -> str:
        pieces: list[str] = []
        for part in parts:
            pieces.append(part if isinstance(part, str) else digest_json(part))
        return sha256_hex(":".join(pieces).encode("utf-8"))[:16]

    @staticmethod
    def stable_event_id(kind: str, *parts: object) -> str:
        return f"ev:{kind}:{EventSequencer.short(*parts)}"


class RuntimeConcurrency:
    """所有分支/节点共享的并发行与模型请求池。"""

    def __init__(self, *, max_nodes: int = 4, max_model_requests: int = 4) -> None:
        if type(max_nodes) is not int or max_nodes < 1:
            raise ValueError("max_nodes 必须是正整数")
        if type(max_model_requests) is not int or max_model_requests < 1:
            raise ValueError("max_model_requests 必须是正整数")
        self.max_nodes = max_nodes
        self.max_model_requests = max_model_requests
        self._node_semaphore: asyncio.Semaphore | None = None
        self._model_semaphore: asyncio.Semaphore | None = None

    def node_slot(self) -> asyncio.Semaphore:
        if self._node_semaphore is None:
            self._node_semaphore = asyncio.Semaphore(self.max_nodes)
        return self._node_semaphore

    def model_slot(self) -> asyncio.Semaphore:
        if self._model_semaphore is None:
            self._model_semaphore = asyncio.Semaphore(self.max_model_requests)
        return self._model_semaphore

    async def run_node(self, factory: Callable[[], Awaitable[T]]) -> T:
        async with self.node_slot():
            return await factory()

    async def run_model(self, factory: Callable[[], Awaitable[T]]) -> T:
        async with self.model_slot():
            return await factory()


class Snapshotter:
    """在 claim 栅栏下把事件重建状态写成 TaskSnapshot（不含消息/对话副本）。"""

    def __init__(self, store: TaskStore, task_id: str,
                 state_builder: Callable[[ArrangementState], Mapping[str, JsonValue]] | None = None) -> None:
        self.store = store
        self.task_id = task_id
        self.state_builder = state_builder or arrangement_snapshot_state

    async def save(self, fence: WriteFence, *, status: str | None = None,
                   state: ArrangementState | None = None) -> TaskSnapshot:
        view = await self.store.load(self.task_id)
        if state is not None and (state.task_id != view.task_id or state.events() != view.history):
            raise SnapshotValidationError("快照编排状态与当前任务事件历史不一致")
        current_state = state if state is not None else ArrangementState.from_view(view)
        snapshot_state = normalize_json(dict(self.state_builder(current_state)))
        assert isinstance(snapshot_state, dict)
        async with snapshot_components(self.store, fence, view) as index:
            if index is not None:
                snapshot_state["component_states"] = index
            snapshot_status = status or str(snapshot_state.get("task_status") or "running")
            snapshot = make_snapshot(
                task_id=self.task_id, snapshot_seq=view.last_seq, version=view.version + 1,
                status=snapshot_status, state=snapshot_state,
            )
            tx = await self.store.begin(self.task_id, fence)
            try:
                await tx.put_snapshot(snapshot)
                await tx.commit()
            except BaseException:
                rollback = getattr(tx, "rollback", None)
                if callable(rollback):
                    try:
                        await rollback()
                    except Exception:
                        pass
                raise
            return snapshot


def _control_payload_digest(info: Mapping[str, JsonValue]) -> str:
    return digest_json({
        "request_id": info.get("request_id"), "kind": info.get("kind"), "scope": info.get("scope"),
        "scope_refs": info.get("scope_refs"), "stage": info.get("stage"),
        "payload_ref": info.get("payload_ref"),
    })


class TaskRuntime:
    """每 Task 唯一调度/执行属主：共享 TaskStore、事件序号、并发池、快照与硬策略。"""

    def __init__(
        self, task_id: str, store: TaskStore, *,
        policy: HostPolicy | PolicyEngine, catalog: NodeCatalog | None = None,
        fence: WriteFence | None = None, concurrency: RuntimeConcurrency | None = None,
        actor: Mapping[str, JsonValue] | None = None, policy_timeout: float = 5.0,
        policy_version: str = "agent-core/hard-policy-v1", notifier: NotificationBus | None = None,
        snapshotter: Snapshotter | None = None,
    ) -> None:
        if type(task_id) is not str or not task_id:
            raise ValueError("task_id 不能为空")
        if fence is not None and fence.task_id != task_id:
            raise ValueError("fence.task_id 与 TaskRuntime 任务不一致")
        self.task_id = task_id
        self.task_store = store
        self.catalog = catalog if catalog is not None else (
            policy.catalog if isinstance(policy, PolicyEngine) else None
        )
        self.fence = fence
        self.actor: dict[str, JsonValue] = dict(actor) if actor is not None else {"kind": "runtime", "id": "agent-core"}
        self.event_seq = EventSequencer()
        self.concurrency = concurrency if concurrency is not None else RuntimeConcurrency()
        self.committer = PolicyCommitter(
            store, policy, catalog=catalog, timeout=policy_timeout,
            policy_version=policy_version, actor=self.actor,
        )
        self.policy = ArrangementPolicy(self.committer.engine, self.actor)
        self.snapshotter = snapshotter if snapshotter is not None else Snapshotter(store, task_id)
        self._write_lock = asyncio.Lock()
        if notifier is not None:
            setter = getattr(store, "set_notifier", None)
            if callable(setter):
                setter(notifier)

    @property
    def write_lock(self) -> asyncio.Lock:
        return self._write_lock

    @property
    def policy_engine(self) -> PolicyEngine:
        return self.committer.engine

    def host_policy(self) -> HostPolicy:
        return self.committer.engine.policy

    def set_fence(self, fence: WriteFence | None) -> None:
        if fence is not None and fence.task_id != self.task_id:
            raise ValueError("fence.task_id 与 TaskRuntime 任务不一致")
        self.fence = fence

    def require_claim_fence(self) -> WriteFence:
        fence = self.fence
        if fence is None or fence.kind != "claim" or fence.task_id != self.task_id:
            raise ArrangementError("编排写需要当前任务的 claim WriteFence", reason_code="claim_fence_required")
        return fence

    def claim_generation(self) -> int | None:
        fence = self.fence
        if fence is not None and fence.kind == "claim":
            return fence.generation
        return None

    async def load_view(self) -> TaskView:
        return await self.task_store.load(self.task_id)

    async def load_state(self) -> tuple[TaskView, ArrangementState]:
        view = await self.load_view()
        return view, ArrangementState.from_view(view)

    def node_id_for(self, operation_id: str) -> str:
        if type(operation_id) is not str or not operation_id:
            raise ArrangementError("operation_id 不能为空", reason_code="invalid_operation")
        return "node-" + self.event_seq.short(self.task_id, "node", operation_id)

    def branch_id_for(self, operation_id: str) -> str:
        if type(operation_id) is not str or not operation_id:
            raise ArrangementError("operation_id 不能为空", reason_code="invalid_operation")
        return "branch-" + self.event_seq.short(self.task_id, "branch", operation_id)

    @staticmethod
    def guard_mutation(state: ArrangementState, *, branch_id: str | None = None, target_url: str | None = None) -> None:
        reason = state.block_reason(branch_id=branch_id, target_url=target_url)
        if reason is not None:
            raise ArrangementError(f"编排被控制/终态状态阻塞: {reason}", reason_code=reason)

    async def append_events(self, drafts: Sequence[EventDraft], *, fence: WriteFence | None = None) -> tuple[CommittedEvent, ...]:
        items = tuple(drafts)
        if not items:
            return ()
        fence_value = fence if fence is not None else self.require_claim_fence()
        tx = await self.task_store.begin(self.task_id, fence_value)
        try:
            committed = await tx.append(items)
            await tx.commit()
        except BaseException:
            rollback = getattr(tx, "rollback", None)
            if callable(rollback):
                try:
                    await rollback()
                except Exception:
                    pass
            raise
        return committed

    async def save_snapshot(self, *, status: str | None = None) -> TaskSnapshot:
        async with self._write_lock:
            fence = self.require_claim_fence()
            view = await self.load_view()
            state = ArrangementState.from_view(view)
            return await self.snapshotter.save(fence, status=status, state=state)

    @staticmethod
    def task_input_ref(view: TaskView) -> ContentRef:
        for event in view.history:
            if event.type == "task.created":
                value = event.payload.get("input_ref")
                if value is not None:
                    return content_ref_from_dict(value)
        raise ArrangementError("任务缺少 task.created 输入引用", reason_code="task_created_missing")

    # ------------------------------------------------------------ obligations
    def open_obligations(self, state: ArrangementState) -> tuple[ObligationRecord, ...]:
        return state.ledger.open_records()

    def pending_obligation_nodes(self, state: ArrangementState) -> tuple[NodeRef, ...]:
        """强制排入同一任务、尚未完成执行的义务节点（供 NodeSession/DeterministicPluginRunner 执行）。"""
        result: list[NodeRef] = []
        for record in state.ledger.records:
            if record.status != "scheduled" or record.node_id is None:
                continue
            node = state.nodes.get(record.node_id)
            if node is not None and node.status == "finished":
                continue
            branch_id = node.branch_id if node is not None else record.branch_id
            result.append(NodeRef(
                task_id=self.task_id, node_id=record.node_id, branch_id=branch_id,
                visit=node.visit if node is not None else 1,
                node_type=record.node_type, role=record.role, stage=record.stage,
                owner_scope=record.owner_scope, target_url=record.target_url,
                subject=dict(record.subject), inputs_ref=record.inputs_ref,
                source_refs=tuple(record.source_refs),
            ))
        return tuple(result)

    def pending_satisfaction_obligations(self, state: ArrangementState) -> tuple[ObligationRecord, ...]:
        result: list[ObligationRecord] = []
        for record in state.ledger.records:
            if record.status == "satisfied":
                continue
            node = state.nodes.get(record.node_id) if record.node_id else None
            if node is None or node.status == "finished":
                result.append(record)
        return tuple(result)

    # ---------------------------------------------------------------- controls
    async def request_control(
        self, kind: str, *, scope: str = "task", scope_refs: Sequence[str] = (),
        stage: str | None = None, payload_ref: ContentRef | None = None,
        request_id: str | None = None, actor: Mapping[str, JsonValue] | None = None,
        expected_version: int | None = None, resume_policy: str | None = None,
        visit: int | None = None, expected_visit: int | None = None,
        branch_id: str | None = None,
        target_url: str | None = None, message_id: str | None = None,
        content_ref: ContentRef | None = None,
    ) -> ControlRequestRecord:
        if expected_visit is not None:
            if visit is not None and visit != expected_visit:
                raise ArrangementError("visit 与 expected_visit 冲突", reason_code="invalid_control")
            visit = expected_visit
        if kind not in CONTROL_KINDS:
            raise ArrangementError(f"未知控制 kind: {kind}", reason_code="invalid_control")
        if scope not in CONTROL_SCOPES:
            raise ArrangementError(f"未知控制 scope: {scope}", reason_code="invalid_control")
        refs = tuple(scope_refs)
        if any(type(item) is not str or not item for item in refs):
            raise ArrangementError("scope_refs 必须是非空字符串序列", reason_code="invalid_control")
        if kind in ("continue", "wake", "deepen"):
            if stage not in ALLOWED_STAGES:
                raise ArrangementError("continue/wake/deepen 需要显式合法 stage", reason_code="invalid_control")
        elif stage is not None and stage not in ALLOWED_STAGES:
            raise ArrangementError("stage 不合法", reason_code="invalid_control")
        if expected_version is not None and (type(expected_version) is not int or expected_version < 0):
            raise ArrangementError("expected_version 必须是非负整数", reason_code="invalid_control")
        if visit is not None and (type(visit) is not int or visit < 1):
            raise ArrangementError("visit 必须是正整数", reason_code="invalid_control")
        for name, value in (("branch_id", branch_id), ("target_url", target_url), ("message_id", message_id)):
            if value is not None and (type(value) is not str or not value):
                raise ArrangementError(f"{name} 必须是非空字符串", reason_code="invalid_control")
        if content_ref is not None:
            if not isinstance(content_ref, ContentRef):
                raise ArrangementError("content_ref 必须是 ContentRef", reason_code="invalid_control")
            await self.task_store.get_content(content_ref)
        message_content_ref = content_ref
        if (kind == "operator_message" and message_content_ref is None
                and message_id is not None and payload_ref is not None):
            if not isinstance(payload_ref, ContentRef):
                raise ArrangementError("payload_ref 必须是 ContentRef", reason_code="invalid_control")
            await self.task_store.get_content(payload_ref)
            message_content_ref = payload_ref
        resolved_request = request_id or ("ctl-" + uuid4().hex)
        resolved_actor = dict(actor) if actor is not None else {"kind": "operator", "id": "operator"}
        actor_value = normalize_json(resolved_actor)
        assert isinstance(actor_value, dict)
        view, state = await self.load_state()
        resolved_visit = visit
        resolved_branch = branch_id
        resolved_target = target_url
        resolved_message_id = message_id
        node = None
        node_id_value: str | None = None
        if scope == "node" and refs:
            if len(refs) == 1:
                node_id_value = refs[0]
                pair_branch = None
            elif len(refs) == 2:
                pair_branch = refs[0]
                node_id_value = refs[1]
            else:
                raise ArrangementError("node scope_refs 必须是 (node_id,) 或 (branch_id, node_id)",
                                       reason_code="invalid_control")
            node = state.nodes.get(node_id_value)
            if node is not None:
                if pair_branch is not None and pair_branch != node.branch_id:
                    raise ArrangementError("node 不属于指定 branch", reason_code="branch_mismatch")
                if resolved_branch is not None and resolved_branch != node.branch_id:
                    raise ArrangementError("branch_id 与节点归属不一致", reason_code="branch_mismatch")
                if resolved_target is not None and resolved_target != node.target_url:
                    raise ArrangementError("target_url 与节点归属不一致", reason_code="target_mismatch")
            if kind == "stop":
                if node is None:
                    raise ArrangementError(f"未知节点: {node_id_value}", reason_code="unknown_node")
                if resolved_visit is None:
                    raise ArrangementError("精确 node stop 需要显式 visit", reason_code="exact_visit_required")
                if node.visit != resolved_visit:
                    raise ArrangementError(
                        f"节点 visit 不匹配: 当前 {node.visit}, 请求 {resolved_visit}",
                        reason_code="node_visit_mismatch",
                    )
                resolved_branch = node.branch_id
                resolved_target = node.target_url
            elif kind in ("continue", "wake", "deepen"):
                if node is None:
                    raise ArrangementError(f"未知节点: {node_id_value}", reason_code="unknown_node")
                if resolved_visit is None:
                    resolved_visit = node.visit
                elif node.visit != resolved_visit:
                    raise ArrangementError(
                        f"节点 visit 不匹配: 当前 {node.visit}, 请求 {resolved_visit}",
                        reason_code="node_visit_mismatch",
                    )
                resolved_branch = node.branch_id
                resolved_target = node.target_url
            elif kind == "operator_message" and (message_content_ref is not None or message_id is not None):
                if node is None:
                    raise ArrangementError(f"未知节点: {node_id_value}", reason_code="unknown_node")
                if resolved_visit is None:
                    resolved_visit = node.visit
                elif node.visit != resolved_visit:
                    raise ArrangementError(
                        f"节点 visit 不匹配: 当前 {node.visit}, 请求 {resolved_visit}",
                        reason_code="node_visit_mismatch",
                    )
                if stage is not None and stage != node.stage:
                    raise ArrangementError("operator_message stage 与冻结节点阶段不一致",
                                           reason_code="stage_mismatch")
                if message_content_ref is None:
                    raise ArrangementError("operator_message 消息需要 content_ref",
                                           reason_code="message_content_required")
                resolved_branch = node.branch_id
                resolved_target = node.target_url
                if resolved_message_id is None:
                    resolved_message_id = (
                        f"msg:ins:{node.node_id}:v{resolved_visit}:operator:{resolved_request}"
                    )
        payload: dict[str, JsonValue] = {
            "request_id": resolved_request, "kind": kind, "scope": scope,
            "scope_refs": list(refs), "stage": stage,
            "payload_ref": content_ref_to_dict(payload_ref) if payload_ref is not None else None,
            "actor": actor_value, "expected_version": expected_version,
            "resume_policy": resume_policy,
        }
        if resolved_visit is not None:
            payload["visit"] = resolved_visit
        if resolved_branch is not None:
            payload["branch_id"] = resolved_branch
        if resolved_target is not None:
            payload["target_url"] = resolved_target
        if resolved_message_id is not None:
            payload["message_id"] = resolved_message_id
        if message_content_ref is not None:
            payload["content_ref"] = content_ref_to_dict(message_content_ref)
        event_id = f"ev:control.requested:{resolved_request}"
        existing = next((event for event in view.history if event.event_id == event_id), None)
        if existing is not None:
            if digest_json(existing.payload) != digest_json(normalize_json(payload)) or existing.actor != actor_value:
                raise IdempotencyConflictError(f"control request_id 重复但内容冲突: {resolved_request}")
            return ControlRequestRecord(
                request_id=resolved_request, kind=kind, scope=scope, scope_refs=refs, stage=stage,
                event_id=event_id, replayed=True,
                visit=(existing.payload.get("visit") if isinstance(existing.payload.get("visit"), int) else None),
                branch_id=existing.payload.get("branch_id") if isinstance(existing.payload.get("branch_id"), str) else None,
                target_url=existing.payload.get("target_url") if isinstance(existing.payload.get("target_url"), str) else None,
            )
        exact_operator_message = kind == "operator_message" and message_content_ref is not None
        if exact_operator_message and resolved_message_id is not None and message_content_ref is not None:
            existing_message = find_message_event(view, message_id=resolved_message_id)
            if existing_message is not None:
                existing_payload = existing_message.payload
                existing_node = (existing_payload.get("node_id")
                                 if isinstance(existing_payload.get("node_id"), str)
                                 else existing_message.node_id)
                existing_visit = (existing_payload.get("visit")
                                  if isinstance(existing_payload.get("visit"), int)
                                  else existing_message.visit)
                raw_ref = existing_payload.get("content_ref")
                same_ref = (isinstance(raw_ref, Mapping)
                            and content_ref_from_dict(raw_ref).digest == message_content_ref.digest)
                if not (existing_node == node_id_value and existing_visit == resolved_visit
                        and same_ref and existing_payload.get("source") == "operator"):
                    raise IdempotencyConflictError(f"节点消息幂等键冲突: {resolved_message_id}")
        if node is not None and (kind == "stop" or exact_operator_message):
            if node.status not in ACTIVE_NODE_STATUSES:
                raise ArrangementError(f"节点不在活动状态: {node.status}", reason_code="node_not_active")
        fence = WriteFence(kind="control", task_id=self.task_id, expected_version=expected_version)
        draft = EventDraft(
            event_id=event_id, type="control.requested", payload=payload, actor=actor_value,
            target_url=None,
        )
        tx = await self.task_store.begin(self.task_id, fence, expected_version=expected_version)
        try:
            await tx.append([draft])
            await tx.commit()
        except BaseException:
            rollback = getattr(tx, "rollback", None)
            if callable(rollback):
                try:
                    await rollback()
                except Exception:
                    pass
            raise
        return ControlRequestRecord(
            request_id=resolved_request, kind=kind, scope=scope, scope_refs=refs, stage=stage,
            event_id=event_id, replayed=False, visit=resolved_visit,
            branch_id=resolved_branch, target_url=resolved_target,
        )

    async def apply_control(self, request_id: str, *, actor: Mapping[str, JsonValue] | None = None) -> ControlOutcome:
        async with self._write_lock:
            fence = self.require_claim_fence()
            view, state = await self.load_state()
            info = state.control_requests.get(request_id)
            if info is None:
                raise ArrangementError(f"未知控制请求: {request_id}", reason_code="unknown_control_request")
            if info.applied is not None:
                return ControlOutcome(
                    request_id=request_id, kind=info.kind, result=info.applied,
                    reason_code=info.applied_reason, decision_id=info.applied_decision_id,
                    obligation_ids=(), replayed=True, visit=info.visit,
                    message_id=info.message_id,
                )
            request_payload = next(
                (event.payload for event in view.history
                 if event.type == "control.requested" and event.payload.get("request_id") == request_id),
                None,
            )
            input_digest = _control_payload_digest(request_payload or {})
            request = ControlRequest(
                task_id=self.task_id, request_id=request_id, kind=info.kind, scope=info.scope,
                scope_refs=info.scope_refs, stage=info.stage, payload_ref=info.payload_ref,
                actor=info.actor, expected_version=None, claim_generation=fence.generation,
                visit=info.visit, branch_id=info.branch_id, target_url=info.target_url,
                message_id=info.message_id, content_ref=info.content_ref,
            )
            holder: dict[str, str] = {}

            async def on_allow(tx: Any, decision_id: str, result: PolicyResult,
                               obligation_ids: tuple[str, ...]) -> None:
                outcome_value = "applied"
                reason_code = "control_applied"
                controls = state.controls
                stop_node: Any = None
                message_node: Any = None
                message_event_id: str | None = None
                if info.kind == "stop" and info.scope == "node":
                    node_id = info.scope_refs[-1] if info.scope_refs else ""
                    node = state.nodes.get(node_id)
                    if node is None:
                        outcome_value, reason_code = "rejected", "unknown_node"
                    elif info.branch_id is not None and info.branch_id != node.branch_id:
                        outcome_value, reason_code = "rejected", "node_branch_mismatch"
                    elif info.target_url is not None and info.target_url != node.target_url:
                        outcome_value, reason_code = "rejected", "node_target_mismatch"
                    elif info.visit is None:
                        outcome_value, reason_code = "rejected", "exact_visit_required"
                    elif node.visit != info.visit:
                        outcome_value, reason_code = "rejected", "node_visit_mismatch"
                    elif node.status == "finished":
                        if node.outcome == "stopped":
                            outcome_value, reason_code = "noop", "already_stopped"
                        else:
                            outcome_value, reason_code = "noop", "node_already_finished"
                    elif node.status == "forked" or node.status not in ACTIVE_NODE_STATUSES:
                        outcome_value, reason_code = "rejected", "node_not_active"
                    elif (node_id, info.visit) in controls.node_stops:
                        outcome_value, reason_code = "noop", "already_stopped"
                    else:
                        stop_node = node
                elif info.kind == "operator_message" and info.scope == "node" and (
                        info.content_ref is not None or info.message_id is not None):
                    node_id = info.scope_refs[-1] if info.scope_refs else ""
                    node = state.nodes.get(node_id)
                    if node is None:
                        outcome_value, reason_code = "rejected", "unknown_node"
                    elif info.branch_id is not None and info.branch_id != node.branch_id:
                        outcome_value, reason_code = "rejected", "node_branch_mismatch"
                    elif info.target_url is not None and info.target_url != node.target_url:
                        outcome_value, reason_code = "rejected", "node_target_mismatch"
                    elif info.visit is None or node.visit != info.visit:
                        outcome_value, reason_code = "rejected", "node_visit_mismatch"
                    elif info.stage is not None and info.stage != node.stage:
                        outcome_value, reason_code = "rejected", "stage_mismatch"
                    elif node.status not in ACTIVE_NODE_STATUSES:
                        outcome_value, reason_code = "rejected", "node_not_active"
                    elif info.content_ref is None or info.message_id is None:
                        outcome_value, reason_code = "rejected", "message_payload_required"
                    else:
                        existing_message = find_message_event(view, message_id=info.message_id)
                        if existing_message is not None:
                            ep = existing_message.payload
                            existing_node = ep.get("node_id") if isinstance(ep.get("node_id"), str) else existing_message.node_id
                            existing_visit = ep.get("visit") if isinstance(ep.get("visit"), int) else existing_message.visit
                            raw_existing_ref = ep.get("content_ref")
                            same_ref = (isinstance(raw_existing_ref, Mapping)
                                        and content_ref_from_dict(raw_existing_ref).digest == info.content_ref.digest)
                            if (existing_node == node_id and existing_visit == info.visit
                                    and same_ref and ep.get("source") == "operator"):
                                outcome_value, reason_code = "noop", "message_already_applied"
                                message_event_id = existing_message.event_id
                            else:
                                outcome_value, reason_code = "rejected", "message_id_conflict"
                        else:
                            message_node = node
                elif info.kind == "pause" and info.scope == "task" and controls.paused:
                    outcome_value, reason_code = "noop", "already_paused"
                elif info.kind == "resume" and info.scope == "task" and not controls.paused:
                    outcome_value, reason_code = "noop", "not_paused"
                elif info.kind == "stop" and controls.stopped and info.scope in ("task", "subtree"):
                    outcome_value, reason_code = "noop", "already_stopped"
                result_refs: list[JsonValue] = []
                if info.kind in ("continue", "wake", "deepen", "close_target"):
                    result_refs = list(info.scope_refs)
                elif info.kind == "stop" and info.scope == "node" and stop_node is not None:
                    result_refs = [stop_node.node_id]
                elif info.kind == "operator_message" and message_node is not None:
                    result_refs = [info.message_id or ""]
                applied_payload: dict[str, JsonValue] = {
                    "request_id": request_id, "result": outcome_value, "reason_code": reason_code,
                    "decision_id": decision_id, "result_refs": result_refs,
                }
                if info.visit is not None:
                    applied_payload["visit"] = info.visit
                if info.branch_id is not None:
                    applied_payload["branch_id"] = info.branch_id
                if info.target_url is not None:
                    applied_payload["target_url"] = info.target_url
                if info.message_id is not None:
                    applied_payload["message_id"] = info.message_id
                drafts = [EventDraft(
                    event_id=f"ev:control.applied:{request_id}", type="control.applied",
                    payload=applied_payload, actor=self.actor,
                )]
                if outcome_value == "applied":
                    if stop_node is not None and info.visit is not None:
                        stopped_draft = build_node_stopped_draft(
                            node_id=stop_node.node_id, branch_id=stop_node.branch_id,
                            visit=info.visit, node_type=stop_node.node_type, node_role=stop_node.role,
                            node_stage=stop_node.stage, owner_scope=stop_node.owner_scope,
                            target_url=stop_node.target_url, decision_id=decision_id,
                            request_id=request_id, actor=dict(actor) if actor is not None else self.actor,
                        )
                        drafts.append(stopped_draft)
                        holder["node_event_id"] = stopped_draft.event_id
                    if message_node is not None and info.content_ref is not None and info.message_id is not None:
                        sequence = operator_message_sequence(
                            view, node_id=message_node.node_id,
                            visit=info.visit if info.visit is not None else message_node.visit,
                        )
                        message_actor = dict(info.actor) if info.actor else dict(actor) if actor is not None else self.actor
                        message_draft = build_operator_message_draft(
                            node_id=message_node.node_id, branch_id=message_node.branch_id,
                            visit=info.visit if info.visit is not None else message_node.visit,
                            node_role=message_node.role, node_stage=message_node.stage,
                            owner_scope=message_node.owner_scope, target_url=message_node.target_url,
                            content_ref=info.content_ref, message_id=info.message_id,
                            request_id=request_id, sequence=sequence, actor=message_actor,
                            event_id=operator_message_event_id(
                                node_id=message_node.node_id,
                                visit=info.visit if info.visit is not None else message_node.visit,
                                message_id=info.message_id,
                            ),
                            control_request_id=request_id,
                        )
                        drafts.append(message_draft)
                        message_event_id = message_draft.event_id
                        holder["message_event_id"] = message_draft.event_id
                    next_status: str | None = None
                    if info.kind == "pause" and info.scope == "task":
                        next_status = "paused"
                    elif info.kind == "resume" and info.scope == "task":
                        next_status = "running"
                    elif info.kind == "stop" and info.scope in ("task", "subtree"):
                        next_status = "stopped"
                    if next_status is not None and next_status != state.task_status:
                        drafts.append(EventDraft(
                            event_id=f"ev:task.state_changed:{self.task_id}:control:{request_id}",
                            type="task.state_changed",
                            payload={
                                "status": next_status, "previous_status": state.task_status,
                                "reasons": [f"control:{info.kind}"], "decision_id": decision_id,
                                "terminal": False,
                            },
                            actor=self.actor,
                        ))
                await tx.append(drafts)
                holder["result"] = outcome_value
                holder["reason_code"] = reason_code
                if message_event_id is not None:
                    holder["message_event_id"] = message_event_id

            async def on_deny(tx: Any, decision_id: str, result: PolicyResult,
                              obligation_ids: tuple[str, ...]) -> None:
                outcome_value = "rejected"
                reason_code = result.reason_code or "denied"
                await tx.append([EventDraft(
                    event_id=f"ev:control.applied:{request_id}", type="control.applied",
                    payload={
                        "request_id": request_id, "result": outcome_value, "reason_code": reason_code,
                        "decision_id": decision_id, "result_refs": [],
                    },
                    actor=self.actor,
                )])
                holder["result"] = outcome_value
                holder["reason_code"] = reason_code

            commit = await self.committer.commit(
                task_id=self.task_id, fence=fence, hook="control", request=request,
                subject_ref=f"control:{request_id}", input_digest=input_digest,
                on_allow=on_allow, on_deny=on_deny, view=view,
                actor=dict(actor) if actor is not None else self.actor,
            )
            result_value = holder.get("result")
            reason_value = holder.get("reason_code")
            if commit.decision is Decision.ALLOW:
                return ControlOutcome(
                    request_id=request_id, kind=info.kind, result=result_value or "applied",
                    reason_code=reason_value or "control_applied", decision_id=commit.decision_id,
                    obligation_ids=commit.obligation_ids, replayed=False, visit=info.visit,
                    message_id=info.message_id, message_event_id=holder.get("message_event_id"),
                )
            return ControlOutcome(
                request_id=request_id, kind=info.kind, result=result_value or "rejected",
                reason_code=reason_value or (commit.result.reason_code or "denied"),
                decision_id=commit.decision_id, obligation_ids=commit.obligation_ids, replayed=False,
                visit=info.visit, message_id=info.message_id,
            )

    async def request_node_stop(self, node_id: str, *, visit: int | None = None,
                                expected_visit: int | None = None,
                                request_id: str | None = None,
                                expected_version: int | None = None,
                                actor: Mapping[str, JsonValue] | None = None,
                                branch_id: str | None = None, target_url: str | None = None,
                                ) -> ControlRequestRecord:
        if visit is None:
            visit = expected_visit
        elif expected_visit is not None and visit != expected_visit:
            raise ArrangementError("visit 与 expected_visit 冲突", reason_code="invalid_control")
        if visit is None:
            raise ArrangementError("精确 node stop 需要显式 visit", reason_code="exact_visit_required")
        return await self.request_control(
            "stop", scope="node", scope_refs=(node_id,), visit=visit, request_id=request_id,
            expected_version=expected_version, actor=actor, branch_id=branch_id,
            target_url=target_url,
        )

    async def request_node_continuation(self, node_id: str, kind: str = "continue", *,
                                        stage: str, visit: int | None = None,
                                        expected_visit: int | None = None,
                                        payload_ref: ContentRef | None = None,
                                        request_id: str | None = None,
                                        expected_version: int | None = None,
                                        actor: Mapping[str, JsonValue] | None = None,
                                        target_url: str | None = None,
                                        ) -> ControlRequestRecord:
        if kind not in ("continue", "wake"):
            raise ArrangementError("显式后继只支持 continue/wake", reason_code="invalid_control")
        if stage not in ALLOWED_STAGES:
            raise ArrangementError("continue/wake 需要显式合法 stage", reason_code="invalid_control")
        if visit is None:
            visit = expected_visit
        elif expected_visit is not None and visit != expected_visit:
            raise ArrangementError("visit 与 expected_visit 冲突", reason_code="invalid_control")
        view, state = await self.load_state()
        node = state.nodes.get(node_id)
        if node is None:
            raise ArrangementError(f"未知节点: {node_id}", reason_code="unknown_node")
        if node.status != "finished":
            raise ArrangementError(f"节点尚未完成: {node_id}", reason_code="source_not_finished")
        if visit is not None and visit != node.visit:
            raise ArrangementError("节点 visit 不匹配", reason_code="node_visit_mismatch")
        if payload_ref is not None:
            await self.task_store.get_content(payload_ref)
        return await self.request_control(
            kind, scope="node", scope_refs=(node_id,), stage=stage, payload_ref=payload_ref,
            request_id=request_id, expected_version=expected_version, actor=actor,
            visit=node.visit, branch_id=node.branch_id,
            target_url=target_url if target_url is not None else node.target_url,
        )

    async def send_node_message(
        self, node_id: str,
        content: str | bytes | ContentRef | None = None, *,
        text: str | None = None, message: str | None = None,
        content_ref: ContentRef | None = None, payload_ref: ContentRef | None = None,
        visit: int | None = None, expected_visit: int | None = None, stage: str | None = None,
        message_id: str | None = None, request_id: str | None = None,
        idempotency_key: str | None = None, expected_version: int | None = None,
        actor: Mapping[str, JsonValue] | None = None,
        branch_id: str | None = None, target_url: str | None = None,
    ) -> NodeMessageRecord:
        if expected_visit is not None:
            if visit is not None and visit != expected_visit:
                raise ArrangementError("visit 与 expected_visit 冲突", reason_code="invalid_control")
            visit = expected_visit
        if message is not None:
            if text is not None:
                raise ArrangementError("message 与 text 只能提供一个", reason_code="invalid_content")
            text = message
        if payload_ref is not None:
            if content_ref is not None:
                raise ArrangementError("payload_ref 与 content_ref 只能提供一个", reason_code="invalid_content")
            content_ref = payload_ref
        if request_id is not None and idempotency_key is not None and request_id != idempotency_key:
            raise ArrangementError("request_id 与 idempotency_key 冲突", reason_code="invalid_control")
        request_key = request_id or idempotency_key
        if type(node_id) is not str or not node_id:
            raise ArrangementError("node_id 必须是非空字符串", reason_code="invalid_control")
        if visit is not None and (type(visit) is not int or visit < 1):
            raise ArrangementError("visit 必须是正整数", reason_code="invalid_control")
        if stage is not None and stage not in ALLOWED_STAGES:
            raise ArrangementError("stage 不合法", reason_code="invalid_control")
        if message_id is not None and (type(message_id) is not str or not message_id):
            raise ArrangementError("message_id 必须是非空字符串", reason_code="invalid_control")
        if request_key is not None and (type(request_key) is not str or not request_key):
            raise ArrangementError("request_id/idempotency_key 必须是非空字符串", reason_code="invalid_control")
        if isinstance(content, ContentRef):
            if content_ref is not None and content_ref != content:
                raise ArrangementError("content_ref 参数冲突", reason_code="invalid_content")
            content_ref = content
        elif content is not None and text is not None:
            raise ArrangementError("content 与 text 只能提供一个", reason_code="invalid_content")
        elif isinstance(content, str) and text is None:
            text = content
        view, state = await self.load_state()
        node = state.nodes.get(node_id)
        if node is None:
            raise ArrangementError(f"未知节点: {node_id}", reason_code="unknown_node")
        if branch_id is not None and branch_id != node.branch_id:
            raise ArrangementError("branch_id 与节点归属不一致", reason_code="branch_mismatch")
        if target_url is not None and target_url != node.target_url:
            raise ArrangementError("target_url 与节点归属不一致", reason_code="target_mismatch")
        resolved_visit = visit if visit is not None else node.visit
        if resolved_visit != node.visit:
            raise ArrangementError("消息只能追加到节点当前精确 visit", reason_code="node_visit_mismatch")
        if node.status not in ACTIVE_NODE_STATUSES:
            raise ArrangementError(f"节点不在活动状态: {node.status}", reason_code="node_not_active")
        if stage is not None and stage != node.stage:
            raise ArrangementError("stage 与冻结节点阶段不一致", reason_code="stage_mismatch")
        if content_ref is not None and text is not None:
            raise ArrangementError("content_ref 与 text 只能提供一个", reason_code="invalid_content")
        if content_ref is not None:
            if not isinstance(content_ref, ContentRef):
                raise ArrangementError("content_ref 必须是 ContentRef", reason_code="invalid_content")
            await self.task_store.get_content(content_ref)
            resolved_ref = content_ref
        elif isinstance(content, (bytes, bytearray)) and text is None:
            raw = bytes(content)
            if not raw:
                raise ArrangementError("消息正文不能为空", reason_code="invalid_content")
            resolved_ref = await self.task_store.put_content(
                raw, encoding="utf-8", media_type="text/plain; charset=utf-8")
        elif isinstance(text, str):
            if not text:
                raise ArrangementError("消息正文不能为空", reason_code="invalid_content")
            resolved_ref = await self.task_store.put_content(
                text.encode("utf-8"), encoding="utf-8", media_type="text/plain; charset=utf-8")
        else:
            raise ArrangementError("节点消息需要非空 text 或 content_ref", reason_code="invalid_content")
        if message_id is None:
            suffix = request_key or uuid4().hex
            message_id = f"msg:ins:{node_id}:v{resolved_visit}:operator:{suffix}"
        request_key_for_event = request_key
        existing = find_message_event(view, message_id=message_id)
        if existing is None and request_key_for_event is not None:
            existing = find_message_event(view, request_id=request_key_for_event)
        if existing is not None:
            payload = existing.payload
            existing_ref_raw = payload.get("content_ref")
            same_ref = (isinstance(existing_ref_raw, Mapping)
                        and content_ref_from_dict(existing_ref_raw).digest == resolved_ref.digest)
            existing_node = payload.get("node_id") if isinstance(payload.get("node_id"), str) else existing.node_id
            existing_visit = payload.get("visit") if isinstance(payload.get("visit"), int) else existing.visit
            if (existing_node == node_id and existing_visit == resolved_visit and same_ref
                    and payload.get("source") == "operator"
                    and payload.get("message_id") == message_id):
                return NodeMessageRecord(
                    task_id=self.task_id, node_id=node_id, branch_id=node.branch_id,
                    visit=resolved_visit, stage=node.stage, message_id=str(payload.get("message_id") or message_id),
                    event_id=existing.event_id, seq=existing.seq, content_ref=resolved_ref,
                    request_id=payload.get("request_id") if isinstance(payload.get("request_id"), str) else request_key,
                    sequence=int(payload.get("sequence") or 0), replayed=True,
                )
            raise IdempotencyConflictError(f"节点消息幂等键冲突: {message_id or request_key}")
        sequence = operator_message_sequence(view, node_id=node_id, visit=resolved_visit)
        actor_value = normalize_json(dict(actor) if actor is not None else {"kind": "operator", "id": "operator"})
        assert isinstance(actor_value, dict)
        event_id = operator_message_event_id(
            node_id=node_id, visit=resolved_visit, message_id=message_id,
            request_key=request_key_for_event,
        )
        draft = build_operator_message_draft(
            node_id=node_id, branch_id=node.branch_id, visit=resolved_visit,
            node_role=node.role, node_stage=node.stage, owner_scope=node.owner_scope,
            target_url=node.target_url, content_ref=resolved_ref, message_id=message_id,
            request_id=request_key or message_id, sequence=sequence, actor=actor_value,
            event_id=event_id,
        )
        fence = WriteFence(kind="control", task_id=self.task_id, expected_version=expected_version)
        tx = await self.task_store.begin(self.task_id, fence, expected_version=expected_version)
        try:
            committed = await tx.append([draft])
            await tx.commit()
        except BaseException:
            rollback = getattr(tx, "rollback", None)
            if callable(rollback):
                try:
                    await rollback()
                except Exception:
                    pass
            raise
        return NodeMessageRecord(
            task_id=self.task_id, node_id=node_id, branch_id=node.branch_id,
            visit=resolved_visit, stage=node.stage, message_id=message_id,
            event_id=event_id, seq=committed[0].seq if committed else 0,
            content_ref=resolved_ref, request_id=request_key or message_id,
            sequence=sequence, replayed=False,
        )

    async def append_node_message(self, node_id: str, content: str | bytes | ContentRef | None = None,
                                  **kwargs: Any) -> NodeMessageRecord:
        return await self.send_node_message(node_id, content, **kwargs)

    async def append_operator_message(self, node_id: str, content: str | bytes | ContentRef | None = None,
                                      **kwargs: Any) -> NodeMessageRecord:
        return await self.send_node_message(node_id, content, **kwargs)

    async def send_operator_message(self, node_id: str, content: str | bytes | ContentRef | None = None,
                                    **kwargs: Any) -> NodeMessageRecord:
        return await self.send_node_message(node_id, content, **kwargs)

    async def node_conversation(self, node_id: str, visit: int | None = None, *,
                                system_prompt: str | None = None) -> tuple[Any, ...]:
        view, state = await self.load_state()
        node = state.nodes.get(node_id)
        if node is None:
            raise ArrangementError(f"未知节点: {node_id}", reason_code="unknown_node")
        resolved_visit = visit if visit is not None else node.visit
        return project_node_conversation(view, node_id=node_id, visit=resolved_visit,
                                         system_prompt=system_prompt)

    async def node_messages(self, node_id: str, visit: int | None = None, *,
                            system_prompt: str | None = None) -> tuple[Any, ...]:
        return await self.node_conversation(node_id, visit, system_prompt=system_prompt)


    async def apply_pending_controls(self) -> tuple[ControlOutcome, ...]:
        view, state = await self.load_state()
        outcomes: list[ControlOutcome] = []
        pending = sorted(
            (info for info in state.control_requests.values() if info.applied is None),
            key=lambda info: info.requested_seq,
        )
        for info in pending:
            outcomes.append(await self.apply_control(info.request_id))
        return tuple(outcomes)

    async def recover(self) -> ArrangementRecovery:
        view, state = await self.load_state()
        branches = tuple(branch.summary() for branch in sorted(state.branches.values(), key=lambda item: item.branch_id))
        nodes = tuple(node.summary() for node in sorted(state.nodes.values(), key=lambda item: item.node_id))
        snapshot_seq = view.snapshot.snapshot_seq if view.snapshot is not None else 0
        return ArrangementRecovery(
            task_id=self.task_id, last_seq=view.last_seq, snapshot_seq=snapshot_seq,
            branches=branches, nodes=nodes,
            paused=state.controls.paused, stopped=state.controls.stopped,
            closed_targets=tuple(sorted(state.controls.closed_targets)),
            open_obligation_ids=state.open_obligation_ids(),
            pending_obligation_nodes=self.pending_obligation_nodes(state),
            delivery=state.delivery_summary(),
            task_status=state.task_status, terminal=state.task_terminal,
        )

    # ------------------------------------------------- obligation satisfaction
    async def satisfy_obligation(
        self, obligation_id: str, *, proof_ref: ContentRef | None = None,
        operation_id: str | None = None, facts: Mapping[str, JsonValue] | None = None,
    ) -> ObligationSatisfaction:
        """经 H-RESULT 证明验真后提交 obligation.satisfied（节点须先真实完成）。"""
        async with self._write_lock:
            fence = self.require_claim_fence()
            view, state = await self.load_state()
            record = state.ledger.by_id.get(obligation_id)
            if record is None:
                raise ArrangementError(f"未知义务: {obligation_id}", reason_code="unknown_obligation")
            if record.status == "satisfied":
                return ObligationSatisfaction(
                    obligation_id=obligation_id, satisfied=True, reason_code="already_satisfied",
                    proof_ref=record.proof_ref, replayed=True,
                )
            if proof_ref is None or not isinstance(proof_ref, ContentRef):
                raise ArrangementError("义务满足需要 proof_ref ContentRef", reason_code="proof_required")
            await self.task_store.get_content(proof_ref)
            if record.node_id is None:
                raise ArrangementError(f"义务尚未排入节点: {obligation_id}", reason_code="obligation_not_scheduled")
            node = state.nodes.get(record.node_id)
            if node is None or node.status != "finished":
                raise ArrangementError(
                    f"义务节点尚未完成: {record.node_id}", reason_code="obligation_node_unfinished",
                )
            if node.outcome not in ("completed", "no_model_completed"):
                raise ArrangementError(
                    f"义务节点结果不是可证明完成: {node.outcome}", reason_code="obligation_node_unfinished",
                )
            request = NodeResultRequest(
                task_id=self.task_id, branch_id=node.branch_id, node_id=node.node_id,
                visit=node.visit, node_type=record.node_type, role=record.role, stage=record.stage,
                owner_scope=record.owner_scope, outcome="completed", target_url=record.target_url,
                result_ref=proof_ref, result_digest=proof_ref.digest, subject=dict(record.subject),
                facts={
                    "obligation_id": obligation_id, "proof_kind": record.proof_kind,
                    "proof_digest": proof_ref.digest, "obligation_satisfaction": True,
                    **dict(facts or {}),
                },
                claim_generation=fence.generation,
            )
            input_digest = digest_json({
                "obligation_id": obligation_id, "node_id": node.node_id, "visit": node.visit,
                "proof_digest": proof_ref.digest, "proof_kind": record.proof_kind,
            })
            subject_ref = f"obligation:{obligation_id}:proof"

            async def on_allow(tx: Any, decision_id: str, result: PolicyResult,
                               obligation_ids: tuple[str, ...]) -> None:
                satisfaction = await build_satisfaction_draft(
                    self.task_store, view, obligation_id=obligation_id, node_id=node.node_id,
                    proof_ref=proof_ref, proof_digest=proof_ref.digest, decision_id=decision_id,
                    actor=self.actor,
                )
                await tx.append([satisfaction])

            commit = await self.committer.commit(
                task_id=self.task_id, fence=fence, hook="node_result", request=request,
                subject_ref=subject_ref, input_digest=input_digest,
                on_allow=on_allow, view=view, actor=self.actor,
                branch_id=node.branch_id, target_url=record.target_url,
                completion_scope="obligation",
            )
            allowed = commit.decision is Decision.ALLOW
            return ObligationSatisfaction(
                obligation_id=obligation_id, satisfied=allowed,
                decision_id=commit.decision_id,
                reason_code="obligation_satisfied" if allowed else (commit.result.reason_code or "denied"),
                proof_ref=proof_ref if allowed else None,
                obligation_ids=commit.obligation_ids, replayed=False,
            )


__all__ = [
    "EventSequencer", "RuntimeConcurrency", "Snapshotter", "TaskRuntime",
]
