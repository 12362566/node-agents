"""TreeArrange：任务级根编排，只派发/等待/选择直属分支交付，目标分支内嵌 AutoNode。"""
from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any
from uuid import uuid4

from ..contracts import (
    ContentRef, EventDraft, JsonValue, TaskSnapshot, TaskView, WriteFence, content_ref_from_dict,
    content_ref_to_dict, digest_json, normalize_json,
)
from ..errors import IdempotencyConflictError
from ..policy import CompletionRequest, Decision, DispatchRequest, PolicyResult, sanitize_error_message
from .auto_node import AutoNode, catalog_allows
from .contracts import (
    ALLOWED_OWNER_SCOPES, ALLOWED_STAGES, ArrangementError, ArrangementRecovery, BranchOutcome,
    BranchRef, ControlOutcome, ControlRequestRecord, DeliveryRef, PolicyRejectedError,
    ROOT_BRANCH_ID, ROOT_NODE_ID, TaskOutcome, WaitOutcome,
)
from .runtime import TaskRuntime
from .state import ArrangementState, BranchRecord

ROOT_ACTIONS = (
    "spawn_target_branch", "spawn_review_branch", "spawn_cleanup_branch",
    "materialize_obligation", "materialize_obligations", "wait",
    "select_delivery", "finish_root", "request_control", "apply_control",
)


class TreeArrange:
    """任务根：一个业务任务 = 一个 Task；根不持有目标工具，只管理直属分支交付。"""

    def __init__(
        self, runtime: TaskRuntime, *, root_node_id: str = ROOT_NODE_ID,
        fence: WriteFence | None = None, actor: Mapping[str, JsonValue] | None = None,
        target_node_type: str = "worker_node", target_role: str = "worker",
        review_node_type: str = "review_node", review_role: str = "reviewer",
        cleanup_node_type: str = "cleanup_node", cleanup_role: str = "worker",
    ) -> None:
        if runtime.catalog is None:
            raise ArrangementError("TreeArrange 需要插件节点目录 catalog", reason_code="node_catalog_required")
        if fence is not None and fence.task_id != runtime.task_id:
            raise ValueError("fence.task_id 与 TaskRuntime 任务不一致")
        self.runtime = runtime
        self.root_node_id = root_node_id
        self._fence = fence
        self._actor: dict[str, JsonValue] | None = dict(actor) if actor is not None else None
        self._target_node_type = target_node_type
        self._target_role = target_role
        self._review_node_type = review_node_type
        self._review_role = review_role
        self._cleanup_node_type = cleanup_node_type
        self._cleanup_role = cleanup_role
        self._auto = AutoNode(runtime, fence=fence, actor=self._actor)

    @property
    def fence(self) -> WriteFence | None:
        return self._fence if self._fence is not None else self.runtime.fence

    @property
    def actor(self) -> Mapping[str, JsonValue]:
        return self._actor if self._actor is not None else self.runtime.actor

    @property
    def auto_node(self) -> AutoNode:
        return self._auto

    def root_tools(self) -> tuple[str, ...]:
        """根不持有任何目标工具；只允许经框架方法派发/等待/选择交付。"""
        return ()

    def root_actions(self) -> tuple[str, ...]:
        return ROOT_ACTIONS

    def _require_fence(self) -> WriteFence:
        fence = self.fence
        if fence is None or fence.kind != "claim" or fence.task_id != self.runtime.task_id:
            raise ArrangementError("编排写需要当前任务的 claim WriteFence", reason_code="claim_fence_required")
        return fence

    @staticmethod
    def _normalize_subject(subject: Mapping[str, JsonValue] | None) -> dict[str, JsonValue]:
        if subject is None:
            return {}
        if not isinstance(subject, Mapping):
            raise ArrangementError("subject 必须是 JSON 对象", reason_code="dispatch_invalid")
        try:
            return dict(normalize_json(dict(subject)))  # type: ignore[arg-type]
        except ValueError as exc:
            raise ArrangementError(f"subject 非法: {exc}", reason_code="dispatch_invalid") from None

    async def _verify_content(self, ref: ContentRef, *, name: str) -> ContentRef:
        if not isinstance(ref, ContentRef):
            raise ArrangementError(f"{name} 必须是 ContentRef", reason_code="dispatch_invalid")
        await self.runtime.task_store.get_content(ref)
        return ref

    # ---------------------------------------------------------- pairing methods
    async def recover(self) -> ArrangementRecovery:
        return await self.runtime.recover()

    async def save_snapshot(self, *, status: str | None = None) -> TaskSnapshot:
        return await self.runtime.save_snapshot(status=status)

    async def request_control(self, kind: str, **kwargs: Any) -> ControlRequestRecord:
        return await self.runtime.request_control(kind, **kwargs)

    async def apply_control(self, request_id: str) -> ControlOutcome:
        return await self.runtime.apply_control(request_id)

    async def apply_pending_controls(self) -> tuple[ControlOutcome, ...]:
        return await self.runtime.apply_pending_controls()

    async def pending_obligation_nodes(self) -> tuple[Any, ...]:
        _, state = await self.runtime.load_state()
        return self.runtime.pending_obligation_nodes(state)

    # -------------------------------------------------------------- branch spawn
    async def _spawn_branch(
        self, *, kind: str, operation_id: str, target_url: str | None, node_type: str, role: str,
        stage: str, owner_scope: str, subject: Mapping[str, JsonValue] | None,
        inputs_ref: ContentRef, source_refs: Sequence[str], reason: str,
        obligation_id: str | None = None, node_id_override: str | None = None,
        parent_branch_id: str | None = None,
    ) -> BranchRef:
        if kind not in ("target", "review", "cleanup", "finalization"):
            raise ArrangementError(f"未知分支类型: {kind}", reason_code="dispatch_invalid")
        if owner_scope not in ALLOWED_OWNER_SCOPES:
            raise ArrangementError(f"owner_scope 非法: {owner_scope}", reason_code="dispatch_invalid")
        if owner_scope == "target" and (type(target_url) is not str or not target_url):
            raise ArrangementError("target 域分支需要精确 target_url", reason_code="dispatch_invalid")
        if owner_scope == "task" and target_url is not None:
            raise ArrangementError("task 域分支不得携带 target_url", reason_code="dispatch_invalid")
        if stage not in ALLOWED_STAGES:
            raise ArrangementError(f"stage 非法: {stage}", reason_code="dispatch_invalid")
        if not node_type or not role:
            raise ArrangementError("node_type/role 不能为空", reason_code="dispatch_invalid")
        if not catalog_allows(self.runtime.catalog, node_type=node_type, role=role, stage=stage,
                              owner_scope=owner_scope, target_url=target_url):
            raise ArrangementError("节点类型/角色/阶段/owner_scope 不在插件注册目录", reason_code="dispatch_invalid")
        if type(operation_id) is not str or not operation_id:
            raise ArrangementError("operation_id 不能为空", reason_code="dispatch_invalid")
        normalized_subject = self._normalize_subject(subject)
        refs = tuple(source_refs)
        if any(type(item) is not str or not item for item in refs):
            raise ArrangementError("source_refs 必须是非空字符串序列", reason_code="dispatch_invalid")
        await self._verify_content(inputs_ref, name="inputs_ref")
        if type(reason) is not str or not reason:
            raise ArrangementError("reason 不能为空", reason_code="dispatch_invalid")
        branch_id = self.runtime.branch_id_for(operation_id)
        node_id = node_id_override or self.runtime.node_id_for(operation_id)
        async with self.runtime.write_lock:
            fence = self._require_fence()
            view, state = await self.runtime.load_state()
            self.runtime.guard_mutation(state, target_url=target_url)
            existing = state.branches.get(branch_id)
            if existing is not None:
                same = (existing.kind == kind and existing.node_id == node_id
                        and existing.node_type == node_type and existing.role == role
                        and existing.stage == stage and existing.owner_scope == owner_scope
                        and existing.target_url == target_url
                        and existing.inputs_ref is not None and existing.inputs_ref.digest == inputs_ref.digest
                        and digest_json(existing.subject) == digest_json(normalized_subject)
                        and existing.source_refs == refs
                        and existing.obligation_id == obligation_id)
                if not same:
                    raise IdempotencyConflictError(f"branch operation_id 重复但内容冲突: {operation_id}")
                return BranchRef(
                    task_id=self.runtime.task_id, branch_id=branch_id, kind=kind, node_id=node_id,
                    node_type=node_type, role=role, stage=stage, owner_scope=owner_scope,
                    target_url=target_url, subject=normalized_subject, inputs_ref=inputs_ref,
                    decision_id=existing.decision_id, obligation_ids=(), replayed=True,
                )
            if obligation_id is not None:
                obligation = state.ledger.by_id.get(obligation_id)
                if obligation is None:
                    raise ArrangementError(f"未知义务: {obligation_id}", reason_code="unknown_obligation")
                if obligation.status == "satisfied":
                    raise ArrangementError(f"义务已满足: {obligation_id}", reason_code="obligation_already_satisfied")
            existing_node = state.nodes.get(node_id)
            if existing_node is not None and existing_node.materialized:
                raise ArrangementError(f"分支节点已存在: {node_id}", reason_code="node_operation_conflict")
            request = DispatchRequest(
                task_id=self.runtime.task_id, branch_id=branch_id, kind=kind, node_type=node_type,
                role=role, stage=stage, owner_scope=owner_scope, target_url=target_url,
                subject=dict(normalized_subject), inputs_ref=inputs_ref, source_refs=refs,
                parent_branch_id=parent_branch_id, operation_id=operation_id,
                claim_generation=fence.generation,
            )
            input_digest = digest_json({
                "kind": kind, "branch_id": branch_id, "node_id": node_id,
                "node_type": node_type, "role": role, "stage": stage,
                "owner_scope": owner_scope, "target_url": target_url,
                "subject": dict(normalized_subject), "inputs_ref": content_ref_to_dict(inputs_ref),
                "source_refs": list(refs), "operation_id": operation_id, "reason": reason,
            })

            async def on_allow(tx: Any, decision_id: str, result: PolicyResult,
                               obligation_ids: tuple[str, ...]) -> None:
                await tx.append([
                    EventDraft(
                        event_id=f"ev:branch.spawned:{branch_id}", type="branch.spawned",
                        payload={
                            "branch_id": branch_id, "parent_branch_id": parent_branch_id,
                            "kind": kind, "node_id": node_id, "role": role, "stage": stage,
                            "owner_scope": owner_scope, "target_url": target_url,
                            "subject": normalized_subject, "node_type": node_type,
                            "inputs_ref": content_ref_to_dict(inputs_ref),
                            "source_refs": list(refs), "decision_id": decision_id,
                            "reason": reason, "operation_id": operation_id,
                            "obligation_id": obligation_id,
                        },
                        branch_id=branch_id, node_id=node_id, role=role, stage=stage,
                        owner_scope=owner_scope, target_url=target_url, actor=dict(self.actor),
                    ),
                    EventDraft(
                        event_id=f"ev:node.created:{node_id}", type="node.created",
                        payload={
                            "node_id": node_id, "branch_id": branch_id,
                            "parent_node_id": None, "node_type": node_type, "role": role,
                            "stage": stage, "owner_scope": owner_scope,
                            "target_url": target_url, "subject": normalized_subject,
                            "inputs_ref": content_ref_to_dict(inputs_ref),
                            "source_refs": list(refs), "decision_id": decision_id,
                            "operation": operation_id,
                        },
                        branch_id=branch_id, node_id=node_id, visit=1, role=role, stage=stage,
                        owner_scope=owner_scope, target_url=target_url, actor=dict(self.actor),
                    ),
                ])

            commit = await self.runtime.committer.commit(
                task_id=self.runtime.task_id, fence=fence, hook="dispatch", request=request,
                subject_ref=f"dispatch:{kind}:{branch_id}:{node_id}", input_digest=input_digest,
                on_allow=on_allow, view=view, actor=dict(self.actor),
                branch_id=branch_id, target_url=target_url, obligation_branch_id=branch_id,
            )
            if commit.decision is Decision.ALLOW:
                return BranchRef(
                    task_id=self.runtime.task_id, branch_id=branch_id, kind=kind, node_id=node_id,
                    node_type=node_type, role=role, stage=stage, owner_scope=owner_scope,
                    target_url=target_url, subject=normalized_subject, inputs_ref=inputs_ref,
                    decision_id=commit.decision_id, obligation_ids=commit.obligation_ids,
                    replayed=False,
                )
            raise PolicyRejectedError(
                hook="dispatch", reason_code=commit.result.reason_code or "denied",
                message=commit.result.message, decision_id=commit.decision_id,
                obligation_ids=commit.obligation_ids,
            )

    async def spawn_target_branch(
        self, target_url: str, initial_stage: str, inputs_ref: ContentRef, *,
        initial_node_type: str | None = None, role: str | None = None,
        owner_scope: str = "target", subject: Mapping[str, JsonValue] | None = None,
        source_refs: Sequence[str] = (), operation_id: str | None = None,
        reason: str = "target_branch",
    ) -> BranchRef:
        if owner_scope != "target":
            raise ArrangementError("目标分支 owner_scope 必须为 target", reason_code="dispatch_invalid")
        if type(target_url) is not str or not target_url:
            raise ArrangementError("target_url 必须是非空精确目标", reason_code="dispatch_invalid")
        if initial_stage not in ALLOWED_STAGES:
            raise ArrangementError(f"initial_stage 非法: {initial_stage}", reason_code="dispatch_invalid")
        return await self._spawn_branch(
            kind="target", operation_id=operation_id or ("target:" + uuid4().hex),
            target_url=target_url, node_type=initial_node_type or self._target_node_type,
            role=role or self._target_role, stage=initial_stage, owner_scope="target",
            subject=subject, inputs_ref=inputs_ref, source_refs=source_refs,
            reason=reason, parent_branch_id=None,
        )

    async def spawn_review_branch(
        self, obligation_id: str | None = None, *, target_url: str | None = None,
        inputs_ref: ContentRef | None = None, stage: str | None = None,
        node_type: str | None = None, role: str | None = None, owner_scope: str | None = None,
        subject: Mapping[str, JsonValue] | None = None, source_refs: Sequence[str] = (),
        operation_id: str | None = None, reason: str = "review_branch",
    ) -> BranchRef:
        view, state = await self.runtime.load_state()
        obligation = state.ledger.by_id.get(obligation_id) if obligation_id else None
        if obligation_id is not None and obligation is None:
            raise ArrangementError(f"未知义务: {obligation_id}", reason_code="unknown_obligation")
        resolved_target = target_url if target_url is not None else (obligation.target_url if obligation else None)
        resolved_scope = (owner_scope or (obligation.owner_scope if obligation else None)
                          or ("target" if resolved_target else "task"))
        resolved_inputs = (inputs_ref or (obligation.inputs_ref if obligation else None)
                           or self.runtime.task_input_ref(view))
        resolved_stage = stage or (obligation.stage if obligation and obligation.stage in ALLOWED_STAGES
                                   else "verification")
        resolved_node_type = (node_type or (obligation.node_type if obligation else None)
                              or self._review_node_type)
        resolved_role = role or (obligation.role if obligation else None) or self._review_role
        resolved_subject = dict(subject) if subject is not None else (
            dict(obligation.subject) if obligation is not None else {})
        if obligation_id is not None:
            resolved_subject.setdefault("obligation_id", obligation_id)
        extra_refs: list[str] = []
        if obligation_id is not None:
            extra_refs.append(f"obligation:{obligation_id}")
        if obligation is not None:
            extra_refs.extend(obligation.source_refs)
        refs = tuple(dict.fromkeys((*source_refs, *extra_refs)))
        op = operation_id or (f"review:{obligation_id}" if obligation_id else "review:" + uuid4().hex)
        node_id_override = obligation.node_id if obligation is not None and obligation.node_id else None
        return await self._spawn_branch(
            kind="review", operation_id=op, target_url=resolved_target,
            node_type=resolved_node_type, role=resolved_role,
            stage=resolved_stage, owner_scope=resolved_scope, subject=resolved_subject,
            inputs_ref=resolved_inputs, source_refs=refs, reason=reason,
            obligation_id=obligation_id, node_id_override=node_id_override, parent_branch_id=None,
        )

    async def materialize_obligation(
        self, obligation_id: str, *, branch_kind: str | None = None,
        operation_id: str | None = None, stage: str | None = None,
    ) -> BranchRef | None:
        """按已声明义务物化 review/cleanup 分支与节点（复用 obligation.node_id，幂等）。"""
        if type(obligation_id) is not str or not obligation_id:
            raise ArrangementError("物化义务需要 obligation_id", reason_code="obligation_required")
        view, state = await self.runtime.load_state()
        obligation = state.ledger.by_id.get(obligation_id)
        if obligation is None:
            raise ArrangementError(f"未知义务: {obligation_id}", reason_code="unknown_obligation")
        if obligation.status == "satisfied":
            raise ArrangementError(f"义务已满足: {obligation_id}", reason_code="obligation_already_satisfied")
        kind = branch_kind
        if kind is None:
            if obligation.kind == "cleanup":
                kind = "cleanup"
            elif obligation.kind == "review":
                kind = "review"
            else:
                return None
        if kind not in ("review", "cleanup"):
            raise ArrangementError(f"义务只能物化为 review/cleanup 分支: {kind}", reason_code="obligation_branch_invalid")
        existing_node = state.nodes.get(obligation.node_id) if obligation.node_id else None
        if existing_node is not None and existing_node.materialized:
            existing_branch = next((item for item in state.branches.values()
                                    if item.node_id == existing_node.node_id), None)
            if existing_branch is None:
                return None
            if existing_branch.kind != kind:
                raise ArrangementError(
                    f"义务节点已物化为其他分支类型: {existing_branch.kind}",
                    reason_code="obligation_node_already_materialized",
                )
        if kind == "cleanup":
            return await self.spawn_cleanup_branch(
                obligation_id, operation_id=operation_id or f"cleanup:{obligation_id}",
                stage=stage, node_type=obligation.node_type, role=obligation.role,
                owner_scope=obligation.owner_scope, target_url=obligation.target_url,
                inputs_ref=obligation.inputs_ref, subject=dict(obligation.subject),
                source_refs=obligation.source_refs,
            )
        return await self.spawn_review_branch(
            obligation_id, operation_id=operation_id or f"review:{obligation_id}",
            stage=stage, node_type=obligation.node_type, role=obligation.role,
            owner_scope=obligation.owner_scope, target_url=obligation.target_url,
            inputs_ref=obligation.inputs_ref, subject=dict(obligation.subject),
            source_refs=obligation.source_refs,
        )

    async def materialize_obligations(
        self, obligation_ids: Sequence[str] | None = None,
    ) -> tuple[BranchRef, ...]:
        """批量物化已排入的 review/cleanup 义务分支；未指定时只物化尚未物化的义务。"""
        view, state = await self.runtime.load_state()
        if obligation_ids is None:
            selected_ids: list[str] = []
            for record in state.ledger.records:
                if record.status != "scheduled" or record.kind not in ("review", "cleanup"):
                    continue
                node = state.nodes.get(record.node_id) if record.node_id else None
                if node is not None and node.materialized:
                    continue
                selected_ids.append(record.obligation_id)
        else:
            selected_ids = [str(item) for item in obligation_ids]
        result: list[BranchRef] = []
        for obligation_id in selected_ids:
            branch = await self.materialize_obligation(obligation_id)
            if branch is not None:
                result.append(branch)
        return tuple(result)

    async def spawn_cleanup_branch(
        self, obligation_id: str, *, target_url: str | None = None,
        inputs_ref: ContentRef | None = None, stage: str | None = None,
        node_type: str | None = None, role: str | None = None,
        owner_scope: str | None = None, subject: Mapping[str, JsonValue] | None = None,
        source_refs: Sequence[str] = (), operation_id: str | None = None,
        reason: str = "cleanup_branch",
    ) -> BranchRef:
        if type(obligation_id) is not str or not obligation_id:
            raise ArrangementError("cleanup 分支需要 obligation_id", reason_code="obligation_required")
        view, state = await self.runtime.load_state()
        obligation = state.ledger.by_id.get(obligation_id)
        if obligation is None:
            raise ArrangementError(f"未知义务: {obligation_id}", reason_code="unknown_obligation")
        op = operation_id or f"cleanup:{obligation_id}"
        branch_id = self.runtime.branch_id_for(op)
        node_id_override = obligation.node_id or self.runtime.node_id_for(op)
        if branch_id not in state.branches:
            if obligation.status == "satisfied":
                raise ArrangementError(f"义务已满足: {obligation_id}", reason_code="obligation_already_satisfied")
            existing_node = state.nodes.get(node_id_override)
            if existing_node is not None and existing_node.materialized:
                raise ArrangementError(
                    f"义务节点已物化: {node_id_override}", reason_code="obligation_node_already_materialized",
                )
        resolved_target = target_url if target_url is not None else obligation.target_url
        resolved_scope = owner_scope or ("target" if resolved_target else obligation.owner_scope)
        resolved_stage = stage or (obligation.stage if obligation.stage in ALLOWED_STAGES else "cleanup")
        resolved_node_type = node_type or obligation.node_type or self._cleanup_node_type
        resolved_role = role or obligation.role or self._cleanup_role
        resolved_inputs = inputs_ref or obligation.inputs_ref or self.runtime.task_input_ref(view)
        resolved_subject = dict(subject or {})
        resolved_subject.setdefault("obligation_id", obligation_id)
        refs = tuple(dict.fromkeys((f"obligation:{obligation_id}", *source_refs, *obligation.source_refs)))
        return await self._spawn_branch(
            kind="cleanup", operation_id=op, target_url=resolved_target,
            node_type=resolved_node_type, role=resolved_role, stage=resolved_stage,
            owner_scope=resolved_scope, subject=resolved_subject, inputs_ref=resolved_inputs,
            source_refs=refs, reason=reason, obligation_id=obligation_id,
            node_id_override=node_id_override, parent_branch_id=None,
        )

    # --------------------------------------------------------------- root control
    async def wait(self, until: str = "event", *, scope: str | None = None,
                   waiting_on: Sequence[str] = (), reason: str = "waiting") -> WaitOutcome:
        if until not in ("children", "event", "external"):
            raise ArrangementError(f"wait until 非法: {until}", reason_code="wait_invalid")
        scope_id = ROOT_BRANCH_ID if scope is None or scope in (ROOT_BRANCH_ID, ROOT_NODE_ID) else scope
        async with self.runtime.write_lock:
            fence = self._require_fence()
            view, state = await self.runtime.load_state()
            self.runtime.guard_mutation(state, branch_id=None if scope_id == ROOT_BRANCH_ID else scope_id)
            if scope_id == ROOT_BRANCH_ID:
                waiting = tuple(branch.branch_id for branch in state.open_direct_branches())
                node_id = self.root_node_id
            else:
                branch_record = state.require_branch(scope_id)
                if branch_record.finished:
                    raise ArrangementError(f"分支已结束: {scope_id}", reason_code="branch_finished")
                waiting = tuple(node.node_id for node in state.branch_nodes(scope_id) if node.active)
                node_id = branch_record.node_id
            if waiting_on:
                provided = tuple(waiting_on)
                if any(type(item) is not str or not item for item in provided):
                    raise ArrangementError("waiting_on 必须是非空字符串序列", reason_code="wait_invalid")
                waiting = provided
            if not waiting:
                return WaitOutcome(scope=scope_id, ready=True, waiting_on=())
            draft = EventDraft(
                event_id=self.runtime.event_seq.stable_event_id(
                    "branch.waiting", scope_id, until, list(waiting), reason,
                ),
                type="branch.waiting",
                payload={
                    "branch_id": scope_id, "node_id": node_id, "until": until,
                    "waiting_on": list(waiting), "reason": reason,
                },
                branch_id=scope_id, node_id=node_id, actor=dict(self.actor),
            )
            committed = await self.runtime.append_events([draft], fence=fence)
            return WaitOutcome(
                scope=scope_id, ready=False, waiting_on=tuple(waiting),
                waiting_event_id=committed[0].event_id,
            )

    def _root_rejection_draft(
        self, *, branch_id: str, index: int, kind: str, reason_code: str, message: str,
        digest: str, decision_id: str = "",
    ) -> EventDraft:
        clean = sanitize_error_message(message) if message else reason_code
        if not clean:
            clean = reason_code or "rejected"
        payload: dict[str, JsonValue] = {
            "orchestrator_node_id": self.root_node_id, "branch_id": branch_id,
            "decision_index": index, "kind": kind, "reason_code": reason_code or "denied",
            "message": clean, "bad_decision_ref": None, "decisions_digest": digest,
        }
        if decision_id:
            payload["decision_id"] = decision_id
        event_id = self.runtime.event_seq.stable_event_id(
            "orchestration.rejected", branch_id, digest, str(index), kind, reason_code, decision_id,
        )
        return EventDraft(
            event_id=event_id, type="orchestration.rejected", payload=payload,
            branch_id=branch_id, actor=dict(self.actor),
        )

    @staticmethod
    def _latest_branch_result_ref(state: ArrangementState, branch: BranchRecord) -> ContentRef | None:
        if branch.result_ref is not None:
            return branch.result_ref
        for node in reversed(tuple(state.nodes.values())):
            if node.branch_id == branch.branch_id and node.status == "finished" and node.result_ref is not None:
                return node.result_ref
        return None

    async def select_delivery(
        self, source_branch_ids: Sequence[str], *, operation_id: str | None = None,
        delivery_ref: ContentRef | None = None,
    ) -> DeliveryRef:
        sources = tuple(source_branch_ids)
        if not sources or any(type(item) is not str or not item for item in sources):
            raise ArrangementError("source_branch_ids 必须是非空分支身份序列", reason_code="delivery_sources_invalid")
        if len(set(sources)) != len(sources):
            raise ArrangementError("source_branch_ids 不能重复", reason_code="delivery_sources_invalid")
        if delivery_ref is not None:
            await self._verify_content(delivery_ref, name="delivery_ref")
        async with self.runtime.write_lock:
            fence = self._require_fence()
            view, state = await self.runtime.load_state()
            existing = state.delivery
            if existing is not None:
                if (set(existing.source_branch_ids) == set(sources)
                        and (delivery_ref is None or existing.delivery_ref.digest == delivery_ref.digest)):
                    return DeliveryRef(
                        task_id=self.runtime.task_id, delivery_ref=existing.delivery_ref,
                        result_digest=existing.result_digest,
                        source_branch_ids=existing.source_branch_ids,
                        source_node_ids=existing.source_node_ids,
                        decision_id=existing.decision_id, replayed=True,
                    )
                raise ArrangementError("任务交付已选择且来源冲突", reason_code="delivery_already_selected")
            self.runtime.guard_mutation(state)
            source_node_ids: list[str] = []
            result_digests: list[str] = []
            for branch_id in sources:
                branch = state.require_branch(branch_id)
                if branch.parent_branch_id is not None:
                    raise ArrangementError("根只能选择直属分支交付", reason_code="delivery_not_direct")
                if not branch.finished or branch.outcome != "completed":
                    raise ArrangementError(
                        f"只能选择已完成分支: {branch_id}", reason_code="delivery_branch_not_completed",
                    )
                result_ref = self._latest_branch_result_ref(state, branch)
                if result_ref is None:
                    raise ArrangementError(
                        f"分支缺少结果引用: {branch_id}", reason_code="delivery_result_missing",
                    )
                source_node_ids.append(branch.node_id)
                result_digests.append(result_ref.digest)
            op = operation_id or ("delivery:" + uuid4().hex)
            resolved_delivery = delivery_ref
            if resolved_delivery is None:
                delivery_payload = digest_json({
                    "task_id": self.runtime.task_id, "source_branch_ids": list(sources),
                    "source_node_ids": source_node_ids, "result_digests": result_digests,
                }).encode("utf-8")
                resolved_delivery = await self.runtime.task_store.put_content(
                    delivery_payload, encoding="utf-8", media_type="application/json",
                )
            result_digest = digest_json({
                "source_branch_ids": list(sources), "source_node_ids": source_node_ids,
                "delivery_ref": resolved_delivery.digest,
            })
            blocking = state.ledger.blocking_open("branch")
            request = CompletionRequest(
                task_id=self.runtime.task_id, scope="branch", scope_id=ROOT_BRANCH_ID,
                desired_outcome="completed", node_id=self.root_node_id, visit=None,
                open_obligation_ids=tuple(record.obligation_id for record in blocking),
                proof_refs=(resolved_delivery.digest,), horizon_ref=None,
                claim_generation=fence.generation,
                facts={"action": "select_delivery", "source_branch_ids": list(sources),
                       "source_node_ids": source_node_ids},
            )
            input_digest = result_digest
            event_id = f"ev:branch.delivery_selected:{self.runtime.event_seq.short(self.runtime.task_id, op)}"

            async def on_allow(tx: Any, decision_id: str, result: PolicyResult,
                               obligation_ids: tuple[str, ...]) -> None:
                await tx.append([EventDraft(
                    event_id=event_id, type="branch.delivery_selected",
                    payload={
                        "branch_id": ROOT_BRANCH_ID, "source_branch_ids": list(sources),
                        "source_node_ids": source_node_ids,
                        "delivery_ref": content_ref_to_dict(resolved_delivery),
                        "result_digest": result_digest, "decision_id": decision_id,
                        "operation_id": op,
                    },
                    branch_id=ROOT_BRANCH_ID, node_id=self.root_node_id, actor=dict(self.actor),
                )])

            commit = await self.runtime.committer.commit(
                task_id=self.runtime.task_id, fence=fence, hook="completion", request=request,
                subject_ref=f"delivery:{self.runtime.task_id}:{op}", input_digest=input_digest,
                on_allow=on_allow, view=view, actor=dict(self.actor),
                branch_id=ROOT_BRANCH_ID, target_url=None,
            )
            delivery_outcome: DeliveryRef | None = None
            denied_delivery: tuple[str, str, str, tuple[str, ...]] | None = None
            if commit.decision is Decision.ALLOW:
                delivery_outcome = DeliveryRef(
                    task_id=self.runtime.task_id, delivery_ref=resolved_delivery,
                    result_digest=result_digest, source_branch_ids=sources,
                    source_node_ids=tuple(source_node_ids), decision_id=commit.decision_id,
                    replayed=False,
                )
            else:
                denied_delivery = (
                    commit.result.reason_code or "denied", commit.result.message,
                    commit.decision_id, tuple(commit.obligation_ids),
                )
        if denied_delivery is not None:
            raise PolicyRejectedError(
                hook="completion", reason_code=denied_delivery[0],
                message=denied_delivery[1], decision_id=denied_delivery[2],
                obligation_ids=denied_delivery[3],
            )
        assert delivery_outcome is not None
        return delivery_outcome

    async def finish_root(
        self, *, outcome: str = "completed", reasons: Sequence[str] = (),
        operation_id: str | None = None,
    ) -> TaskOutcome:
        if outcome not in ("completed", "blocked", "failed", "stopped"):
            raise ArrangementError(f"非法任务终态: {outcome}", reason_code="invalid_outcome")
        async with self.runtime.write_lock:
            fence = self._require_fence()
            view, state = await self.runtime.load_state()
            existing = next((event for event in view.history if event.type == "task.finished"), None)
            if existing is not None:
                payload = existing.payload
                if str(payload.get("status")) != outcome:
                    raise ArrangementError("任务已终态且结果冲突", reason_code="task_already_finished")
                deliveries_existing: list[ContentRef] = []
                for item in payload.get("deliveries") or []:
                    if isinstance(item, Mapping):
                        deliveries_existing.append(content_ref_from_dict(item))
                return TaskOutcome(
                    task_id=self.runtime.task_id, status=outcome,
                    decision_id=str(payload.get("decision_id") or ""),
                    deliveries=tuple(deliveries_existing),
                    horizon_ref=str(payload.get("horizon_ref") or ""),
                    open_obligation_ids=state.open_obligation_ids(), replayed=True,
                )
            self.runtime.guard_mutation(state)
            structural_reason: str | None = None
            structural_message = ""
            open_branches = state.open_direct_branches()
            if open_branches:
                structural_reason = "branches_open"
                structural_message = "仍有未收尾分支: " + ", ".join(sorted(branch.branch_id for branch in open_branches))
            elif outcome == "completed" and state.delivery is None:
                structural_reason = "no_delivery"
                structural_message = "完成根任务前必须先经 H-COMPLETE 选择交付"
            if structural_reason is not None:
                digest = digest_json({"action": "finish_root", "outcome": outcome})
                rejection = self._root_rejection_draft(
                    branch_id=ROOT_BRANCH_ID, index=0, kind="finish_root",
                    reason_code=structural_reason, message=structural_message, digest=digest,
                )
                await self.runtime.append_events([rejection], fence=fence)
                return TaskOutcome(
                    task_id=self.runtime.task_id, status="denied",
                    reason_code=structural_reason, open_obligation_ids=state.open_obligation_ids(),
                )
            deliveries: tuple[ContentRef, ...] = ()
            delivery_id = ""
            source_branch_ids: tuple[str, ...] = ()
            if state.delivery is not None:
                deliveries = (state.delivery.delivery_ref,)
                delivery_id = state.delivery.delivery_ref.digest
                source_branch_ids = state.delivery.source_branch_ids
            satisfied_ids = sorted(record.obligation_id for record in state.ledger.records if record.status == "satisfied")
            horizon_ref = digest_json({
                "task_id": self.runtime.task_id, "outcome": outcome,
                "deliveries": [ref.digest for ref in deliveries],
                "source_branch_ids": list(source_branch_ids),
                "obligations_satisfied": satisfied_ids,
            })
            blocking = state.ledger.blocking_open("task")
            reasons_final = [str(item) for item in reasons] if reasons else [outcome]
            request = CompletionRequest(
                task_id=self.runtime.task_id, scope="task", scope_id=self.runtime.task_id,
                desired_outcome=outcome, node_id=self.root_node_id, visit=None,
                open_obligation_ids=tuple(record.obligation_id for record in blocking),
                proof_refs=tuple(ref.digest for ref in deliveries), horizon_ref=horizon_ref,
                claim_generation=fence.generation,
                facts={"action": "finish_root", "delivery_ref": delivery_id or None,
                       "source_branch_ids": list(source_branch_ids)},
            )
            input_digest = digest_json({
                "scope": "task", "outcome": outcome, "horizon_ref": horizon_ref,
                "deliveries": [ref.digest for ref in deliveries],
            })

            async def on_allow(tx: Any, decision_id: str, result: PolicyResult,
                               obligation_ids: tuple[str, ...]) -> None:
                await tx.append([
                    EventDraft(
                        event_id=f"ev:task.state_changed:{self.runtime.task_id}:final",
                        type="task.state_changed",
                        payload={
                            "status": outcome, "previous_status": state.task_status,
                            "reasons": reasons_final, "decision_id": decision_id, "terminal": True,
                        },
                        actor=dict(self.actor),
                    ),
                    EventDraft(
                        event_id=f"ev:task.finished:{self.runtime.task_id}", type="task.finished",
                        payload={
                            "status": outcome, "reasons": reasons_final, "decision_id": decision_id,
                            "horizon_ref": horizon_ref,
                            "deliveries": [content_ref_to_dict(ref) for ref in deliveries],
                            "terminal": True,
                        },
                        actor=dict(self.actor),
                    ),
                ])

            async def on_deny(tx: Any, decision_id: str, result: PolicyResult,
                              obligation_ids: tuple[str, ...]) -> None:
                await tx.append([self._root_rejection_draft(
                    branch_id=ROOT_BRANCH_ID, index=0, kind="finish_root",
                    reason_code=result.reason_code or "denied",
                    message=result.message or result.reason_code or "denied",
                    digest=digest_json({"action": "finish_root", "outcome": outcome}),
                    decision_id=decision_id,
                )])

            commit = await self.runtime.committer.commit(
                task_id=self.runtime.task_id, fence=fence, hook="completion", request=request,
                subject_ref=f"completion:task:{self.runtime.task_id}",
                input_digest=input_digest, on_allow=on_allow, on_deny=on_deny,
                view=view, actor=dict(self.actor), branch_id=ROOT_BRANCH_ID, target_url=None,
            )
            if commit.decision is Decision.ALLOW:
                task_result_outcome = TaskOutcome(
                    task_id=self.runtime.task_id, status=outcome, decision_id=commit.decision_id,
                    deliveries=deliveries, horizon_ref=horizon_ref,
                    open_obligation_ids=tuple(dict.fromkeys((*state.open_obligation_ids(), *commit.obligation_ids))),
                    replayed=False,
                )
                denied_obligation_ids: tuple[str, ...] = ()
            else:
                task_result_outcome = TaskOutcome(
                    task_id=self.runtime.task_id, status="denied", decision_id=commit.decision_id,
                    reason_code=commit.result.reason_code or "denied",
                    open_obligation_ids=tuple(dict.fromkeys((*state.open_obligation_ids(), *commit.obligation_ids))),
                    replayed=False,
                )
                denied_obligation_ids = tuple(commit.obligation_ids)
        return task_result_outcome


    async def materialize_declared_obligations(
        self, obligation_ids: Sequence[str] | None = None,
    ) -> tuple[BranchRef, ...]:
        """兼容显式命名：按已声明义务物化 review/cleanup 分支/节点。"""
        return await self.materialize_obligations(obligation_ids)


__all__ = ["TreeArrange", "ROOT_ACTIONS"]