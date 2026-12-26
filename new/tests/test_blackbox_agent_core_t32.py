"""t32 框架行为：精确 node-scope stop、操作员消息/后继协议、claim 绑定只读页与上下文绑定。"""
from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import replace
from typing import Any

import pytest

from agent_core import (
    AllowedNodeSpec, ArrangementError, ArrangementLoop, BoundToolCall, ClaimBindingError, ContextFrame, ContextRequest,
    Decision, DecisionDraft, EventDraft, EventMessageProjector, GuardedToolPort, IdempotencyConflictError,
    InMemoryTaskStoreBackend, ModelRequest, ModelResponse, NodeClaimBinding, NodeRef, ObligationRequest,
    PolicyCommitter, PolicyResult, ProjectedMessage, RuntimeNodeSession, StaticNodeCatalog, TaskRuntime,
    TaskStore, TaskDriver, ToolCall, ToolExecutionResult, ToolInvocationContext, ToolSpec,
    ToolTransportResult, TransactionalTaskStore, TreeArrange, WriteFence,
    canonical_record_json, content_ref_to_dict, current_node_claim_binding, digest_json,
    project_node_conversation, read_bound_canonical_page, read_node_record, read_node_record_page,
    reference_hash, require_current_node_claim, resolve_node_claim,
)

TARGET = "https://example.test/app?q=1#frag"
TARGET2 = "https://example.test/other?id=2"
ACTOR = {"kind": "runtime", "id": "t32-tester"}


class ConfigurablePolicy:
    def __init__(self) -> None:
        self.responses: dict[str, Any] = {}

    async def _invoke(self, name: str, req: Any) -> PolicyResult:
        value = self.responses.get(name, PolicyResult(Decision.ALLOW))
        if isinstance(value, BaseException):
            raise value
        if callable(value):
            outcome = value(req)
            if hasattr(outcome, "__await__"):
                return await outcome
            return outcome
        return value

    async def dispatch(self, req: Any) -> PolicyResult: return await self._invoke("dispatch", req)
    async def next_node(self, req: Any) -> PolicyResult: return await self._invoke("next_node", req)
    async def control(self, req: Any) -> PolicyResult: return await self._invoke("control", req)
    async def context(self, req: Any) -> PolicyResult: return await self._invoke("context", req)
    async def tool_final_args(self, req: Any) -> PolicyResult: return await self._invoke("tool_final_args", req)
    async def node_result(self, req: Any) -> PolicyResult: return await self._invoke("node_result", req)
    async def completion(self, req: Any) -> PolicyResult: return await self._invoke("completion", req)


def _catalog() -> StaticNodeCatalog:
    return StaticNodeCatalog({
        "worker_node": AllowedNodeSpec(roles=("worker",), stages=("recon", "exploitation", "verification"),
                                       owner_scopes=("target",)),
    })



async def _make_task(task_id: str) -> tuple[TransactionalTaskStore, Any, Any, Any]:
    store = TransactionalTaskStore(InMemoryTaskStoreBackend())
    input_ref = await store.put_content(b"t32 task input", encoding="utf-8", media_type="text/plain")
    created = EventDraft(
        event_id=f"ev:task.created:{task_id}", type="task.created",
        payload={"task_id": task_id, "input_ref": content_ref_to_dict(input_ref),
                 "input_digest": input_ref.digest, "initial_stage": "recon",
                 "target_urls": [TARGET], "contract_manifest": {"engine": "agent-core", "contract": "t32"},
                 "plugin_refs": [], "host_plugin_version": "0.2.8"},
        actor={"kind": "operator", "id": "op"},
    )
    await store.create_task(task_id, input_ref=input_ref, events=[created])
    lease = await store.acquire_claim(task_id, "runner", ttl_seconds=60)
    fence = WriteFence(kind="claim", task_id=task_id, generation=lease.generation, claim_token=lease.token)
    return store, input_ref, lease, fence


def _runtime(task_id: str, store: TransactionalTaskStore, fence: WriteFence,
             policy: ConfigurablePolicy | None = None) -> tuple[TaskRuntime, TreeArrange, ConfigurablePolicy]:
    resolved_policy = policy or ConfigurablePolicy()
    runtime = TaskRuntime(task_id, store, policy=resolved_policy, catalog=_catalog(), fence=fence,
                          actor=ACTOR)
    tree = TreeArrange(runtime, target_node_type="worker_node", target_role="worker",
                       review_node_type="worker_node", review_role="worker",
                       cleanup_node_type="worker_node", cleanup_role="worker")
    return runtime, tree, resolved_policy


async def _start_node(runtime: TaskRuntime, node_id: str) -> None:
    view, state = await runtime.load_state()
    node = state.require_node(node_id)
    inputs_ref = node.inputs_ref or runtime.task_input_ref(view)
    draft = EventDraft(
        event_id=f"ev:node.started:{node_id}:{node.visit}", type="node.started",
        payload={
            "node_id": node.node_id, "branch_id": node.branch_id, "visit": node.visit,
            "node_type": node.node_type, "role": node.role, "stage": node.stage,
            "owner_scope": node.owner_scope, "subject": dict(node.subject or {}),
            "inputs_ref": content_ref_to_dict(inputs_ref), "source_refs": list(node.source_refs or ()),
        },
        branch_id=node.branch_id, node_id=node.node_id, visit=node.visit, role=node.role,
        stage=node.stage, owner_scope=node.owner_scope, target_url=node.target_url, actor=ACTOR,
    )
    tx = await runtime.task_store.begin(runtime.task_id, runtime.require_claim_fence())
    try:
        await tx.append([draft])
        await tx.commit()
    except BaseException:
        rollback = getattr(tx, "rollback", None)
        if callable(rollback):
            await rollback()
        raise


async def _node_ref(runtime: TaskRuntime, node_id: str) -> NodeRef:
    _, state = await runtime.load_state()
    node = state.require_node(node_id)
    return NodeRef(
        task_id=runtime.task_id, node_id=node.node_id, branch_id=node.branch_id, visit=node.visit,
        node_type=node.node_type, role=node.role, stage=node.stage, owner_scope=node.owner_scope,
        target_url=node.target_url, subject=dict(node.subject or {}), inputs_ref=node.inputs_ref,
        source_refs=tuple(node.source_refs or ()), allowed_tools=(), max_model_rounds=1,
    )


class _NoModel:
    def __init__(self) -> None:
        self.calls = 0

    async def complete(self, request: ModelRequest) -> ModelResponse:
        self.calls += 1
        return ModelResponse(content="should not run")


class _NeverTools:
    def tool_specs(self, ctx: NodeRef) -> tuple[ToolSpec, ...]:
        return ()

    async def invoke(self, call: ToolCall, ctx: ToolInvocationContext) -> ToolExecutionResult:
        raise AssertionError("工具不得被调用")


class _NoopContext:
    def __init__(self, store: TransactionalTaskStore) -> None:
        self.store = store

    async def build(self, ctx: ContextRequest) -> ContextFrame:
        assert ctx.node_ref is not None
        ref = await self.store.put_content(b"task", encoding="utf-8", media_type="text/plain")
        binding = {"model": "none", "channel": "none", "tokenizer_digest": "sha256:" + "1" * 64}
        return ContextFrame(
            messages=(ProjectedMessage(role="user", message_id="m-base", content_ref=ref),),
            system_prompt="SYS", system_digest="sha256:" + "2" * 64,
            tool_schema_digest="sha256:" + "3" * 64, binding=binding,
            bind_digest=digest_json(binding), estimated_input_tokens=1, max_output_tokens=8,
        )


class _Binder:
    async def bind(self, call: ToolCall, ctx: ToolInvocationContext) -> BoundToolCall:
        return BoundToolCall(final_arguments=dict(call.raw_arguments),
                             bound_defaults_digest=digest_json({}), purpose="probe",
                             effect_identity={"plugin_tag": "t32"})


class _Executor:
    def __init__(self, store: TransactionalTaskStore) -> None:
        self.store = store
        self.binding: NodeClaimBinding | None = None
        self.resolved_visit: int | None = None
        self.error: BaseException | None = None

    async def execute(self, call: ToolCall, final_arguments: Mapping[str, Any],
                      ctx: ToolInvocationContext) -> ToolTransportResult:
        self.binding = current_node_claim_binding()
        try:
            resolved = await require_current_node_claim(
                self.store, task_id=ctx.task_id, target_url=ctx.target_url,
                node_id=ctx.node_id, visit=ctx.visit,
            )
            self.resolved_visit = resolved.visit
        except BaseException as exc:
            self.error = exc
        return ToolTransportResult(success=True, content="ok", artifact={"ok": True})


async def test_exact_node_scope_stop_control_is_isolated_and_allows_explicit_successor() -> None:
    task_id = "task-t32-stop"
    store, input_ref, lease, fence = await _make_task(task_id)
    runtime, tree, policy = _runtime(task_id, store, fence)
    branch = await tree.spawn_target_branch(TARGET, "recon", input_ref, operation_id="op-target")
    node_id = branch.node_id
    await _start_node(runtime, node_id)
    with pytest.raises(ArrangementError) as missing_visit:
        await runtime.request_control("stop", scope="node", scope_refs=(node_id,), request_id="bad-stop")
    assert missing_visit.value.reason_code == "exact_visit_required"
    with pytest.raises(ArrangementError) as bad_visit:
        await runtime.request_node_stop(node_id, visit=2, request_id="bad-stop-2")
    assert bad_visit.value.reason_code == "node_visit_mismatch"
    with pytest.raises(ArrangementError) as unknown:
        await runtime.request_node_stop("no-such-node", visit=1, request_id="bad-stop-3")
    assert unknown.value.reason_code == "unknown_node"
    with pytest.raises(ArrangementError) as wrong_branch:
        await runtime.request_node_stop(node_id, visit=1, branch_id="other-branch", request_id="bad-stop-4")
    assert wrong_branch.value.reason_code == "branch_mismatch"
    with pytest.raises(ArrangementError) as wrong_target:
        await runtime.request_node_stop(node_id, visit=1, target_url=TARGET2, request_id="bad-stop-5")
    assert wrong_target.value.reason_code == "target_mismatch"
    record = await runtime.request_node_stop(
        node_id, visit=1, branch_id=branch.branch_id, target_url=TARGET, request_id="stop-1",
    )
    assert record.visit == 1 and record.branch_id == branch.branch_id and not record.replayed
    replay_record = await runtime.request_node_stop(
        node_id, visit=1, branch_id=branch.branch_id, target_url=TARGET, request_id="stop-1",
    )
    assert replay_record.replayed is True
    before = len((await store.load(task_id)).history)
    outcome = await runtime.apply_control("stop-1")
    assert outcome.result == "applied" and outcome.visit == 1
    view = await store.load(task_id)
    new_events = view.history[before:]
    assert [event.type for event in new_events] == [
        "policy.decision", "control.applied", "node.finished",
    ]
    assert len({event.commit_id for event in new_events}) == 1
    stopped_event = new_events[-1]
    assert stopped_event.payload["outcome"] == "stopped" and stopped_event.payload["result_ref"] is None
    assert stopped_event.payload["decision_id"] == outcome.decision_id
    assert stopped_event.payload["branch_id"] == branch.branch_id and stopped_event.payload["visit"] == 1
    _, state = await runtime.load_state()
    assert state.node_is_stopped(node_id, 1) and state.node_stop_request(node_id, 1) == "stop-1"
    assert state.block_reason(node_id=node_id, visit=1) == "node_stopped"
    assert state.block_reason(branch_id=branch.branch_id) is None
    assert not state.branches[branch.branch_id].finished and not state.task_terminal
    result = await tree.auto_node.record_node_result(branch, node_id, outcome="completed", result_ref=input_ref)
    assert result.status == "stopped" and result.reason_code == "node_stopped" and result.replayed is True
    model = _NoModel()
    session = RuntimeNodeSession(store, model, _NeverTools(), _NoopContext(store), runtime.committer, timeout=2.0)
    node_outcome = await session.run(await _node_ref(runtime, node_id), fence)
    assert node_outcome.status == "stopped" and node_outcome.reason_code == "node_stopped"
    assert model.calls == 0
    # 显式 continue 后继：停止只作用旧节点，后继新节点可建立
    await runtime.request_node_continuation(node_id, "continue", stage="exploitation",
                                            request_id="cont-stop")
    assert (await runtime.apply_control("cont-stop")).result == "applied"
    loop = ArrangementLoop(runtime, tree)
    assert await loop._apply_operator_routes() is True  # pyright: ignore[reportPrivateUsage]
    view = await store.load(task_id)
    created = next(event for event in view.history if event.type == "node.created"
                   and event.payload.get("operation") == "operator_control:cont-stop")
    assert created.payload["stage"] == "exploitation" and created.payload["parent_node_id"] == node_id
    assert f"node:{node_id}" in created.payload["source_refs"]
    # 显式 wake 也可从已停止的 finished 节点派生后继（显式新控制而非自动成功）
    wake_outcome = await tree.auto_node.choose_next(branch, [{
        "kind": "wake", "operation_id": "op-wake-stopped", "stage": "verification",
        "source_node_ids": [node_id], "node_type": "worker_node", "role": "worker",
        "owner_scope": "target", "target_url": TARGET, "subject": {"operation": "investigate"},
    }], orchestrator_node_id=node_id)
    assert wake_outcome.accepted == 1
    assert (await store.load(task_id)).history[-1].type != "task.finished"
    # 策略拒绝的 node stop 不改变节点/不写终止
    task2 = "task-t32-stop-deny"
    store2, input2, lease2, fence2 = await _make_task(task2)
    runtime2, tree2, policy2 = _runtime(task2, store2, fence2)
    branch2 = await tree2.spawn_target_branch(TARGET, "recon", input2, operation_id="op-target-2")
    await _start_node(runtime2, branch2.node_id)
    policy2.responses["control"] = PolicyResult(Decision.DENY, "stop_denied", "no")
    await runtime2.request_node_stop(branch2.node_id, visit=1, request_id="stop-denied")
    denied = await runtime2.apply_control("stop-denied")
    assert denied.result == "rejected" and denied.reason_code == "stop_denied"
    view2 = await store2.load(task2)
    assert not any(event.type == "node.finished" and event.payload.get("outcome") == "stopped"
                   for event in view2.history)
    _, state2 = await runtime2.load_state()
    assert state2.nodes[branch2.node_id].status == "started"
    assert state2.block_reason(node_id=branch2.node_id, visit=1) is None


async def test_operator_node_messages_control_fence_projection_and_explicit_continuation() -> None:
    task_id = "task-t32-message"
    store, input_ref, lease, fence = await _make_task(task_id)
    runtime, tree, policy = _runtime(task_id, store, fence)
    branch = await tree.spawn_target_branch(TARGET, "recon", input_ref, operation_id="op-target")
    node_id = branch.node_id
    await _start_node(runtime, node_id)
    first = await runtime.send_node_message(
        node_id, "first operator direction", message_id="msg-op-1", request_id="req-msg-1",
        visit=1, stage="recon",
    )
    assert first.sequence == 1 and not first.replayed
    replay = await runtime.send_node_message(
        node_id, "first operator direction", message_id="msg-op-1", request_id="req-msg-1",
        visit=1, stage="recon",
    )
    assert replay.replayed is True and replay.event_id == first.event_id and replay.seq == first.seq
    with pytest.raises(IdempotencyConflictError):
        await runtime.send_node_message(
            node_id, "changed direction", message_id="msg-op-1", visit=1, stage="recon",
        )
    with pytest.raises(ArrangementError) as wrong_visit:
        await runtime.send_node_message(node_id, "bad", visit=2, stage="recon")
    assert wrong_visit.value.reason_code == "node_visit_mismatch"
    with pytest.raises(ArrangementError) as wrong_stage:
        await runtime.send_node_message(node_id, "bad", stage="exploitation")
    assert wrong_stage.value.reason_code == "stage_mismatch"
    second = await runtime.send_node_message(node_id, "second direction", message_id="msg-op-2")
    assert second.sequence == 2
    convo = await runtime.node_conversation(node_id, 1, system_prompt="SYS")
    assert [message.message_id for message in convo] == ["system", "msg-op-1", "msg-op-2"]
    projected = project_node_conversation(
        await store.load(task_id), node_id=node_id, visit=1, system_prompt="SYS",
    )
    assert [message.message_id for message in projected] == ["system", "msg-op-1", "msg-op-2"]
    # 控制路径：operator_message 控制请求在同事务写 policy/control/message.instruction
    third_ref = await store.put_content(b"third via control", encoding="utf-8", media_type="text/plain")
    ctl = await runtime.request_control(
        "operator_message", scope="node", scope_refs=(node_id,), stage="recon", visit=1,
        content_ref=third_ref, message_id="msg-op-3", request_id="ctl-msg-3",
    )
    assert ctl.visit == 1
    before = len((await store.load(task_id)).history)
    applied = await runtime.apply_control("ctl-msg-3")
    assert applied.result == "applied" and applied.message_id == "msg-op-3"
    view = await store.load(task_id)
    new_events = view.history[before:]
    assert [event.type for event in new_events] == [
        "policy.decision", "control.applied", "message.instruction",
    ]
    assert len({event.commit_id for event in new_events}) == 1
    message_event = new_events[-1]
    assert message_event.payload["source"] == "operator" and message_event.payload["sequence"] == 3
    assert message_event.payload["role"] == "user" and message_event.payload["message_id"] == "msg-op-3"
    # 重复 message_id 的新请求：noop 且不重复落 message.instruction
    replay_ctl = await runtime.request_control(
        "operator_message", scope="node", scope_refs=(node_id,), stage="recon", visit=1,
        content_ref=third_ref, message_id="msg-op-3", request_id="ctl-msg-3-dup",
    )
    assert replay_ctl.request_id == "ctl-msg-3-dup"
    dup_outcome = await runtime.apply_control("ctl-msg-3-dup")
    assert dup_outcome.result == "noop" and dup_outcome.reason_code == "message_already_applied"
    assert sum(1 for event in (await store.load(task_id)).history
               if event.type == "message.instruction" and event.payload.get("message_id") == "msg-op-3") == 1
    # 节点完成后显式 wake/continue 控制协议
    done = await tree.auto_node.record_node_result(
        branch, node_id, outcome="completed", result_ref=input_ref,
    )
    assert done.status == "completed"
    with pytest.raises(ArrangementError) as finished_msg:
        await runtime.send_node_message(node_id, "after finish")
    assert finished_msg.value.reason_code == "node_not_active"
    await runtime.request_node_continuation(node_id, "wake", stage="verification",
                                            request_id="wake-after-finish")
    assert (await runtime.apply_control("wake-after-finish")).result == "applied"
    loop = ArrangementLoop(runtime, tree)
    assert await loop._apply_operator_routes() is True  # pyright: ignore[reportPrivateUsage]
    view = await store.load(task_id)
    wake_created = next(event for event in view.history if event.type == "node.created"
                        and event.payload.get("operation") == "operator_control:wake-after-finish")
    assert wake_created.payload["parent_node_id"] == node_id and wake_created.payload["stage"] == "verification"
    with pytest.raises(ArrangementError) as not_finished:
        await runtime.request_node_continuation(wake_created.payload["node_id"], "continue",
                                                stage="exploitation", request_id="too-early")
    assert not_finished.value.reason_code == "source_not_finished"


async def test_claim_bound_read_pages_permissions_hash_pagination_and_tool_context_binding() -> None:
    task_id = "task-t32-read"
    store, input_ref, lease, fence = await _make_task(task_id)
    runtime, tree, policy = _runtime(task_id, store, fence)
    branch = await tree.spawn_target_branch(TARGET, "recon", input_ref, operation_id="op-target")
    node_id = branch.node_id
    await _start_node(runtime, node_id)
    msg = await runtime.send_node_message(node_id, "source note for primary history",
                                          message_id="src-msg-1")
    assert msg.sequence == 1
    result_doc = {"answer": 42, "marker": "source-result-body", "nested": {"n": [1, 2, 3]}}
    result_ref = await store.put_content(
        json.dumps(result_doc, ensure_ascii=False, sort_keys=True).encode("utf-8"),
        encoding="utf-8", media_type="application/json",
    )
    obligation = ObligationRequest(
        kind="verify", dedup_key="verify:t32", node_type="worker_node", role="worker",
        stage="recon", owner_scope="target", target_url=TARGET, subject={"k": "v"},
        proof_kind="verify_proof", required_before="task_complete",
    )
    policy.responses["node_result"] = PolicyResult(Decision.ALLOW, obligations=(obligation,))
    done = await tree.auto_node.record_node_result(
        branch, node_id, outcome="completed", result_ref=result_ref,
    )
    assert done.status == "completed" and len(done.obligation_ids) == 1
    binding = NodeClaimBinding(
        task_id=task_id, target_url=TARGET, node_id=node_id, branch_id=branch.branch_id,
        visit=1, claim_generation=lease.generation, claim_token=lease.token,
        role="worker", stage="recon", owner_scope="target",
    )
    resolved = await resolve_node_claim(store, binding)
    assert resolved.node_id == node_id and resolved.branch_id == branch.branch_id
    for bad, reason in (
        (NodeClaimBinding(task_id=task_id, target_url=TARGET, node_id=node_id, visit=1,
                          claim_generation=lease.generation + 1), "claim_generation_mismatch"),
        (NodeClaimBinding(task_id=task_id, target_url=TARGET, node_id=node_id, visit=1,
                          claim_generation=lease.generation, claim_token="bad-token"), "claim_token_mismatch"),
        (NodeClaimBinding(task_id=task_id, target_url=TARGET2, node_id=node_id, visit=1,
                          claim_generation=lease.generation), "target_not_frozen"),
        (NodeClaimBinding(task_id=task_id, target_url=TARGET, node_id="missing-node", visit=1,
                          claim_generation=lease.generation), "node_missing"),
        (NodeClaimBinding(task_id=task_id, target_url=TARGET, node_id=node_id, visit=2,
                          claim_generation=lease.generation), "binding_drift"),
        (NodeClaimBinding(task_id=task_id, target_url=TARGET, node_id=node_id, visit=1,
                          claim_generation=lease.generation, role="reviewer"), "binding_drift"),
    ):
        with pytest.raises(ClaimBindingError) as exc:
            await resolve_node_claim(store, bad)
        assert exc.value.reason_code == reason, (exc.value.reason_code, reason)
    # source_result：规范内容哈希分页
    _, source_value, source_id = await read_node_record(store, binding, record_kind="source_result")
    assert source_value == result_doc and source_id == node_id
    hash_value = reference_hash(source_value)
    pages: list[dict[str, Any]] = []
    offset = 0
    while True:
        page = await read_node_record_page(
            store, binding, record_kind="source_result", expected_hash=hash_value,
            offset=offset, max_chars=17,
        )
        pages.append(page)
        assert page["source_hash"] == hash_value and page["record_kind"] == "source_result"
        if not page["has_more"]:
            break
        offset = page["next_offset"]
    assert len(pages) > 1 and pages[0]["offset"] == 0
    assert "".join(page["content"] for page in pages) == canonical_record_json(source_value)
    with pytest.raises(ClaimBindingError) as hash_bad:
        await read_node_record_page(store, binding, record_kind="source_result",
                                    expected_hash="0" * 64, offset=0, max_chars=17)
    assert hash_bad.value.reason_code == "record_hash_mismatch"
    with pytest.raises(ClaimBindingError) as hash_shape:
        await read_node_record_page(store, binding, record_kind="source_result",
                                    expected_hash="", offset=0, max_chars=17)
    assert hash_shape.value.reason_code == "record_hash_invalid"
    with pytest.raises(ClaimBindingError) as offset_bad:
        await read_node_record_page(store, binding, record_kind="source_result",
                                    expected_hash=hash_value, offset=10_000, max_chars=17)
    assert offset_bad.value.reason_code == "record_page_invalid"
    # obligations：当前可见规范义务（exact node/target/task），哈希分页
    _, obligations_value, obligation_record_id = await read_node_record(
        store, binding, record_kind="obligations",
    )
    assert obligations_value["record_type"] == "obligations"
    assert obligations_value["load_status"] == "loaded"
    assert done.obligation_ids[0] in obligations_value["open_obligation_ids"]
    found = next(item for item in obligations_value["obligations"]
                 if item["obligation_id"] == done.obligation_ids[0])
    assert found["required_before"] == "task_complete" and found["subject"] == {"k": "v"}
    assert obligations_value["coverage"]["proves_target_cleanup"] is False
    obligations_hash = reference_hash(obligations_value)
    obligations_page = await read_node_record_page(
        store, binding, record_kind="obligations", expected_hash=obligations_hash,
        offset=0, max_chars=64,
    )
    assert obligations_page["record_kind"] == "obligations" and obligations_page["has_more"] is True
    # primary_history：显式后继节点只能读取授权主来源历史
    continuation = await tree.auto_node.choose_next(branch, [{
        "kind": "continue", "operation_id": "op-continue-history", "stage": "exploitation",
        "source_node_ids": [node_id], "node_type": "worker_node", "role": "worker",
        "owner_scope": "target", "target_url": TARGET, "subject": {"operation": "investigate"},
    }], orchestrator_node_id=node_id)
    assert continuation.accepted == 1
    successor_id = continuation.created_node_ids[0]
    await _start_node(runtime, successor_id)
    successor_binding = NodeClaimBinding(
        task_id=task_id, target_url=TARGET, node_id=successor_id, branch_id=branch.branch_id,
        visit=1, claim_generation=lease.generation, claim_token=lease.token,
        role="worker", stage="exploitation", owner_scope="target",
    )
    _, history_value, history_id = await read_node_record(
        store, successor_binding, record_kind="primary_history",
    )
    assert history_value["semantics"] == "reference_only_not_executable"
    assert history_value["source"]["investigation_node_id"] == node_id
    assert history_value["source"]["visit"] == 1 and history_id == f"primary_history:{node_id}:v1"
    assert any("source note for primary history" in message["content"]
               for message in history_value["messages"])
    history_hash = reference_hash(history_value)
    history_page = await read_node_record_page(
        store, successor_binding, record_kind="primary_history", expected_hash=history_hash,
        offset=0, max_chars=32,
    )
    assert history_page["record_kind"] == "primary_history" and history_page["has_more"] is True
    # 普通创建的发起者只表示派生关系，不自动获得其对话历史。
    child = await tree.auto_node.choose_next(branch, [DecisionDraft(
        kind="create_node", operation_id="op-child-no-history", node_type="worker_node",
        role="worker", stage="exploitation", owner_scope="target",
    )], orchestrator_node_id=node_id)
    child_id, = child.created_node_ids
    await _start_node(runtime, child_id)
    with pytest.raises(ClaimBindingError) as denied:
        await read_node_record(store, replace(successor_binding, node_id=child_id), record_kind="primary_history")
    assert denied.value.reason_code == "source_not_authorized"
    # 没有主来源的兄弟节点不能伪造 primary_history 权限
    branch2 = await tree.spawn_target_branch(TARGET2, "recon", input_ref, operation_id="op-other")
    # 任务冻结目标不包含 TARGET2：直接通过 tree 仍可派生，但 claim 绑定目标拒绝
    sibling_binding = NodeClaimBinding(
        task_id=task_id, target_url=TARGET2, node_id=branch2.node_id, branch_id=branch2.branch_id,
        visit=1, claim_generation=lease.generation, claim_token=lease.token,
    )
    with pytest.raises(ClaimBindingError) as unfrozen:
        await read_node_record(store, sibling_binding, record_kind="obligations")
    assert unfrozen.value.reason_code == "target_not_frozen"
    # 绑定上下文只读页（供 t33 observation/finding 复用）
    arbitrary = {"record_type": "observation", "observation_id": "obs-1", "value": "x"}
    arbitrary_hash = reference_hash(arbitrary)
    bound_page = await read_bound_canonical_page(
        store, binding, arbitrary, record_kind="observation", record_id="obs-1",
        expected_hash=arbitrary_hash, offset=0, max_chars=256,
    )
    assert bound_page["node_id"] == node_id and bound_page["content"] == canonical_record_json(arbitrary)
    # GuardedToolPort 执行期间注入精确节点 claim 绑定，结束即清理
    executor = _Executor(store)
    port = GuardedToolPort(store, runtime.committer, [ToolSpec("echo")],
                           binder=_Binder(), executor=executor)
    raw_ref = await store.put_content(b"{}", encoding="utf-8", media_type="application/json")
    call = ToolCall(call_id="call-t32", native_call_id="n-1", name="echo",
                    raw_arguments_ref=raw_ref, raw_arguments_digest=raw_ref.digest,
                    raw_arguments={}, position=0)
    invocation = ToolInvocationContext(
        task_id=task_id, node_id=node_id, branch_id=branch.branch_id, visit=1, role="worker",
        stage="recon", owner_scope="target", target_url=TARGET,
        claim_generation=lease.generation, fence=fence, request_id="req-t32",
        assistant_message_id="m-a-t32", turn_id="turn-t32", actor=ACTOR, allowed_tools=("echo",),
    )
    result = await port.invoke(call, invocation)
    assert result.success is True and executor.error is None and executor.resolved_visit == 1
    observed = executor.binding
    assert observed is not None and observed.task_id == task_id and observed.target_url == TARGET
    assert observed.node_id == node_id and observed.branch_id == branch.branch_id
    assert observed.visit == 1 and observed.claim_generation == lease.generation
    assert current_node_claim_binding() is None
    # 失租/代次漂移 fail-closed
    await store.release_claim(lease)
    with pytest.raises(ClaimBindingError) as inactive:
        await read_node_record(store, binding, record_kind="source_result")
    assert inactive.value.reason_code == "claim_inactive"
    new_lease = await store.acquire_claim(task_id, "runner-2", ttl_seconds=60)
    with pytest.raises(ClaimBindingError) as stale_binding:
        await read_node_record(store, binding, record_kind="obligations")
    assert stale_binding.value.reason_code == "claim_generation_mismatch"
    new_binding = NodeClaimBinding(
        task_id=task_id, target_url=TARGET, node_id=node_id, branch_id=branch.branch_id,
        visit=1, claim_generation=new_lease.generation, claim_token=new_lease.token,
        role="worker", stage="recon", owner_scope="target",
    )
    with pytest.raises(ClaimBindingError) as drift:
        await read_node_record(store, new_binding, record_kind="obligations")
    assert drift.value.reason_code == "binding_drift"
