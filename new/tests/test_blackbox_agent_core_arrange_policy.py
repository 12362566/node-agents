"""编排路径中的 7 个硬性策略钩子、强制义务排入/完成门禁与操作员控制。"""
from __future__ import annotations

import asyncio
from typing import Any

import pytest

from agent_core import (
    AllowedNodeSpec, ArrangementError, ContentIntegrityError, ContentRef, Decision, DecisionDraft,
    EventDraft, IdempotencyConflictError, InMemoryTaskStoreBackend, NotificationBus, ObligationRequest,
    PolicyRejectedError, PolicyResult, RuntimeConcurrency, StaticNodeCatalog, TaskRuntime,
    TransactionalTaskStore, TreeArrange, VersionConflictError, WriteFence, content_ref_to_dict,
)
from agent_core.arrange import ROOT_BRANCH_ID

TARGET = "https://example.test/app?q=1#frag"
TARGET2 = "https://example.test/other?id=2"


class ScriptedPolicy:
    def __init__(self) -> None:
        self.responses: dict[str, Any] = {}
        self.calls: list[tuple[str, Any]] = []

    async def _invoke(self, name: str, request: Any) -> PolicyResult:
        self.calls.append((name, request))
        value = self.responses.get(name, PolicyResult(Decision.ALLOW))
        if isinstance(value, BaseException):
            raise value
        if callable(value):
            outcome = value(request)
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


def make_catalog() -> StaticNodeCatalog:
    return StaticNodeCatalog({
        "worker_node": AllowedNodeSpec(roles=("worker",),
                                       stages=("recon", "verification", "exploitation"),
                                       owner_scopes=("target",)),
        "review_node": AllowedNodeSpec(roles=("reviewer",), stages=("verification",),
                                       owner_scopes=("target", "task")),
        "cleanup_node": AllowedNodeSpec(roles=("worker",), stages=("cleanup",),
                                        owner_scopes=("target", "task")),
    })


async def _setup(
    task_id: str = "task-policy", *, policy: ScriptedPolicy | None = None,
    notifier: NotificationBus | None = None, policy_timeout: float = 5.0,
) -> tuple[TransactionalTaskStore, ContentRef, TaskRuntime, TreeArrange, ScriptedPolicy]:
    resolved_policy = policy or ScriptedPolicy()
    store = TransactionalTaskStore(InMemoryTaskStoreBackend())
    input_ref = await store.put_content(b"task input bytes", encoding="utf-8", media_type="text/plain")
    created = EventDraft(
        event_id=f"ev-created-{task_id}", type="task.created",
        payload={
            "task_id": task_id, "input_ref": content_ref_to_dict(input_ref),
            "input_digest": input_ref.digest, "initial_stage": "recon",
            "target_urls": [TARGET], "contract_manifest": {"engine": "agent-core", "contract": "t8-policy"},
            "plugin_refs": [], "host_plugin_version": "0.2.0",
        },
        actor={"kind": "operator", "id": "op-1"},
    )
    await store.create_task(task_id, input_ref=input_ref, events=[created])
    lease = await store.acquire_claim(task_id, "runner", ttl_seconds=60)
    fence = WriteFence(kind="claim", task_id=task_id, generation=lease.generation, claim_token=lease.token)
    runtime = TaskRuntime(
        task_id, store, policy=resolved_policy, catalog=make_catalog(), fence=fence,
        notifier=notifier, policy_timeout=policy_timeout,
    )
    tree = TreeArrange(runtime)
    return store, input_ref, runtime, tree, resolved_policy


def _events(history: tuple[Any, ...] | list[Any]) -> list[Any]:
    return list(history)


def _by_type(history: tuple[Any, ...] | list[Any], event_type: str) -> list[Any]:
    return [event for event in history if event.type == event_type]


def _cleanup_obligation(dedup_key: str = "cleanup:t1", proof_kind: str = "cleanup_proof",
                        required_before: str = "branch_complete", owner_scope: str = "target",
                        target_url: str | None = TARGET) -> ObligationRequest:
    return ObligationRequest(
        kind="cleanup", dedup_key=dedup_key, node_type="cleanup_node", role="worker",
        stage="cleanup", owner_scope=owner_scope, target_url=target_url,
        proof_kind=proof_kind, required_before=required_before,
    )


async def test_hard_hooks_fail_closed_and_subscribers_cannot_override() -> None:
    bus = NotificationBus()
    subscriber_seen: list[str] = []
    errors_seen: list[str] = []
    store_holder: dict[str, Any] = {}

    async def allow_subscriber(event: Any) -> str:
        subscriber_seen.append(event.type)
        # 通知只在提交后发出：订阅者读 store 已能看到已提交事件，返回值仍不参与裁决
        view = await store_holder["store"].load("task-policy")
        assert any(item.event_id == event.event_id for item in view.history)
        return "allow"

    def deny_subscriber(event: Any) -> str:
        raise RuntimeError("subscriber failure must not rollback committed fact")

    bus.subscribe(allow_subscriber, wait=True)
    bus.subscribe(deny_subscriber, priority=100, wait=True)
    policy = ScriptedPolicy()
    store, input_ref, runtime, tree, policy = await _setup(policy=policy, notifier=bus)
    store_holder["store"] = store
    auto = tree.auto_node
    # 1) H-DISPATCH deny：无分支/节点/工作；普通订阅者返回 allow 不能覆盖
    policy.responses["dispatch"] = PolicyResult(Decision.DENY, "dispatch_denied", "out of scope")
    with pytest.raises(PolicyRejectedError) as rejected:
        await tree.spawn_target_branch(TARGET, "recon", input_ref, operation_id="op-denied")
    assert rejected.value.hook == "dispatch" and rejected.value.reason_code == "dispatch_denied"
    events = _events((await store.load("task-policy")).history)
    assert _by_type(events, "branch.spawned") == [] and _by_type(events, "node.created") == []
    deny_decisions = [event for event in _by_type(events, "policy.decision")
                      if event.payload["decision"] == "deny"]
    assert len(deny_decisions) == 1 and deny_decisions[0].payload["hook"] == "dispatch"
    # 2) H-DISPATCH allow 后普通订阅者抛错/返回 deny 不回滚、不阻塞
    policy.responses.pop("dispatch")
    branch = await tree.spawn_target_branch(TARGET, "recon", input_ref, operation_id="op-ok-dispatch")
    assert branch.kind == "target"
    assert bus.errors and "subscriber failure" in str(bus.errors[-1][1])
    assert "branch.spawned" in subscriber_seen and "policy.decision" in subscriber_seen
    # 3) H-NEXT deny：整批拒绝，orchestration.rejected 与 policy.decision deny 同事务
    policy.responses["next_node"] = PolicyResult(Decision.DENY, "next_denied", "bad batch")
    before = len(_events((await store.load("task-policy")).history))
    outcome = await auto.choose_next(branch, [DecisionDraft(
        kind="create_node", operation_id="op-next-denied", node_type="worker_node", role="worker",
        stage="exploitation", owner_scope="target",
    )])
    assert outcome.accepted == 0 and outcome.policy_decision == "deny"
    assert outcome.rejected[0].reason_code == "next_denied"
    new_events = _events((await store.load("task-policy")).history)[before:]
    assert [event.type for event in new_events] == ["policy.decision", "orchestration.rejected"]
    assert new_events[0].commit_id == new_events[1].commit_id
    assert new_events[0].payload["decision"] == "deny" and new_events[0].payload["hook"] == "next_node"
    assert not any(event.type == "node.created" for event in new_events)
    # 4) H-NEXT allow 但成员 H-DISPATCH deny：整批原子回滚，无部分节点/义务
    policy.responses.pop("next_node")
    policy.responses["dispatch"] = lambda req: (
        PolicyResult(Decision.ALLOW) if req.operation_id == "op-member-ok"
        else PolicyResult(Decision.DENY, "member_denied", "member blocked")
    )
    outcome = await auto.choose_next(branch, [
        DecisionDraft(kind="create_node", operation_id="op-member-ok", node_type="worker_node",
                      role="worker", stage="exploitation", owner_scope="target"),
        DecisionDraft(kind="create_node", operation_id="op-member-bad", node_type="worker_node",
                      role="worker", stage="verification", owner_scope="target"),
    ])
    assert outcome.accepted == 0 and outcome.policy_decision == "deny"
    assert outcome.created_node_ids == () and outcome.rejected[0].index == 1
    assert outcome.rejected[0].reason_code == "member_denied"
    events = _events((await store.load("task-policy")).history)
    assert len(_by_type(events, "node.created")) == 1  # 仅分支初始节点
    dispatch_decisions = [event for event in _by_type(events, "policy.decision")
                          if event.payload["hook"] == "dispatch"]
    assert dispatch_decisions[-1].payload["decision"] == "deny"
    rejection = _by_type(events, "orchestration.rejected")[-1]
    assert rejection.payload["decision_index"] == 1 and rejection.payload["reason_code"] == "member_denied"
    assert rejection.commit_id == dispatch_decisions[-1].commit_id
    policy.responses.pop("dispatch")
    # 5) H-CONTROL deny：不应用控制、不派发后继、写入拒绝原因
    policy.responses["control"] = PolicyResult(Decision.DENY, "control_denied", "not now")
    await runtime.request_control("pause", scope="task", request_id="req-control-deny")
    control_outcome = await runtime.apply_control("req-control-deny")
    assert control_outcome.result == "rejected" and control_outcome.reason_code == "control_denied"
    events = _events((await store.load("task-policy")).history)
    applied = next(event for event in _by_type(events, "control.applied")
                   if event.payload["request_id"] == "req-control-deny")
    assert applied.payload["result"] == "rejected"
    decision_event = next(event for event in _by_type(events, "policy.decision")
                          if event.payload["hook"] == "control")
    assert decision_event.payload["decision"] == "deny" and decision_event.commit_id == applied.commit_id
    policy.responses.pop("control")
    assert (await runtime.recover()).paused is False
    # 6) H-RESULT deny：不提交结果/node.finished，落可恢复 node.paused 前沿（与 policy.decision 同事务）
    policy.responses["node_result"] = PolicyResult(Decision.DENY, "result_denied", "proof missing")
    result = await auto.record_node_result(branch, branch.node_id, outcome="completed", result_ref=input_ref)
    assert result.status == "denied" and result.reason_code == "result_denied"
    events = _events((await store.load("task-policy")).history)
    assert _by_type(events, "node.finished") == []
    deny_decision = _by_type(events, "policy.decision")[-1]
    assert deny_decision.payload["hook"] == "node_result"
    frontier = _by_type(events, "node.paused")[-1]
    assert frontier.payload["frontier"] == "node_result_deny"
    assert frontier.payload["reason_code"] == "result_denied"
    assert frontier.commit_id == deny_decision.commit_id
    # 同一 visit 重放只返回持久前沿，不重复 H-RESULT/不产生新事件
    before_replay = len(events)
    replay = await auto.record_node_result(branch, branch.node_id, outcome="completed", result_ref=input_ref)
    assert replay.status == "denied" and replay.reason_code == "result_denied" and replay.replayed is True
    assert len(_events((await store.load("task-policy")).history)) == before_replay
    policy.responses.pop("node_result")
    # 新 visit 进入后正常 H-RESULT allow
    started_next = EventDraft(
        event_id=f"ev:node.started:{branch.node_id}:2", type="node.started",
        payload={
            "node_id": branch.node_id, "branch_id": branch.branch_id, "visit": 2,
            "node_type": "worker_node", "role": "worker", "stage": "recon", "owner_scope": "target",
            "subject": {}, "inputs_ref": content_ref_to_dict(input_ref), "source_refs": [],
        },
        branch_id=branch.branch_id, node_id=branch.node_id, visit=2, role="worker", stage="recon",
        owner_scope="target", target_url=TARGET, actor={"kind": "operator", "id": "test-resume"},
    )
    await runtime.append_events([started_next], fence=runtime.fence)
    result = await auto.record_node_result(branch, branch.node_id, visit=2, outcome="completed", result_ref=input_ref)
    assert result.status == "completed"
    # 7) H-COMPLETE deny：不产生 branch.finished，分支保持开放并原子反馈拒绝
    policy.responses["completion"] = PolicyResult(Decision.DENY, "gate_denied", "terminal gate blocked")
    finish = await auto.finish_branch(branch)
    assert finish.outcome == "denied" and finish.reason_code == "gate_denied"
    events = _events((await store.load("task-policy")).history)
    assert _by_type(events, "branch.finished") == []
    reject_event = _by_type(events, "orchestration.rejected")[-1]
    completion_deny = [event for event in _by_type(events, "policy.decision")
                       if event.payload["hook"] == "completion" and event.payload["decision"] == "deny"][-1]
    assert reject_event.commit_id == completion_deny.commit_id
    assert reject_event.payload["kind"] == "finish" and reject_event.payload["reason_code"] == "gate_denied"
    policy.responses.pop("completion")
    assert (await auto.finish_branch(branch)).outcome == "completed"


async def test_hook_exception_timeout_invalid_result_and_invalid_obligation_fail_closed() -> None:
    policy = ScriptedPolicy()
    store, input_ref, runtime, tree, policy = await _setup(policy=policy, policy_timeout=0.05)
    policy.responses["dispatch"] = RuntimeError("boom api_key=sk-SECRETPASSWORD123 password=hunter2")
    with pytest.raises(PolicyRejectedError) as failed:
        await tree.spawn_target_branch(TARGET, "recon", input_ref, operation_id="op-error")
    assert failed.value.reason_code == "policy_error"
    assert "SECRETPASSWORD123" not in str(failed.value) and "hunter2" not in str(failed.value)
    events = _events((await store.load("task-policy")).history)
    assert _by_type(events, "branch.spawned") == []
    decision = _by_type(events, "policy.decision")[-1]
    assert decision.payload["decision"] == "deny" and decision.payload["reason_code"] == "policy_error"
    assert "SECRETPASSWORD123" not in str(decision.payload) and "hunter2" not in str(decision.payload)
    # 非法返回值 -> invalid_policy_result
    policy.responses["dispatch"] = "allow"
    with pytest.raises(PolicyRejectedError) as invalid:
        await tree.spawn_target_branch(TARGET, "recon", input_ref, operation_id="op-invalid-result")
    assert invalid.value.reason_code == "invalid_policy_result"
    # 非法义务（节点类型不在插件目录）-> invalid_obligation，且不产生义务/分支
    policy.responses["dispatch"] = PolicyResult(Decision.ALLOW, obligations=(
        ObligationRequest(kind="cleanup", dedup_key="bad-node", node_type="not_registered",
                          role="worker", stage="cleanup", owner_scope="target", target_url=TARGET,
                          proof_kind="cleanup_proof", required_before="task_complete"),
    ))
    with pytest.raises(PolicyRejectedError) as invalid_ob:
        await tree.spawn_target_branch(TARGET, "recon", input_ref, operation_id="op-invalid-ob")
    assert invalid_ob.value.reason_code == "invalid_obligation"
    events = _events((await store.load("task-policy")).history)
    assert _by_type(events, "obligation.declared") == [] and _by_type(events, "branch.spawned") == []
    # 非法义务（stage 不在枚举）-> invalid_obligation
    policy.responses["dispatch"] = PolicyResult(Decision.ALLOW, obligations=(
        ObligationRequest(kind="cleanup", dedup_key="bad-stage", node_type="cleanup_node",
                          role="worker", stage="not_a_stage", owner_scope="target", target_url=TARGET,
                          proof_kind="cleanup_proof", required_before="task_complete"),
    ))
    with pytest.raises(PolicyRejectedError) as bad_stage:
        await tree.spawn_target_branch(TARGET, "recon", input_ref, operation_id="op-bad-stage")
    assert bad_stage.value.reason_code == "invalid_obligation"
    # 钩子超时 -> policy_timeout fail-closed
    async def slow_dispatch(req: Any) -> PolicyResult:
        await asyncio.sleep(0.3)
        return PolicyResult(Decision.ALLOW)

    policy.responses["dispatch"] = slow_dispatch
    with pytest.raises(PolicyRejectedError) as timeout_error:
        await tree.spawn_target_branch(TARGET, "recon", input_ref, operation_id="op-timeout")
    assert timeout_error.value.reason_code == "policy_timeout"
    events = _events((await store.load("task-policy")).history)
    assert _by_type(events, "branch.spawned") == []


async def test_hnext_obligations_atomic_dedup_and_semantic_conflict() -> None:
    policy = ScriptedPolicy()
    store, input_ref, runtime, tree, policy = await _setup(policy=policy)
    auto = tree.auto_node
    branch = await tree.spawn_target_branch(TARGET, "recon", input_ref, operation_id="op-ob-target")
    await auto.record_node_result(branch, branch.node_id, outcome="completed", result_ref=input_ref)
    policy.responses["next_node"] = PolicyResult(Decision.ALLOW, obligations=(_cleanup_obligation(),))
    before = len(_events((await store.load("task-policy")).history))
    outcome = await auto.choose_next(branch, [DecisionDraft(
        kind="create_node", operation_id="op-ob-node-1", node_type="worker_node", role="worker",
        stage="exploitation", owner_scope="target",
    )])
    assert outcome.accepted == 1 and len(outcome.obligation_ids) == 1
    obligation_id = outcome.obligation_ids[0]
    new_events = _events((await store.load("task-policy")).history)[before:]
    assert {event.type for event in new_events} == {
        "policy.decision", "orchestration.selected", "node.created", "obligation.declared", "obligation.scheduled"
    }
    assert len({event.commit_id for event in new_events}) == 1
    next_decision = next(event for event in new_events
                         if event.type == "policy.decision" and event.payload["hook"] == "next_node")
    assert next_decision.payload["obligation_ids"] == [obligation_id]
    declared = next(event for event in new_events if event.type == "obligation.declared")
    assert declared.payload["obligation_id"] == obligation_id
    assert declared.payload["node_type"] == "cleanup_node" and declared.payload["required_before"] == "branch_complete"
    scheduled = next(event for event in new_events if event.type == "obligation.scheduled")
    assert scheduled.payload["node_id"] == f"node:{obligation_id}"
    pending = await auto.pending_obligations()
    assert [item.node_id for item in pending] == [f"node:{obligation_id}"]
    # 同 dedup_key 同语义再次声明：复用义务实例，不重复 declared/scheduled
    outcome2 = await auto.choose_next(branch, [DecisionDraft(
        kind="create_node", operation_id="op-ob-node-2", node_type="worker_node", role="worker",
        stage="verification", owner_scope="target",
    )])
    assert outcome2.accepted == 1 and outcome2.obligation_ids == (obligation_id,)
    events = _events((await store.load("task-policy")).history)
    assert len([event for event in _by_type(events, "obligation.declared")
                if event.payload["obligation_id"] == obligation_id]) == 1
    assert len(_by_type(events, "obligation.declared")) == 1
    # 同 dedup_key 不同语义（proof_kind 变化）-> invalid_obligation 整批拒绝，不创建节点/义务
    policy.responses["next_node"] = PolicyResult(Decision.ALLOW, obligations=(
        _cleanup_obligation(proof_kind="different_proof"),
    ))
    rejected = await auto.choose_next(branch, [DecisionDraft(
        kind="create_node", operation_id="op-ob-node-conflict", node_type="worker_node", role="worker",
        stage="exploitation", owner_scope="target",
    )])
    assert rejected.accepted == 0 and rejected.rejected[0].reason_code == "invalid_obligation"
    events = _events((await store.load("task-policy")).history)
    assert len(_by_type(events, "obligation.declared")) == 1
    assert all(event.payload.get("operation") != "op-ob-node-conflict" for event in _by_type(events, "node.created"))
    assert any(event.type == "policy.decision" and event.payload["hook"] == "next_node"
               and event.payload["decision"] == "deny" and event.payload["reason_code"] == "invalid_obligation"
               for event in events)
    assert _by_type(events, "orchestration.rejected")[-1].payload["reason_code"] == "invalid_obligation"


async def test_obligations_force_scheduling_and_gate_branch_completion() -> None:
    policy = ScriptedPolicy()
    store, input_ref, runtime, tree, policy = await _setup(policy=policy)
    auto = tree.auto_node
    branch = await tree.spawn_target_branch(TARGET, "recon", input_ref, operation_id="op-ob-branch")
    policy.responses["node_result"] = PolicyResult(Decision.ALLOW, obligations=(_cleanup_obligation(),))
    result = await auto.record_node_result(branch, branch.node_id, outcome="completed", result_ref=input_ref)
    assert result.status == "completed" and len(result.obligation_ids) == 1
    obligation_id = result.obligation_ids[0]
    events = _events((await store.load("task-policy")).history)
    finished = _by_type(events, "node.finished")[-1]
    declared = next(event for event in _by_type(events, "obligation.declared")
                    if event.payload["obligation_id"] == obligation_id)
    scheduled = next(event for event in _by_type(events, "obligation.scheduled")
                     if event.payload["obligation_id"] == obligation_id)
    assert finished.commit_id == declared.commit_id == scheduled.commit_id
    policy.responses.pop("node_result")
    # 尝试在义务未满足时收尾：钩子本身 allow 也被框架强制 deny obligations_open
    denied = await auto.finish_branch(branch)
    assert denied.outcome == "denied" and denied.reason_code == "obligations_open"
    events = _events((await store.load("task-policy")).history)
    assert _by_type(events, "branch.finished") == []
    completion_deny = [event for event in _by_type(events, "policy.decision")
                       if event.payload["hook"] == "completion" and event.payload["decision"] == "deny"][-1]
    assert completion_deny.payload["reason_code"] == "obligations_open"
    assert completion_deny.payload["obligation_ids"] == []
    reject_event = _by_type(events, "orchestration.rejected")[-1]
    assert reject_event.commit_id == completion_deny.commit_id
    # 模型用 choose_next finish 试图越过：H-NEXT 收下后 H-COMPLETE 仍强制拒绝，无 branch.finished
    finish_try = await auto.choose_next(branch, [DecisionDraft(kind="finish")])
    assert finish_try.accepted == 0 and finish_try.policy_decision == "deny"
    assert finish_try.rejected[0].reason_code == "obligations_open"
    events = _events((await store.load("task-policy")).history)
    assert _by_type(events, "branch.finished") == []
    # H-COMPLETE 钩子返回新义务：同事务强制声明排入，完成仍被拒
    extra = _cleanup_obligation(dedup_key="cleanup:extra", required_before="branch_complete")
    policy.responses["completion"] = PolicyResult(Decision.ALLOW, obligations=(extra,))
    before = len(events)
    second_try = await auto.finish_branch(branch)
    assert second_try.outcome == "denied" and second_try.reason_code == "obligations_open"
    events = _events((await store.load("task-policy")).history)
    new_events = events[before:]
    new_declared = [event for event in new_events if event.type == "obligation.declared"]
    new_scheduled = [event for event in new_events if event.type == "obligation.scheduled"]
    assert len(new_declared) == 1 and len(new_scheduled) == 1
    assert len({event.commit_id for event in new_events}) == 1
    extra_id = new_declared[0].payload["obligation_id"]
    assert second_try.open_obligation_ids == (obligation_id, extra_id)
    policy.responses.pop("completion")
    # 义务节点未完成前不能凭空 satisfy；证明缺失 fail-closed
    with pytest.raises(ArrangementError) as unfinished:
        await runtime.satisfy_obligation(obligation_id, proof_ref=input_ref)
    assert unfinished.value.reason_code == "obligation_node_unfinished"
    missing_proof = ContentRef(digest="sha256:" + "b" * 64, size=3, encoding="utf-8", media_type="text/plain")
    # 先完成义务节点（单一任务内强制排入的节点）
    proof_events: dict[str, ContentRef] = {}
    for pending in await auto.pending_obligations():
        obligation_key = pending.node_id.split(":", 1)[1]
        proof = await store.put_content(f"proof:{obligation_key}".encode(), encoding="utf-8", media_type="text/plain")
        proof_events[obligation_key] = proof
        node_out = await auto.record_node_result(branch, pending.node_id, outcome="completed", result_ref=proof)
        assert node_out.status == "completed"
    with pytest.raises(ContentIntegrityError):
        await runtime.satisfy_obligation(obligation_id, proof_ref=missing_proof)
    for obligation_key, proof in proof_events.items():
        satisfaction = await runtime.satisfy_obligation(obligation_key, proof_ref=proof)
        assert satisfaction.satisfied is True and satisfaction.reason_code == "obligation_satisfied"
        if obligation_key == obligation_id:
            # 幂等重放：已满足义务直接返回，不追加事件
            count = len((await store.load("task-policy")).history)
            again = await runtime.satisfy_obligation(obligation_key, proof_ref=proof)
            assert again.replayed is True and again.satisfied is True
            assert len((await store.load("task-policy")).history) == count
    events = _events((await store.load("task-policy")).history)
    satisfied_events = _by_type(events, "obligation.satisfied")
    assert {event.payload["obligation_id"] for event in satisfied_events} == {obligation_id, extra_id}
    for event in satisfied_events:
        matching = [decision for decision in _by_type(events, "policy.decision")
                    if decision.payload["hook"] == "node_result" and decision.commit_id == event.commit_id]
        assert len(matching) == 1 and matching[0].payload["decision"] == "allow"
    assert await auto.pending_obligations() == ()
    # 义务全部满足后才允许分支收尾
    completed = await auto.finish_branch(branch)
    assert completed.outcome == "completed"
    assert set(completed.obligations_satisfied) == {obligation_id, extra_id}
    events = _events((await store.load("task-policy")).history)
    branch_finished = _by_type(events, "branch.finished")[-1]
    completion_allow = [event for event in _by_type(events, "policy.decision")
                        if event.payload["hook"] == "completion" and event.payload["decision"] == "allow"][-1]
    assert branch_finished.commit_id == completion_allow.commit_id
    # 任务级义务：H-COMPLETE(finish_root) 声明 required_before=task_complete，强制保持任务开放
    delivery = await tree.select_delivery([branch.branch_id])
    assert delivery.replayed is False
    task_obligation = _cleanup_obligation(dedup_key="cleanup:task", required_before="task_complete")
    policy.responses["completion"] = PolicyResult(Decision.ALLOW, obligations=(task_obligation,))
    root_try = await tree.finish_root()
    assert root_try.status == "denied" and root_try.reason_code == "obligations_open"
    events = _events((await store.load("task-policy")).history)
    assert _by_type(events, "task.finished") == []
    root_reject = _by_type(events, "orchestration.rejected")[-1]
    assert root_reject.payload["kind"] == "finish_root" and root_reject.payload["reason_code"] == "obligations_open"
    task_declared = next(event for event in _by_type(events, "obligation.declared")
                         if event.payload["kind"] == "cleanup" and event.payload["dedup_key"] == "cleanup:task")
    task_ob = task_declared.payload["obligation_id"]
    assert task_ob in (await runtime.recover()).open_obligation_ids
    policy.responses.pop("completion")
    # 即便钩子已 allow，仍因开放任务义务被强制拒绝
    another_try = await tree.finish_root()
    assert another_try.status == "denied" and another_try.reason_code == "obligations_open"
    assert _by_type(_events((await store.load("task-policy")).history), "task.finished") == []


async def test_controls_request_apply_gate_dispatch_and_close_target() -> None:
    policy = ScriptedPolicy()
    store, input_ref, runtime, tree, policy = await _setup(policy=policy)
    auto = tree.auto_node
    # control fence 不要求 runner/claim：无 claim runtime 也能追加操作员请求
    claimless_runtime = TaskRuntime("task-policy", store, policy=policy, catalog=make_catalog())
    record = await claimless_runtime.request_control("pause", scope="task", request_id="req-pause")
    assert record.replayed is False
    replay_record = await claimless_runtime.request_control("pause", scope="task", request_id="req-pause")
    assert replay_record.replayed is True
    with pytest.raises(IdempotencyConflictError):
        await claimless_runtime.request_control("stop", scope="task", request_id="req-pause")
    with pytest.raises(VersionConflictError):
        await claimless_runtime.request_control("resume", scope="task", request_id="req-ver", expected_version=999)
    with pytest.raises(ArrangementError) as stage_error:
        await runtime.request_control("wake", scope="node", scope_refs=("node:1",), stage=None)
    assert stage_error.value.reason_code == "invalid_control"
    with pytest.raises(ArrangementError) as bad_stage:
        await runtime.request_control("deepen", scope="node", scope_refs=("node:1",), stage="bogus")
    assert bad_stage.value.reason_code == "invalid_control"
    events = _events((await store.load("task-policy")).history)
    requested = next(event for event in _by_type(events, "control.requested")
                     if event.payload["request_id"] == "req-pause")
    assert requested.actor == {"kind": "operator", "id": "operator"}
    assert requested.payload["kind"] == "pause" and requested.payload["scope"] == "task"
    # H-CONTROL allow：policy.decision + control.applied 同事务；暂停阻止派发与收尾
    applied = await runtime.apply_control("req-pause")
    assert applied.result == "applied" and not applied.replayed
    events = _events((await store.load("task-policy")).history)
    applied_event = next(event for event in _by_type(events, "control.applied")
                         if event.payload["request_id"] == "req-pause")
    control_allow = next(event for event in _by_type(events, "policy.decision")
                         if event.payload["hook"] == "control" and event.payload["decision"] == "allow")
    assert applied_event.commit_id == control_allow.commit_id
    assert applied_event.payload["result"] == "applied" and applied_event.payload["decision_id"] == control_allow.payload["decision_id"]
    reapply = await runtime.apply_control("req-pause")
    assert reapply.replayed is True and reapply.result == "applied"
    before = len(events)
    with pytest.raises(ArrangementError) as paused_spawn:
        await tree.spawn_target_branch(TARGET, "recon", input_ref, operation_id="op-paused")
    assert paused_spawn.value.reason_code == "task_paused"
    assert len(_events((await store.load("task-policy")).history)) == before
    # 恢复可继续
    await runtime.request_control("resume", scope="task", request_id="req-resume")
    resumed = await runtime.apply_control("req-resume")
    assert resumed.result == "applied"
    branch = await tree.spawn_target_branch(TARGET, "recon", input_ref, operation_id="op-after-resume")
    await auto.record_node_result(branch, branch.node_id, outcome="completed", result_ref=input_ref)
    # 分支级暂停：仅暂停该分支的后续选择
    await runtime.request_control("pause", scope="branch", scope_refs=(branch.branch_id,), request_id="req-bpause")
    assert (await runtime.apply_control("req-bpause")).result == "applied"
    with pytest.raises(ArrangementError) as branch_paused:
        await auto.choose_next(branch, [DecisionDraft(
            kind="create_node", operation_id="op-branch-paused", node_type="worker_node", role="worker",
            stage="exploitation", owner_scope="target",
        )])
    assert branch_paused.value.reason_code == "branch_paused"
    await runtime.request_control("resume", scope="branch", scope_refs=(branch.branch_id,), request_id="req-bresume")
    assert (await runtime.apply_control("req-bresume")).result == "applied"
    # close_target：精确目标关闭阻止该目标新分支（不同目标不受影响）
    await runtime.request_control("close_target", scope="target", scope_refs=(TARGET,), request_id="req-close")
    closed = await runtime.apply_control("req-close")
    assert closed.result == "applied"
    with pytest.raises(ArrangementError) as target_closed:
        await tree.spawn_target_branch(TARGET, "recon", input_ref, operation_id="op-closed-target")
    assert target_closed.value.reason_code == "target_closed"
    other_branch = await tree.spawn_target_branch(TARGET2, "recon", input_ref, operation_id="op-open-target")
    assert other_branch.target_url == TARGET2
    # H-CONTROL allow 携带义务：同事务声明+排入；stop 阻塞整个任务
    policy.responses["control"] = PolicyResult(Decision.ALLOW, obligations=(
        _cleanup_obligation(dedup_key="cleanup:audit", required_before="task_complete"),
    ))
    await runtime.request_control("continue", scope="node", scope_refs=(branch.node_id,), stage="exploitation",
                                  request_id="req-continue")
    continued = await runtime.apply_control("req-continue")
    assert continued.result == "applied" and len(continued.obligation_ids) == 1
    events = _events((await store.load("task-policy")).history)
    cont_applied = next(event for event in _by_type(events, "control.applied")
                        if event.payload["request_id"] == "req-continue")
    assert cont_applied.payload["result_refs"] == [branch.node_id]
    cont_decision = [event for event in _by_type(events, "policy.decision")
                     if event.payload["hook"] == "control" and event.payload["decision"] == "allow"][-1]
    declared = [event for event in _by_type(events, "obligation.declared")
                if event.payload["dedup_key"] == "cleanup:audit"]
    scheduled = [event for event in _by_type(events, "obligation.scheduled")
                 if event.payload["obligation_id"] == continued.obligation_ids[0]]
    assert len(declared) == 1 and len(scheduled) == 1
    assert declared[0].commit_id == scheduled[0].commit_id == cont_applied.commit_id == cont_decision.commit_id
    policy.responses.pop("control")
    # apply_pending_controls 按请求顺序消费：暂停后恢复 -> 最终解除暂停
    await runtime.request_control("pause", scope="task", request_id="req-q-pause")
    await runtime.request_control("resume", scope="task", request_id="req-q-resume")
    outcomes = await runtime.apply_pending_controls()
    assert [outcome.request_id for outcome in outcomes] == ["req-q-pause", "req-q-resume"]
    assert [outcome.result for outcome in outcomes] == ["applied", "applied"]
    assert (await runtime.recover()).paused is False
    assert (await runtime.apply_pending_controls()) == ()
    # stop 应用后阻止所有新派发/选择/收尾
    await runtime.request_control("stop", scope="task", request_id="req-stop")
    stopped = await runtime.apply_control("req-stop")
    assert stopped.result == "applied"
    events_before_stop = len(_events((await store.load("task-policy")).history))
    with pytest.raises(ArrangementError) as stopped_spawn:
        await tree.spawn_target_branch(TARGET2, "recon", input_ref, operation_id="op-after-stop")
    assert stopped_spawn.value.reason_code == "task_stopped"
    with pytest.raises(ArrangementError) as stopped_next:
        await auto.choose_next(branch, [DecisionDraft(
            kind="create_node", operation_id="op-stop-next", node_type="worker_node", role="worker",
            stage="exploitation", owner_scope="target",
        )])
    assert stopped_next.value.reason_code == "task_stopped"
    assert len(_events((await store.load("task-policy")).history)) == events_before_stop
    assert _by_type(_events((await store.load("task-policy")).history), "control.applied")[-1].payload["result"] == "applied"


__all__: list[str] = []
