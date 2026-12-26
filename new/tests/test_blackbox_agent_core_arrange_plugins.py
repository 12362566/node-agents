"""编排路径中的无模型确定性插件节点：义务节点执行、业务写+事件+投影原子提交与证明验真。"""
from __future__ import annotations

from collections.abc import Mapping
from dataclasses import replace
from typing import Any

import pytest

from agent_core import (
    ArrangementError, ContentIntegrityError, ContentRef, Decision, DecisionDraft, DeterministicPluginRunner,
    EventDraft, HostNodeCatalog, HostServices, InMemoryTaskStoreBackend, NodeContract, NodeTypeRegistration,
    NotificationBus, ObligationRequest, PluginMutation, PluginNodeContext, PluginNodeContract, PluginNodeOutcome,
    PolicyResult, StaleClaimError, StaticHostPlugin, TaskRuntime, TransactionalTaskStore, TreeArrange, WriteFence,
    content_ref_to_dict, digest_bytes, digest_json,
)

TARGET = "https://example.test/app?q=1#frag"
PROOF_BYTES = b"cleanup proof: original effect verified"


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


class _CleanupNode:
    """无模型确定性清理插件节点：输出清理证明并提交业务写/投影。"""

    node_type = "cleanup_node"
    contract = PluginNodeContract(
        objective="verify original effect cleanup", inputs=("obligation",), output="cleanup_proof",
        allowed_tools=(), completion="emit proof and cleanup business write", execution_mode="deterministic",
        roles=("worker",), stages=("cleanup",), owner_scopes=("target", "task"),
    )

    def __init__(self, proof_ref: ContentRef) -> None:
        self.proof_ref = proof_ref
        self.invocations: list[PluginNodeContext] = []

    async def execute(self, ctx: PluginNodeContext, host: HostServices) -> PluginNodeOutcome:
        self.invocations.append(ctx)
        obligation_id = str(ctx.subject.get("obligation_id") or "unknown")
        mutation = PluginMutation(
            plugin="cleanup_plugin", plugin_version="1.0.0", kind="cleanup.proof",
            operation_id=f"cleanup-op:{ctx.node_id}", mutation_id=f"cleanup-mut:{ctx.node_id}",
            mutation={"obligation_id": obligation_id, "proof_digest": self.proof_ref.digest},
            aggregate_refs=(({"table": "cleanup_proofs", "key": ctx.node_id}),),
            data_refs=(self.proof_ref,),
            projections=(({
                "event_type": "cleanup_update", "payload_ref": self.proof_ref,
                "level": "info", "message": "cleanup proof committed", "agent": "worker",
            }),),
            receipt_refs=(),
        )
        return PluginNodeOutcome(
            outcome="no_model_completed",
            result_ref=self.proof_ref, result_digest=self.proof_ref.digest,
            completion_ref=self.proof_ref, open_items=(), proof_refs=(self.proof_ref.digest,),
            plugin_writes=(mutation,),
        )


async def _setup(
    task_id: str = "task-plugin", *, policy: ScriptedPolicy | None = None,
    notifier: NotificationBus | None = None,
) -> tuple[TransactionalTaskStore, ContentRef, TaskRuntime, TreeArrange, DeterministicPluginRunner,
           ScriptedPolicy, _CleanupNode, ContentRef, StaticHostPlugin]:
    resolved_policy = policy or ScriptedPolicy()
    store = TransactionalTaskStore(InMemoryTaskStoreBackend())
    input_ref = await store.put_content(b"task input bytes", encoding="utf-8", media_type="text/plain")
    proof_ref = await store.put_content(PROOF_BYTES, encoding="utf-8", media_type="text/plain")
    cleanup_node = _CleanupNode(proof_ref)
    node_types = (
        NodeTypeRegistration(
            node_type="worker_node",
            contract=NodeContract(objective="investigate", roles=("worker",), stages=("recon", "verification"),
                                  owner_scopes=("target",)),
            roles=("worker",), stages=("recon", "verification"), owner_scopes=("target",),
            execution_mode="model",
        ),
        NodeTypeRegistration(
            node_type="cleanup_node", contract=cleanup_node.contract,
            roles=("worker",), stages=("cleanup",), owner_scopes=("target", "task"),
            execution_mode="deterministic",
        ),
    )
    plugin = StaticHostPlugin(
        policy=resolved_policy, node_types=node_types, deterministic_nodes=(cleanup_node,),
    )
    catalog = HostNodeCatalog(plugin)
    created = EventDraft(
        event_id=f"ev-created-{task_id}", type="task.created",
        payload={
            "task_id": task_id, "input_ref": content_ref_to_dict(input_ref),
            "input_digest": input_ref.digest, "initial_stage": "recon",
            "target_urls": [TARGET], "contract_manifest": {"engine": "agent-core", "contract": "t8-plugin"},
            "plugin_refs": [{"name": "cleanup_plugin", "version": "1.0.0",
                             "content_hash": "sha256:" + "a" * 64}],
            "host_plugin_version": "0.2.0",
        },
        actor={"kind": "operator", "id": "op-1"},
    )
    await store.create_task(task_id, input_ref=input_ref, events=[created])
    lease = await store.acquire_claim(task_id, "runner", ttl_seconds=60)
    fence = WriteFence(kind="claim", task_id=task_id, generation=lease.generation, claim_token=lease.token)
    runtime = TaskRuntime(task_id, store, policy=resolved_policy, catalog=catalog, fence=fence, notifier=notifier)
    tree = TreeArrange(runtime, cleanup_node_type="cleanup_node", cleanup_role="worker")
    runner = DeterministicPluginRunner(store, runtime.committer, plugin)
    return store, input_ref, runtime, tree, runner, resolved_policy, cleanup_node, proof_ref, plugin


def _by_type(history: tuple[Any, ...] | list[Any], event_type: str) -> list[Any]:
    return [event for event in history if event.type == event_type]


def _cleanup_obligation(dedup_key: str = "cleanup:t1", *, owner_scope: str = "target",
                        target_url: str | None = TARGET, required_before: str = "task_complete") -> ObligationRequest:
    return ObligationRequest(
        kind="cleanup", dedup_key=dedup_key, node_type="cleanup_node", role="worker",
        stage="cleanup", owner_scope=owner_scope, target_url=target_url,
        proof_kind="cleanup_proof", required_before=required_before,
    )


async def test_deterministic_cleanup_plugin_runs_obligation_inside_orchestration() -> None:
    policy = ScriptedPolicy()
    store, input_ref, runtime, tree, runner, policy, cleanup_node, proof_ref, _ = await _setup(policy=policy)
    auto = tree.auto_node
    branch = await tree.spawn_target_branch(TARGET, "recon", input_ref, operation_id="op-plugin-target")
    policy.responses["node_result"] = lambda req: PolicyResult(
        Decision.ALLOW,
        obligations=(_cleanup_obligation(),) if req.node_type == "worker_node" else (),
    )
    initial = await auto.record_node_result(branch, branch.node_id, outcome="completed", result_ref=input_ref)
    assert initial.status == "completed" and len(initial.obligation_ids) == 1
    obligation_id = initial.obligation_ids[0]
    scheduled_node_id = f"node:{obligation_id}"
    # 义务节点未完成前不能用证明满足义务
    with pytest.raises(ArrangementError) as unfinished:
        await runtime.satisfy_obligation(obligation_id, proof_ref=proof_ref)
    assert unfinished.value.reason_code == "obligation_node_unfinished"
    # 根派发清理分支：物化强制排入的义务节点（同一 Task/事件日志）
    cleanup_branch = await tree.spawn_cleanup_branch(obligation_id, operation_id="op-plugin-cleanup")
    assert cleanup_branch.kind == "cleanup" and cleanup_branch.node_id == scheduled_node_id
    events = list((await store.load("task-plugin")).history)
    branch_spawn = next(event for event in _by_type(events, "branch.spawned")
                        if event.payload["branch_id"] == cleanup_branch.branch_id)
    assert branch_spawn.payload["kind"] == "cleanup" and branch_spawn.payload["obligation_id"] == obligation_id
    dispatch_decision = next(event for event in _by_type(events, "policy.decision")
                             if event.payload["hook"] == "dispatch" and event.commit_id == branch_spawn.commit_id)
    assert dispatch_decision.payload["decision"] == "allow"
    assert dispatch_decision.payload["claim_generation"] == 1
    pending = await auto.pending_obligations()
    assert [item.node_id for item in pending] == [scheduled_node_id]
    node_ref = pending[0]
    assert node_ref.branch_id == cleanup_branch.branch_id and node_ref.node_type == "cleanup_node"
    assert node_ref.visit == 1 and node_ref.target_url == TARGET
    # H-RESULT 拒绝：插件不写业务表、不提交 node.finished，义务保持开放
    policy.responses["node_result"] = lambda req: (
        PolicyResult(Decision.DENY, "cleanup_result_denied", "proof not accepted")
        if req.node_type == "cleanup_node" and not req.facts.get("obligation_satisfaction")
        else PolicyResult(Decision.ALLOW)
    )
    before_deny = len((await store.load("task-plugin")).history)
    denied = await runner.run(cleanup_node, node_ref, runtime.fence)
    assert denied.status == "denied" and denied.reason_code == "cleanup_result_denied"
    events = list((await store.load("task-plugin")).history)
    denied_events = events[before_deny:]
    assert _by_type(denied_events, "node.finished") == [] and _by_type(denied_events, "business.write") == []
    deny_decision = _by_type(denied_events, "policy.decision")[-1]
    assert deny_decision.payload["decision"] == "deny"
    frontier_events = _by_type(denied_events, "node.paused")
    assert len(frontier_events) == 1
    frontier = frontier_events[0]
    assert frontier.payload["frontier"] == "node_result_deny"
    assert frontier.payload["status"] == "denied" and frontier.payload["reason_code"] == "cleanup_result_denied"
    assert frontier.payload["resume_policy"] == "operator_only"
    assert frontier.payload["decision_id"] == deny_decision.payload["decision_id"]
    assert frontier.commit_id == deny_decision.commit_id
    pending_after_deny = await auto.pending_obligations()
    assert [item.node_id for item in pending_after_deny] == [scheduled_node_id]
    # 同一 visit 重跑只复述持久前沿，不重复 H-RESULT/插件执行
    count_before_replay = len((await store.load("task-plugin")).history)
    replay_denied = await runner.run(cleanup_node, node_ref, runtime.fence)
    assert replay_denied.status == "denied" and replay_denied.reason_code == "cleanup_result_denied"
    assert len((await store.load("task-plugin")).history) == count_before_replay
    # 新的 visit（恢复前沿后重新进入）：H-RESULT 允许，业务写+business.write+node.finished 同事务
    started_next = EventDraft(
        event_id=f"ev:node.started:{node_ref.node_id}:2", type="node.started",
        payload={
            "node_id": node_ref.node_id, "branch_id": node_ref.branch_id, "visit": 2,
            "node_type": node_ref.node_type, "role": node_ref.role, "stage": node_ref.stage,
            "owner_scope": node_ref.owner_scope, "subject": dict(node_ref.subject),
            "inputs_ref": content_ref_to_dict(input_ref), "source_refs": list(node_ref.source_refs),
        },
        branch_id=node_ref.branch_id, node_id=node_ref.node_id, visit=2, role=node_ref.role,
        stage=node_ref.stage, owner_scope=node_ref.owner_scope, target_url=node_ref.target_url,
        actor={"kind": "operator", "id": "test-resume"},
    )
    await runtime.append_events([started_next], fence=runtime.fence)
    node_ref = replace(node_ref, visit=2)
    # H-RESULT 允许：业务写 + business.write + node.finished 同一事务原子提交
    policy.responses["node_result"] = lambda req: PolicyResult(
        Decision.ALLOW,
        obligations=(_cleanup_obligation(),) if (req.node_type == "worker_node" and not req.facts.get("obligation_satisfaction")) else (),
    )
    before = len((await store.load("task-plugin")).history)
    ran = await runner.run(cleanup_node, node_ref, runtime.fence)
    assert ran.status == "completed" and ran.reason_code == ""
    events = list((await store.load("task-plugin")).history)
    new_events = events[before:]
    business = next(event for event in new_events if event.type == "business.write")
    finished = next(event for event in new_events if event.type == "node.finished")
    result_decision = next(event for event in new_events
                           if event.type == "policy.decision" and event.payload["hook"] == "node_result")
    assert business.commit_id == finished.commit_id == result_decision.commit_id
    assert business.payload["plugin"] == "cleanup_plugin" and business.payload["kind"] == "cleanup.proof"
    assert business.payload["aggregate_refs"][0] == {"table": "cleanup_proofs", "key": scheduled_node_id}
    assert business.payload["data_refs"][0]["digest"] == proof_ref.digest
    assert business.payload["projections"][0]["event_type"] == "cleanup_update"
    assert business.payload["projections"][0]["payload_ref"]["digest"] == proof_ref.digest
    assert finished.payload["outcome"] == "no_model_completed"
    assert finished.payload["result_digest"] == proof_ref.digest
    assert finished.payload["branch_id"] == cleanup_branch.branch_id
    assert finished.node_id == scheduled_node_id and finished.visit == 2
    # 插件业务写记录真实落库且重复运行同一节点幂等复用终态
    writes = await store.load("task-plugin")
    assert any(event.type == "business.write" for event in writes.history)
    count_after = len(events)
    replay = await runner.run(cleanup_node, node_ref, runtime.fence)
    assert replay.reason_code == "already_finished" and replay.status == "completed"
    assert len((await store.load("task-plugin")).history) == count_after
    # H-RESULT 证明验真后提交 obligation.satisfied（与 policy.decision 同事务）
    before_satisfy = len((await store.load("task-plugin")).history)
    satisfaction = await runtime.satisfy_obligation(obligation_id, proof_ref=proof_ref)
    assert satisfaction.satisfied is True and satisfaction.reason_code == "obligation_satisfied"
    events = list((await store.load("task-plugin")).history)
    new_events = events[before_satisfy:]
    satisfied_event = next(event for event in new_events if event.type == "obligation.satisfied")
    verify_decision = next(event for event in new_events
                           if event.type == "policy.decision" and event.payload["hook"] == "node_result")
    assert satisfied_event.payload["obligation_id"] == obligation_id
    assert satisfied_event.payload["proof_digest"] == proof_ref.digest
    assert satisfied_event.payload["node_id"] == scheduled_node_id
    assert satisfied_event.commit_id == verify_decision.commit_id
    verify_request = next(req for name, req in reversed(policy.calls)
                          if name == "node_result" and req.facts.get("obligation_satisfaction"))
    assert verify_request.facts["obligation_id"] == obligation_id
    assert verify_request.facts["proof_kind"] == "cleanup_proof"
    assert verify_request.facts["proof_digest"] == proof_ref.digest
    assert await auto.pending_obligations() == ()
    # 清理分支与目标分支依次收尾，根选择交付并完成
    cleanup_finish = await auto.finish_branch(cleanup_branch.branch_id)
    assert cleanup_finish.outcome == "completed"
    target_finish = await auto.finish_branch(branch)
    assert target_finish.outcome == "completed" and obligation_id in target_finish.obligations_satisfied
    delivery = await tree.select_delivery([branch.branch_id])
    assert delivery.replayed is False
    final = await tree.finish_root()
    assert final.status == "completed"
    events = list((await store.load("task-plugin")).history)
    assert [event.seq for event in events] == list(range(1, len(events) + 1))
    assert len({event.event_id for event in events}) == len(events)
    assert _by_type(events, "task.finished")[-1].payload["status"] == "completed"


async def test_task_level_obligation_from_completion_hook_requires_plugin_proof() -> None:
    bus = NotificationBus()
    bus.subscribe(lambda event: "allow", wait=True)
    bus.subscribe(lambda event: "deny", priority=50, wait=True)
    policy = ScriptedPolicy()
    store, input_ref, runtime, tree, runner, policy, cleanup_node, proof_ref, plugin = await _setup(policy=policy, notifier=bus)
    auto = tree.auto_node
    branch = await tree.spawn_target_branch(TARGET, "recon", input_ref, operation_id="op-task-ob-target")
    await auto.record_node_result(branch, branch.node_id, outcome="completed", result_ref=input_ref)
    assert (await auto.finish_branch(branch)).outcome == "completed"
    delivery = await tree.select_delivery([branch.branch_id])
    assert delivery.replayed is False
    task_calls = {"count": 0}

    def completion_policy(req: Any) -> PolicyResult:
        if req.scope == "task" and req.desired_outcome == "completed":
            task_calls["count"] += 1
            if task_calls["count"] == 1:
                return PolicyResult(Decision.ALLOW, obligations=(
                    _cleanup_obligation("cleanup:task-proof", owner_scope="task", target_url=None,
                                        required_before="task_complete"),
                ))
        return PolicyResult(Decision.ALLOW)

    policy.responses["completion"] = completion_policy
    first_try = await tree.finish_root()
    assert first_try.status == "denied" and first_try.reason_code == "obligations_open"
    assert len(first_try.open_obligation_ids) == 1
    obligation_id = first_try.open_obligation_ids[0]
    events = list((await store.load("task-plugin")).history)
    assert _by_type(events, "task.finished") == []
    first_events = events[-4:]
    assert {event.type for event in first_events} >= {"policy.decision", "obligation.declared",
                                                   "obligation.scheduled", "orchestration.rejected"}
    assert len({event.commit_id for event in first_events}) == 1
    declared = next(event for event in events if event.type == "obligation.declared")
    assert declared.payload["owner_scope"] == "task" and declared.payload["target_url"] is None
    assert declared.payload["required_before"] == "task_complete"
    scheduled = next(event for event in events if event.type == "obligation.scheduled")
    assert scheduled.payload["branch_id"] == "root" and scheduled.payload["node_id"] == f"node:{obligation_id}"
    # 强制义务节点排入同一任务：根分支下，无 node.created 也可由确定性插件节点执行
    pending = await tree.pending_obligation_nodes()
    assert len(pending) == 1 and pending[0].node_id == f"node:{obligation_id}"
    assert pending[0].branch_id == "root" and pending[0].owner_scope == "task"
    node_ref = pending[0]
    # 第二次尝试：钩子已允许但义务仍未满足 -> 框架强制 deny obligations_open（订阅者返回 allow 无效）
    second_try = await tree.finish_root()
    assert second_try.status == "denied" and second_try.reason_code == "obligations_open"
    events = list((await store.load("task-plugin")).history)
    assert _by_type(events, "task.finished") == []
    # 恢复/接管：新 claim 代次从规范日志重建，义务与强制排入节点保留且不重复
    lease2 = await store.acquire_claim("task-plugin", "runner-2", ttl_seconds=60)
    fence2 = WriteFence(kind="claim", task_id="task-plugin", generation=lease2.generation, claim_token=lease2.token)
    runtime2 = TaskRuntime("task-plugin", store, policy=policy, catalog=HostNodeCatalog(plugin), fence=fence2)
    tree2 = TreeArrange(runtime2, cleanup_node_type="cleanup_node", cleanup_role="worker")
    runner2 = DeterministicPluginRunner(store, runtime2.committer, plugin)
    recovery = await tree2.recover()
    assert obligation_id in recovery.open_obligation_ids
    assert [item.node_id for item in recovery.pending_obligation_nodes] == [node_ref.node_id]
    assert recovery.delivery is not None
    assert recovery.delivery["delivery_ref"]["digest"] == delivery.delivery_ref.digest
    with pytest.raises(StaleClaimError):
        await tree.finish_root()
    recovered_nodes = await tree2.pending_obligation_nodes()
    assert len(recovered_nodes) == 1 and recovered_nodes[0].node_id == node_ref.node_id
    node_ref = recovered_nodes[0]
    # 执行义务节点（无模型插件节点，不经容器/LLM/RPC）
    ran = await runner2.run(cleanup_node, node_ref, fence2)
    assert ran.status == "completed"
    assert cleanup_node.invocations[-1].node_ref == node_ref
    events = list((await store.load("task-plugin")).history)
    assert _by_type(events, "business.write") and _by_type(events, "node.finished")
    finished = _by_type(events, "node.finished")[-1]
    assert finished.node_id == node_ref.node_id and finished.payload["branch_id"] == "root"
    # 证明验真满足义务后才允许任务完成
    satisfaction = await runtime2.satisfy_obligation(obligation_id, proof_ref=proof_ref)
    assert satisfaction.satisfied is True
    events = list((await store.load("task-plugin")).history)
    satisfied_event = _by_type(events, "obligation.satisfied")[-1]
    assert satisfied_event.payload["obligation_id"] == obligation_id
    assert satisfied_event.payload["proof_digest"] == proof_ref.digest
    assert satisfied_event.branch_id == "root"
    before_final = len(events)
    final = await tree2.finish_root()
    assert final.status == "completed"
    events = list((await store.load("task-plugin")).history)
    assert _by_type(events, "task.finished")[-1].payload["status"] == "completed"
    final_events = events[before_final:]
    assert {event.type for event in final_events} == {"policy.decision", "task.state_changed", "task.finished"}
    assert len({event.commit_id for event in final_events}) == 1
    assert [event.seq for event in events] == list(range(1, len(events) + 1))
    # 任务完成后的 replay 幂等且不再执行插件
    invocations_before = len(cleanup_node.invocations)
    replay = await tree2.finish_root()
    assert replay.replayed is True and replay.status == "completed"
    assert len(cleanup_node.invocations) == invocations_before
    assert bus.errors == []


__all__: list[str] = []