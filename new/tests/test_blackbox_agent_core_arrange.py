"""TreeArrange 内嵌 AutoNode：共享 TaskRuntime/TaskStore/事件日志、整批原子、并发与恢复。"""
from __future__ import annotations

import asyncio
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from agent_core import (
    AllowedNodeSpec, ArrangementError, AutoNode, BranchRef, ContentRef, Decision, DecisionDraft,
    DecisionError, EventDraft, FileTaskStoreBackend, InMemoryTaskStoreBackend, NextOutcome, NotificationBus,
    PolicyResult, RuntimeConcurrency, StaticNodeCatalog, StaleClaimError, TaskRuntime, TransactionalTaskStore,
    TreeArrange, WriteFence, content_ref_to_dict, digest_json, obligation_id_for,
)
from agent_core.arrange import ROOT_BRANCH_ID, ROOT_NODE_ID

TARGET = "https://example.test/app?q=1#frag"
TARGET2 = "https://example.test/other?id=2"
ACTOR = {"kind": "operator", "id": "operator-1"}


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

    async def dispatch(self, req: Any) -> PolicyResult:
        return await self._invoke("dispatch", req)

    async def next_node(self, req: Any) -> PolicyResult:
        return await self._invoke("next_node", req)

    async def control(self, req: Any) -> PolicyResult:
        return await self._invoke("control", req)

    async def context(self, req: Any) -> PolicyResult:
        return await self._invoke("context", req)

    async def tool_final_args(self, req: Any) -> PolicyResult:
        return await self._invoke("tool_final_args", req)

    async def node_result(self, req: Any) -> PolicyResult:
        return await self._invoke("node_result", req)

    async def completion(self, req: Any) -> PolicyResult:
        return await self._invoke("completion", req)


def make_catalog() -> StaticNodeCatalog:
    return StaticNodeCatalog({
        "worker_node": AllowedNodeSpec(roles=("worker",),
                                       stages=("recon", "verification", "exploitation", "join"),
                                       owner_scopes=("target",)),
        "review_node": AllowedNodeSpec(roles=("reviewer",), stages=("verification", "join"),
                                       owner_scopes=("target", "task")),
        "cleanup_node": AllowedNodeSpec(roles=("worker",), stages=("cleanup",),
                                        owner_scopes=("target", "task")),
        "join_node": AllowedNodeSpec(roles=("integrator",), stages=("join",),
                                     owner_scopes=("target", "task")),
        "observer_node": AllowedNodeSpec(roles=("observer",), stages=("finalization",),
                                         owner_scopes=("task",)),
    })


async def _setup(
    task_id: str = "task-arrange", *, directory: Path | None = None,
    policy: ScriptedPolicy | None = None, catalog: StaticNodeCatalog | None = None,
    concurrency: RuntimeConcurrency | None = None, notifier: NotificationBus | None = None,
) -> tuple[TransactionalTaskStore, InMemoryTaskStoreBackend | FileTaskStoreBackend, Any, WriteFence,
           ContentRef, TaskRuntime, TreeArrange]:
    if directory is not None:
        backend: InMemoryTaskStoreBackend | FileTaskStoreBackend = FileTaskStoreBackend(directory)
    else:
        backend = InMemoryTaskStoreBackend()
    store = TransactionalTaskStore(backend)
    input_ref = await store.put_content(b"task input bytes", encoding="utf-8", media_type="text/plain")
    created = EventDraft(
        event_id=f"ev-created-{task_id}", type="task.created",
        payload={
            "task_id": task_id, "input_ref": content_ref_to_dict(input_ref),
            "input_digest": input_ref.digest, "initial_stage": "recon",
            "target_urls": [TARGET], "contract_manifest": {"engine": "agent-core", "contract": "t8"},
            "plugin_refs": [], "host_plugin_version": "0.2.0",
        },
        actor={"kind": "operator", "id": "op-1"},
    )
    await store.create_task(task_id, input_ref=input_ref, events=[created])
    lease = await store.acquire_claim(task_id, "runner", ttl_seconds=60)
    fence = WriteFence(kind="claim", task_id=task_id, generation=lease.generation, claim_token=lease.token)
    runtime = TaskRuntime(
        task_id, store, policy=policy or ScriptedPolicy(), catalog=catalog or make_catalog(),
        fence=fence, concurrency=concurrency, notifier=notifier,
    )
    tree = TreeArrange(runtime)
    return store, backend, lease, fence, input_ref, runtime, tree


def _assert_seq_contiguous(events: tuple[Any, ...] | list[Any]) -> None:
    seqs = [event.seq for event in events]
    assert seqs == list(range(1, len(seqs) + 1))
    assert len({event.event_id for event in events}) == len(events)


def _types(events: tuple[Any, ...] | list[Any]) -> list[str]:
    return [event.type for event in events]


def _by_type(events: tuple[Any, ...] | list[Any], event_type: str) -> list[Any]:
    return [event for event in events if event.type == event_type]


async def _finish_nodes(auto: AutoNode, branch: BranchRef | str, input_ref: ContentRef) -> None:
    _, state = await auto.runtime.load_state()
    branch_id = branch.branch_id if isinstance(branch, BranchRef) else branch
    for node in state.active_materialized_nodes(branch_id):
        await auto.record_node_result(branch, node.node_id, outcome="completed", result_ref=input_ref)


async def test_tree_spawns_target_review_cleanup_branches_with_shared_runtime() -> None:
    policy = ScriptedPolicy()
    store, _, _, _, input_ref, runtime, tree = await _setup(policy=policy)
    assert tree.auto_node.runtime is runtime
    assert tree.runtime.task_store is store
    assert tree.root_tools() == ()
    actions = tree.root_actions()
    assert "spawn_target_branch" in actions and "select_delivery" in actions and "finish_root" in actions
    assert not any(name in actions for name in ("bash", "http_request", "curl", "container_exec"))
    assert runtime.host_policy() is policy
    target_branch = await tree.spawn_target_branch(TARGET, "recon", input_ref, operation_id="op-target-1")
    assert isinstance(target_branch, BranchRef) and target_branch.kind == "target"
    review_target = await tree.spawn_review_branch(
        target_url=TARGET, stage="verification", operation_id="op-review-target",
    )
    review_task = await tree.spawn_review_branch(stage="verification", operation_id="op-review-task")
    assert review_target.owner_scope == "target" and review_task.owner_scope == "task"
    assert review_task.target_url is None
    assert [kind for kind, _ in policy.calls].count("dispatch") == 3
    # cleanup branch 由 H-RESULT 声明的清理义务强制排入
    policy.responses["node_result"] = lambda req: PolicyResult(
        Decision.ALLOW,
        obligations=(
            __import__("agent_core").ObligationRequest(
                kind="cleanup", dedup_key="cleanup:target-1", node_type="cleanup_node", role="worker",
                stage="cleanup", owner_scope="target", target_url=TARGET, proof_kind="cleanup_proof",
                required_before="task_complete",
            ),
        ),
    )
    result = await tree.auto_node.record_node_result(
        target_branch, target_branch.node_id, outcome="completed", result_ref=input_ref,
    )
    assert result.status == "completed" and len(result.obligation_ids) == 1
    obligation_id = result.obligation_ids[0]
    policy.responses.pop("node_result")
    cleanup_branch = await tree.spawn_cleanup_branch(obligation_id, operation_id="op-cleanup-1")
    assert cleanup_branch.kind == "cleanup" and cleanup_branch.obligation_ids == ()
    assert cleanup_branch.node_id == f"node:{obligation_id}"
    events = (await store.load("task-arrange")).history
    _assert_seq_contiguous(events)
    spawned = _by_type(events, "branch.spawned")
    assert [event.payload["kind"] for event in spawned] == ["target", "review", "review", "cleanup"]
    created = _by_type(events, "node.created")
    assert len(created) == 4
    for index, branch_event in enumerate(spawned):
        assert branch_event.branch_id == branch_event.payload["branch_id"]
        if index == 3:
            continue
    # 每个 branch.spawned 与对应 policy.decision(dispatch allow) 及 node.created 同事务同 commit_id
    decisions = _by_type(events, "policy.decision")
    dispatch_decisions = [event for event in decisions if event.payload["hook"] == "dispatch"]
    assert len(dispatch_decisions) == 4
    for branch_event in spawned:
        matching = [event for event in dispatch_decisions
                    if event.branch_id == branch_event.branch_id and event.commit_id == branch_event.commit_id]
        assert len(matching) == 1 and matching[0].payload["decision"] == "allow"
        created_match = [event for event in created
                         if event.node_id == branch_event.payload["node_id"]
                         and event.commit_id == branch_event.commit_id]
        assert len(created_match) == 1
    # 清理义务与 H-RESULT 的 node.finished 同事务声明+排入
    finished = next(event for event in events if event.type == "node.finished")
    declared = next(event for event in events if event.type == "obligation.declared")
    scheduled = next(event for event in events if event.type == "obligation.scheduled")
    assert finished.commit_id == declared.commit_id == scheduled.commit_id
    assert declared.payload["obligation_id"] == obligation_id
    assert scheduled.payload["node_id"] == f"node:{obligation_id}"
    pending = await tree.auto_node.pending_obligations()
    assert [node.node_id for node in pending] == [f"node:{obligation_id}"]


async def test_auto_node_create_continue_branch_batch_and_replay() -> None:
    policy = ScriptedPolicy()
    store, _, _, _, input_ref, runtime, tree = await _setup(policy=policy)
    auto = tree.auto_node
    branch = await tree.spawn_target_branch(TARGET, "recon", input_ref, operation_id="op-target-1")
    await auto.record_node_result(branch, branch.node_id, outcome="completed", result_ref=input_ref)
    create_a = DecisionDraft(
        kind="create_node", operation_id="op-create-a", node_type="worker_node", role="worker",
        stage="exploitation", owner_scope="target", subject={"objective": "probe-a"},
    )
    create_b = DecisionDraft(
        kind="create_node", operation_id="op-create-b", node_type="worker_node", role="worker",
        stage="verification", owner_scope="target",
    )
    before = len((await store.load("task-arrange")).history)
    outcome = await auto.choose_next(branch, [create_a, create_b])
    assert outcome.accepted == 2 and outcome.policy_decision == "allow" and outcome.rejected == ()
    assert len(outcome.created_node_ids) == 2 and outcome.obligation_ids == ()
    assert not outcome.replayed
    events = (await store.load("task-arrange")).history
    _assert_seq_contiguous(events)
    assert len(events) > before
    new_events = events[before:]
    selected = _by_type(new_events, "orchestration.selected")
    assert len(selected) == 1 and selected[0].payload["accepted_count"] == 2
    assert selected[0].payload["created_node_ids"] == list(outcome.created_node_ids)
    assert selected[0].payload["decisions_ref"]["digest"]
    new_created = _by_type(new_events, "node.created")
    assert [event.payload["node_id"] for event in new_created] == list(outcome.created_node_ids)
    assert all(event.payload["parent_node_id"] == branch.node_id for event in new_created)
    assert all(event.payload["source_refs"] == [] for event in new_created)
    dispatch_events = [event for event in new_events
                       if event.type == "policy.decision" and event.payload["hook"] == "dispatch"]
    assert len(dispatch_events) == 2 and all(event.payload["decision"] == "allow" for event in dispatch_events)
    for event in new_events:
        assert event.commit_id == selected[0].commit_id
    # 同一操作/选择身份恢复重放：幂等返回、不产生重复节点或事件
    count_after = len(events)
    replay = await auto.choose_next(branch, [create_a, create_b])
    assert replay.replayed is True and replay.created_node_ids == outcome.created_node_ids
    assert replay.decision_id == outcome.decision_id
    assert len((await store.load("task-arrange")).history) == count_after
    # branch 选择：整批 2..16 子节点 + node.forked + 每个成员 H-DISPATCH
    branch_decision = DecisionDraft(
        kind="branch", operation_id="op-branch-fork", source_node_ids=(branch.node_id,),
        children=(
            DecisionDraft(kind="create_node", operation_id="op-branch-c1", node_type="worker_node",
                          role="worker", stage="exploitation", owner_scope="target"),
            DecisionDraft(kind="create_node", operation_id="op-branch-c2", node_type="worker_node",
                          role="worker", stage="verification", owner_scope="target"),
        ),
    )
    fork_out = await auto.choose_next(branch, [branch_decision])
    assert fork_out.accepted == 1 and len(fork_out.created_node_ids) == 2
    assert fork_out.forked_node_ids == (branch.node_id,)
    events = (await store.load("task-arrange")).history
    forked = _by_type(events, "node.forked")[-1]
    assert forked.payload["kind"] == "branch" and forked.payload["node_id"] == branch.node_id
    assert forked.payload["child_node_ids"] == list(fork_out.created_node_ids)
    assert len(fork_out.created_node_ids) == 2
    # continue：从已结束节点显式 stage 建后继（新节点身份、node.forked continuation）
    create_a_node = outcome.created_node_ids[0]
    await auto.record_node_result(branch, create_a_node, outcome="completed", result_ref=input_ref)
    continue_decision = DecisionDraft(
        kind="continue", operation_id="op-continue-1", source_node_ids=(create_a_node,),
        stage="exploitation", node_type="worker_node", role="worker", owner_scope="target",
    )
    cont_out = await auto.choose_next(branch, [continue_decision])
    assert cont_out.accepted == 1 and len(cont_out.created_node_ids) == 1
    continue_node = cont_out.created_node_ids[0]
    events = (await store.load("task-arrange")).history
    lifecycle = next(event for event in events if event.type == "node.forked"
                     and event.payload["kind"] == "continuation")
    assert lifecycle.payload["node_id"] == create_a_node
    assert lifecycle.payload["child_node_ids"] == [continue_node]
    continue_created = next(event for event in events if event.type == "node.created"
                            and event.payload["node_id"] == continue_node)
    assert continue_created.payload["parent_node_id"] == create_a_node
    assert f"node:{create_a_node}" in continue_created.payload["source_refs"]
    # 结构错误：continue 缺少显式 stage 被整批拒绝且无节点产生
    bad = DecisionDraft(kind="continue", operation_id="op-continue-bad", source_node_ids=("missing-node",), stage="exploitation")
    bad_out = await auto.choose_next(branch, [bad])
    assert bad_out.accepted == 0 and bad_out.rejected[0].reason_code == "unknown_source_node"
    mixed = await auto.choose_next(branch, [DecisionDraft(kind="finish"), create_a])
    assert mixed.accepted == 0 and mixed.rejected[0].reason_code == "finish_must_be_alone"
    events = (await store.load("task-arrange")).history
    _assert_seq_contiguous(events)
    assert all(event.payload.get("kind") != "finish" or "finish_must_be_alone" == event.payload.get("reason_code")
               for event in _by_type(events, "orchestration.rejected"))
    assert "finish_must_be_alone" in {event.payload["reason_code"] for event in _by_type(events, "orchestration.rejected")}


async def test_create_records_calling_node_without_inheriting_source_refs() -> None:
    _, _, _, _, input_ref, runtime, tree = await _setup()
    auto = tree.auto_node
    branch = await tree.spawn_target_branch(TARGET, "recon", input_ref, operation_id="op-target")
    create = DecisionDraft(kind="create_node", node_type="worker_node", role="worker",
                           stage="verification", owner_scope="target")
    batch = await auto.choose_next(branch, [replace(create, operation_id="caller"),
                                            replace(create, operation_id="sibling")])
    caller, sibling = batch.created_node_ids
    drafts = [replace(create, operation_id="implicit"),
              replace(create, operation_id="explicit", parent_node_id=sibling)]
    children = await auto.choose_next(branch, drafts, orchestrator_node_id=caller)
    implicit, explicit = children.created_node_ids
    replay = await auto.choose_next(branch, drafts, orchestrator_node_id=caller)
    assert replay.replayed and replay.created_node_ids == children.created_node_ids
    _, state = await runtime.load_state()
    assert state.nodes[implicit].parent_node_id == caller
    assert state.node_metadata(implicit)["parent_node_id"] == caller
    assert state.node_ancestors(implicit) == (caller, branch.node_id)
    assert state.nodes[implicit].source_refs == ()
    assert state.node_parent_id(explicit) == sibling
    assert state.nodes[explicit].source_refs == (f"node:{sibling}",)

    other = await tree.spawn_target_branch(TARGET2, "recon", input_ref, operation_id="other")
    for index, initiator in enumerate(("control:request", other.node_id)):
        child = await auto.choose_next(branch, [replace(create, operation_id=f"unbound-{index}")],
                                       orchestrator_node_id=initiator)
        _, state = await runtime.load_state()
        assert state.node_parent_id(child.created_node_ids[0]) is None


async def test_auto_node_wake_renew_limits_and_identity_immutability() -> None:
    policy = ScriptedPolicy()
    store, _, _, _, input_ref, runtime, tree = await _setup(policy=policy)
    auto = tree.auto_node
    branch = await tree.spawn_target_branch(TARGET, "recon", input_ref, operation_id="op-target-2")
    await auto.record_node_result(branch, branch.node_id, outcome="completed", result_ref=input_ref)
    created = await auto.choose_next(branch, [DecisionDraft(
        kind="create_node", operation_id="op-node-w", node_type="worker_node", role="worker",
        stage="exploitation", owner_scope="target",
    )])
    node_w = created.created_node_ids[0]
    await auto.pause_node(branch, node_w, resume_policy="control_required")
    wake = await auto.choose_next(branch, [DecisionDraft(
        kind="wake", operation_id="op-wake-1", source_node_ids=(node_w,), stage="exploitation",
    )])
    assert wake.accepted == 1
    events = (await store.load("task-arrange")).history
    started = _by_type(events, "node.started")[-1]
    assert started.node_id == node_w and started.payload["visit"] == 2 and started.payload["stage"] == "exploitation"
    assert started.payload["role"] == "worker" and started.payload["owner_scope"] == "target"
    assert policy.calls[-1][0] == "dispatch" and policy.calls[-1][1].kind == "wake"
    # wake 换阶段必须拒绝（换类型须创建新节点）
    await auto.pause_node(branch, node_w, resume_policy="control_required")
    before = len((await store.load("task-arrange")).history)
    bad_wake = await auto.choose_next(branch, [DecisionDraft(
        kind="wake", operation_id="op-wake-bad", source_node_ids=(node_w,), stage="verification",
    )])
    assert bad_wake.accepted == 0 and bad_wake.rejected[0].reason_code == "stage_mismatch"
    events = (await store.load("task-arrange")).history
    assert len(events) == before + 1 and events[-1].type == "orchestration.rejected"
    assert events[-1].payload["reason_code"] == "stage_mismatch"
    # renew：limited 节点追加轮次，新 visit 记录 renew_rounds
    rev = await auto.choose_next(branch, [DecisionDraft(
        kind="create_node", operation_id="op-node-r", node_type="worker_node", role="worker",
        stage="verification", owner_scope="target",
    )])
    node_r = rev.created_node_ids[0]
    await auto.limit_node(branch, node_r, used=3, limit=3, open_items=("need_more",))
    renew = await auto.choose_next(branch, [DecisionDraft(
        kind="renew", operation_id="op-renew-1", source_node_ids=(node_r,), rounds=2,
    )])
    assert renew.accepted == 1
    events = (await store.load("task-arrange")).history
    renew_start = _by_type(events, "node.started")[-1]
    assert renew_start.node_id == node_r and renew_start.payload["visit"] == 2
    assert renew_start.payload["renew_rounds"] == 2
    assert policy.calls[-1][0] == "dispatch" and policy.calls[-1][1].kind == "renew"
    # renew 不得改类型/角色/阶段
    await auto.limit_node(branch, node_r, used=3, limit=3)
    conflict = await auto.choose_next(branch, [DecisionDraft(
        kind="renew", operation_id="op-renew-bad", source_node_ids=(node_r,), rounds=1, stage="recon",
    )])
    assert conflict.accepted == 0 and conflict.rejected[0].reason_code == "stage_mismatch"
    # renew 非法 rounds 在规范化阶段拒绝
    bad_rounds = await auto.choose_next(branch, [DecisionDraft(
        kind="renew", operation_id="op-renew-zero", source_node_ids=(node_r,), rounds=0,
    )])
    assert bad_rounds.accepted == 0 and bad_rounds.rejected[0].reason_code == "invalid_decision"
    _assert_seq_contiguous((await store.load("task-arrange")).history)


async def test_auto_node_join_commit_and_split_batch() -> None:
    policy = ScriptedPolicy()
    store, _, _, _, input_ref, runtime, tree = await _setup(policy=policy)
    auto = tree.auto_node
    branch = await tree.spawn_target_branch(TARGET, "recon", input_ref, operation_id="op-target-3")
    await auto.record_node_result(branch, branch.node_id, outcome="completed", result_ref=input_ref)
    batch = await auto.choose_next(branch, [
        DecisionDraft(kind="create_node", operation_id="op-join-src-a", node_type="worker_node",
                      role="worker", stage="exploitation", owner_scope="target"),
        DecisionDraft(kind="create_node", operation_id="op-join-src-b", node_type="worker_node",
                      role="worker", stage="verification", owner_scope="target"),
    ])
    src_a, src_b = batch.created_node_ids
    # join 来源必须已成功结束
    pending_join = await auto.choose_next(branch, [DecisionDraft(
        kind="join", operation_id="op-join-too-early", node_type="join_node", role="integrator",
        stage="join", owner_scope="target", source_node_ids=(src_a, src_b),
    )])
    assert pending_join.accepted == 0 and pending_join.rejected[0].reason_code == "join_source_not_finished"
    await auto.record_node_result(branch, src_a, outcome="completed", result_ref=input_ref)
    await auto.record_node_result(branch, src_b, outcome="completed", result_ref=input_ref)
    join_out = await auto.choose_next(branch, [DecisionDraft(
        kind="join", operation_id="op-join-1", node_type="join_node", role="integrator",
        stage="join", owner_scope="target", source_node_ids=(src_a, src_b),
    )])
    assert join_out.accepted == 1 and len(join_out.created_node_ids) == 1
    join_node = join_out.created_node_ids[0]
    events = (await store.load("task-arrange")).history
    join_fork = next(event for event in events if event.type == "node.forked"
                     and event.payload["kind"] == "join")
    assert join_fork.payload["node_id"] == src_a
    assert join_fork.payload["child_node_ids"] == [join_node]
    join_created = next(event for event in events if event.type == "node.created"
                        and event.payload["node_id"] == join_node)
    assert join_created.payload["parent_node_id"] == src_a
    assert f"node:{src_a}" in join_created.payload["source_refs"]
    assert f"node:{src_b}" in join_created.payload["source_refs"]
    fact_ref = await store.put_content(b"join fact body", encoding="utf-8", media_type="text/plain")
    join_input = await store.put_content(b"join input", encoding="utf-8", media_type="text/plain")
    join_result = await store.put_content(b"join result", encoding="utf-8", media_type="text/plain")
    with pytest.raises(ArrangementError) as rounds_error:
        await auto.commit_join(
            branch, join_node, source_node_ids=(src_a, src_b), required_fact_refs=(fact_ref,),
            delivered_fact_digests=(fact_ref.digest,), input_ref=join_input, round_count=1,
        )
    assert rounds_error.value.reason_code == "join_rounds_insufficient"
    with pytest.raises(ArrangementError) as fact_error:
        await auto.commit_join(
            branch, join_node, source_node_ids=(src_a, src_b), required_fact_refs=(fact_ref,),
            delivered_fact_digests=(), input_ref=join_input, round_count=2,
        )
    assert fact_error.value.reason_code == "join_fact_missing"
    joined = await auto.commit_join(
        branch, join_node, source_node_ids=(src_a, src_b), required_fact_refs=(fact_ref,),
        delivered_fact_digests=(fact_ref.digest,), input_ref=join_input, round_count=2,
        result_ref=join_result,
    )
    assert joined.status == "completed" and joined.result_ref is not None
    events_before_replay = (await store.load("task-arrange")).history
    committed_event = _by_type(events_before_replay, "join.committed")[-1]
    finished_event = _by_type(events_before_replay, "node.finished")[-1]
    assert committed_event.commit_id == finished_event.commit_id
    assert committed_event.payload["round_count"] == 2
    assert committed_event.payload["source_node_ids"] == [src_a, src_b]
    assert committed_event.payload["required_fact_refs"][0]["digest"] == fact_ref.digest
    assert committed_event.payload["delivered_fact_digests"] == [fact_ref.digest]
    assert committed_event.payload["node_id"] == join_node and committed_event.payload["visit"] == 1
    replay_join = await auto.commit_join(
        branch, join_node, source_node_ids=(src_a, src_b), required_fact_refs=(fact_ref,),
        delivered_fact_digests=(fact_ref.digest,), input_ref=join_input, round_count=2,
        result_ref=join_result,
    )
    assert replay_join.replayed is True and replay_join.status == "completed"
    assert len((await store.load("task-arrange")).history) == len(events_before_replay)
    # split：limited 来源拆为 2..16 子节点 + 汇总节点，node.forked kind=split
    split_src_batch = await auto.choose_next(branch, [DecisionDraft(
        kind="create_node", operation_id="op-split-src", node_type="worker_node", role="worker",
        stage="exploitation", owner_scope="target",
    )])
    split_src = split_src_batch.created_node_ids[0]
    await auto.limit_node(branch, split_src, used=4, limit=4)
    split_decision = DecisionDraft(
        kind="split", operation_id="op-split-1", source_node_ids=(split_src,),
        children=(
            DecisionDraft(kind="create_node", operation_id="op-split-c1", node_type="worker_node",
                          role="worker", stage="exploitation", owner_scope="target"),
            DecisionDraft(kind="create_node", operation_id="op-split-c2", node_type="worker_node",
                          role="worker", stage="verification", owner_scope="target"),
        ),
        join=DecisionDraft(kind="create_node", operation_id="op-split-join", node_type="join_node",
                           role="integrator", stage="join", owner_scope="target"),
    )
    split_out = await auto.choose_next(branch, [split_decision])
    assert split_out.accepted == 1 and len(split_out.created_node_ids) == 3
    assert split_out.forked_node_ids == (split_src,)
    events = (await store.load("task-arrange")).history
    split_fork = next(event for event in events if event.type == "node.forked"
                      and event.payload["kind"] == "split")
    assert split_fork.payload["node_id"] == split_src
    assert split_fork.payload["child_node_ids"] == list(split_out.created_node_ids)
    join_part = split_out.created_node_ids[2]
    join_part_event = next(event for event in events if event.type == "node.created"
                           and event.payload["node_id"] == join_part)
    assert f"node:{split_out.created_node_ids[0]}" in join_part_event.payload["source_refs"]
    assert f"node:{split_out.created_node_ids[1]}" in join_part_event.payload["source_refs"]
    _, state = await runtime.load_state()
    assert state.nodes[split_src].status == "forked"
    split_dispatch_kinds = [req.kind for name, req in policy.calls if name == "dispatch"][-3:]
    assert split_dispatch_kinds == ["split", "split", "split_join"]
    # 已分叉来源不得再次分叉
    again = await auto.choose_next(branch, [DecisionDraft(
        kind="branch", operation_id="op-branch-again", source_node_ids=(split_src,),
        children=(
            DecisionDraft(kind="create_node", operation_id="op-again-c1", node_type="worker_node",
                          role="worker", stage="exploitation", owner_scope="target"),
            DecisionDraft(kind="create_node", operation_id="op-again-c2", node_type="worker_node",
                          role="worker", stage="verification", owner_scope="target"),
        ),
    )])
    assert again.accepted == 0 and again.rejected[0].reason_code == "node_already_forked"
    _assert_seq_contiguous((await store.load("task-arrange")).history)


async def test_auto_node_wait_and_finish_completion_gate() -> None:
    policy = ScriptedPolicy()
    store, _, _, _, input_ref, runtime, tree = await _setup(policy=policy)
    auto = tree.auto_node
    branch = await tree.spawn_target_branch(TARGET, "recon", input_ref, operation_id="op-target-4")
    await auto.record_node_result(branch, branch.node_id, outcome="completed", result_ref=input_ref)
    created = await auto.choose_next(branch, [DecisionDraft(
        kind="create_node", operation_id="op-wait-node", node_type="worker_node", role="worker",
        stage="exploitation", owner_scope="target",
    )])
    node_id = created.created_node_ids[0]
    wait_out = await auto.choose_next(branch, [DecisionDraft(kind="wait", reason="await child work")])
    assert wait_out.accepted == 1
    events = (await store.load("task-arrange")).history
    waiting = _by_type(events, "branch.waiting")[-1]
    assert waiting.payload["branch_id"] == branch.branch_id
    assert waiting.payload["until"] == "children"
    assert wait_out.created_node_ids == ()
    dispatch_kinds = [req.kind for name, req in policy.calls if name == "dispatch"]
    assert "wait" not in dispatch_kinds
    # 仍有活动节点时模型尝试 finish -> H-COMPLETE 流程被结构门拒绝，不产生 branch.finished
    _, state = await runtime.load_state()
    assert state.nodes[node_id].status == "created" and state.branches[branch.branch_id].status == "waiting"
    finish_attempt = await auto.choose_next(branch, [DecisionDraft(kind="finish")])
    assert finish_attempt.accepted == 0 and finish_attempt.policy_decision == "deny"
    assert finish_attempt.rejected[0].reason_code == "branch_nodes_open"
    events = (await store.load("task-arrange")).history
    assert not _by_type(events, "branch.finished")
    rejection = _by_type(events, "orchestration.rejected")[-1]
    assert rejection.payload["reason_code"] == "branch_nodes_open"
    # 完成活动节点后 finish 选择经 H-COMPLETE 原子收尾
    await auto.record_node_result(branch, node_id, outcome="completed", result_ref=input_ref)
    finished_out = await auto.choose_next(branch, [DecisionDraft(kind="finish")])
    assert finished_out.accepted == 1 and finished_out.policy_decision == "allow"
    events = (await store.load("task-arrange")).history
    branch_finished = _by_type(events, "branch.finished")[-1]
    completion_allow = [event for event in events if event.type == "policy.decision"
                        and event.payload["hook"] == "completion" and event.payload["decision"] == "allow"]
    assert completion_allow[-1].commit_id == branch_finished.commit_id
    assert branch_finished.payload["outcome"] == "completed"
    count = len(events)
    replay_finish = await auto.choose_next(branch, [DecisionDraft(kind="finish")])
    assert replay_finish.replayed is True and replay_finish.accepted == 1
    assert len((await store.load("task-arrange")).history) == count
    replay_result = await auto.record_node_result(branch, node_id, outcome="completed", result_ref=input_ref)
    assert replay_result.replayed is True and replay_result.status == "completed"
    _assert_seq_contiguous((await store.load("task-arrange")).history)


async def test_root_wait_select_delivery_and_finish_root() -> None:
    policy = ScriptedPolicy()
    store, _, _, _, input_ref, runtime, tree = await _setup(policy=policy)
    auto = tree.auto_node
    branch_a = await tree.spawn_target_branch(TARGET, "recon", input_ref, operation_id="op-root-a")
    branch_b = await tree.spawn_target_branch(TARGET2, "recon", input_ref, operation_id="op-root-b")
    wait_out = await tree.wait("children")
    assert wait_out.ready is False and set(wait_out.waiting_on) == {branch_a.branch_id, branch_b.branch_id}
    events = (await store.load("task-arrange")).history
    root_wait = _by_type(events, "branch.waiting")[-1]
    assert root_wait.payload["branch_id"] == ROOT_BRANCH_ID and root_wait.payload["until"] == "children"
    assert root_wait.payload["node_id"] == ROOT_NODE_ID
    # 根 finish 在分支开放时拒绝并记录结构化反馈
    early = await tree.finish_root()
    assert early.status == "denied" and early.reason_code == "branches_open"
    events = (await store.load("task-arrange")).history
    assert any(event.type == "orchestration.rejected" and event.payload["kind"] == "finish_root"
               and event.payload["reason_code"] == "branches_open" for event in events)
    # 仅能选择已完成且为直属的分支交付
    with pytest.raises(ArrangementError) as incomplete_error:
        await tree.select_delivery([branch_a.branch_id])
    assert incomplete_error.value.reason_code == "delivery_branch_not_completed"
    with pytest.raises(ArrangementError) as unknown_error:
        await tree.select_delivery(["branch-missing"])
    assert unknown_error.value.reason_code == "unknown_branch"
    with pytest.raises(ArrangementError) as empty_error:
        await tree.select_delivery([])
    assert empty_error.value.reason_code == "delivery_sources_invalid"
    for branch in (branch_a, branch_b):
        await auto.record_node_result(branch, branch.node_id, outcome="completed", result_ref=input_ref)
        outcome = await auto.finish_branch(branch)
        assert outcome.outcome == "completed"
    ready_wait = await tree.wait("children")
    assert ready_wait.ready is True and ready_wait.waiting_on == ()
    no_delivery = await tree.finish_root()
    assert no_delivery.status == "denied" and no_delivery.reason_code == "no_delivery"
    delivery = await tree.select_delivery([branch_a.branch_id, branch_b.branch_id])
    assert delivery.replayed is False
    assert set(delivery.source_branch_ids) == {branch_a.branch_id, branch_b.branch_id}
    assert set(delivery.source_node_ids) == {branch_a.node_id, branch_b.node_id}
    events = (await store.load("task-arrange")).history
    selected = _by_type(events, "branch.delivery_selected")[-1]
    assert selected.payload["delivery_ref"]["digest"] == delivery.delivery_ref.digest
    assert selected.payload["result_digest"] == delivery.result_digest
    completion_allow = [event for event in events if event.type == "policy.decision"
                        and event.payload["hook"] == "completion" and event.payload["decision"] == "allow"]
    assert completion_allow[-1].commit_id == selected.commit_id
    # 交付重放幂等；换来源被拒绝
    replay_delivery = await tree.select_delivery([branch_a.branch_id, branch_b.branch_id])
    assert replay_delivery.replayed is True and replay_delivery.delivery_ref.digest == delivery.delivery_ref.digest
    with pytest.raises(ArrangementError) as conflict_error:
        await tree.select_delivery([branch_a.branch_id])
    assert conflict_error.value.reason_code == "delivery_already_selected"
    final = await tree.finish_root(outcome="completed", reasons=("targets_delivered",))
    assert final.status == "completed" and final.decision_id
    assert len(final.deliveries) == 1 and final.deliveries[0].digest == delivery.delivery_ref.digest
    assert final.horizon_ref
    events = (await store.load("task-arrange")).history
    state_changed = _by_type(events, "task.state_changed")[-1]
    task_finished = _by_type(events, "task.finished")[-1]
    completion_final = [event for event in events if event.type == "policy.decision"
                        and event.payload["hook"] == "completion" and event.payload["decision"] == "allow"]
    assert state_changed.commit_id == task_finished.commit_id == completion_final[-1].commit_id
    assert task_finished.payload["terminal"] is True
    assert task_finished.payload["horizon_ref"] == final.horizon_ref
    assert task_finished.payload["deliveries"][0]["digest"] == delivery.delivery_ref.digest
    count = len(events)
    replay_final = await tree.finish_root(outcome="completed", reasons=("targets_delivered",))
    assert replay_final.replayed is True and replay_final.status == "completed"
    assert len((await store.load("task-arrange")).history) == count
    with pytest.raises(ArrangementError) as after_terminal:
        await tree.spawn_target_branch(TARGET, "recon", input_ref, operation_id="op-late")
    assert after_terminal.value.reason_code == "task_finished"
    _assert_seq_contiguous((await store.load("task-arrange")).history)


async def test_shared_concurrency_budget_and_parallel_branch_decisions() -> None:
    policy = ScriptedPolicy()
    concurrency = RuntimeConcurrency(max_nodes=2, max_model_requests=1)
    store, _, _, _, input_ref, runtime, tree = await _setup(policy=policy, concurrency=concurrency)
    branches = await asyncio.gather(*[
        tree.spawn_target_branch(TARGET, "recon", input_ref, operation_id=f"op-par-{index}")
        for index in range(3)
    ])
    assert len({branch.branch_id for branch in branches}) == 3
    events = (await store.load("task-arrange")).history
    _assert_seq_contiguous(events)
    assert len(_by_type(events, "branch.spawned")) == 3
    # 共享并发行：所有分支/节点共用同一 node_slot 上限
    active = 0
    peak = 0

    async def work() -> None:
        nonlocal active, peak
        active += 1
        peak = max(peak, active)
        await asyncio.sleep(0.01)
        active -= 1

    await asyncio.gather(*[runtime.concurrency.run_node(work) for _ in range(5)])
    assert peak == 2
    model_active = 0
    model_peak = 0

    async def model_work() -> None:
        nonlocal model_active, model_peak
        model_active += 1
        model_peak = max(model_peak, model_active)
        await asyncio.sleep(0.01)
        model_active -= 1

    await asyncio.gather(*[runtime.concurrency.run_model(model_work) for _ in range(4)])
    assert model_peak == 1
    # 多分支并发 choose_next 经同一 TaskRuntime/事件序列串行提交，不冲突不丢事件
    for branch in branches:
        await tree.auto_node.record_node_result(branch, branch.node_id, outcome="completed", result_ref=input_ref)
    decisions = [
        DecisionDraft(kind="create_node", operation_id=f"op-conc-{index}", node_type="worker_node",
                      role="worker", stage="exploitation", owner_scope="target")
        for index, _ in enumerate(branches)
    ]
    outcomes = await asyncio.gather(*[
        tree.auto_node.choose_next(branch, [decision])
        for branch, decision in zip(branches, decisions)
    ])
    assert all(outcome.accepted == 1 for outcome in outcomes)
    assert len({outcome.created_node_ids[0] for outcome in outcomes}) == 3
    events = (await store.load("task-arrange")).history
    _assert_seq_contiguous(events)
    assert len(_by_type(events, "node.created")) == 6


async def test_recovery_rebuilds_from_events_and_replays_idempotently(tmp_path: Path) -> None:
    policy = ScriptedPolicy()
    task_id = "task-recover"
    directory = tmp_path / "agent-core-store"
    store, backend, lease, fence, input_ref, runtime, tree = await _setup(
        task_id, directory=directory, policy=policy,
    )
    branch = await tree.spawn_target_branch(TARGET, "recon", input_ref, operation_id="op-rec-target")
    await tree.auto_node.record_node_result(branch, branch.node_id, outcome="completed", result_ref=input_ref)
    create = DecisionDraft(kind="create_node", operation_id="op-rec-node", node_type="worker_node",
                           role="worker", stage="exploitation", owner_scope="target")
    first = await tree.auto_node.choose_next(branch, [create])
    assert first.accepted == 1
    snapshot = await tree.save_snapshot()
    saved_history = (await store.load(task_id)).history
    saved_len = len(saved_history)
    assert snapshot.snapshot_seq == saved_history[-1].seq
    assert snapshot.state["schema"] == "agent-core/arrange-state-v1"
    assert "messages" not in snapshot.state and "conversation" not in snapshot.state
    # 模拟崩溃: 新后端实例读取同一目录 + 新 claim 代次接管
    policy2 = ScriptedPolicy()
    backend2 = FileTaskStoreBackend(directory)
    store2 = TransactionalTaskStore(backend2)
    lease2 = await store2.acquire_claim(task_id, "runner-2", ttl_seconds=60)
    assert lease2.generation == lease.generation + 1
    fence2 = WriteFence(kind="claim", task_id=task_id, generation=lease2.generation, claim_token=lease2.token)
    runtime2 = TaskRuntime(task_id, store2, policy=policy2, catalog=make_catalog(), fence=fence2)
    tree2 = TreeArrange(runtime2)
    # 旧代次写入被 StaleClaimError 拒绝
    with pytest.raises(StaleClaimError):
        await tree.spawn_target_branch(TARGET, "recon", input_ref, operation_id="op-stale-write")
    with pytest.raises(StaleClaimError):
        await runtime.save_snapshot()
    assert len((await store2.load(task_id)).history) == saved_len
    # 恢复重建 root/分支/AutoNode 状态（来自快照 + 后续事件，无第二份 checkpoint）
    report = await tree2.recover()
    assert report.task_id == task_id and report.last_seq == snapshot.snapshot_seq
    assert report.snapshot_seq == snapshot.snapshot_seq
    assert [item["branch_id"] for item in report.branches] == [branch.branch_id]
    assert {item["node_id"] for item in report.nodes} == {branch.node_id, first.created_node_ids[0]}
    recovered = next(item for item in report.nodes if item["node_id"] == first.created_node_ids[0])
    assert recovered["parent_node_id"] == branch.node_id
    assert report.open_obligation_ids == () and report.paused is False and report.terminal is False
    # 同操作身份重放：不重复派发/不新增事件/seq 不跳号
    replay_branch = await tree2.spawn_target_branch(TARGET, "recon", input_ref, operation_id="op-rec-target")
    assert replay_branch.replayed is True and replay_branch.branch_id == branch.branch_id
    replay_next = await tree2.auto_node.choose_next(branch.branch_id, [create])
    assert replay_next.replayed is True and replay_next.created_node_ids == first.created_node_ids
    assert len((await store2.load(task_id)).history) == saved_len
    # 恢复后继续新工作，seq 连续；再次快照并校验加载
    second = await tree2.auto_node.choose_next(branch.branch_id, [DecisionDraft(
        kind="create_node", operation_id="op-rec-node-2", node_type="worker_node", role="worker",
        stage="verification", owner_scope="target",
    )])
    assert second.accepted == 1 and not second.replayed
    events = (await store2.load(task_id)).history
    _assert_seq_contiguous(events)
    assert len(events) > saved_len
    snapshot2 = await tree2.save_snapshot()
    assert snapshot2.version > snapshot.version
    reloaded = await store2.load(task_id)
    assert reloaded.snapshot is not None and reloaded.snapshot.snapshot_seq == events[-1].seq
    assert reloaded.last_seq == events[-1].seq
    # 恢复后的控制面状态也来自事件日志
    await tree2.request_control("pause", scope="task", request_id="req-rec-pause")
    applied = await tree2.apply_control("req-rec-pause")
    assert applied.result == "applied"
    report_paused = await tree2.recover()
    assert report_paused.paused is True
    with pytest.raises(ArrangementError) as paused_error:
        await tree2.auto_node.choose_next(branch.branch_id, [DecisionDraft(
            kind="create_node", operation_id="op-after-pause", node_type="worker_node", role="worker",
            stage="exploitation", owner_scope="target",
        )])
    assert paused_error.value.reason_code == "task_paused"
    await tree2.request_control("resume", scope="task", request_id="req-rec-resume")
    resumed = await tree2.apply_control("req-rec-resume")
    assert resumed.result == "applied"
    assert (await tree2.recover()).paused is False


__all__: list[str] = []