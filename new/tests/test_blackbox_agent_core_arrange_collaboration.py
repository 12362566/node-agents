"""AutoNode 混合 branch 成员、wake 派生、join 证明收口与 subagent 决策（t12 框架行为）。"""
from __future__ import annotations

from typing import Any

import pytest

from agent_core import (
    AllowedNodeSpec, ArrangementError, BranchRef, ContentRef, Decision, DecisionDraft, EventDraft,
    InMemoryTaskStoreBackend, PolicyResult, StaticNodeCatalog, TaskRuntime, TransactionalTaskStore,
    TreeArrange, WriteFence, content_ref_to_dict, digest_json,
)

TARGET = "https://example.test/app?q=1#frag"


class ScriptedPolicy:
    def __init__(self) -> None:
        self.calls: list[tuple[str, Any]] = []

    async def _invoke(self, name: str, request: Any) -> PolicyResult:
        self.calls.append((name, request))
        return PolicyResult(Decision.ALLOW)

    async def dispatch(self, req: Any) -> PolicyResult: return await self._invoke("dispatch", req)
    async def next_node(self, req: Any) -> PolicyResult: return await self._invoke("next_node", req)
    async def control(self, req: Any) -> PolicyResult: return await self._invoke("control", req)
    async def context(self, req: Any) -> PolicyResult: return await self._invoke("context", req)
    async def tool_final_args(self, req: Any) -> PolicyResult: return await self._invoke("tool_final_args", req)
    async def node_result(self, req: Any) -> PolicyResult: return await self._invoke("node_result", req)
    async def completion(self, req: Any) -> PolicyResult: return await self._invoke("completion", req)


def make_catalog() -> StaticNodeCatalog:
    specs = {}
    for stage in ("recon", "verification", "exploitation", "join"):
        specs[f"worker:{stage}"] = AllowedNodeSpec(roles=("worker",), stages=(stage,), owner_scopes=("target",))
    return StaticNodeCatalog(specs)


async def _setup() -> tuple[TransactionalTaskStore, ContentRef, TaskRuntime, TreeArrange, Any]:
    policy = ScriptedPolicy()
    store = TransactionalTaskStore(InMemoryTaskStoreBackend())
    input_ref = await store.put_content(b"task input", encoding="utf-8", media_type="text/plain")
    created = EventDraft(
        event_id="ev-created", type="task.created",
        payload={
            "task_id": "task-t12", "input_ref": content_ref_to_dict(input_ref),
            "input_digest": input_ref.digest, "initial_stage": "recon",
            "target_urls": [TARGET], "contract_manifest": {"v": "1"},
            "plugin_refs": [], "host_plugin_version": "0.2.0",
        },
        actor={"kind": "operator", "id": "op-1"},
    )
    await store.create_task("task-t12", input_ref=input_ref, events=[created])
    lease = await store.acquire_claim("task-t12", "runner", ttl_seconds=60)
    fence = WriteFence(kind="claim", task_id="task-t12", generation=lease.generation, claim_token=lease.token)
    runtime = TaskRuntime("task-t12", store, policy=policy, catalog=make_catalog(), fence=fence)
    tree = TreeArrange(runtime)
    return store, input_ref, runtime, tree, policy


def _by_type(history: Any, event_type: str) -> list[Any]:
    return [event for event in history if event.type == event_type]


def _subject() -> dict[str, str]:
    return {"operation": "investigate"}


async def test_mixed_branch_members_are_atomic_and_replay_idempotent() -> None:
    store, input_ref, runtime, tree, policy = await _setup()
    auto = tree.auto_node
    branch = await tree.spawn_target_branch(
        TARGET, "recon", input_ref, initial_node_type="worker:recon", role="worker",
        subject=_subject(), operation_id="op-target",
    )
    await auto.record_node_result(branch, branch.node_id, outcome="completed", result_ref=input_ref)
    source_b = await auto.choose_next(branch, [DecisionDraft(
        kind="create_node", operation_id="op-src-b", node_type="worker:verification",
        role="worker", stage="verification", owner_scope="target", subject=_subject(),
    )])
    src_b = source_b.created_node_ids[0]
    await auto.record_node_result(branch, src_b, outcome="completed", result_ref=input_ref)
    mixed = DecisionDraft(kind="branch", operation_id="op-mixed", source_node_ids=(branch.node_id,), children=(
        DecisionDraft(kind="continue", operation_id="op-cont", node_type="worker:exploitation",
                      role="worker", stage="exploitation", owner_scope="target", subject=_subject()),
        DecisionDraft(kind="create_node", operation_id="op-create", node_type="worker:recon",
                      role="worker", stage="recon", owner_scope="target", subject=_subject()),
        DecisionDraft(kind="wake", operation_id="op-wake", source_node_ids=(src_b,),
                      node_type="worker:exploitation", role="worker", stage="exploitation",
                      owner_scope="target", subject=_subject()),
        DecisionDraft(kind="join", operation_id="op-join", source_node_ids=(src_b, branch.node_id),
                      node_type="worker:join", role="worker", stage="join",
                      owner_scope="target", subject=_subject()),
    ))
    before = len((await store.load("task-t12")).history)
    outcome = await auto.choose_next(branch, [mixed])
    assert outcome.accepted == 1 and len(outcome.created_node_ids) == 4
    events = list((await store.load("task-t12")).history)
    assert [event.seq for event in events] == list(range(1, len(events) + 1))
    new_events = events[before:]
    created = _by_type(new_events, "node.created")
    assert [event.payload["node_id"] for event in created] == list(outcome.created_node_ids)
    stages = [event.payload["stage"] for event in created]
    assert stages == ["exploitation", "recon", "exploitation", "join"]
    forks = _by_type(new_events, "node.forked")
    fork_kinds = [event.payload["kind"] for event in forks]
    assert fork_kinds.count("continuation") == 1 and fork_kinds.count("join") == 1
    assert fork_kinds.count("branch") == 1
    branch_fork = next(event for event in forks if event.payload["kind"] == "branch")
    assert set(branch_fork.payload["child_node_ids"]) == {outcome.created_node_ids[0], outcome.created_node_ids[1]}
    wake_fork = next(event for event in forks if event.payload["kind"] == "continuation")
    assert wake_fork.payload["node_id"] == src_b and wake_fork.payload["child_node_ids"] == [outcome.created_node_ids[2]]
    join_fork = next(event for event in forks if event.payload["kind"] == "join")
    assert join_fork.payload["node_id"] == src_b and join_fork.payload["child_node_ids"] == [outcome.created_node_ids[3]]
    dispatch_kinds = [req.kind for name, req in policy.calls if name == "dispatch"][-4:]
    assert dispatch_kinds == ["continue", "branch", "wake", "join"]
    assert all(event.commit_id == _by_type(new_events, "orchestration.selected")[0].commit_id
               for event in new_events)
    # 同一批重放：不重复创建节点/分叉/事件
    count = len(events)
    replay = await auto.choose_next(branch, [mixed])
    assert replay.replayed is True and replay.created_node_ids == outcome.created_node_ids
    assert len((await store.load("task-t12")).history) == count
    fresh = await auto.choose_next(branch, [DecisionDraft(
        kind="create_node", operation_id="op-fresh", node_type="worker:recon", role="worker",
        stage="recon", owner_scope="target", subject=_subject(),
    )])
    fresh_id = fresh.created_node_ids[0]
    await auto.record_node_result(branch, fresh_id, outcome="completed", result_ref=input_ref)
    # 重复 wake 来源信号：整批拒绝，无部分节点/分叉
    before_bad = len((await store.load("task-t12")).history)
    bad = DecisionDraft(kind="branch", operation_id="op-bad", source_node_ids=(fresh_id,), children=(
        DecisionDraft(kind="create_node", operation_id="op-ok", node_type="worker:recon", role="worker",
                      stage="recon", owner_scope="target", subject=_subject()),
        DecisionDraft(kind="wake", operation_id="op-w1", source_node_ids=(src_b,), node_type="worker:exploitation",
                      role="worker", stage="exploitation", owner_scope="target", subject=_subject()),
        DecisionDraft(kind="wake", operation_id="op-w2", source_node_ids=(src_b,), node_type="worker:verification",
                      role="worker", stage="verification", owner_scope="target", subject=_subject()),
    ))
    rejected = await auto.choose_next(branch, [bad])
    assert rejected.accepted == 0 and rejected.rejected[0].reason_code == "duplicate_signal"
    bad_events = list((await store.load("task-t12")).history)[before_bad:]
    assert not any(event.type in ("node.created", "node.forked") for event in bad_events)
    assert _by_type(bad_events, "orchestration.rejected")[-1].payload["reason_code"] == "duplicate_signal"
    # join 来源未成功结束：整批拒绝
    bad_join = DecisionDraft(kind="branch", operation_id="op-bad2", source_node_ids=(fresh_id,), children=(
        DecisionDraft(kind="create_node", operation_id="op-ok2", node_type="worker:recon", role="worker",
                      stage="recon", owner_scope="target", subject=_subject()),
        DecisionDraft(kind="join", operation_id="op-jbad", source_node_ids=(src_b, outcome.created_node_ids[0]),
                      node_type="worker:join", role="worker", stage="join", owner_scope="target",
                      subject=_subject()),
    ))
    rejected_join = await auto.choose_next(branch, [bad_join])
    assert rejected_join.accepted == 0 and rejected_join.rejected[0].reason_code == "join_source_not_finished"


async def test_wake_derived_from_finished_and_subagent_decision_identity() -> None:
    store, input_ref, runtime, tree, policy = await _setup()
    auto = tree.auto_node
    branch = await tree.spawn_target_branch(
        TARGET, "recon", input_ref, initial_node_type="worker:recon", role="worker",
        subject=_subject(), operation_id="op-target-2",
    )
    await auto.record_node_result(branch, branch.node_id, outcome="completed", result_ref=input_ref)
    # 已结束节点 wake 派生显式新阶段节点（新身份，不改写原节点）
    woke = await auto.choose_next(branch, [DecisionDraft(
        kind="wake", operation_id="op-wake-derived", source_node_ids=(branch.node_id,),
        node_type="worker:exploitation", role="worker", stage="exploitation",
        owner_scope="target", subject=_subject(),
    )])
    assert woke.accepted == 1 and len(woke.created_node_ids) == 1
    new_id = woke.created_node_ids[0]
    events = list((await store.load("task-t12")).history)
    created = next(event for event in events if event.type == "node.created" and event.payload["node_id"] == new_id)
    assert created.payload["stage"] == "exploitation" and created.payload["parent_node_id"] == branch.node_id
    assert f"node:{branch.node_id}" in created.payload["source_refs"]
    fork = next(event for event in events if event.type == "node.forked" and event.payload["kind"] == "continuation")
    assert fork.payload["node_id"] == branch.node_id and fork.payload["child_node_ids"] == [new_id]
    assert any(name == "dispatch" and req.kind == "wake" for name, req in policy.calls)
    # subagent 决策：父节点必须活动，创建子节点 + node.forked kind=subagent
    parent = await auto.choose_next(branch, [DecisionDraft(
        kind="create_node", operation_id="op-parent", node_type="worker:verification", role="worker",
        stage="verification", owner_scope="target", subject=_subject(),
    )])
    parent_id = parent.created_node_ids[0]
    # 父节点已 finished：拒绝（可先测试：创建后尚未启动是 created 也允许? 父节点创建状态 created 也允许）
    child = await auto.choose_next(branch, [DecisionDraft(
        kind="subagent", operation_id="op-sub", node_type="worker:recon", role="worker",
        stage="recon", owner_scope="target", subject=_subject(),
        source_node_ids=(parent_id,), parent_node_id=parent_id,
        source_refs=("delegation:del-1", "finding:f-1"),
    )], orchestrator_node_id=parent_id)
    assert child.accepted == 1 and len(child.created_node_ids) == 1
    child_id = child.created_node_ids[0]
    events = list((await store.load("task-t12")).history)
    child_created = next(event for event in events if event.type == "node.created" and event.payload["node_id"] == child_id)
    assert child_created.payload["parent_node_id"] == parent_id and child_created.payload["stage"] == "recon"
    assert "delegation:del-1" in child_created.payload["source_refs"]
    assert f"node:{parent_id}" in child_created.payload["source_refs"]
    sub_fork = next(event for event in events if event.type == "node.forked" and event.payload["kind"] == "subagent")
    assert sub_fork.payload["node_id"] == parent_id and sub_fork.payload["child_node_ids"] == [child_id]
    # 父节点完成后不可再委托
    await auto.record_node_result(branch, parent_id, outcome="completed", result_ref=input_ref)
    late = await auto.choose_next(branch, [DecisionDraft(
        kind="subagent", operation_id="op-sub-late", node_type="worker:recon", role="worker",
        stage="recon", owner_scope="target", subject=_subject(),
        source_node_ids=(parent_id,), parent_node_id=parent_id,
    )], orchestrator_node_id=parent_id)
    assert late.accepted == 0 and late.rejected[0].reason_code == "source_not_active"


async def test_join_proof_only_commit_after_node_finished_and_replay() -> None:
    store, input_ref, runtime, tree, policy = await _setup()
    auto = tree.auto_node
    branch = await tree.spawn_target_branch(
        TARGET, "recon", input_ref, initial_node_type="worker:recon", role="worker",
        subject=_subject(), operation_id="op-target-3",
    )
    await auto.record_node_result(branch, branch.node_id, outcome="completed", result_ref=input_ref)
    sources = await auto.choose_next(branch, [
        DecisionDraft(kind="create_node", operation_id="op-ja", node_type="worker:verification",
                      role="worker", stage="verification", owner_scope="target", subject=_subject()),
        DecisionDraft(kind="create_node", operation_id="op-jb", node_type="worker:exploitation",
                      role="worker", stage="exploitation", owner_scope="target", subject=_subject()),
    ])
    src_a, src_b = sources.created_node_ids
    await auto.record_node_result(branch, src_a, outcome="completed", result_ref=input_ref)
    await auto.record_node_result(branch, src_b, outcome="completed", result_ref=input_ref)
    join_out = await auto.choose_next(branch, [DecisionDraft(
        kind="join", operation_id="op-join-proof", node_type="worker:join", role="worker",
        stage="join", owner_scope="target", subject=_subject(), source_node_ids=(src_a, src_b),
    )])
    join_id = join_out.created_node_ids[0]
    # 模拟 NodeSession 先行提交 join 节点本人结果（两轮衔接后）
    node_result = await auto.record_node_result(branch, join_id, outcome="completed", result_ref=input_ref)
    assert node_result.status == "completed"
    fact_ref = await store.put_content(b"join secondary fact", encoding="utf-8", media_type="text/plain")
    join_input = await store.put_content(b"join combined input", encoding="utf-8", media_type="text/plain")
    before = len((await store.load("task-t12")).history)
    proof = await auto.commit_join(
        branch, join_id, source_node_ids=(src_a, src_b), required_fact_refs=(fact_ref,),
        delivered_fact_digests=(fact_ref.digest,), input_ref=join_input, round_count=2,
    )
    assert proof.status == "completed"
    events = list((await store.load("task-t12")).history)
    new_events = events[before:]
    assert [event.type for event in new_events if event.type == "join.committed"] == ["join.committed"]
    assert [event.type for event in new_events if event.type == "node.finished"] == []
    join_committed = _by_type(new_events, "join.committed")[0]
    assert join_committed.payload["round_count"] == 2
    assert join_committed.payload["source_node_ids"] == [src_a, src_b]
    assert join_committed.payload["required_fact_refs"][0]["digest"] == fact_ref.digest
    assert join_committed.payload["delivered_fact_digests"] == [fact_ref.digest]
    count = len(events)
    replay = await auto.commit_join(
        branch, join_id, source_node_ids=(src_a, src_b), required_fact_refs=(fact_ref,),
        delivered_fact_digests=(fact_ref.digest,), input_ref=join_input, round_count=2,
    )
    assert replay.replayed is True and replay.status == "completed"
    assert len((await store.load("task-t12")).history) == count


__all__: list[str] = []