"""硬性策略 7 钩子 fail-closed 与强制义务声明/去重/完成门禁。"""
from __future__ import annotations

import asyncio
from dataclasses import replace
from typing import Any

import pytest

from agent_core import (
    AllowedNodeSpec, CompletionRequest, ContextRequest, ControlRequest, Decision, DispatchRequest,
    EventContract, EventDraft, EventRegistry, HOOK_METHODS, InMemoryTaskStoreBackend, NodeResultRequest,
    NextNodeRequest, NotificationBus, ObligationConflictError, ObligationLedger, ObligationRequest,
    PolicyCommitter, PolicyResult, StaticNodeCatalog, StaticHostPlugin, ToolEffectRequest,
    TransactionalTaskStore, WriteFence, build_default_event_registry, build_satisfaction_draft,
    content_ref_from_dict, content_ref_to_dict, digest_json, make_snapshot,
)

TARGET = "https://example.test/app?q=1#frag"
ACTOR = {"kind": "runtime", "id": "tester"}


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
            return await value(request)
        return value

    async def dispatch(self, req: DispatchRequest) -> PolicyResult:
        return await self._invoke("dispatch", req)

    async def next_node(self, req: NextNodeRequest) -> PolicyResult:
        return await self._invoke("next_node", req)

    async def control(self, req: ControlRequest) -> PolicyResult:
        return await self._invoke("control", req)

    async def context(self, req: ContextRequest) -> PolicyResult:
        return await self._invoke("context", req)

    async def tool_final_args(self, req: ToolEffectRequest) -> PolicyResult:
        return await self._invoke("tool_final_args", req)

    async def node_result(self, req: NodeResultRequest) -> PolicyResult:
        return await self._invoke("node_result", req)

    async def completion(self, req: CompletionRequest) -> PolicyResult:
        return await self._invoke("completion", req)


def _catalog() -> StaticNodeCatalog:
    return StaticNodeCatalog({
        "worker_node": AllowedNodeSpec(roles=("worker",), stages=("recon", "verification"), owner_scopes=("target", "task")),
        "review_node": AllowedNodeSpec(roles=("reviewer",), stages=("recon", "verification"), owner_scopes=("target", "task")),
        "cleanup_node": AllowedNodeSpec(roles=("worker", "trophy_manager"), stages=("cleanup",), owner_scopes=("target", "task")),
    })


def _fence(lease: Any) -> WriteFence:
    return WriteFence(kind="claim", task_id=lease.task_id, generation=lease.generation, claim_token=lease.token)


async def _make_task(task_id: str) -> tuple[TransactionalTaskStore, InMemoryTaskStoreBackend, Any, Any]:
    backend = InMemoryTaskStoreBackend()
    registry = build_default_event_registry()
    registry.register(EventContract(name="demo.action", required_fields=("marker",)))
    registry.register(EventContract(name="demo.rejected", required_fields=("why",)))
    store = TransactionalTaskStore(backend, registry=registry)
    input_ref = await store.put_content(b"task input", encoding="utf-8", media_type="text/plain")
    created = EventDraft(
        event_id=f"ev-{task_id}-created", type="task.created",
        payload={"task_id": task_id, "input_ref": content_ref_to_dict(input_ref), "input_digest": input_ref.digest,
                 "initial_stage": "recon", "target_urls": [TARGET], "contract_manifest": {"v": "1"},
                 "plugin_refs": [], "host_plugin_version": "0.2.0"},
        actor={"kind": "operator", "id": "op"},
    )
    await store.create_task(task_id, input_ref=input_ref, events=[created])
    lease = await store.acquire_claim(task_id, "runner", ttl_seconds=60)
    return store, backend, lease, input_ref


def _hook_request(hook: str, task_id: str, ref: Any) -> Any:
    if hook == "dispatch":
        return DispatchRequest(task_id=task_id, branch_id="b1", kind="target", node_type="worker_node",
                               role="worker", stage="recon", owner_scope="target", target_url=TARGET)
    if hook == "next_node":
        return NextNodeRequest(task_id=task_id, orchestrator_node_id="root", branch_id="b1",
                               decisions=(), decisions_digest="sha256:" + "a" * 64)
    if hook == "control":
        return ControlRequest(task_id=task_id, request_id="req-pause", kind="pause", scope="task")
    if hook == "context":
        return ContextRequest(task_id=task_id, node_id="n1", branch_id="b1", visit=1, role="worker",
                              stage="recon", owner_scope="target", target_url=TARGET)
    if hook == "tool_final_args":
        identity = {"task_id": task_id, "node_id": "n1", "visit": 1, "tool_name": "echo"}
        return ToolEffectRequest(task_id=task_id, target_url=TARGET, node_id="n1", visit=1,
                                 claim_generation=1, call_id="call-1", tool_name="echo", purpose="probe",
                                 raw_arguments_ref=ref, final_arguments_ref=ref,
                                 final_arguments_digest=ref.digest, effect_identity=identity,
                                 effect_identity_digest=digest_json(identity), reused_receipt_ref=None,
                                 source_grants_ref=None, execution_context={})
    if hook == "node_result":
        return NodeResultRequest(task_id=task_id, branch_id="b1", node_id="n1", visit=1,
                                 node_type="worker_node", role="worker", stage="recon",
                                 owner_scope="target", outcome="completed", target_url=TARGET)
    if hook == "completion":
        return CompletionRequest(task_id=task_id, scope="task", scope_id=task_id, desired_outcome="completed")
    raise AssertionError(hook)


def _marker_draft(event_id: str, marker: str) -> EventDraft:
    return EventDraft(event_id=event_id, type="demo.action", payload={"marker": marker}, actor=ACTOR)


@pytest.mark.parametrize("hook", list(HOOK_METHODS))
async def test_hard_policy_hooks_fail_closed_before_effect_and_subscribers_are_not_authority(hook: str) -> None:
    task_id = f"task-policy-{hook}"
    store, backend, lease, input_ref = await _make_task(task_id)
    fence = _fence(lease)
    ref = await store.put_content(b"call args", encoding="utf-8", media_type="application/json")
    policy = ScriptedPolicy()
    committer = PolicyCommitter(store, policy, catalog=_catalog(), timeout=2.0, policy_version="test-policy-v1")
    bus = NotificationBus()
    subscriber_seen: list[str] = []

    def subscriber(event: Any) -> str:
        subscriber_seen.append(event.type)
        if event.type == "demo.action":
            raise RuntimeError("ordinary subscriber failure must not rollback commit")
        return "allow"

    bus.subscribe(subscriber, wait=True)
    bus.subscribe(lambda event: "deny", priority=100, wait=True)
    store.set_notifier(bus)

    # 1) allow：受控动作与 policy.decision 同事务提交；普通订阅者返回/异常不改变结果
    policy.responses[hook] = PolicyResult(Decision.ALLOW)
    allow_event_id = f"ev-allow-{hook}"

    async def on_allow(tx: Any, decision_id: str, result: PolicyResult, obligation_ids: tuple[str, ...]) -> None:
        assert decision_id and result.decision is Decision.ALLOW and obligation_ids == ()
        await tx.append([_marker_draft(allow_event_id, f"allow:{hook}")])

    allowed = await committer.commit(
        task_id=task_id, fence=fence, hook=hook, request=_hook_request(hook, task_id, ref),
        subject_ref=f"subject:{hook}:allow", input_digest=digest_json({"hook": hook, "case": "allow"}),
        on_allow=on_allow, actor=ACTOR, target_url=None if hook in ("control",) else TARGET,
    )
    assert allowed.decision is Decision.ALLOW
    view = await store.load(task_id)
    decision_events = [event for event in view.history if event.type == "policy.decision"
                       and event.payload.get("decision_id") == allowed.decision_id]
    assert len(decision_events) == 1
    decision_event = decision_events[0]
    assert decision_event.payload["hook"] == hook and decision_event.payload["decision"] == "allow"
    assert decision_event.payload["policy_version"] == "test-policy-v1"
    marker_events = [event for event in view.history if event.type == "demo.action"]
    assert len(marker_events) == 1 and marker_events[0].event_id == allow_event_id
    assert marker_events[0].commit_id == decision_event.commit_id == allowed.commit_id
    if hook == "tool_final_args":
        assert decision_event.payload["final_arguments_digest"] == ref.digest
        assert decision_event.payload["effect_identity_digest"]
    assert bus.errors  # 订阅者异常只记录在提交通知之后，不影响已提交事实

    # 2) deny：拒绝与拒绝事件同事务；on_allow 不执行，不产生受控动作
    policy.responses[hook] = PolicyResult(Decision.DENY, reason_code="test_deny", message="blocked")
    deny_allow_event_id = f"ev-should-not-{hook}"
    deny_reject_event_id = f"ev-rejected-{hook}"

    async def must_not_allow(tx: Any, decision_id: str, result: PolicyResult, obligation_ids: tuple[str, ...]) -> None:
        await tx.append([_marker_draft(deny_allow_event_id, f"should-not:{hook}")])

    async def on_deny(tx: Any, decision_id: str, result: PolicyResult, obligation_ids: tuple[str, ...]) -> None:
        await tx.append([EventDraft(event_id=deny_reject_event_id, type="demo.rejected",
                                    payload={"why": result.reason_code}, actor=ACTOR)])

    denied = await committer.commit(
        task_id=task_id, fence=fence, hook=hook, request=_hook_request(hook, task_id, ref),
        subject_ref=f"subject:{hook}:deny", input_digest=digest_json({"hook": hook, "case": "deny"}),
        on_allow=must_not_allow, on_deny=on_deny, actor=ACTOR,
    )
    assert denied.decision is Decision.DENY and denied.result.reason_code == "test_deny"
    view = await store.load(task_id)
    assert not any(event.event_id == deny_allow_event_id for event in view.history)
    deny_decision = next(event for event in view.history if event.type == "policy.decision"
                         and event.payload.get("decision_id") == denied.decision_id)
    reject_event = next(event for event in view.history if event.event_id == deny_reject_event_id)
    assert deny_decision.payload["decision"] == "deny" and deny_decision.payload["reason_code"] == "test_deny"
    assert reject_event.commit_id == deny_decision.commit_id
    assert len([event for event in view.history if event.type == "demo.action"]) == 1

    # 3) 钩子抛异常 -> fail-closed deny + sanitized message，无受控动作
    policy.responses[hook] = RuntimeError("boom api_key=sk-SUPERSECRET123 password=hunter2")
    failed = await committer.commit(
        task_id=task_id, fence=fence, hook=hook, request=_hook_request(hook, task_id, ref),
        subject_ref=f"subject:{hook}:error", input_digest=digest_json({"hook": hook, "case": "error"}),
        on_allow=must_not_allow, actor=ACTOR,
    )
    assert failed.decision is Decision.DENY and failed.result.reason_code == "policy_error"
    assert "SUPERSECRET123" not in failed.result.message and "hunter2" not in failed.result.message
    view = await store.load(task_id)
    assert not any(event.event_id == deny_allow_event_id for event in view.history)
    assert len([event for event in view.history if event.type == "demo.action"]) == 1

    # 4) 非法返回对象 -> deny
    policy.responses[hook] = "allow"  # 非 PolicyResult
    invalid_result = await committer.commit(
        task_id=task_id, fence=fence, hook=hook, request=_hook_request(hook, task_id, ref),
        subject_ref=f"subject:{hook}:invalid-result", input_digest=digest_json({"case": "invalid-result"}),
        on_allow=must_not_allow, actor=ACTOR,
    )
    assert invalid_result.decision is Decision.DENY and invalid_result.result.reason_code == "invalid_policy_result"

    # 5) 非法义务（未注册节点类型）-> deny 且不声明任何义务/动作
    bad_obligation = ObligationRequest(
        kind="cleanup", dedup_key=f"bad:{hook}", node_type="unknown_node", role="worker",
        stage="cleanup", owner_scope="target", target_url=TARGET, subject={}, proof_kind="proof",
        required_before="task_complete",
    )
    policy.responses[hook] = PolicyResult(Decision.ALLOW, obligations=(bad_obligation,))
    invalid_obligation = await committer.commit(
        task_id=task_id, fence=fence, hook=hook, request=_hook_request(hook, task_id, ref),
        subject_ref=f"subject:{hook}:bad-obligation", input_digest=digest_json({"case": "bad-obligation"}),
        on_allow=must_not_allow, actor=ACTOR,
    )
    assert invalid_obligation.decision is Decision.DENY
    assert invalid_obligation.result.reason_code == "invalid_obligation"
    view = await store.load(task_id)
    assert not any(event.type == "obligation.declared" for event in view.history)
    assert not any(event.event_id == deny_allow_event_id for event in view.history)

    # 6) 超时 -> deny policy_timeout，无受控动作
    slow_policy = ScriptedPolicy()

    async def slow_hook(request: Any) -> PolicyResult:
        await asyncio.sleep(0.2)
        return PolicyResult(Decision.ALLOW)

    slow_policy.responses[hook] = slow_hook
    fast_committer = PolicyCommitter(store, slow_policy, catalog=_catalog(), timeout=0.01,
                                      policy_version="test-policy-v1")
    timeout_event_id = f"ev-timeout-should-not-{hook}"

    async def timeout_allow(tx: Any, decision_id: str, result: PolicyResult, obligation_ids: tuple[str, ...]) -> None:
        await tx.append([_marker_draft(timeout_event_id, f"timeout:{hook}")])

    timed_out = await fast_committer.commit(
        task_id=task_id, fence=fence, hook=hook, request=_hook_request(hook, task_id, ref),
        subject_ref=f"subject:{hook}:timeout", input_digest=digest_json({"case": "timeout"}),
        on_allow=timeout_allow, actor=ACTOR,
    )
    assert timed_out.decision is Decision.DENY and timed_out.result.reason_code == "policy_timeout"
    view = await store.load(task_id)
    assert not any(event.event_id == timeout_event_id for event in view.history)
    assert len([event for event in view.history if event.type == "demo.action"]) == 1
    # 普通订阅者不能放行/拒绝/暂停：仍无 demo.action 越权写入，且返回意见未记录为授权
    assert set(subscriber_seen) <= {"policy.decision", "demo.action", "demo.rejected"}


def _node_finished_draft(event_id: str, *, node_id: str, visit: int, decision_id: str,
                         obligation_ids: list[str], target_url: str = TARGET) -> EventDraft:
    return EventDraft(
        event_id=event_id, type="node.finished",
        payload={
            "node_id": node_id, "branch_id": "b1", "visit": visit, "node_type": "worker_node",
            "outcome": "completed", "result_ref": None, "result_digest": None, "completion_ref": None,
            "decision_id": decision_id, "open_items": [], "obligation_ids": obligation_ids,
        },
        branch_id="b1", node_id=node_id, visit=visit, role="worker", stage="recon",
        owner_scope="target", target_url=target_url, actor={"kind": "runtime", "id": "plugin"},
    )


def _branch_finished_draft(event_id: str, decision_id: str, satisfied: list[str]) -> EventDraft:
    return EventDraft(
        event_id=event_id, type="branch.finished",
        payload={"branch_id": "b1", "node_id": "n1", "outcome": "completed", "result_ref": None,
                 "delivery_ref": None, "decision_id": decision_id, "obligations_satisfied": satisfied},
        branch_id="b1", owner_scope="target", target_url=TARGET, actor=ACTOR,
    )


def _task_finished_draft(event_id: str, decision_id: str) -> EventDraft:
    return EventDraft(
        event_id=event_id, type="task.finished",
        payload={"status": "completed", "reasons": [], "decision_id": decision_id,
                 "horizon_ref": "sha256:" + "f" * 64, "deliveries": [], "terminal": True},
        actor=ACTOR,
    )


async def test_mandatory_obligations_declared_deduped_gated_and_satisfied_atomically() -> None:
    task_id = "task-ob"
    store, backend, lease, _ = await _make_task(task_id)
    fence = _fence(lease)
    ref = await store.put_content(b"inputs", encoding="utf-8", media_type="application/json")
    policy = ScriptedPolicy()
    committer = PolicyCommitter(store, policy, catalog=_catalog(), timeout=2.0, policy_version="test-policy-v1")
    review_req = ObligationRequest(
        kind="review", dedup_key="review:target", node_type="review_node", role="reviewer",
        stage="verification", owner_scope="target", target_url=TARGET, subject={"finding": "f1"},
        inputs_ref=ref, source_refs=("src:1",), proof_kind="review_commit", required_before="branch_complete",
    )
    cleanup_req = ObligationRequest(
        kind="cleanup", dedup_key="cleanup:target", node_type="cleanup_node", role="worker",
        stage="cleanup", owner_scope="target", target_url=TARGET, subject={"effect": "e1"},
        source_refs=("rec:1",), proof_kind="cleanup_effect_proof", required_before="task_complete",
    )
    policy.responses["node_result"] = PolicyResult(Decision.ALLOW, obligations=(review_req, cleanup_req))
    captured: dict[str, tuple[str, ...]] = {}

    async def on_allow_1(tx: Any, decision_id: str, result: PolicyResult, obligation_ids: tuple[str, ...]) -> None:
        captured["ids"] = obligation_ids
        await tx.append([_node_finished_draft("ev-fin-1", node_id="n1", visit=1, decision_id=decision_id,
                                              obligation_ids=list(obligation_ids))])

    result1 = await committer.commit(
        task_id=task_id, fence=fence, hook="node_result",
        request=NodeResultRequest(task_id=task_id, branch_id="b1", node_id="n1", visit=1,
                                  node_type="worker_node", role="worker", stage="recon", owner_scope="target",
                                  outcome="completed", target_url=TARGET),
        subject_ref="node_result:n1:1", input_digest=digest_json({"n": 1}), on_allow=on_allow_1, actor=ACTOR,
        branch_id="b1", target_url=TARGET,
    )
    assert result1.decision is Decision.ALLOW and len(result1.obligation_ids) == 2
    view = await store.load(task_id)
    declared = [event for event in view.history if event.type == "obligation.declared"]
    scheduled = [event for event in view.history if event.type == "obligation.scheduled"]
    finished = next(event for event in view.history if event.event_id == "ev-fin-1")
    decision1 = next(event for event in view.history if event.type == "policy.decision"
                     and event.payload.get("decision_id") == result1.decision_id)
    assert len(declared) == 2 and len(scheduled) == 2
    event_ids = {event.commit_id for event in view.history[-6:]}
    assert len(event_ids) == 1 and result1.commit_id in event_ids
    assert finished.commit_id == decision1.commit_id == result1.commit_id
    assert finished.payload["obligation_ids"] == list(captured["ids"]) == list(result1.obligation_ids)
    for event in declared:
        assert event.commit_id == result1.commit_id
        assert event.payload["decision_id"] == result1.decision_id
        assert event.payload["target_url"] == TARGET
    scheduled_node_ids = {event.payload["node_id"] for event in scheduled}
    assert len(scheduled_node_ids) == 2 and all(str(item).startswith("node:ob-") for item in scheduled_node_ids)
    ledger = ObligationLedger(view)
    assert set(ledger.open_ids()) == set(result1.obligation_ids)

    # 同 dedup_key 精确重复复用，不重复声明/调度；新增语义不同 dedup_key 单独声明
    new_req = ObligationRequest(
        kind="review", dedup_key="review:f2", node_type="review_node", role="reviewer",
        stage="verification", owner_scope="target", target_url=TARGET, subject={"finding": "f2"},
        source_refs=("src:2",), proof_kind="review_commit", required_before="branch_complete",
    )
    policy.responses["node_result"] = PolicyResult(Decision.ALLOW, obligations=(review_req, new_req))
    captured2: dict[str, tuple[str, ...]] = {}

    async def on_allow_2(tx: Any, decision_id: str, result: PolicyResult, obligation_ids: tuple[str, ...]) -> None:
        captured2["ids"] = obligation_ids
        await tx.append([_node_finished_draft("ev-fin-2", node_id="n2", visit=1, decision_id=decision_id,
                                              obligation_ids=list(obligation_ids))])

    result2 = await committer.commit(
        task_id=task_id, fence=fence, hook="node_result",
        request=NodeResultRequest(task_id=task_id, branch_id="b1", node_id="n2", visit=1,
                                  node_type="worker_node", role="worker", stage="recon", owner_scope="target",
                                  outcome="completed", target_url=TARGET),
        subject_ref="node_result:n2:1", input_digest=digest_json({"n": 2}), on_allow=on_allow_2, actor=ACTOR,
    )
    assert result2.decision is Decision.ALLOW
    assert result2.obligation_ids[0] == result1.obligation_ids[0]
    view = await store.load(task_id)
    assert len([event for event in view.history if event.type == "obligation.declared"]) == 3
    assert len([event for event in view.history if event.type == "obligation.scheduled"]) == 3
    assert len([event for event in view.history if event.type == "node.finished"]) == 2

    # 同一 dedup_key 语义冲突 -> fail-closed deny，无 node.finished/新义务
    conflict_req = replace(review_req, proof_kind="another_proof")
    policy.responses["node_result"] = PolicyResult(Decision.ALLOW, obligations=(conflict_req,))
    conflict_marker = "ev-conflict-should-not"

    async def conflict_allow(tx: Any, decision_id: str, result: PolicyResult, obligation_ids: tuple[str, ...]) -> None:
        await tx.append([_marker_draft(conflict_marker, "conflict")])

    result3 = await committer.commit(
        task_id=task_id, fence=fence, hook="node_result",
        request=NodeResultRequest(task_id=task_id, branch_id="b1", node_id="n3", visit=1,
                                  node_type="worker_node", role="worker", stage="recon", owner_scope="target",
                                  outcome="completed", target_url=TARGET),
        subject_ref="node_result:n3:1", input_digest=digest_json({"n": 3}), on_allow=conflict_allow, actor=ACTOR,
    )
    assert result3.decision is Decision.DENY and result3.result.reason_code == "invalid_obligation"
    view = await store.load(task_id)
    assert not any(event.event_id == conflict_marker for event in view.history)
    assert not any(event.type == "node.finished" and event.payload.get("node_id") == "n3" for event in view.history)
    assert len([event for event in view.history if event.type == "obligation.declared"]) == 3

    # 完成门禁：branch_complete 义务未满足 -> 即使钩子 allow 框架也强制 deny，不写 branch.finished
    policy.responses["completion"] = PolicyResult(Decision.ALLOW)
    branch_event_id = "ev-branch-finished-1"

    async def branch_allow(tx: Any, decision_id: str, result: PolicyResult, obligation_ids: tuple[str, ...]) -> None:
        await tx.append([_branch_finished_draft(branch_event_id, decision_id, [])])

    branch_req = CompletionRequest(task_id=task_id, scope="branch", scope_id="b1", desired_outcome="completed")
    blocked = await committer.commit(
        task_id=task_id, fence=fence, hook="completion", request=branch_req,
        subject_ref="completion:branch:b1", input_digest=digest_json({"scope": "branch"}),
        on_allow=branch_allow, actor=ACTOR,
    )
    assert blocked.decision is Decision.DENY and blocked.result.reason_code == "obligations_open"
    view = await store.load(task_id)
    assert not any(event.event_id == branch_event_id for event in view.history)
    assert any(event.type == "policy.decision" and event.payload.get("decision_id") == blocked.decision_id
               and event.payload.get("reason_code") == "obligations_open" for event in view.history)

    # 证明原文校验：摘要不符/缺失内容拒绝 satisfied；真实内容才允许
    review_obligation_id = result1.obligation_ids[0]
    view = await store.load(task_id)
    proof_ref = await store.put_content(b'{"review": "confirmed"}', encoding="utf-8", media_type="application/json")
    wrong_ref = replace(proof_ref, digest="sha256:" + "1" * 64)
    with pytest.raises(ObligationConflictError):
        await build_satisfaction_draft(store, view, obligation_id=review_obligation_id, node_id="obnode-1",
                                       proof_ref=wrong_ref, proof_digest=proof_ref.digest,
                                       decision_id="dec:sat", actor=ACTOR)
    with pytest.raises(ObligationConflictError):
        await build_satisfaction_draft(store, view, obligation_id="ob-missing", node_id="obnode-1",
                                       proof_ref=proof_ref, proof_digest=proof_ref.digest,
                                       decision_id="dec:sat", actor=ACTOR)
    satisfaction = await build_satisfaction_draft(
        store, view, obligation_id=review_obligation_id, node_id=f"node:{review_obligation_id}",
        proof_ref=proof_ref, proof_digest=proof_ref.digest, decision_id=result2.decision_id, actor=ACTOR,
    )
    second_review_id = result2.obligation_ids[1]
    proof_f2 = await store.put_content(b'{"review": "f2 confirmed"}', encoding="utf-8", media_type="application/json")
    satisfaction_f2 = await build_satisfaction_draft(
        store, view, obligation_id=second_review_id, node_id=f"node:{second_review_id}",
        proof_ref=proof_f2, proof_digest=proof_f2.digest, decision_id=result2.decision_id, actor=ACTOR,
    )
    tx = await store.begin(task_id, fence)
    await tx.append([satisfaction, satisfaction_f2])
    await tx.commit()
    view = await store.load(task_id)
    ledger = ObligationLedger(view)
    assert review_obligation_id not in ledger.open_ids()
    assert second_review_id not in ledger.open_ids()
    assert cleanup_req.dedup_key in {record.dedup_key for record in ledger.open_records()}

    # branch 义务已满足（task_complete 义务不阻塞 branch 范围）-> branch 完成 allow
    branch_allowed = await committer.commit(
        task_id=task_id, fence=fence, hook="completion", request=branch_req,
        subject_ref="completion:branch:b1:retry", input_digest=digest_json({"scope": "branch", "retry": 1}),
        on_allow=branch_allow, actor=ACTOR,
    )
    assert branch_allowed.decision is Decision.ALLOW
    view = await store.load(task_id)
    branch_event = next(event for event in view.history if event.event_id == branch_event_id)
    assert branch_event.commit_id == branch_allowed.commit_id

    # task 完成仍被 cleanup 义务阻塞
    task_event_id = "ev-task-finished-1"

    async def task_allow(tx: Any, decision_id: str, result: PolicyResult, obligation_ids: tuple[str, ...]) -> None:
        await tx.append([_task_finished_draft(task_event_id, decision_id)])

    task_req = CompletionRequest(task_id=task_id, scope="task", scope_id=task_id, desired_outcome="completed")
    task_blocked = await committer.commit(
        task_id=task_id, fence=fence, hook="completion", request=task_req,
        subject_ref="completion:task", input_digest=digest_json({"scope": "task"}),
        on_allow=task_allow, actor=ACTOR,
    )
    assert task_blocked.decision is Decision.DENY and task_blocked.result.reason_code == "obligations_open"
    view = await store.load(task_id)
    assert not any(event.event_id == task_event_id for event in view.history)

    # 满足 cleanup 义务后 task 完成 allow，且 policy.decision 与 task.finished 同事务
    cleanup_obligation_id = result1.obligation_ids[1]
    proof2 = await store.put_content(b"cleanup effect integrity proof", encoding="utf-8", media_type="text/plain")
    satisfaction2 = await build_satisfaction_draft(
        store, view, obligation_id=cleanup_obligation_id, node_id=f"node:{cleanup_obligation_id}",
        proof_ref=proof2, proof_digest=proof2.digest, decision_id=branch_allowed.decision_id, actor=ACTOR,
    )
    tx = await store.begin(task_id, fence)
    await tx.append([satisfaction2])
    await tx.commit()
    view = await store.load(task_id)
    assert ObligationLedger(view).open_ids() == ()
    task_allowed = await committer.commit(
        task_id=task_id, fence=fence, hook="completion", request=task_req,
        subject_ref="completion:task:retry", input_digest=digest_json({"scope": "task", "retry": 1}),
        on_allow=task_allow, actor=ACTOR,
    )
    assert task_allowed.decision is Decision.ALLOW
    view = await store.load(task_id)
    task_event = next(event for event in view.history if event.event_id == task_event_id)
    decision_final = next(event for event in view.history if event.type == "policy.decision"
                          and event.payload.get("decision_id") == task_allowed.decision_id)
    assert task_event.commit_id == decision_final.commit_id == task_allowed.commit_id


async def test_node_complete_obligation_declared_on_result_blocks_finish_until_satisfied() -> None:
    task_id = "task-ob-node"
    store, backend, lease, _ = await _make_task(task_id)
    fence = _fence(lease)
    policy = ScriptedPolicy()
    committer = PolicyCommitter(store, policy, catalog=_catalog(), timeout=2.0, policy_version="test-policy-v1")
    node_req = ObligationRequest(
        kind="verify", dedup_key="verify:n10", node_type="review_node", role="reviewer",
        stage="verification", owner_scope="target", target_url=TARGET, subject={"n": "10"},
        proof_kind="review_commit", required_before="node_complete",
    )
    policy.responses["node_result"] = PolicyResult(Decision.ALLOW, obligations=(node_req,))
    marker_id = "ev-node-finish-should-not"

    async def on_allow(tx: Any, decision_id: str, result: PolicyResult, obligation_ids: tuple[str, ...]) -> None:
        await tx.append([_node_finished_draft(marker_id, node_id="n10", visit=1, decision_id=decision_id,
                                              obligation_ids=list(obligation_ids))])

    request = NodeResultRequest(task_id=task_id, branch_id="b1", node_id="n10", visit=1,
                                node_type="worker_node", role="worker", stage="recon", owner_scope="target",
                                outcome="completed", target_url=TARGET)
    blocked = await committer.commit(
        task_id=task_id, fence=fence, hook="node_result", request=request,
        subject_ref="node_result:n10:1", input_digest=digest_json({"n": 10}), on_allow=on_allow, actor=ACTOR,
    )
    assert blocked.decision is Decision.DENY and blocked.result.reason_code == "obligations_open"
    view = await store.load(task_id)
    assert not any(event.event_id == marker_id for event in view.history)
    declared = [event for event in view.history if event.type == "obligation.declared"]
    scheduled = [event for event in view.history if event.type == "obligation.scheduled"]
    assert len(declared) == 1 and len(scheduled) == 1  # 义务仍在拒绝提交中被强制声明排入
    assert len(blocked.obligation_ids) == 1
    decision_event = next(event for event in view.history if event.type == "policy.decision"
                          and event.payload.get("decision_id") == blocked.decision_id)
    assert decision_event.payload["decision"] == "deny"
    assert decision_event.payload["obligation_ids"] == list(blocked.obligation_ids)
    # 重复 node_result 重试仍复用同一义务节点，不重复声明
    policy.responses["node_result"] = PolicyResult(Decision.ALLOW, obligations=(node_req,))
    retry = await committer.commit(
        task_id=task_id, fence=fence, hook="node_result", request=request,
        subject_ref="node_result:n10:1:retry", input_digest=digest_json({"n": 10, "retry": 1}),
        on_allow=on_allow, actor=ACTOR,
    )
    view = await store.load(task_id)
    assert retry.decision is Decision.DENY and retry.obligation_ids == blocked.obligation_ids
    assert len([event for event in view.history if event.type == "obligation.declared"]) == 1
    assert len([event for event in view.history if event.type == "obligation.scheduled"]) == 1
    assert not any(event.event_id == marker_id for event in view.history)

