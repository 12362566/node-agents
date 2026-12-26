"""t24 框架硬化：DENY 义务、节点结果前沿、精确义务证明与同事务工具观察。"""
from __future__ import annotations

from dataclasses import replace
from typing import Any

import pytest

from agent_core import (
    AllowedNodeSpec, BoundToolCall, CompletionRequest, ContextFrame, ContextRequest,
    ControlRequest, Decision, DispatchRequest, EventDraft, GuardedToolPort, InMemoryTaskStoreBackend,
    ModelRequest, ModelResponse, ModelToolCall, NextNodeRequest, NodeRef, NodeResultRequest,
    ObligationProofBinding, ObligationRequest, PluginMutation, PolicyCommitter, PolicyEngine,
    PolicyResult, ProjectedMessage, RuntimeNodeSession, StaticNodeCatalog, TaskRuntime, ToolCall,
    ToolEffectRequest, ToolExecutionResult, ToolInvocationContext, ToolObservation, ToolSpec,
    ToolTransportResult, TransactionalTaskStore, TreeArrange, WriteFence, build_default_event_registry,
    canonical_json_bytes, content_ref_from_dict, content_ref_to_dict, digest_bytes, digest_json,
    recover_task,
)

TARGET = "https://example.test/app?q=1#frag"
SYSTEM = "SYS: authorized rules"
ACTOR = {"kind": "runtime", "id": "t24-tester"}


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

    async def dispatch(self, req: DispatchRequest) -> PolicyResult: return await self._invoke("dispatch", req)
    async def next_node(self, req: NextNodeRequest) -> PolicyResult: return await self._invoke("next_node", req)
    async def control(self, req: ControlRequest) -> PolicyResult: return await self._invoke("control", req)
    async def context(self, req: ContextRequest) -> PolicyResult: return await self._invoke("context", req)
    async def tool_final_args(self, req: ToolEffectRequest) -> PolicyResult: return await self._invoke("tool_final_args", req)
    async def node_result(self, req: NodeResultRequest) -> PolicyResult: return await self._invoke("node_result", req)
    async def completion(self, req: CompletionRequest) -> PolicyResult: return await self._invoke("completion", req)


def make_catalog() -> StaticNodeCatalog:
    return StaticNodeCatalog({
        "worker_node": AllowedNodeSpec(roles=("worker",), stages=("recon", "verification", "exploitation"),
                                       owner_scopes=("target",)),
        "review_node": AllowedNodeSpec(roles=("reviewer",), stages=("verification",),
                                       owner_scopes=("target", "task")),
        "cleanup_node": AllowedNodeSpec(roles=("worker",), stages=("cleanup",),
                                        owner_scopes=("target", "task")),
    })


async def _setup(task_id: str) -> tuple[TransactionalTaskStore, InMemoryTaskStoreBackend, Any, Any]:
    backend = InMemoryTaskStoreBackend()
    store = TransactionalTaskStore(backend, registry=build_default_event_registry())
    input_ref = await store.put_content(b"t24 task input", encoding="utf-8", media_type="text/plain")
    created = EventDraft(
        event_id=f"ev-{task_id}-created", type="task.created",
        payload={"task_id": task_id, "input_ref": content_ref_to_dict(input_ref),
                 "input_digest": input_ref.digest, "initial_stage": "recon", "target_urls": [TARGET],
                 "contract_manifest": {"engine": "agent-core", "contract": "t24"},
                 "plugin_refs": [], "host_plugin_version": "0.2.4"},
        actor={"kind": "operator", "id": "op"},
    )
    await store.create_task(task_id, input_ref=input_ref, events=[created])
    lease = await store.acquire_claim(task_id, "runner", ttl_seconds=60)
    return store, backend, lease, input_ref


def _fence(lease: Any) -> WriteFence:
    return WriteFence(kind="claim", task_id=lease.task_id, generation=lease.generation,
                      claim_token=lease.token)


def _node_ref(task_id: str, input_ref: Any, *, node_id: str = "n1", visit: int = 1,
              max_rounds: int | None = 5) -> NodeRef:
    return NodeRef(
        task_id=task_id, node_id=node_id, branch_id="b1", visit=visit, node_type="worker_node",
        role="worker", stage="recon", owner_scope="target", target_url=TARGET,
        subject={"operation": "investigate"}, inputs_ref=input_ref, source_refs=(),
        allowed_tools=("echo",), max_model_rounds=max_rounds,
    )


class FakeBinder:
    def __init__(self, args_queue: list[dict[str, Any]], *, purpose: str = "probe") -> None:
        self.queue = [dict(item) for item in args_queue]
        self.purpose = purpose

    async def bind(self, call: ToolCall, ctx: ToolInvocationContext) -> BoundToolCall:
        args = self.queue.pop(0) if self.queue else dict(call.raw_arguments)
        return BoundToolCall(final_arguments=args, bound_defaults_digest=digest_json({"defaults": "d"}),
                             purpose=self.purpose, effect_identity={"plugin_tag": "t24"})


class FakeExecutor:
    def __init__(self, *, result: ToolTransportResult | None = None) -> None:
        self.result = result or ToolTransportResult(success=True, content="echo: hi",
                                                    artifact={"ok": True}, duration_ms=5.0)
        self.calls: list[tuple[Any, Any, Any]] = []

    async def execute(self, call: ToolCall, final_arguments: Any, ctx: ToolInvocationContext) -> ToolTransportResult:
        self.calls.append((call, dict(final_arguments), ctx))
        return self.result


class FakeModel:
    def __init__(self, responses: list[Any]) -> None:
        self.responses = list(responses)
        self.calls: list[ModelRequest] = []

    async def complete(self, request: ModelRequest) -> ModelResponse:
        self.calls.append(request)
        if not self.responses:
            raise AssertionError("FakeModel 没有剩余回复")
        item = self.responses.pop(0)
        if isinstance(item, BaseException):
            raise item
        return item


class NeverToolPort:
    def tool_specs(self, ctx: NodeRef) -> tuple[ToolSpec, ...]:
        return ()

    async def invoke(self, call: ToolCall, ctx: ToolInvocationContext) -> ToolExecutionResult:
        raise AssertionError("不得调用工具")


class ProjectorContextPort:
    def __init__(self, store: TransactionalTaskStore, *, proofs: tuple[Any, ...] = ()) -> None:
        self.store = store
        self.proofs = tuple(proofs)
        self.binding = {"model": "fake-model", "channel": "test",
                        "tokenizer_digest": "sha256:" + "9" * 64, "max_output_tokens": 64}
        self.tool_schema_digest = digest_json({"tools": ["echo"]})

    async def build(self, ctx: ContextRequest) -> ContextFrame:
        assert ctx.node_ref is not None
        content_ref = await self.store.put_content(b"do the task", encoding="utf-8",
                                                   media_type="text/plain; charset=utf-8")
        draft = EventDraft(
            event_id=f"ev:msg-instr:{ctx.node_id}:{ctx.visit}", type="message.instruction",
            payload={"message_id": "m-instr-1", "node_id": ctx.node_id, "branch_id": ctx.branch_id,
                     "visit": ctx.visit, "role": "user", "content_ref": content_ref_to_dict(content_ref),
                     "source": "task_input", "source_event_id": None, "request_id": None},
            branch_id=ctx.branch_id, node_id=ctx.node_id, visit=ctx.visit, role=ctx.node_ref.role,
            stage=ctx.node_ref.stage, owner_scope=ctx.node_ref.owner_scope, target_url=ctx.target_url,
            actor={"kind": "runtime", "id": "context-port"},
        )
        return ContextFrame(
            messages=(ProjectedMessage(role="user", message_id="m-instr-1", content_ref=content_ref,
                                       is_model_reply=False, runtime_reference=False, kind="instruction"),),
            new_messages=(draft,), system_prompt=SYSTEM,
            system_digest=digest_bytes(SYSTEM.encode("utf-8")), tool_schema_digest=self.tool_schema_digest,
            binding=self.binding, bind_digest=digest_json(self.binding),
            estimated_input_tokens=8, max_output_tokens=64, purpose="node_round",
            obligation_proofs=self.proofs,
        )


def _usage() -> dict[str, Any]:
    return {"prompt_tokens": 5, "completion_tokens": 2, "total_tokens": 7, "model": "fake-model"}


def _response(content: str = "done", calls: tuple[tuple[str, dict[str, Any]], ...] = ()) -> ModelResponse:
    return ModelResponse(
        content=content,
        tool_calls=tuple(ModelToolCall(native_call_id=f"n-{i}", name=name, arguments=args, position=i)
                         for i, (name, args) in enumerate(calls)),
        usage=_usage(),
    )


def _review_obligation(dedup: str = "review:t24", *, required_before: str = "branch_complete") -> ObligationRequest:
    return ObligationRequest(
        kind="review", dedup_key=dedup, node_type="review_node", role="reviewer",
        stage="verification", owner_scope="target", target_url=TARGET,
        subject={"finding_id": "f1", "finding_version": 1},
        proof_kind="review_commit", required_before=required_before,  # type: ignore[arg-type]
    )


async def _mk_call(store: TransactionalTaskStore, call_id: str, args: dict[str, Any]) -> ToolCall:
    raw_ref = await store.put_content(canonical_json_bytes(args), encoding="utf-8",
                                      media_type="application/json")
    return ToolCall(call_id=call_id, native_call_id="native-" + call_id, name="echo",
                    raw_arguments_ref=raw_ref, raw_arguments_digest=raw_ref.digest,
                    raw_arguments=args, position=0)


def _tool_ctx(task_id: str, lease: Any) -> ToolInvocationContext:
    return ToolInvocationContext(
        task_id=task_id, node_id="n1", branch_id="b1", visit=1, role="worker", stage="recon",
        owner_scope="target", target_url=TARGET, claim_generation=lease.generation,
        fence=_fence(lease), request_id="req-t24-tool", assistant_message_id="m-a-1",
        turn_id="turn-1", actor={"kind": "model", "id": "m-a-1"}, allowed_tools=("echo",),
    )


async def test_policy_deny_retains_validated_obligations_and_committer_commits_same_tx() -> None:
    task_id = "task-t24-deny"
    store, _backend, lease, _input_ref = await _setup(task_id)
    fence = _fence(lease)
    policy = ScriptedPolicy()
    catalog = make_catalog()
    review_ob = _review_obligation()
    policy.responses["node_result"] = PolicyResult(
        Decision.DENY, "needs_review", "review required", obligations=(review_ob,),
    )
    engine = PolicyEngine(policy, catalog=catalog, timeout=2.0)
    request = NodeResultRequest(
        task_id=task_id, branch_id="b1", node_id="n1", visit=1, node_type="worker_node",
        role="worker", stage="recon", owner_scope="target", outcome="completed", target_url=TARGET,
    )
    direct = await engine.invoke("node_result", request)
    assert direct.decision is Decision.DENY and direct.reason_code == "needs_review"
    assert direct.obligations == (review_ob,)
    committer = PolicyCommitter(store, policy, catalog=catalog, timeout=2.0, actor=ACTOR)
    seen: dict[str, Any] = {}

    async def on_deny(tx: Any, decision_id: str, result: PolicyResult,
                      obligation_ids: tuple[str, ...]) -> None:
        seen["ids"] = obligation_ids
        seen["result"] = result

    commit = await committer.commit(
        task_id=task_id, fence=fence, hook="node_result", request=request,
        subject_ref="node_result:n1:1", input_digest=digest_json({"n": 1}),
        on_deny=on_deny, actor=ACTOR, branch_id="b1", target_url=TARGET,
    )
    assert commit.decision is Decision.DENY and commit.result.reason_code == "needs_review"
    assert len(commit.obligation_ids) == 1 and seen["ids"] == commit.obligation_ids
    assert seen["result"].obligations == (review_ob,)
    view = await store.load(task_id)
    new_events = list(view.history[1:])
    assert [event.type for event in new_events] == ["policy.decision", "obligation.declared", "obligation.scheduled"]
    assert len({event.commit_id for event in new_events}) == 1
    assert new_events[0].payload["obligation_ids"] == list(commit.obligation_ids)
    assert new_events[1].payload["subject"] == {"finding_id": "f1", "finding_version": 1}
    # 非法纠正义务在 DENY 也必须 fail-closed 丢弃，不能落账
    bad_ob = ObligationRequest(
        kind="review", dedup_key="bad:t24", node_type="not_registered", role="reviewer",
        stage="verification", owner_scope="target", target_url=TARGET, proof_kind="review_commit",
        required_before="branch_complete",
    )
    policy.responses["node_result"] = PolicyResult(Decision.DENY, "needs_review", "", obligations=(bad_ob,))
    invalid = await engine.invoke("node_result", request)
    assert invalid.decision is Decision.DENY and invalid.reason_code == "invalid_obligation"
    assert invalid.obligations == ()


async def test_tree_auto_materializes_review_obligation_after_h_complete_deny() -> None:
    task_id = "task-t24-tree"
    store, _backend, lease, input_ref = await _setup(task_id)
    fence = _fence(lease)
    policy = ScriptedPolicy()
    catalog = make_catalog()
    runtime = TaskRuntime(task_id, store, policy=policy, catalog=catalog, fence=fence)
    tree = TreeArrange(runtime, cleanup_node_type="cleanup_node", cleanup_role="worker")
    branch = await tree.spawn_target_branch(TARGET, "recon", input_ref, operation_id="op-t24-target")
    cleanup_ob = ObligationRequest(
        kind="cleanup", dedup_key="cleanup:t24", node_type="cleanup_node", role="worker",
        stage="cleanup", owner_scope="target", target_url=TARGET, subject={"k": "cleanup"},
        proof_kind="cleanup_proof", required_before="task_complete",
    )
    policy.responses["node_result"] = PolicyResult(Decision.ALLOW, obligations=(cleanup_ob,))
    initial = await tree.auto_node.record_node_result(branch, branch.node_id, outcome="completed",
                                                      result_ref=input_ref)
    assert initial.status == "completed" and len(initial.obligation_ids) == 1
    cleanup_id = initial.obligation_ids[0]
    review_ob = _review_obligation()
    policy.responses["completion"] = PolicyResult(
        Decision.DENY, "review_pending", "formal review required", obligations=(review_ob,),
    )
    branch_outcome = await tree.auto_node.finish_branch(branch)
    assert branch_outcome.outcome == "denied" and branch_outcome.reason_code == "review_pending"
    view = await store.load(task_id)
    events = list(view.history)
    deny_decision = [event for event in events if event.type == "policy.decision"
                     and event.payload["hook"] == "completion" and event.payload["decision"] == "deny"][-1]
    review_declared = [event for event in events if event.type == "obligation.declared"
                       and event.payload["kind"] == "review"][-1]
    review_id = review_declared.payload["obligation_id"]
    review_scheduled = [event for event in events if event.type == "obligation.scheduled"
                        and event.payload["obligation_id"] == review_id][-1]
    assert deny_decision.commit_id == review_declared.commit_id == review_scheduled.commit_id
    # H-COMPLETE DENY 的 review 义务已同事务声明/排入；TreeArrange 物化 API 按义务建独立 review 分支/节点
    assert not any(event.type == "node.created" and event.payload.get("node_id") == f"node:{review_id}"
                   for event in events)
    materialized = await tree.materialize_obligations((review_id,))
    assert len(materialized) == 1
    events = list((await store.load(task_id)).history)
    review_spawns = [event for event in events if event.type == "branch.spawned"
                     and event.payload.get("kind") == "review"
                     and event.payload.get("obligation_id") == review_id]
    assert len(review_spawns) == 1
    review_spawn = review_spawns[0]
    review_branch_id = review_spawn.payload["branch_id"]
    assert review_spawn.payload["node_id"] == f"node:{review_id}"
    review_created = next(event for event in events if event.type == "node.created"
                          and event.payload.get("node_id") == f"node:{review_id}")
    assert review_created.branch_id == review_branch_id
    assert review_created.commit_id == review_spawn.commit_id
    pending = await tree.pending_obligation_nodes()
    assert any(ref.node_id == f"node:{review_id}" and ref.branch_id == review_branch_id for ref in pending)
    # cleanup 义务不在 H-COMPLETE DENY 自动物化；显式 API 可物化 cleanup 分支并复用 node_id
    assert not any(event.type == "branch.spawned" and event.payload.get("kind") == "cleanup"
                   for event in events)
    cleanup_branch = await tree.materialize_obligation(cleanup_id)
    assert cleanup_branch is not None and cleanup_branch.kind == "cleanup"
    assert cleanup_branch.node_id == f"node:{cleanup_id}"
    # 重复物化 review 义务幂等，不新增分支/节点事件
    before_replay = len((await store.load(task_id)).history)
    again = await tree.materialize_obligation(review_id)
    assert again is not None and again.branch_id == review_branch_id and again.replayed is True
    assert len((await store.load(task_id)).history) == before_replay


async def test_node_session_exact_obligation_proof_same_transaction_and_frontiers() -> None:
    # 1) 精确 proof binding：node.finished + obligation.satisfied 同事务，无需旁路 satisfy
    task_id = "task-t24-proof"
    store, _backend, lease, input_ref = await _setup(task_id)
    fence = _fence(lease)
    policy = ScriptedPolicy()
    catalog = make_catalog()
    committer = PolicyCommitter(store, policy, catalog=catalog, timeout=2.0, actor=ACTOR)
    verify_ob = ObligationRequest(
        kind="verify", dedup_key="verify:t24", node_type="review_node", role="reviewer",
        stage="verification", owner_scope="target", target_url=TARGET, subject={"n": "1"},
        proof_kind="review_commit", required_before="node_complete",
    )
    policy.responses["node_result"] = PolicyResult(Decision.ALLOW, obligations=(verify_ob,))
    seed_request = NodeResultRequest(
        task_id=task_id, branch_id="b1", node_id="seed", visit=1, node_type="worker_node",
        role="worker", stage="recon", owner_scope="target", outcome="limited", target_url=TARGET,
    )
    seed = await committer.commit(
        task_id=task_id, fence=fence, hook="node_result", request=seed_request,
        subject_ref="seed", input_digest=digest_json({"seed": 1}), actor=ACTOR,
        branch_id="b1", target_url=TARGET,
    )
    assert seed.decision is Decision.ALLOW and len(seed.obligation_ids) == 1
    obligation_id = seed.obligation_ids[0]
    proof_ref = await store.put_content(b"verified proof content", encoding="utf-8",
                                        media_type="text/plain")
    # 从规范事件重建已排入义务节点身份
    view = await store.load(task_id)
    scheduled = next(event for event in view.history if event.type == "obligation.scheduled"
                     and event.payload["obligation_id"] == obligation_id)
    node_id = scheduled.payload["node_id"]
    branch_id = scheduled.payload["branch_id"]
    node_ref = NodeRef(
        task_id=task_id, node_id=node_id, branch_id=branch_id or "b1", visit=1, node_type="review_node",
        role="reviewer", stage="verification", owner_scope="target", target_url=TARGET,
        subject={"n": "1"}, inputs_ref=input_ref, source_refs=(), allowed_tools=(), max_model_rounds=5,
    )
    binding = ObligationProofBinding(
        obligation_id=obligation_id, kind="verify", subject={"n": "1"}, proof_ref=proof_ref,
    )
    policy.responses["node_result"] = PolicyResult(Decision.ALLOW)
    model = FakeModel([_response("proof final")])
    session = RuntimeNodeSession(store, model, NeverToolPort(),
                                 ProjectorContextPort(store, proofs=(binding,)), policy, timeout=2.0)
    outcome = await session.run(node_ref, fence)
    assert outcome.status == "completed", outcome
    assert outcome.satisfied_obligation_ids == (obligation_id,)
    final_view = await store.load(task_id)
    finished_events = [event for event in final_view.history if event.type == "node.finished"
                       and event.payload.get("node_id") == node_id]
    satisfied_events = [event for event in final_view.history if event.type == "obligation.satisfied"
                        and event.payload.get("obligation_id") == obligation_id]
    assert len(finished_events) == 1 and len(satisfied_events) == 1
    result_decision = [event for event in final_view.history if event.type == "policy.decision"
                       and event.payload.get("hook") == "node_result"
                       and event.payload.get("decision") == "allow"][-1]
    assert finished_events[0].commit_id == satisfied_events[0].commit_id == result_decision.commit_id
    assert satisfied_events[0].payload["proof_digest"] == proof_ref.digest
    assert satisfied_events[0].payload["node_id"] == node_id
    # 2) 错误 proof binding -> DENY invalid_obligation_proof + node.paused frontier 同事务，可恢复不重复
    task_bad = "task-t24-bad-proof"
    store_b, _b2, lease_b, input_b = await _setup(task_bad)
    fence_b = _fence(lease_b)
    policy_b = ScriptedPolicy()
    committer_b = PolicyCommitter(store_b, policy_b, catalog=catalog, timeout=2.0, actor=ACTOR)
    policy_b.responses["node_result"] = PolicyResult(Decision.ALLOW, obligations=(verify_ob,))
    seed_b = await committer_b.commit(
        task_id=task_bad, fence=fence_b, hook="node_result", request=replace(seed_request, task_id=task_bad),
        subject_ref="seed-b", input_digest=digest_json({"seed": 2}), actor=ACTOR,
        branch_id="b1", target_url=TARGET,
    )
    assert seed_b.decision is Decision.ALLOW
    view_b = await store_b.load(task_bad)
    scheduled_b = next(event for event in view_b.history if event.type == "obligation.scheduled")
    node_id_b = scheduled_b.payload["node_id"]
    branch_b = scheduled_b.payload["branch_id"]
    prooff_b = await store_b.put_content(b"other proof", encoding="utf-8", media_type="text/plain")
    bad_binding = ObligationProofBinding(
        obligation_id=seed_b.obligation_ids[0], kind="verify", subject={"n": "WRONG"}, proof_ref=prooff_b,
    )
    node_ref_b = NodeRef(
        task_id=task_bad, node_id=node_id_b, branch_id=branch_b or "b1", visit=1,
        node_type="review_node", role="reviewer", stage="verification", owner_scope="target",
        target_url=TARGET, subject={"n": "1"}, inputs_ref=input_b, source_refs=(),
        allowed_tools=(), max_model_rounds=5,
    )
    policy_b.responses["node_result"] = PolicyResult(Decision.ALLOW)
    model_b = FakeModel([_response("final attempt")])
    session_b = RuntimeNodeSession(store_b, model_b, NeverToolPort(),
                                   ProjectorContextPort(store_b, proofs=(bad_binding,)), policy_b,
                                   timeout=2.0)
    bad_outcome = await session_b.run(node_ref_b, fence_b)
    assert bad_outcome.status == "denied" and bad_outcome.reason_code == "invalid_obligation_proof"
    view_b = await store_b.load(task_bad)
    assert not any(event.type == "node.finished" and event.payload.get("node_id") == node_id_b
                   for event in view_b.history)
    assert not any(event.type == "obligation.satisfied" for event in view_b.history)
    frontier_b = [event for event in view_b.history if event.type == "node.paused"
                  and event.payload.get("node_id") == node_id_b]
    assert len(frontier_b) == 1 and frontier_b[0].payload["frontier"] == "node_result_deny"
    assert frontier_b[0].payload["reason_code"] == "invalid_obligation_proof"
    calls_before = len(model_b.calls)
    replay_b = await session_b.run(node_ref_b, fence_b)
    assert replay_b.status == "denied" and replay_b.reason_code == "invalid_obligation_proof"
    assert len(model_b.calls) == calls_before
    report_b = await recover_task(store_b, task_bad, fence_b)
    assert any(item.node_id == node_id_b for item in report_b.node_frontiers)

    # 3) context deny frontier + recover 识别；重启不重复策略
    task_ctx = "task-t24-ctx"
    store_c, _b3, lease_c, input_c = await _setup(task_ctx)
    fence_c = _fence(lease_c)
    policy_c = ScriptedPolicy()
    policy_c.responses["context"] = PolicyResult(Decision.DENY, "context_denied", "unsafe context")
    model_c = FakeModel([_response("never called")])
    session_c = RuntimeNodeSession(store_c, model_c, NeverToolPort(), ProjectorContextPort(store_c),
                                   policy_c, timeout=2.0)
    ctx_outcome = await session_c.run(_node_ref(task_ctx, input_c), fence_c)
    assert ctx_outcome.status == "denied" and ctx_outcome.reason_code == "context_denied"
    view_c = await store_c.load(task_ctx)
    tail_c = list(view_c.history)[-2:]
    assert [event.type for event in tail_c] == ["policy.decision", "node.paused"]
    assert tail_c[0].commit_id == tail_c[1].commit_id
    assert tail_c[1].payload["frontier"] == "context_deny"
    assert model_c.calls == []
    report_c = await recover_task(store_c, task_ctx, fence_c)
    assert _node_ref(task_ctx, input_c).node_id in report_c.paused_nodes

    # 4) model.failed + frontier 同事务；重启不重复模型调用
    task_fail = "task-t24-fail"
    store_f, _b4, lease_f, input_f = await _setup(task_fail)
    fence_f = _fence(lease_f)
    policy_f = ScriptedPolicy()
    model_f = FakeModel([RuntimeError("provider down api_key=sk-SECRET999")])
    session_f = RuntimeNodeSession(store_f, model_f, NeverToolPort(), ProjectorContextPort(store_f),
                                   policy_f, timeout=2.0)
    fail_outcome = await session_f.run(_node_ref(task_fail, input_f), fence_f)
    assert fail_outcome.status == "failed" and fail_outcome.reason_code == "model_failed"
    view_f = await store_f.load(task_fail)
    model_failed = next(event for event in view_f.history if event.type == "model.failed")
    failure_frontier = next(event for event in view_f.history if event.type == "node.paused")
    assert model_failed.commit_id == failure_frontier.commit_id
    assert failure_frontier.payload["frontier"] == "model_failed"
    replay_f = await session_f.run(_node_ref(task_fail, input_f), fence_f)
    assert replay_f.status == "failed" and replay_f.reason_code == "model_failed"
    assert len(model_f.calls) == 1
    assert "SECRET999" not in str(model_failed.payload)

    # 5) limited 前沿：工具批次后预算耗尽，落 node.limited；重启不重复请求
    task_lim = "task-t24-limit"
    store_l, _b5, lease_l, input_l = await _setup(task_lim)
    fence_l = _fence(lease_l)
    policy_l = ScriptedPolicy()
    committer_l = PolicyCommitter(store_l, policy_l, timeout=2.0, actor=ACTOR)
    model_l = FakeModel([
        ModelResponse(content="calling echo", tool_calls=(ModelToolCall("n-call", "echo", {"text": "hi"}),),
                      finish_reason="tool_calls", usage=_usage()),
        _response("should not be reached"),
    ])
    port_l = GuardedToolPort(store_l, committer_l, [ToolSpec("echo", "Echo", {"type": "object"})],
                             binder=FakeBinder([{"text": "hi"}]), executor=FakeExecutor())
    session_l = RuntimeNodeSession(store_l, model_l, port_l, ProjectorContextPort(store_l),
                                   policy_l, timeout=2.0)
    limit_ref = _node_ref(task_lim, input_l, max_rounds=1)
    limit_outcome = await session_l.run(limit_ref, fence_l)
    assert limit_outcome.status == "limited" and limit_outcome.reason_code == "model_round_budget"
    view_l = await store_l.load(task_lim)
    limited = [event for event in view_l.history if event.type == "node.limited"]
    assert len(limited) == 1 and limited[0].payload["frontier"] == "limited"
    calls_l = len(model_l.calls)
    replay_l = await session_l.run(limit_ref, fence_l)
    assert replay_l.status == "limited" and replay_l.reason_code == "model_round_budget"
    assert len(model_l.calls) == calls_l
    report_l = await recover_task(store_l, task_lim, fence_l)
    assert limit_ref.node_id in report_l.limited_nodes


async def test_guarded_tool_port_same_tx_observation_exec_handle_and_fail_closed() -> None:
    task_id = "task-t24-tool"
    store, _backend, lease, _input_ref = await _setup(task_id)
    policy = ScriptedPolicy()
    committer = PolicyCommitter(store, policy, timeout=2.0, actor=ACTOR)
    artifact = {
        "record_type": "execution", "workspace_handle": "ws-t24-1",
        "device": 12, "inode": 34, "extra": {"device": 12, "inode": 34, "namespace": "ns-1"},
    }
    transport = ToolTransportResult(
        success=True, content="tool output", artifact=artifact, duration_ms=7.5,
        transport_kind="container_exec", exec_handle_ref="exec-handle:call-1:ws-t24-1",
    )
    observed: dict[str, Any] = {}

    async def observer(*, ctx: Any, call: Any, result: Any, artifact: Any, artifact_ref: Any,
                       exec_handle_ref: Any) -> ToolObservation:
        observed["call_id"] = call.call_id
        observed["exec_handle_ref"] = exec_handle_ref
        observed["artifact"] = dict(artifact or {})
        observed["result_payload"] = dict(result.result_payload)
        mutation = PluginMutation(
            plugin="t24-plugin", plugin_version="1.0", kind="tool.observed",
            operation_id="obs:" + call.call_id, mutation_id="obs:" + call.call_id,
            mutation={"record_type": "tool_observation", "call_id": call.call_id,
                      "exec_handle_ref": exec_handle_ref,
                      "workspace_handle": (artifact or {}).get("workspace_handle"),
                      "device": (artifact or {}).get("device") or (artifact or {}).get("extra", {}).get("device"),
                      "inode": (artifact or {}).get("inode") or (artifact or {}).get("extra", {}).get("inode")},
            aggregate_refs=({"table": "tool_observations", "key": call.call_id},),
            data_refs=(artifact_ref,) if artifact_ref is not None else (),
            projections=(),
            receipt_refs=(exec_handle_ref,) if exec_handle_ref else (),
        )
        return ToolObservation(plugin_writes=(mutation,))
    port = GuardedToolPort(store, committer, [ToolSpec("echo", "Echo", {"type": "object"})],
                           binder=FakeBinder([{"text": "hi"}]),
                           executor=FakeExecutor(result=transport), observer=observer)
    call = await _mk_call(store, "call-1", {"text": "hi"})
    ctx = _tool_ctx(task_id, lease)
    result = await port.invoke(call, ctx)
    assert result.success is True and result.exec_handle_ref == "exec-handle:call-1:ws-t24-1"
    assert observed["call_id"] == "call-1" and observed["exec_handle_ref"] == "exec-handle:call-1:ws-t24-1"
    assert observed["artifact"]["workspace_handle"] == "ws-t24-1"
    view = await store.load(task_id)
    sealed = next(event for event in view.history if event.type == "tool.transport_sealed")
    terminal = next(event for event in view.history if event.type == "tool.result")
    business = next(event for event in view.history if event.type == "business.write")
    assert terminal.payload["exec_handle_ref"] == "exec-handle:call-1:ws-t24-1"
    assert sealed.payload["exec_handle_ref"] == "exec-handle:call-1:ws-t24-1"
    assert terminal.commit_id == sealed.commit_id == business.commit_id
    assert terminal.payload["artifact_ref"]["digest"] == result.artifact_ref.digest
    assert business.payload["data_refs"][0]["digest"] == result.artifact_ref.digest
    assert "exec-handle:call-1:ws-t24-1" in business.payload["receipt_refs"]
    record_ref = content_ref_from_dict(business.payload["data_refs"][0])
    record = __import__("json").loads((await store.get_content(record_ref)).decode("utf-8"))
    assert record["extra"]["device"] == 12 and record["extra"]["inode"] == 34
    # 同一 effect identity 复用也走同事务观察，不重复业务写（幂等 mutation）
    second_call = await _mk_call(store, "call-2", {"text": "hi"})
    second_ctx = replace(ctx, request_id="req-t24-tool-2", assistant_message_id="m-a-2")
    reused = await port.invoke(second_call, second_ctx)
    assert reused.success is True and reused.exec_handle_ref == "exec-handle:call-1:ws-t24-1"
    # 观察回调缺失返回（None）或失败必须 fail-closed，不得提交终态收据或静默丢记录
    task_bad = "task-t24-tool-bad"
    store_b, _backend_b, lease_b, _input_b = await _setup(task_bad)

    def bad_observer(**kwargs: Any) -> Any:
        return None

    listener = GuardedToolPort(store_b, PolicyCommitter(store_b, ScriptedPolicy(), timeout=2.0,
                                                         actor=ACTOR),
                               [ToolSpec("echo", "Echo", {"type": "object"})],
                               binder=FakeBinder([{"text": "hi"}]), executor=FakeExecutor(),
                               observer=bad_observer)
    call_b = await _mk_call(store_b, "call-b", {"text": "hi"})
    ctx_b = _tool_ctx(task_bad, lease_b)
    with pytest.raises(Exception, match="ToolObservation"):
        await listener.invoke(call_b, ctx_b)
    view_b = await store_b.load(task_bad)
    assert any(event.type == "tool.transport_started" for event in view_b.history)
    assert not any(event.type in ("tool.transport_sealed", "tool.result", "business.write")
                   for event in view_b.history)
