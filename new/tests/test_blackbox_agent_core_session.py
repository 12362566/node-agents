"""异步 NodeSession、GuardedToolPort 事件顺序、最终参数冻结与恢复不重放。"""
from __future__ import annotations

from dataclasses import replace
from typing import Any

import pytest

from agent_core import (
    BoundToolCall, CompletionRequest, ContextFrame, ContextIntegrityError, ContextRequest, ControlRequest,
    Decision, DispatchRequest, EventDraft, EventMessageProjector, EventPublicProjector, GuardedToolPort,
    InMemoryTaskStoreBackend, ModelRequest, ModelResponse, ModelToolCall, NextNodeRequest, NodeRef,
    NodeResultRequest, ObligationRequest, ObligationLedger, PolicyCommitter, PolicyResult, ProjectedMessage,
    RecoveryError, RuntimeNodeSession, StaleClaimError, ToolCall, ToolEffectRequest, ToolExecutionResult,
    ToolInvocationContext, ToolSpec, ToolTransportResult, TransactionalTaskStore, WriteFence,
    build_default_event_registry, canonical_json_bytes, content_ref_from_dict, content_ref_to_dict,
    digest_bytes, digest_json, normalize_json, recover_task,
)

TARGET = "https://example.test/app?q=1#frag"
SYSTEM = "SYS: authorized rules"
ACTOR = {"kind": "runtime", "id": "tester"}


class ConfigurablePolicy:
    def __init__(self) -> None:
        self.responses: dict[str, Any] = {}
        self.calls: list[tuple[str, Any]] = []

    async def _invoke(self, name: str, request: Any) -> PolicyResult:
        self.calls.append((name, request))
        value = self.responses.get(name, PolicyResult(Decision.ALLOW))
        if isinstance(value, BaseException):
            raise value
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


class FakeBinder:
    def __init__(self, args_queue: list[dict[str, Any]], *, purpose: str = "probe") -> None:
        self.queue = [dict(item) for item in args_queue]
        self.purpose = purpose
        self.calls: list[tuple[Any, Any]] = []

    async def bind(self, call: ToolCall, ctx: ToolInvocationContext) -> BoundToolCall:
        self.calls.append((call, ctx))
        if self.queue:
            args = self.queue.pop(0)
        else:
            args = dict(call.raw_arguments)
        return BoundToolCall(final_arguments=args, bound_defaults_digest=digest_json({"defaults": "d"}),
                             purpose=self.purpose, effect_identity={"plugin_tag": "p"})


class FakeExecutor:
    def __init__(self, *, result: ToolTransportResult | None = None, raise_exc: BaseException | None = None) -> None:
        self.result = result or ToolTransportResult(success=True, content="echo: hi", artifact={"ok": True},
                                                     duration_ms=12.5)
        self.raise_exc = raise_exc
        self.calls: list[tuple[Any, Any, Any]] = []

    async def execute(self, call: ToolCall, final_arguments: Any, ctx: ToolInvocationContext) -> ToolTransportResult:
        self.calls.append((call, dict(final_arguments), ctx))
        if self.raise_exc is not None:
            raise self.raise_exc
        return self.result


class Crash(BaseException):
    """模拟进程崩溃（BaseException 不被工具层 Exception 捕获）。"""


class CrashToolPort:
    def __init__(self) -> None:
        self.invocations = 0

    def tool_specs(self, ctx: NodeRef) -> tuple[ToolSpec, ...]:
        return (ToolSpec("echo", "Echo tool", {"type": "object", "properties": {}}),)

    async def invoke(self, call: ToolCall, ctx: ToolInvocationContext) -> ToolExecutionResult:
        self.invocations += 1
        raise Crash("simulated crash before tool execution")


class NeverModel:
    async def complete(self, request: ModelRequest) -> ModelResponse:
        raise AssertionError("recover 不得调用模型")


class NeverToolPort:
    def tool_specs(self, ctx: NodeRef) -> tuple[ToolSpec, ...]:
        return ()

    async def invoke(self, call: ToolCall, ctx: ToolInvocationContext) -> ToolExecutionResult:
        raise AssertionError("recover 不得调用工具")


class NeverContext:
    async def build(self, ctx: ContextRequest) -> ContextFrame:
        raise AssertionError("recover 不得构建上下文")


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


def _usage(model: str = "fake-model") -> dict[str, Any]:
    return {"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15, "model": model}


class ProjectorContextPort:
    def __init__(self, store: TransactionalTaskStore, *, system_prompt: str = SYSTEM,
                 bad_system_digest: bool = False) -> None:
        self.store = store
        self.system_prompt = system_prompt
        self.projector = EventMessageProjector(system_prompt=system_prompt)
        self.bad_system_digest = bad_system_digest
        self.binding = {"model": "fake-model", "channel": "test",
                        "tokenizer_digest": "sha256:" + "9" * 64, "max_output_tokens": 64}
        self.tool_schema_digest = digest_json({"tools": ["echo"]})

    async def build(self, ctx: ContextRequest) -> ContextFrame:
        assert ctx.view is not None and ctx.node_ref is not None
        projected = tuple(self.projector.project(ctx.view, node_id=ctx.node_id, visit=ctx.visit))
        new_messages: list[EventDraft] = []
        messages = projected
        if not any(message.role == "user" for message in projected):
            content_ref = await self.store.put_content(b"do the task", encoding="utf-8",
                                                       media_type="text/plain; charset=utf-8")
            node_ref = ctx.node_ref
            draft = EventDraft(
                event_id=f"ev:msg-instr:{ctx.node_id}:{ctx.visit}", type="message.instruction",
                payload={"message_id": "m-instr-1", "node_id": ctx.node_id, "branch_id": ctx.branch_id,
                         "visit": ctx.visit, "role": "user", "content_ref": content_ref_to_dict(content_ref),
                         "source": "task_input", "source_event_id": None, "request_id": None},
                branch_id=ctx.branch_id, node_id=ctx.node_id, visit=ctx.visit, role=node_ref.role,
                stage=node_ref.stage, owner_scope=node_ref.owner_scope, target_url=ctx.target_url,
                actor={"kind": "runtime", "id": "context-port"},
            )
            new_messages.append(draft)
            messages = projected + (ProjectedMessage(role="user", message_id="m-instr-1",
                                                    content_ref=content_ref, is_model_reply=False,
                                                    runtime_reference=False, kind="instruction"),)
        system_digest = digest_bytes(self.system_prompt.encode("utf-8"))
        if self.bad_system_digest:
            system_digest = "sha256:" + "f" * 64
        return ContextFrame(
            messages=messages, new_messages=tuple(new_messages), system_prompt=self.system_prompt,
            system_digest=system_digest, tool_schema_digest=self.tool_schema_digest,
            binding=self.binding, bind_digest=digest_json(self.binding),
            estimated_input_tokens=len(messages) * 10, max_output_tokens=64,
            request_id=None, purpose="node_round",
        )


def _fence(lease: Any) -> WriteFence:
    return WriteFence(kind="claim", task_id=lease.task_id, generation=lease.generation, claim_token=lease.token)


async def _setup(task_id: str) -> tuple[TransactionalTaskStore, InMemoryTaskStoreBackend, Any, Any]:
    backend = InMemoryTaskStoreBackend()
    store = TransactionalTaskStore(backend, registry=build_default_event_registry())
    input_ref = await store.put_content(b"session task input", encoding="utf-8", media_type="text/plain")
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


def _node_ref(task_id: str, input_ref: Any, *, node_id: str = "n1", visit: int = 1,
              max_rounds: int | None = 5) -> NodeRef:
    return NodeRef(
        task_id=task_id, node_id=node_id, branch_id="b1", visit=visit, node_type="worker_node",
        role="worker", stage="recon", owner_scope="target", target_url=TARGET,
        subject={"operation": "investigate"}, inputs_ref=input_ref, source_refs=(),
        allowed_tools=("echo",), max_model_rounds=max_rounds,
    )


async def _mk_call(store: TransactionalTaskStore, call_id: str, args: dict[str, Any], *,
                   name: str = "echo", position: int = 0) -> ToolCall:
    raw_bytes = canonical_json_bytes(args)
    ref = await store.put_content(raw_bytes, encoding="utf-8", media_type="application/json")
    return ToolCall(call_id=call_id, native_call_id="native-" + call_id, name=name,
                    raw_arguments_ref=ref, raw_arguments_digest=ref.digest, raw_arguments=args,
                    position=position)


def _tool_ctx(task_id: str, lease: Any, *, request_id: str = "req-tool", assistant: str = "m-a-1",
              turn: str = "turn-1", allowed_tools: tuple[str, ...] | None = ("echo",)) -> ToolInvocationContext:
    return ToolInvocationContext(
        task_id=task_id, node_id="n1", branch_id="b1", visit=1, role="worker", stage="recon",
        owner_scope="target", target_url=TARGET, claim_generation=lease.generation, fence=_fence(lease),
        request_id=request_id, assistant_message_id=assistant, turn_id=turn,
        actor={"kind": "model", "id": assistant}, allowed_tools=allowed_tools,
    )


async def test_guarded_tool_port_success_final_arguments_frozen_and_event_order() -> None:
    task_id = "task-tool-ok"
    store, backend, lease, _ = await _setup(task_id)
    policy = ConfigurablePolicy()
    committer = PolicyCommitter(store, policy, timeout=2.0)
    binder = FakeBinder([{"text": "hi", "default": 1}])
    executor = FakeExecutor()
    port = GuardedToolPort(store, committer, [ToolSpec("echo", "Echo", {"type": "object"})],
                           binder=binder, executor=executor)
    call = await _mk_call(store, "call-1", {"text": "hi"})
    ctx = _tool_ctx(task_id, lease)
    result = await port.invoke(call, ctx)
    assert isinstance(result, ToolExecutionResult)
    assert result.call_id == "call-1" and result.state == "native_succeeded" and result.success is True
    assert result.failure_provenance == "after_transport" and result.duration_ms == 12.5
    assert result.receipt_id == "receipt:call-1" and result.receipt_digest
    assert await store.get_content(result.model_message_ref) == b"echo: hi"
    assert result.artifact_ref is not None
    assert await store.get_content(result.artifact_ref) == canonical_json_bytes({"ok": True})
    assert len(binder.calls) == 1 and len(executor.calls) == 1
    assert executor.calls[0][1] == {"text": "hi", "default": 1}
    assert [name for name, _ in policy.calls] == ["tool_final_args"]

    view = await store.load(task_id)
    pipeline = [event for event in view.history
                if event.type in ("tool.finalized", "policy.decision", "tool.admitted",
                                  "tool.transport_started", "tool.transport_sealed", "tool.result")]
    assert [event.type for event in pipeline] == [
        "tool.finalized", "policy.decision", "tool.admitted", "tool.transport_started",
        "tool.transport_sealed", "tool.result",
    ]
    finalized, decision, admitted, started, sealed, terminal = pipeline
    assert finalized.commit_id == decision.commit_id == admitted.commit_id
    assert started.commit_id != admitted.commit_id
    assert sealed.commit_id == terminal.commit_id != started.commit_id
    final_digest = digest_bytes(canonical_json_bytes({"text": "hi", "default": 1}))
    assert finalized.payload["final_arguments_digest"] == final_digest
    assert content_ref_from_dict(finalized.payload["final_arguments_ref"]).digest == final_digest
    identity = finalized.payload["effect_identity"]
    for key in ("task_id", "target_url", "node_id", "visit", "claim_kind", "claim_identity",
                "tool_name", "normalized_arguments_digest", "purpose", "execution_id", "turn_id", "position"):
        assert key in identity
    assert identity["task_id"] == task_id and identity["target_url"] == TARGET
    assert identity["normalized_arguments_digest"] == final_digest
    assert identity["plugin_tag"] == "p" and identity["tool_name"] == "echo"
    assert finalized.payload["effect_identity_digest"] == digest_json(identity)
    assert decision.payload["hook"] == "tool_final_args" and decision.payload["decision"] == "allow"
    assert decision.payload["final_arguments_digest"] == final_digest
    assert decision.payload["effect_identity_digest"] == finalized.payload["effect_identity_digest"]
    assert decision.payload["claim_generation"] == 1 and decision.payload["policy_version"]
    assert admitted.payload["admission_id"] == result.admission_id
    assert admitted.payload["policy_decision_id"] == decision.payload["decision_id"]
    assert admitted.payload["final_arguments_digest"] == final_digest
    assert admitted.payload["claim_generation"] == 1
    assert started.payload["admission_id"] == admitted.payload["admission_id"]
    assert started.payload["claim_generation"] == 1
    assert terminal.payload["state"] == "native_succeeded" and terminal.payload["terminal"] is True
    assert terminal.payload["success"] is True and terminal.payload["admission_id"] == result.admission_id
    assert terminal.payload["effect_identity_digest"] == finalized.payload["effect_identity_digest"]
    assert terminal.payload["failure_provenance"] == "after_transport"
    assert terminal.payload["duration_ms"] == 12.5 and terminal.payload["receipt_digest"] == result.receipt_digest
    assert sealed.payload["transport_result_digest"] == result.model_message_ref.digest


async def test_tool_final_args_deny_writes_pre_transport_rejected_without_admission_or_effect() -> None:
    task_id = "task-tool-deny"
    store, backend, lease, _ = await _setup(task_id)
    policy = ConfigurablePolicy()
    policy.responses["tool_final_args"] = PolicyResult(Decision.DENY, reason_code="scope_denied",
                                                        message="target out of scope")
    committer = PolicyCommitter(store, policy, timeout=2.0)
    binder = FakeBinder([{"text": "hi"}])
    executor = FakeExecutor()
    port = GuardedToolPort(store, committer, [ToolSpec("echo")], binder=binder, executor=executor)
    call = await _mk_call(store, "call-deny", {"text": "hi"})
    result = await port.invoke(call, _tool_ctx(task_id, lease))
    assert result.state == "pre_transport_rejected" and result.success is False
    assert result.failure_provenance == "before_admission" and result.admission_id is None
    assert result.error_code == "scope_denied"
    assert executor.calls == [] and len(binder.calls) == 1
    assert await store.get_content(result.model_message_ref) != b""
    view = await store.load(task_id)
    pipeline = [event for event in view.history if event.type.startswith("tool.") or event.type == "policy.decision"]
    assert [event.type for event in pipeline] == ["tool.finalized", "policy.decision", "tool.result"]
    assert len({event.commit_id for event in pipeline}) == 1
    assert pipeline[1].payload["decision"] == "deny" and pipeline[1].payload["reason_code"] == "scope_denied"
    terminal = pipeline[2]
    assert terminal.payload["state"] == "pre_transport_rejected" and terminal.payload["admission_id"] is None
    assert terminal.payload["failure_provenance"] == "before_admission"
    assert not any(event.type in ("tool.admitted", "tool.transport_started", "tool.transport_sealed")
                   for event in view.history)


async def test_parameter_change_requires_new_authorization_and_exact_receipt_reuse() -> None:
    task_id = "task-tool-params"
    store, backend, lease, _ = await _setup(task_id)
    policy = ConfigurablePolicy()
    committer = PolicyCommitter(store, policy, timeout=2.0)
    binder = FakeBinder([{"x": 1}, {"x": 2}])
    executor = FakeExecutor()
    port = GuardedToolPort(store, committer, [ToolSpec("echo")], binder=binder, executor=executor)
    ctx = _tool_ctx(task_id, lease)
    call1 = await _mk_call(store, "call-a", {"x": 1})
    call2 = await _mk_call(store, "call-b", {"x": 2})
    first = await port.invoke(call1, ctx)
    second = await port.invoke(call2, ctx)
    assert first.success and second.success
    assert first.effect_identity_digest != second.effect_identity_digest
    assert len(executor.calls) == 2 and len(binder.calls) == 2
    assert len([name for name, _ in policy.calls if name == "tool_final_args"]) == 2
    view = await store.load(task_id)
    finalized = [event for event in view.history if event.type == "tool.finalized"]
    assert len(finalized) == 2
    assert finalized[0].payload["final_arguments_digest"] != finalized[1].payload["final_arguments_digest"]

    # 同一 call_id 精确重试：直接复用已有 canonical receipt，不重新授权/不重发
    seq_before = view.last_seq
    binder.queue = [{"x": 1}]
    replay = await port.invoke(call1, ctx)
    assert replay.receipt_id == first.receipt_id and replay.state == "native_succeeded"
    assert len(executor.calls) == 2 and len(binder.calls) == 3
    assert len([name for name, _ in policy.calls if name == "tool_final_args"]) == 2
    assert (await store.load(task_id)).last_seq == seq_before

    # 同一 call_id 最终参数变化：拒绝复用旧获准/收据，不产生新效果
    binder.queue = [{"x": 2}]
    with pytest.raises(Exception, match="最终参数摘要变化"):
        await port.invoke(call1, ctx)
    assert len(executor.calls) == 2 and len(binder.calls) == 4
    assert (await store.load(task_id)).last_seq == seq_before

    # 不同 call_id 但完全相同的 effect identity：复用同一 receipt，不重新 H-TOOL/准入/传输
    binder.queue = [{"x": 1}]
    call3 = await _mk_call(store, "call-c", {"x": 1})
    reused = await port.invoke(call3, ctx)
    assert reused.receipt_id == first.receipt_id and reused.state == "native_succeeded"
    assert reused.call_id == "call-c"
    assert len(executor.calls) == 2
    assert len([name for name, _ in policy.calls if name == "tool_final_args"]) == 2
    view = await store.load(task_id)
    assert len([event for event in view.history if event.type == "tool.admitted"]) == 2
    assert len([event for event in view.history if event.type == "tool.transport_started"]) == 2
    results = [event for event in view.history if event.type == "tool.result"]
    assert len(results) == 3
    assert results[-1].payload["call_id"] == "call-c"
    assert results[-1].payload["receipt_id"] == first.receipt_id


async def test_unknown_effect_recovery_appends_unique_unknown_without_replay_and_keeps_obligations() -> None:
    task_id = "task-tool-unknown"
    store, backend, lease1, input_ref = await _setup(task_id)
    fence1 = _fence(lease1)
    policy = ConfigurablePolicy()
    committer = PolicyCommitter(store, policy, timeout=2.0)
    executor = FakeExecutor(raise_exc=Crash("process crashed after transport started"))
    port = GuardedToolPort(store, committer, [ToolSpec("echo")], binder=FakeBinder([{"text": "hi"}]),
                           executor=executor)
    call = await _mk_call(store, "call-crash", {"text": "hi"})
    view = await store.load(task_id)
    ledger = ObligationLedger(view)
    obligation_req = ObligationRequest(
        kind="cleanup", dedup_key="cleanup:call-crash", node_type="cleanup_node", role="worker",
        stage="cleanup", owner_scope="target", target_url=TARGET, subject={"call_id": "call-crash"},
        proof_kind="cleanup_effect_proof", required_before="task_complete",
    )
    obligation_ids, obligation_drafts = ledger.plan_declarations(
        [obligation_req], task_id=task_id, decision_id="dec:ob-1", branch_id="b1", actor=ACTOR,
    )
    call_draft = EventDraft(
        event_id="ev:tool.call:call-crash", type="tool.call",
        payload={"call_id": "call-crash", "native_call_id": None, "node_id": "n1", "branch_id": "b1",
                 "visit": 1, "turn_id": "turn-crash", "request_id": "req-crash",
                 "assistant_message_id": "m-a-crash", "tool_name": "echo",
                 "raw_arguments_ref": content_ref_to_dict(call.raw_arguments_ref),
                 "raw_arguments_digest": call.raw_arguments_digest},
        branch_id="b1", node_id="n1", visit=1, role="worker", stage="recon", owner_scope="target",
        target_url=TARGET, actor={"kind": "model", "id": "m-a-crash", "node_id": "n1"},
    )
    tx_ob = await store.begin(task_id, fence1)
    await tx_ob.append(list(obligation_drafts) + [call_draft])
    await tx_ob.commit()
    with pytest.raises(Crash):
        await port.invoke(call, _tool_ctx(task_id, lease1))
    view = await store.load(task_id)
    assert len(executor.calls) == 1
    started_events = [event for event in view.history if event.type == "tool.transport_started"]
    assert len(started_events) == 1
    assert not any(event.type == "tool.result" for event in view.history)
    admitted_event = next(event for event in view.history if event.type == "tool.admitted")
    old_identity = admitted_event.payload["effect_identity_digest"]
    old_admission = admitted_event.payload["admission_id"]

    lease2 = await store.acquire_claim(task_id, "runner-b", ttl_seconds=60)
    fence2 = _fence(lease2)
    with pytest.raises(StaleClaimError):
        await store.begin(task_id, fence1)
    session = RuntimeNodeSession(store, NeverModel(), NeverToolPort(), NeverContext(), policy,
                                 resume_error_provider=lambda cid, name: f"resume_error:{cid}:{name}")
    report = await session.recover(task_id, fence2)
    assert report.effect_unknown_calls == ("call-crash",)
    assert report.replayed_calls == () and report.pending_unadmitted_calls == ()
    assert report.admitted_not_started_calls == ()
    assert set(report.open_obligation_ids) == set(obligation_ids)
    assert len(report.recovered_event_seqs) == 1
    assert len(executor.calls) == 1  # 恢复不调用 executor / 不重放
    view = await store.load(task_id)
    results = [event for event in view.history if event.type == "tool.result"]
    assert len(results) == 1
    terminal = results[0].payload
    assert terminal["call_id"] == "call-crash" and terminal["state"] == "effect_unknown"
    assert terminal["terminal"] is True and terminal["success"] is False
    assert terminal["admission_id"] == old_admission
    assert terminal["effect_identity_digest"] == old_identity
    assert terminal["failure_provenance"] == "unknown" and terminal["duration_ms"] is None
    assert terminal["error_code"] == "effect_unknown"
    model_ref = content_ref_from_dict(terminal["model_message_ref"])
    assert await store.get_content(model_ref) == b"resume_error:call-crash:echo"
    assert terminal["receipt_digest"] == digest_json({k: v for k, v in terminal.items() if k != "receipt_digest"})
    assert len([event for event in view.history if event.type == "tool.transport_started"]) == 1
    assert ObligationLedger(view).open_ids() == obligation_ids

    # 幂等恢复：第二次不追加重复终态，义务仍保持未决
    last_seq = view.last_seq
    report2 = await session.recover(task_id, fence2)
    assert report2.effect_unknown_calls == () and report2.recovered_event_seqs == ()
    assert "call-crash" in report2.completed_calls
    assert report2.last_seq == last_seq
    assert set(report2.open_obligation_ids) == set(obligation_ids)
    view2 = await store.load(task_id)
    assert view2.last_seq == last_seq
    assert len([event for event in view2.history if event.type == "tool.result"]) == 1
    assert len(executor.calls) == 1


async def test_admitted_not_started_recovery_starts_at_most_once_with_same_final_arguments() -> None:
    task_id = "task-tool-admitted"
    store, backend, lease1, _ = await _setup(task_id)
    fence1 = _fence(lease1)
    policy = ConfigurablePolicy()
    committer = PolicyCommitter(store, policy, timeout=2.0)
    raw_ref = await store.put_content(canonical_json_bytes({"a": 1}), encoding="utf-8", media_type="application/json")
    final_ref = await store.put_content(canonical_json_bytes({"a": 1, "b": 2}), encoding="utf-8",
                                        media_type="application/json")
    identity = {"task_id": task_id, "target_url": TARGET, "node_id": "n1", "visit": 1,
                "claim_kind": "claim", "claim_identity": "generation:1", "tool_name": "echo",
                "normalized_arguments_digest": final_ref.digest, "purpose": "probe",
                "execution_id": "turn-admit", "turn_id": "turn-admit", "position": 0}
    identity_digest = digest_json(identity)
    call_draft = EventDraft(
        event_id="ev:tool.call:call-admit", type="tool.call",
        payload={"call_id": "call-admit", "native_call_id": None, "node_id": "n1", "branch_id": "b1",
                 "visit": 1, "turn_id": "turn-admit", "request_id": "req-admit",
                 "assistant_message_id": "m-a-admit", "tool_name": "echo",
                 "raw_arguments_ref": content_ref_to_dict(raw_ref), "raw_arguments_digest": raw_ref.digest},
        branch_id="b1", node_id="n1", visit=1, role="worker", stage="recon", owner_scope="target",
        target_url=TARGET, actor={"kind": "model", "id": "m-a-admit", "node_id": "n1"},
    )
    finalized_draft = EventDraft(
        event_id="ev:tool.finalized:call-admit", type="tool.finalized",
        payload={"call_id": "call-admit", "final_arguments_ref": content_ref_to_dict(final_ref),
                 "final_arguments_digest": final_ref.digest, "normalization_ref": None,
                 "bound_defaults_digest": digest_json({"defaults": "d"}), "effect_identity": identity,
                 "effect_identity_digest": identity_digest, "purpose": "probe"},
        branch_id="b1", node_id="n1", visit=1, role="worker", stage="recon", owner_scope="target",
        target_url=TARGET, actor=ACTOR,
    )
    request = ToolEffectRequest(task_id=task_id, target_url=TARGET, node_id="n1", visit=1,
                                claim_generation=1, call_id="call-admit", tool_name="echo", purpose="probe",
                                raw_arguments_ref=raw_ref, final_arguments_ref=final_ref,
                                final_arguments_digest=final_ref.digest, effect_identity=identity,
                                effect_identity_digest=identity_digest)

    async def on_allow(tx: Any, decision_id: str, result: PolicyResult, obligation_ids: tuple[str, ...]) -> None:
        await tx.append([EventDraft(
            event_id="ev:tool.admitted:call-admit", type="tool.admitted",
            payload={"call_id": "call-admit", "admission_id": "adm-admit",
                     "effect_identity_digest": identity_digest, "final_arguments_digest": final_ref.digest,
                     "purpose": "probe", "policy_decision_id": decision_id, "claim_generation": 1,
                     "reused_receipt_id": None},
            branch_id="b1", node_id="n1", visit=1, role="worker", stage="recon", owner_scope="target",
            target_url=TARGET, actor=ACTOR,
        )])

    await committer.commit(task_id=task_id, fence=fence1, hook="tool_final_args", request=request,
                           subject_ref="call-admit", input_digest=digest_json({"admit": 1}),
                           on_allow=on_allow, view=None, actor=ACTOR, target_url=TARGET,
                           events_before_decision=(call_draft, finalized_draft))
    lease2 = await store.acquire_claim(task_id, "runner-b", ttl_seconds=60)
    fence2 = _fence(lease2)
    session = RuntimeNodeSession(store, NeverModel(), NeverToolPort(), NeverContext(), policy)
    report = await session.recover(task_id, fence2)
    assert report.admitted_not_started_calls == ("call-admit",)
    assert report.effect_unknown_calls == () and report.pending_unadmitted_calls == ()
    view = await store.load(task_id)
    assert not any(event.type in ("tool.transport_started", "tool.result") for event in view.history)

    class NoBindBinder:
        async def bind(self, call: ToolCall, ctx: ToolInvocationContext) -> BoundToolCall:
            raise AssertionError("resume_admitted 不得重新 bind/H-TOOL")

    executor = FakeExecutor(result=ToolTransportResult(success=True, content="done", duration_ms=3.0))
    port = GuardedToolPort(store, PolicyCommitter(store, policy, timeout=2.0), [ToolSpec("echo")],
                           binder=NoBindBinder(), executor=executor)
    stale_ctx = ToolInvocationContext(
        task_id=task_id, node_id="n1", branch_id="b1", visit=1, role="worker", stage="recon",
        owner_scope="target", target_url=TARGET, claim_generation=1, fence=fence1,
        request_id="req-admit", assistant_message_id="m-a-admit", turn_id="turn-admit", actor=ACTOR,
    )
    with pytest.raises(StaleClaimError):
        await port.resume_admitted("call-admit", stale_ctx)
    assert executor.calls == []
    ctx2 = ToolInvocationContext(
        task_id=task_id, node_id="n1", branch_id="b1", visit=1, role="worker", stage="recon",
        owner_scope="target", target_url=TARGET, claim_generation=2, fence=fence2,
        request_id="req-admit", assistant_message_id="m-a-admit", turn_id="turn-admit", actor=ACTOR,
    )
    resumed = await port.resume_admitted("call-admit", ctx2)
    assert resumed.state == "native_succeeded" and resumed.success and resumed.admission_id == "adm-admit"
    assert len(executor.calls) == 1 and executor.calls[0][1] == {"a": 1, "b": 2}
    view = await store.load(task_id)
    started = [event for event in view.history if event.type == "tool.transport_started"]
    assert len(started) == 1 and started[0].payload["claim_generation"] == 2
    assert len([event for event in view.history if event.type == "tool.result"]) == 1
    seq_after = view.last_seq
    again = await port.resume_admitted("call-admit", ctx2)
    assert again.receipt_id == resumed.receipt_id and len(executor.calls) == 1
    assert (await store.load(task_id)).last_seq == seq_after


async def test_node_session_full_run_event_order_projection_and_tool_pairing() -> None:
    task_id = "task-session-run"
    store, backend, lease, input_ref = await _setup(task_id)
    fence = _fence(lease)
    policy = ConfigurablePolicy()
    committer = PolicyCommitter(store, policy, timeout=2.0)
    model = FakeModel([
        ModelResponse(content="calling echo", tool_calls=(ModelToolCall(None, "echo", {"text": "hi"}),),
                       finish_reason="tool_calls", usage=_usage()),
        ModelResponse(content="final answer 42", tool_calls=(), finish_reason="stop", usage=_usage()),
    ])
    context = ProjectorContextPort(store)
    binder = FakeBinder([{"text": "hi", "default": 1}])
    executor = FakeExecutor(result=ToolTransportResult(success=True, content="echo: hi", duration_ms=5.0))
    port = GuardedToolPort(store, committer, [ToolSpec("echo", "Echo", {"type": "object"})],
                           binder=binder, executor=executor)
    session = RuntimeNodeSession(store, model, port, context, policy, timeout=2.0)
    node_ref = _node_ref(task_id, input_ref, max_rounds=5)
    outcome = await session.run(node_ref, fence)
    assert outcome.status == "completed" and outcome.model_rounds == 2
    assert outcome.result_ref is not None and outcome.result_digest == outcome.result_ref.digest
    assert await store.get_content(outcome.result_ref) == b"final answer 42"
    assert len(model.calls) == 2 and len(executor.calls) == 1
    view = await store.load(task_id)
    assert [event.type for event in view.history] == [
        "task.created",
        "node.started",
        "policy.decision", "message.instruction", "model.requested",
        "model.responded", "tool.call",
        "tool.finalized", "policy.decision", "tool.admitted", "tool.transport_started",
        "tool.transport_sealed", "tool.result",
        "policy.decision", "model.requested",
        "model.responded",
        "policy.decision", "node.finished",
    ]
    requested1 = view.history[4].payload
    assert requested1["request_id"] and requested1["purpose"] == "node_round"
    assert "m-instr-1" in requested1["message_ids"] and "system" not in requested1["message_ids"]
    assert requested1["system_digest"] == digest_bytes(SYSTEM.encode("utf-8"))
    assert requested1["binding"]["model"] == "fake-model"
    assert requested1["bind_digest"] == digest_json(requested1["binding"])
    responded1 = view.history[5].payload
    assert responded1["role"] == "assistant" and responded1["runtime_reference"] is False
    assert responded1["tool_calls"][0]["call_id"] == "call:" + requested1["request_id"] + ":0"
    assert responded1["usage"]["total_tokens"] == 15
    assert view.history[6].payload["assistant_message_id"] == responded1["message_id"]
    assert view.history[6].commit_id == view.history[5].commit_id
    node_finished = view.history[-1].payload
    assert node_finished["outcome"] == "completed" and node_finished["visit"] == 1
    assert node_finished["result_digest"] == outcome.result_digest
    assert node_finished["obligation_ids"] == []
    # 消息历史只从事件投影重建，角色/标记/配对/顺序一致
    projected = EventMessageProjector(system_prompt=SYSTEM).project(view, node_id="n1", visit=1)
    assert [message.role for message in projected] == ["system", "user", "assistant", "tool", "assistant"]
    system_msg, user_msg, tool_call_msg, tool_msg, final_msg = projected
    assert system_msg.content == SYSTEM
    assert user_msg.message_id == "m-instr-1" and user_msg.is_model_reply is False
    assert tool_call_msg.is_model_reply is True and tool_call_msg.tool_calls[0]["call_id"] == view.history[6].payload["call_id"]
    assert tool_msg.role == "tool" and tool_msg.tool_call_id == view.history[6].payload["call_id"]
    assert tool_msg.native_call_id is None and tool_msg.tool_state == "native_succeeded"
    assert tool_msg.success is True and await store.get_content(tool_msg.content_ref) == b"echo: hi"
    assert final_msg.is_model_reply is True and final_msg.content_ref == outcome.result_ref
    # 第二次模型请求的投影已包含真实 tool 结果配对
    second_messages = model.calls[1].messages
    assert [message.role for message in second_messages] == ["system", "user", "assistant", "tool"]
    assert second_messages[3].tool_call_id == tool_call_msg.tool_calls[0]["call_id"]
    # 公开事件投影来自同一事件日志
    public = EventPublicProjector(page_size=100).project(view, after_cursor=None)
    assert any(item.type == "node.finished" for item in public.items)


async def test_node_session_context_deny_digest_mismatch_and_model_failure_no_fake_reply() -> None:
    # 1) H-CONTEXT deny：不发起模型请求，不落新增可见消息
    task_id = "task-session-ctx-deny"
    store, backend, lease, input_ref = await _setup(task_id)
    policy = ConfigurablePolicy()
    policy.responses["context"] = PolicyResult(Decision.DENY, reason_code="context_denied", message="unsafe")
    model = FakeModel([ModelResponse(content="should not be used")])
    context = ProjectorContextPort(store)
    session = RuntimeNodeSession(store, model, NeverToolPort(), context, policy, timeout=2.0)
    outcome = await session.run(_node_ref(task_id, input_ref), _fence(lease))
    assert outcome.status == "denied" and outcome.reason_code == "context_denied"
    assert model.calls == []
    view = await store.load(task_id)
    assert [event.type for event in view.history] == ["task.created", "node.started", "policy.decision", "node.paused"]
    assert view.history[-2].payload["decision"] == "deny"
    frontier = view.history[-1]
    assert frontier.payload["frontier"] == "context_deny"
    assert frontier.payload["status"] == "denied" and frontier.payload["reason_code"] == "context_denied"
    assert frontier.payload["resume_policy"] == "operator_only"
    assert frontier.commit_id == view.history[-2].commit_id and frontier.payload["decision_id"] == view.history[-2].payload["decision_id"]
    assert not any(event.type in ("message.instruction", "model.requested") for event in view.history)
    before_rerun = len(view.history)
    replay = await session.run(_node_ref(task_id, input_ref), _fence(lease))
    assert replay.status == "denied" and replay.reason_code == "context_denied"
    assert model.calls == []
    assert len((await store.load(task_id)).history) == before_rerun

    # 2) system_digest 不符：在请求/事件前拒绝
    task_digest = "task-session-digest"
    store2, backend2, lease2, input_ref2 = await _setup(task_digest)
    policy2 = ConfigurablePolicy()
    model2 = FakeModel([ModelResponse(content="unused")])
    bad_context = ProjectorContextPort(store2, bad_system_digest=True)
    session2 = RuntimeNodeSession(store2, model2, NeverToolPort(), bad_context, policy2, timeout=2.0)
    with pytest.raises(ContextIntegrityError, match="system_digest"):
        await session2.run(_node_ref(task_digest, input_ref2), _fence(lease2))
    assert model2.calls == [] and policy2.calls == []
    view2 = await store2.load(task_digest)
    assert [event.type for event in view2.history] == ["task.created", "node.started"]

    # 3) 模型失败：落 model.failed + node.paused(frontier) 同事务，不伪造 assistant 消息
    task_fail = "task-session-model-fail"
    store3, backend3, lease3, input_ref3 = await _setup(task_fail)
    policy3 = ConfigurablePolicy()
    model3 = FakeModel([RuntimeError("provider down api_key=sk-SECRETVALUE123")])
    context3 = ProjectorContextPort(store3)
    session3 = RuntimeNodeSession(store3, model3, NeverToolPort(), context3, policy3, timeout=2.0)
    outcome3 = await session3.run(_node_ref(task_fail, input_ref3), _fence(lease3))
    assert outcome3.status == "failed" and outcome3.reason_code == "model_failed"
    view3 = await store3.load(task_fail)
    assert [event.type for event in view3.history] == [
        "task.created", "node.started", "policy.decision", "message.instruction",
        "model.requested", "model.failed", "node.paused",
    ]
    failed_event = view3.history[5]
    failed = failed_event.payload
    assert failed["request_id"] == view3.history[4].payload["request_id"]
    assert failed["error_class"] == "RuntimeError" and failed["attempt"] == 1
    assert failed["retryable"] is False and failed["terminal"] is True
    assert "SECRETVALUE123" not in failed["error_message"]
    frontier_event = view3.history[6]
    assert frontier_event.payload["frontier"] == "model_failed"
    assert frontier_event.payload["status"] == "failed" and frontier_event.payload["reason_code"] == "model_failed"
    assert frontier_event.payload["resume_policy"] == "operator_only"
    assert frontier_event.commit_id == failed_event.commit_id
    assert not any(event.type in ("model.responded", "node.finished") for event in view3.history)
    before_rerun = len(view3.history)
    calls_before = len(model3.calls)
    replay3 = await session3.run(_node_ref(task_fail, input_ref3), _fence(lease3))
    assert replay3.status == "failed" and replay3.reason_code == "model_failed"
    assert len(model3.calls) == calls_before
    assert len((await store3.load(task_fail)).history) == before_rerun
    projected = EventMessageProjector(system_prompt=SYSTEM).project(view3, node_id="n1", visit=1)
    assert [message.role for message in projected] == ["system", "user"]


async def test_node_session_round_budget_ends_after_tool_batch_without_fake_finish() -> None:
    task_id = "task-session-budget"
    store, backend, lease, input_ref = await _setup(task_id)
    fence = _fence(lease)
    policy = ConfigurablePolicy()
    committer = PolicyCommitter(store, policy, timeout=2.0)
    model = FakeModel([
        ModelResponse(content="call tool", tool_calls=(ModelToolCall(None, "echo", {"text": "hi"}),),
                       finish_reason="tool_calls", usage=_usage()),
        ModelResponse(content="must not be requested"),
    ])
    context = ProjectorContextPort(store)
    binder = FakeBinder([{"text": "hi"}])
    executor = FakeExecutor(result=ToolTransportResult(success=True, content="echo: hi"))
    port = GuardedToolPort(store, committer, [ToolSpec("echo")], binder=binder, executor=executor)
    session = RuntimeNodeSession(store, model, port, context, policy, timeout=2.0)
    outcome = await session.run(_node_ref(task_id, input_ref, max_rounds=1), fence)
    assert outcome.status == "limited" and outcome.reason_code == "model_round_budget"
    assert outcome.model_rounds == 1
    assert len(model.calls) == 1 and len(executor.calls) == 1
    view = await store.load(task_id)
    assert len([event for event in view.history if event.type == "tool.result"]) == 1
    limited = next(event for event in view.history if event.type == "node.limited")
    assert limited.payload["used"] == 1 and limited.payload["limit"] == 1
    assert limited.payload["reason_code"] == "model_round_budget"
    assert limited.payload["open_items"] == []
    assert not any(event.type == "node.finished" for event in view.history)
    assert not any(event.type == "model.responded" and event.payload.get("request_id") != view.history[5].payload["request_id"]
                   for event in view.history)


async def test_node_session_tool_deny_continues_with_paired_rejected_tool_message() -> None:
    task_id = "task-session-tool-deny"
    store, backend, lease, input_ref = await _setup(task_id)
    fence = _fence(lease)
    policy = ConfigurablePolicy()
    policy.responses["tool_final_args"] = PolicyResult(Decision.DENY, reason_code="scope_denied",
                                                        message="not allowed")
    committer = PolicyCommitter(store, policy, timeout=2.0)
    model = FakeModel([
        ModelResponse(content="call echo", tool_calls=(ModelToolCall("native-1", "echo", {"text": "hi"}),),
                       finish_reason="tool_calls", usage=_usage()),
        ModelResponse(content="recovered final", tool_calls=(), finish_reason="stop", usage=_usage()),
    ])
    context = ProjectorContextPort(store)
    binder = FakeBinder([{"text": "hi"}])
    executor = FakeExecutor()
    port = GuardedToolPort(store, committer, [ToolSpec("echo")], binder=binder, executor=executor)
    session = RuntimeNodeSession(store, model, port, context, policy, timeout=2.0)
    outcome = await session.run(_node_ref(task_id, input_ref, max_rounds=5), fence)
    assert outcome.status == "completed" and outcome.model_rounds == 2
    assert executor.calls == []
    view = await store.load(task_id)
    assert not any(event.type in ("tool.admitted", "tool.transport_started", "tool.transport_sealed")
                   for event in view.history)
    terminal = next(event for event in view.history if event.type == "tool.result")
    assert terminal.payload["state"] == "pre_transport_rejected"
    assert terminal.payload["failure_provenance"] == "before_admission"
    assert terminal.payload["admission_id"] is None
    projected = EventMessageProjector(system_prompt=SYSTEM).project(view, node_id="n1", visit=1)
    assert [message.role for message in projected] == ["system", "user", "assistant", "tool", "assistant"]
    tool_message = projected[3]
    assert tool_message.tool_call_id == terminal.payload["call_id"]
    assert tool_message.tool_state == "pre_transport_rejected" and tool_message.success is False
    assert tool_message.error_code == "scope_denied"
    assert model.calls[1].messages[3].role == "tool"
    assert model.calls[1].messages[3].tool_state == "pre_transport_rejected"


async def test_node_session_resume_executes_pending_unadmitted_batch_under_new_claim_then_continues() -> None:
    task_id = "task-session-resume-pending"
    store, backend, lease1, input_ref = await _setup(task_id)
    fence1 = _fence(lease1)
    node_ref = _node_ref(task_id, input_ref, max_rounds=5)
    policy = ConfigurablePolicy()
    committer1 = PolicyCommitter(store, policy, timeout=2.0)
    model1 = FakeModel([
        ModelResponse(content="call echo", tool_calls=(ModelToolCall(None, "echo", {"text": "hi"}),),
                       finish_reason="tool_calls", usage=_usage()),
    ])
    crash_tool = CrashToolPort()
    session1 = RuntimeNodeSession(store, model1, crash_tool, ProjectorContextPort(store),
                                  committer1, timeout=2.0)
    with pytest.raises(Crash):
        await session1.run(node_ref, fence1)
    assert crash_tool.invocations == 1
    view = await store.load(task_id)
    assert [event.type for event in view.history] == [
        "task.created", "node.started", "policy.decision", "message.instruction", "model.requested",
        "model.responded", "tool.call",
    ]
    pending_call_id = view.history[6].payload["call_id"]
    assert not any(event.type in ("tool.finalized", "tool.admitted", "tool.transport_started", "tool.result")
                   for event in view.history)

    lease2 = await store.acquire_claim(task_id, "runner-b", ttl_seconds=60)
    fence2 = _fence(lease2)
    with pytest.raises(StaleClaimError):
        await store.begin(task_id, fence1)
    committer2 = PolicyCommitter(store, policy, timeout=2.0)
    model2 = FakeModel([
        ModelResponse(content="final after resume", tool_calls=(), finish_reason="stop", usage=_usage()),
    ])
    binder2 = FakeBinder([{"text": "hi", "default": 1}])
    executor2 = FakeExecutor(result=ToolTransportResult(success=True, content="echo: hi"))
    port2 = GuardedToolPort(store, committer2, [ToolSpec("echo")], binder=binder2, executor=executor2)
    session2 = RuntimeNodeSession(store, model2, port2, ProjectorContextPort(store), committer2, timeout=2.0)
    outcome = await session2.resume(node_ref, fence2)
    assert outcome.status == "completed" and outcome.model_rounds == 2
    assert len(executor2.calls) == 1 and len(model2.calls) == 1
    view = await store.load(task_id)
    types = [event.type for event in view.history]
    assert types == [
        "task.created", "node.started", "policy.decision", "message.instruction", "model.requested",
        "model.responded", "tool.call",
        "tool.finalized", "policy.decision", "tool.admitted", "tool.transport_started",
        "tool.transport_sealed", "tool.result",
        "policy.decision", "model.requested", "model.responded",
        "policy.decision", "node.finished",
    ]
    assert len([event for event in view.history if event.type == "message.instruction"]) == 1
    assert len([event for event in view.history if event.type == "tool.call"]) == 1
    assert len([event for event in view.history if event.type == "tool.result"]) == 1
    started_event = next(event for event in view.history if event.type == "tool.transport_started")
    assert started_event.payload["claim_generation"] == 2
    assert started_event.payload["call_id"] == pending_call_id
    finalized_event = next(event for event in view.history if event.type == "tool.finalized")
    assert finalized_event.payload["call_id"] == pending_call_id
    assert finalized_event.payload["final_arguments_digest"] == digest_bytes(canonical_json_bytes({"text": "hi", "default": 1}))
    assert binder2.calls[0][0].call_id == pending_call_id
    projected = EventMessageProjector(system_prompt=SYSTEM).project(view, node_id="n1", visit=1)
    assert [message.role for message in projected] == ["system", "user", "assistant", "tool", "assistant"]
    assert projected[2].tool_calls[0]["call_id"] == pending_call_id
    assert projected[3].tool_call_id == pending_call_id and projected[3].success is True


async def test_node_session_resume_refuses_pending_batch_when_frontier_not_exact() -> None:
    task_id = "task-session-resume-bad"
    store, backend, lease1, input_ref = await _setup(task_id)
    fence1 = _fence(lease1)
    node_ref = _node_ref(task_id, input_ref, max_rounds=5)
    policy = ConfigurablePolicy()
    committer1 = PolicyCommitter(store, policy, timeout=2.0)
    model1 = FakeModel([
        ModelResponse(content="call echo", tool_calls=(ModelToolCall(None, "echo", {"text": "hi"}),),
                       finish_reason="tool_calls", usage=_usage()),
    ])
    session1 = RuntimeNodeSession(store, model1, CrashToolPort(), ProjectorContextPort(store),
                                  committer1, timeout=2.0)
    with pytest.raises(Crash):
        await session1.run(node_ref, fence1)
    lease2 = await store.acquire_claim(task_id, "runner-b", ttl_seconds=60)
    fence2 = _fence(lease2)
    # 在批次后追加同一 node/visit 的后续事件，破坏精确前沿
    extra = EventDraft(
        event_id="ev:node.limited:extra", type="node.limited",
        payload={"node_id": "n1", "branch_id": "b1", "visit": 1, "reason_code": "manual",
                 "used": 0, "limit": 0, "open_items": []},
        branch_id="b1", node_id="n1", visit=1, role="worker", stage="recon", owner_scope="target",
        target_url=TARGET, actor=ACTOR,
    )
    tx_extra = await store.begin(task_id, fence2)
    await tx_extra.append([extra])
    await tx_extra.commit()
    executor = FakeExecutor()
    port = GuardedToolPort(store, PolicyCommitter(store, policy, timeout=2.0), [ToolSpec("echo")],
                           binder=FakeBinder([{"text": "hi"}]), executor=executor)
    session2 = RuntimeNodeSession(store, FakeModel([ModelResponse(content="unused")]), port,
                                  ProjectorContextPort(store), policy, timeout=2.0)
    with pytest.raises(RecoveryError, match="精确前沿"):
        await session2.resume(node_ref, fence2)
    assert executor.calls == []
    view = await store.load(task_id)
    assert not any(event.type in ("tool.finalized", "tool.admitted", "tool.transport_started", "tool.result")
                   for event in view.history)

