"""统一辅助模型调用 helper：purpose/H-CONTEXT、真实事件/usage、失败字段、幂等与 node_round 隔离。"""
from __future__ import annotations

from typing import Any

import pytest

from agent_core import (
    AuxiliaryModelCaller, CompletionRequest, ContextRequest, ControlRequest, Decision, DispatchRequest,
    EventContract, EventDraft, EventMessageProjector, IdempotencyConflictError, InMemoryTaskStoreBackend,
    ModelCallSite, ModelResponse, ModelToolCall, NextNodeRequest, NodeResultRequest, PolicyCommitter,
    PolicyResult, ProjectedMessage, ToolEffectRequest, ToolSpec, TransactionalTaskStore, WriteFence,
    build_default_event_registry, canonical_json_bytes, content_ref_to_dict, digest_bytes, digest_json,
    content_ref_from_dict,
)

TARGET = "https://example.test/app?q=1#frag"
NODE_SYSTEM = "NODE SYS: only node round"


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


class FakeModel:
    def __init__(self, responses: list[Any]) -> None:
        self.responses = list(responses)
        self.calls: list[Any] = []

    async def complete(self, request: Any) -> Any:
        self.calls.append(request)
        if not self.responses:
            raise AssertionError("FakeModel 没有剩余回复")
        item = self.responses.pop(0)
        if isinstance(item, BaseException):
            raise item
        return item


class RetryableModelError(RuntimeError):
    retryable = True
    terminal = False


class Crash(BaseException):
    pass


def _fence(lease: Any) -> WriteFence:
    return WriteFence(kind="claim", task_id=lease.task_id, generation=lease.generation, claim_token=lease.token)


async def _setup(task_id: str) -> tuple[TransactionalTaskStore, Any, Any, Any]:
    backend = InMemoryTaskStoreBackend()
    registry = build_default_event_registry()
    registry.register(EventContract(name="demo.receipt", required_fields=("tag",)))
    store = TransactionalTaskStore(backend, registry=registry)
    input_ref = await store.put_content(b"aux task input", encoding="utf-8", media_type="text/plain")
    created = EventDraft(
        event_id=f"ev:{task_id}:created", type="task.created",
        payload={"task_id": task_id, "input_ref": content_ref_to_dict(input_ref),
                 "input_digest": input_ref.digest, "initial_stage": "recon",
                 "target_urls": [TARGET], "contract_manifest": {"v": "1"},
                 "plugin_refs": [], "host_plugin_version": "test"},
        actor={"kind": "operator", "id": "test"},
    )
    await store.create_task(task_id, input_ref=input_ref, events=[created])
    lease = await store.acquire_claim(task_id, "runner", ttl_seconds=60)
    return store, backend, lease, input_ref


def _site(task_id: str) -> ModelCallSite:
    return ModelCallSite(
        task_id=task_id, node_id="n1", branch_id="b1", visit=1, role="worker", stage="recon",
        owner_scope="target", target_url=TARGET, actor={"kind": "runtime", "id": "aux-test"},
    )


async def _prepared_messages(store: TransactionalTaskStore) -> tuple[ProjectedMessage, ...]:
    instruction_ref = await store.put_content(b"admission instruction", encoding="utf-8", media_type="text/plain")
    material_ref = await store.put_content(b"observed HTTP body", encoding="utf-8", media_type="text/plain")
    return (
        ProjectedMessage(role="user", message_id="aux-instruction", content_ref=instruction_ref,
                         is_model_reply=False, runtime_reference=False, kind="instruction"),
        ProjectedMessage(role="assistant", message_id="aux-material", content_ref=material_ref,
                         is_model_reply=False, runtime_reference=True, kind="admission_material"),
    )


def _binding() -> dict[str, Any]:
    return {"model": "aux-model", "channel": "test", "tokenizer_digest": "sha256:" + "a" * 64,
            "max_output_tokens": 128}


def _usage() -> dict[str, Any]:
    return {"prompt_tokens": 11, "completion_tokens": 7, "total_tokens": 18, "model": "aux-model"}


async def _append_node_round_request(store: TransactionalTaskStore, lease: Any) -> Any:
    user_ref = await store.put_content(b"node user instruction", encoding="utf-8", media_type="text/plain")
    binding = {"model": "node-model"}
    envelope = {"branch_id": "b1", "node_id": "n1", "visit": 1, "role": "worker", "stage": "recon",
                "owner_scope": "target", "target_url": TARGET}
    tx = await store.begin("task-aux-isolation", _fence(lease))
    await tx.append([
        EventDraft(
            event_id="ev:node:msg:user", type="message.instruction",
            payload={"message_id": "m-node-user", "node_id": "n1", "branch_id": "b1", "visit": 1,
                     "role": "user", "content_ref": content_ref_to_dict(user_ref), "source": "task_input",
                     "source_event_id": None, "request_id": None},
            actor={"kind": "runtime", "id": "test"}, **envelope,
        ),
        EventDraft(
            event_id="ev:node:req", type="model.requested",
            payload={"request_id": "req-node-1", "node_id": "n1", "branch_id": "b1", "visit": 1,
                     "purpose": "node_round", "message_ids": ["m-node-user"],
                     "system_digest": digest_bytes(NODE_SYSTEM.encode("utf-8")),
                     "tool_schema_digest": digest_json([]), "binding": binding,
                     "bind_digest": digest_json(binding), "estimated_input_tokens": None,
                     "max_output_tokens": None},
            actor={"kind": "runtime", "id": "test"}, **envelope,
        ),
    ])
    await tx.commit()
    return user_ref


async def _append_node_round_reply(store: TransactionalTaskStore, lease: Any) -> None:
    reply_ref = await store.put_content(b"node reply", encoding="utf-8", media_type="text/plain")
    envelope = {"branch_id": "b1", "node_id": "n1", "visit": 1, "role": "worker", "stage": "recon",
                "owner_scope": "target", "target_url": TARGET}
    tx = await store.begin("task-aux-isolation", _fence(lease))
    await tx.append([EventDraft(
        event_id="ev:node:resp", type="model.responded",
        payload={"request_id": "req-node-1", "message_id": "m-node-reply", "role": "assistant",
                 "runtime_reference": False, "content_ref": content_ref_to_dict(reply_ref),
                 "tool_calls": [], "finish_reason": "stop",
                 "usage": {"prompt_tokens": 3, "completion_tokens": 2, "total_tokens": 5, "model": "node-model"},
                 "provider_response_id": None},
        actor={"kind": "model", "id": "m-node-reply", "node_id": "n1"}, **envelope,
    )])
    await tx.commit()


async def test_auxiliary_model_call_purpose_h_context_events_usage_and_atomic_outcome() -> None:
    task_id = "task-aux-success"
    store, _backend, lease, _ = await _setup(task_id)
    fence = _fence(lease)
    policy = ConfigurablePolicy()
    committer = PolicyCommitter(store, policy, timeout=2.0)
    response = ModelResponse(
        content="aux reply", tool_calls=(ModelToolCall("native-1", "submit_node_intent", {"stage": "recon"}),),
        finish_reason="tool_calls", usage=_usage(), provider_response_id="prov-1",
    )
    model = FakeModel([response])
    caller = AuxiliaryModelCaller(store, committer, model)
    messages = await _prepared_messages(store)
    tools = (ToolSpec("submit_node_intent", "Submit route intent", {"type": "object", "properties": {}}),)
    binding = _binding()
    receipt_drafts: list[EventDraft] = []

    from agent_core import TaskTransaction

    async def on_outcome(tx: TaskTransaction, outcome: Any) -> None:
        draft = EventDraft(event_id=f"ev:receipt:{outcome.request_id}", type="demo.receipt",
                           payload={"tag": outcome.status}, actor={"kind": "plugin", "id": "demo"})
        receipt_drafts.append(draft)
        await tx.append([draft])

    outcome = await caller.call(
        site=_site(task_id), fence=fence, purpose="admission", request_id="req-aux-1",
        messages=messages, system_prompt="AUX SYS: admission judge", binding=binding, tools=tools,
        reference_kind="admission_material", instruction_source="runtime_instruction",
        estimated_input_tokens=20, max_output_tokens=128, on_outcome=on_outcome,
    )
    assert outcome.ok is True and outcome.status == "completed" and outcome.replayed is False
    assert outcome.raw_text == "aux reply" and outcome.content_ref is not None
    assert await store.get_content(outcome.content_ref) == b"aux reply"
    assert outcome.usage is not None and outcome.usage["total_tokens"] == 18
    assert outcome.response is response and len(model.calls) == 1
    assert [name for name, _ in policy.calls] == ["context"]
    context_call = policy.calls[0][1]
    assert context_call.purpose == "admission" and context_call.request_id == "req-aux-1"
    assert context_call.system_digest == digest_bytes(b"AUX SYS: admission judge")
    assert context_call.message_ids == ("aux-instruction", "aux-material")
    assert len(receipt_drafts) == 1

    view = await store.load(task_id)
    decision_events = [event for event in view.history if event.type == "policy.decision"]
    instruction_events = [event for event in view.history if event.type == "message.instruction"]
    reference_events = [event for event in view.history if event.type == "message.reference"]
    requested = [event for event in view.history if event.type == "model.requested"]
    responded = [event for event in view.history if event.type == "model.responded"]
    tool_calls = [event for event in view.history if event.type == "tool.call"]
    receipts = [event for event in view.history if event.type == "demo.receipt"]
    assert len(decision_events) == 1 and len(instruction_events) == 1 and len(reference_events) == 1
    assert len(requested) == 1 and len(responded) == 1 and len(tool_calls) == 1 and len(receipts) == 1
    decision, instruction, reference = decision_events[0], instruction_events[0], reference_events[0]
    assert decision.payload["hook"] == "context" and decision.payload["decision"] == "allow"
    assert decision.payload["subject_ref"] == "req-aux-1"
    assert decision.payload["decision_id"] == outcome.decision_id
    assert instruction.payload["purpose"] == "admission" and instruction.payload["source"] == "runtime_instruction"
    assert instruction.payload["request_id"] == "req-aux-1"
    assert reference.payload["purpose"] == "admission" and reference.payload["kind"] == "admission_material"
    assert reference.payload["policy_decision_id"] == outcome.decision_id
    assert decision.commit_id == instruction.commit_id == reference.commit_id == requested[0].commit_id
    assert requested[0].commit_id == outcome.request_commit_id
    assert requested[0].payload["purpose"] == "admission"
    assert requested[0].payload["message_ids"] == ["aux-instruction", "aux-material"]
    assert requested[0].payload["system_digest"] == digest_bytes(b"AUX SYS: admission judge")
    assert requested[0].payload["binding"] == binding
    assert requested[0].payload["bind_digest"] == digest_json(binding)
    assert responded[0].payload["request_id"] == "req-aux-1"
    assert responded[0].payload["message_id"] == outcome.message_id
    assert responded[0].payload["usage"]["total_tokens"] == 18
    assert responded[0].payload["provider_response_id"] == "prov-1"
    assert responded[0].payload["tool_calls"][0]["call_id"] == "call:req-aux-1:0"
    assert tool_calls[0].payload["call_id"] == "call:req-aux-1:0"
    assert tool_calls[0].payload["request_id"] == "req-aux-1"
    assert tool_calls[0].payload["assistant_message_id"] == outcome.message_id
    assert tool_calls[0].commit_id == responded[0].commit_id == receipts[0].commit_id == outcome.outcome_commit_id
    raw_ref = tool_calls[0].payload["raw_arguments_ref"]
    assert await store.get_content(content_ref_from_dict(raw_ref)) == canonical_json_bytes({"stage": "recon"})


async def test_event_message_projector_only_projects_node_round_and_ignores_auxiliary_replies_tools_messages() -> None:
    task_id = "task-aux-isolation"
    store, _backend, lease, _ = await _setup(task_id)
    fence = _fence(lease)
    await _append_node_round_request(store, lease)
    policy = ConfigurablePolicy()
    committer = PolicyCommitter(store, policy, timeout=2.0)
    aux_response = ModelResponse(
        content="aux should not pollute node history",
        tool_calls=(ModelToolCall("native-aux", "submit_node_intent", {"stage": "recon"}),),
        finish_reason="tool_calls", usage=_usage(),
    )
    caller = AuxiliaryModelCaller(store, committer, FakeModel([aux_response]))
    messages = await _prepared_messages(store)
    outcome = await caller.call(
        site=_site(task_id), fence=fence, purpose="control", request_id="req-aux-control",
        messages=messages, system_prompt="AUX CONTROL SYS (different from node system)",
        binding=_binding(), tools=(ToolSpec("submit_node_intent"),), reference_kind="orchestration_facts",
    )
    assert outcome.ok is True
    await _append_node_round_reply(store, lease)
    view = await store.load(task_id)
    projector = EventMessageProjector(system_prompt=NODE_SYSTEM)
    projected = projector.project(view, node_id="n1", visit=1)
    assert [message.role for message in projected] == ["system", "user", "assistant"]
    assert [message.message_id for message in projected] == ["system", "m-node-user", "m-node-reply"]
    assert projected[2].is_model_reply is True and projected[2].content_ref is not None
    assert await store.get_content(projected[2].content_ref) == b"node reply"
    # 辅助 purpose 的请求/参考/回复/工具事件都在规范日志中，但不进入节点对话投影
    assert len([e for e in view.history if e.type == "model.requested"]) == 2
    assert len([e for e in view.history if e.type == "model.responded"]) == 2
    assert len([e for e in view.history if e.type == "tool.call"]) == 1
    assert len([e for e in view.history if e.type == "message.reference"]) == 1
    raw = projector.project_raw(view, node_id="n1", visit=1)
    assert [message.message_id for message in raw] == ["system", "m-node-user", "m-node-reply"]
    assert all("aux" not in message.message_id for message in raw)


async def test_auxiliary_model_failure_fields_retry_attempts_idempotent_replay_and_conflict() -> None:
    task_id = "task-aux-retry"
    store, _backend, lease, _ = await _setup(task_id)
    fence = _fence(lease)
    policy = ConfigurablePolicy()
    committer = PolicyCommitter(store, policy, timeout=2.0)
    model = FakeModel([
        RetryableModelError("temporary outage api_key=sk-SECRETVALUE123"),
        ModelResponse(content="ok after retry",
                       tool_calls=(ModelToolCall(None, "submit_node_intent", {"stage": "recon"}),),
                       finish_reason="tool_calls", usage=_usage()),
    ])
    caller = AuxiliaryModelCaller(store, committer, model)
    messages = await _prepared_messages(store)
    binding = _binding()
    kwargs = dict(site=_site(task_id), fence=fence, purpose="admission", request_id="req-retry-1",
                  messages=messages, system_prompt="AUX SYS retry", binding=binding,
                  reference_kind="admission_material")
    first = await caller.call(**kwargs)
    assert first.ok is False and first.status == "failed" and first.failure is not None
    assert first.failure.error_class == "RetryableModelError"
    assert first.failure.retryable is True and first.failure.terminal is False and first.failure.attempt == 1
    assert "SECRETVALUE123" not in first.failure.error_message
    view = await store.load(task_id)
    failed_events = [event for event in view.history if event.type == "model.failed"]
    assert len(failed_events) == 1
    failed_payload = failed_events[0].payload
    assert failed_payload["request_id"] == "req-retry-1"
    assert failed_payload["error_class"] == "RetryableModelError"
    assert failed_payload["retryable"] is True and failed_payload["terminal"] is False
    assert failed_payload["attempt"] == 1 and "SECRETVALUE123" not in failed_payload["error_message"]
    assert not any(event.type == "model.responded" for event in view.history)
    assert len([name for name, _ in policy.calls if name == "context"]) == 1

    second = await caller.call(**kwargs)
    assert second.ok is True and second.status == "completed" and second.replayed is False
    assert second.raw_text == "ok after retry" and len(model.calls) == 2
    # 同 request_id 重试复用已提交 model.requested，不重复 H-CONTEXT
    assert len([name for name, _ in policy.calls if name == "context"]) == 1
    view2 = await store.load(task_id)
    assert len([event for event in view2.history if event.type == "model.requested"]) == 1
    assert len([event for event in view2.history if event.type == "model.failed"]) == 1
    responded = [event for event in view2.history if event.type == "model.responded"]
    assert len(responded) == 1 and responded[0].payload["request_id"] == "req-retry-1"
    assert second.outcome_commit_id == responded[0].commit_id

    # 幂等重放：不再调用模型、不重复追加事件；tool_calls 参数由 ContentRef 精确重建
    last_seq = view2.last_seq
    third = await caller.call(**kwargs)
    assert third.ok is True and third.replayed is True
    assert third.message_id == second.message_id and third.raw_text == second.raw_text
    assert third.response is not None and len(third.response.tool_calls) == 1
    assert third.response.tool_calls[0].name == "submit_node_intent"
    assert third.response.tool_calls[0].arguments == {"stage": "recon"}
    assert len(model.calls) == 2
    assert len([name for name, _ in policy.calls if name == "context"]) == 1
    assert (await store.load(task_id)).last_seq == last_seq

    # 同 request_id 不同上下文/绑定 -> 幂等冲突拒绝，不调用模型
    with pytest.raises(IdempotencyConflictError):
        await caller.call(**{**kwargs, "system_prompt": "DIFFERENT SYSTEM"})
    assert len(model.calls) == 2
    assert (await store.load(task_id)).last_seq == last_seq


async def test_auxiliary_model_context_deny_crash_resume_and_terminal_failure_replay() -> None:
    # 1) H-CONTEXT deny：不发起模型请求、不落消息/model.requested/responded/failed
    task_deny = "task-aux-deny"
    store, _backend, lease, _ = await _setup(task_deny)
    policy = ConfigurablePolicy()
    policy.responses["context"] = PolicyResult(Decision.DENY, reason_code="aux_context_denied", message="no")
    model = FakeModel([ModelResponse(content="unused")])
    caller = AuxiliaryModelCaller(store, PolicyCommitter(store, policy, timeout=2.0), model)
    messages = await _prepared_messages(store)
    denied = await caller.call(site=_site(task_deny), fence=_fence(lease), purpose="summary",
                               request_id="req-deny-1", messages=messages, system_prompt="AUX SYS",
                               binding=_binding())
    assert denied.ok is False and denied.status == "denied"
    assert denied.reason_code == "aux_context_denied" and model.calls == []
    view = await store.load(task_deny)
    assert [event.type for event in view.history] == ["task.created", "policy.decision"]
    assert view.history[-1].payload["decision"] == "deny"

    # 2) requested 先提交后崩溃（BaseException 不被 helper 捕获），再次同 request_id 恢复且不重复 requested/策略
    task_crash = "task-aux-crash"
    store2, _backend2, lease2, _ = await _setup(task_crash)
    fence2 = _fence(lease2)
    policy2 = ConfigurablePolicy()
    model_crash = FakeModel([Crash("simulated process crash after requested")])
    caller2 = AuxiliaryModelCaller(store2, PolicyCommitter(store2, policy2, timeout=2.0), model_crash)
    messages2 = await _prepared_messages(store2)
    with pytest.raises(Crash):
        await caller2.call(site=_site(task_crash), fence=fence2, purpose="summary", request_id="req-crash-1",
                           messages=messages2, system_prompt="AUX SYS crash", binding=_binding())
    view2 = await store2.load(task_crash)
    assert [event.type for event in view2.history] == [
        "task.created", "policy.decision", "message.instruction", "message.reference", "model.requested",
    ]
    assert len([name for name, _ in policy2.calls if name == "context"]) == 1
    model_ok = FakeModel([ModelResponse(content="resumed summary", finish_reason="stop", usage=_usage())])
    caller_resume = AuxiliaryModelCaller(store2, PolicyCommitter(store2, policy2, timeout=2.0), model_ok)
    resumed = await caller_resume.call(site=_site(task_crash), fence=fence2, purpose="summary",
                                       request_id="req-crash-1", messages=messages2,
                                       system_prompt="AUX SYS crash", binding=_binding())
    assert resumed.ok is True and resumed.raw_text == "resumed summary" and resumed.replayed is False
    assert len(model_ok.calls) == 1
    assert len([name for name, _ in policy2.calls if name == "context"]) == 1
    view2_after = await store2.load(task_crash)
    assert len([event for event in view2_after.history if event.type == "model.requested"]) == 1
    assert len([event for event in view2_after.history if event.type == "model.responded"]) == 1
    requested_event = next(event for event in view2_after.history if event.type == "model.requested")
    assert resumed.request_commit_id == requested_event.commit_id
    assert resumed.outcome_commit_id is not None

    # 3) 普通异常 -> 默认 retryable=False terminal=True；重放直接返回终态失败，不再调用模型
    task_fail = "task-aux-terminal-fail"
    store3, _backend3, lease3, _ = await _setup(task_fail)
    policy3 = ConfigurablePolicy()
    model_fail = FakeModel([RuntimeError("provider down")])
    caller3 = AuxiliaryModelCaller(store3, PolicyCommitter(store3, policy3, timeout=2.0), model_fail)
    messages3 = await _prepared_messages(store3)
    failed = await caller3.call(site=_site(task_fail), fence=_fence(lease3), purpose="title",
                                request_id="req-terminal-1", messages=messages3,
                                system_prompt="AUX SYS title", binding=_binding())
    assert failed.ok is False and failed.status == "failed" and failed.failure is not None
    assert failed.failure.retryable is False and failed.failure.terminal is True
    assert failed.failure.error_class == "RuntimeError" and failed.failure.attempt == 1
    model_fail.responses.clear()  # 若重放误调模型会直接失败
    replay_fail = await caller3.call(site=_site(task_fail), fence=_fence(lease3), purpose="title",
                                     request_id="req-terminal-1", messages=messages3,
                                     system_prompt="AUX SYS title", binding=_binding())
    assert replay_fail.ok is False and replay_fail.replayed is True
    assert replay_fail.failure is not None and replay_fail.failure.error_class == "RuntimeError"
    assert len(model_fail.calls) == 1
