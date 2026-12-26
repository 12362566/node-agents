"""上下文压缩通用内核：预算触发、覆盖/保护校验、context.compressed 原子提交与摘要辅助调用。"""
from __future__ import annotations

from dataclasses import replace
from typing import Any

import pytest

from agent_core import (
    AuxiliaryModelCaller, CompressionError, CompressionKernel, CompressionPlan, CompressionWorkflowResult,
    ContextBudget, ContextRequest, Decision, EventDraft, EventMessageProjector, InMemoryTaskStoreBackend,
    ModelResponse, NodeRef, PolicyCommitter, PolicyResult, ProjectedMessage, ToolSpec, TransactionalTaskStore,
    WriteFence, build_default_event_registry, content_ref_from_dict, content_ref_to_dict, derive_task_status,
    digest_bytes, digest_json, make_snapshot,
)

TARGET = "https://example.test/app?q=1#frag"


class AllowPolicy:
    def __init__(self) -> None:
        self.context_decisions: list[str] = ["allow"]
        self.calls: list[tuple[str, Any]] = []

    async def _invoke(self, name: str, request: Any) -> PolicyResult:
        self.calls.append((name, request))
        if name == "context":
            decision = self.context_decisions[min(len([c for c in self.calls if c[0] == "context"]) - 1,
                                                       len(self.context_decisions) - 1)]
            if decision == "deny":
                return PolicyResult(Decision.DENY, reason_code="context_denied", message="denied")
        return PolicyResult(Decision.ALLOW)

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


class ProtectMessages:
    def __init__(self, protected: set[str]) -> None:
        self.protected = protected
        self.calls = 0

    def protected_message_ids(self, request: Any) -> set[str]:
        self.calls += 1
        return set(self.protected)


def _fence(lease: Any) -> WriteFence:
    return WriteFence(kind="claim", task_id=lease.task_id, generation=lease.generation, claim_token=lease.token)


def _node_ref(task_id: str) -> NodeRef:
    return NodeRef(
        task_id=task_id, node_id="n1", branch_id="b1", visit=1, node_type="worker_node",
        role="worker", stage="recon", owner_scope="target", target_url=TARGET,
        subject={"operation": "investigate"}, allowed_tools=("echo",), max_model_rounds=5,
    )


async def _setup(task_id: str) -> tuple[TransactionalTaskStore, Any, Any]:
    backend = InMemoryTaskStoreBackend()
    store = TransactionalTaskStore(backend, registry=build_default_event_registry())
    input_ref = await store.put_content(b"compression task input", encoding="utf-8", media_type="text/plain")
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
    return store, backend, lease


def _envelope() -> dict[str, Any]:
    return {"branch_id": "b1", "node_id": "n1", "visit": 1, "role": "worker", "stage": "recon",
            "owner_scope": "target", "target_url": TARGET}


async def _conversation(store: TransactionalTaskStore, lease: Any) -> dict[str, Any]:
    user_ref = await store.put_content(b"user message one two three four five six seven", encoding="utf-8",
                                       media_type="text/plain")
    ref_protected = await store.put_content(b"protected reference facts", encoding="utf-8",
                                            media_type="text/plain")
    ref_compressible = await store.put_content(b"compressible reference facts", encoding="utf-8",
                                               media_type="text/plain")
    tx = await store.begin(lease.task_id, _fence(lease))
    await tx.append([
        EventDraft(
            event_id="ev:msg:user", type="message.instruction",
            payload={"message_id": "m-user", "node_id": "n1", "branch_id": "b1", "visit": 1,
                     "role": "user", "content_ref": content_ref_to_dict(user_ref), "source": "task_input",
                     "source_event_id": None, "request_id": None},
            actor={"kind": "runtime", "id": "test"}, **_envelope(),
        ),
        EventDraft(
            event_id="ev:msg:ref-protected", type="message.reference",
            payload={"message_id": "m-ref-protected", "node_id": "n1", "branch_id": "b1", "visit": 1,
                     "role": "assistant", "runtime_reference": True, "kind": "input_scope",
                     "content_ref": content_ref_to_dict(ref_protected), "source_refs": [],
                     "policy_decision_id": "dec:ctx"},
            actor={"kind": "runtime", "id": "test"}, **_envelope(),
        ),
        EventDraft(
            event_id="ev:msg:ref-compressible", type="message.reference",
            payload={"message_id": "m-ref-compressible", "node_id": "n1", "branch_id": "b1", "visit": 1,
                     "role": "assistant", "runtime_reference": True, "kind": "input_scope",
                     "content_ref": content_ref_to_dict(ref_compressible), "source_refs": [],
                     "policy_decision_id": "dec:ctx"},
            actor={"kind": "runtime", "id": "test"}, **_envelope(),
        ),
    ])
    await tx.commit()
    return {"user_ref": user_ref, "protected_ref": ref_protected, "compressible_ref": ref_compressible}


def test_context_budget_trigger_reservation_and_validation() -> None:
    budget = ContextBudget(context_window=1000, max_output_tokens=200, safety_margin_tokens=100,
                           trigger_ratio=0.8)
    assert budget.available_input_tokens == 700
    assert budget.trigger_tokens == 560
    assert budget.should_compress(559) is False and budget.should_compress(560) is True
    assert budget.fits(700) is True and budget.fits(701) is False
    reservation = budget.reserve(600)
    assert reservation.within_budget is True and reservation.should_compress is True
    assert reservation.available_input_tokens == 700 and reservation.trigger_tokens == 560
    reservation_out = budget.reserve(720)
    assert reservation_out.within_budget is False and reservation_out.out_of_budget is True
    smaller = budget.reserve(600, max_output_tokens=100)
    assert smaller.max_output_tokens == 100 and smaller.available_input_tokens == 800
    assert smaller.trigger_tokens == 640
    with pytest.raises(CompressionError):
        budget.reserve(600, max_output_tokens=300)
    with pytest.raises(CompressionError):
        ContextBudget(context_window=100, max_output_tokens=60, safety_margin_tokens=40)
    with pytest.raises(CompressionError):
        ContextBudget(context_window=1000, max_output_tokens=200, trigger_ratio=0.0)
    with pytest.raises(CompressionError):
        ContextBudget(context_window=1000, max_output_tokens=200, trigger_ratio=1.5)
    with pytest.raises(CompressionError):
        budget.should_compress(-1)


async def test_compression_plan_validation_and_atomic_policy_commit_with_overlay_preservation() -> None:
    task_id = "task-compress-1"
    store, _backend, lease = await _setup(task_id)
    fence = _fence(lease)
    refs = await _conversation(store, lease)
    summary_ref = await store.put_content(b"summary of covered messages", encoding="utf-8",
                                          media_type="text/plain")
    policy = AllowPolicy()
    committer = PolicyCommitter(store, policy, timeout=2.0)
    protection = ProtectMessages({"m-ref-protected"})
    kernel = CompressionKernel(store, committer=committer, protection=protection,
                               token_counter=lambda text: len(text.split()))
    node_ref = _node_ref(task_id)

    plan = await kernel.build_plan(
        node_ref=node_ref, covered_message_ids=["m-user", "m-ref-compressible"],
        summary_ref=summary_ref, protected_message_ids=[],
    )
    assert isinstance(plan, CompressionPlan)
    assert plan.covered_message_ids == ("m-user", "m-ref-compressible")
    assert plan.preserved_message_ids == ("m-ref-protected",)
    assert plan.covered_digests == (refs["user_ref"].digest, refs["compressible_ref"].digest)
    view = await store.load(task_id)
    source_seqs = [event.seq for event in view.history
                   if event.payload.get("message_id") in ("m-user", "m-ref-compressible")]
    assert plan.seq_from == min(source_seqs) and plan.seq_to == max(source_seqs)
    assert plan.summary_digest == summary_ref.digest
    assert plan.tokens_before > 0 and plan.tokens_after >= 0
    assert protection.calls >= 1

    # 业务保护校验：覆盖受保护消息 / 保留与覆盖重叠 / 未知消息 / 摘要摘要不符都 fail-closed
    with pytest.raises(CompressionError, match="保护"):
        await kernel.build_plan(node_ref=node_ref, covered_message_ids=["m-ref-protected"],
                                summary_ref=summary_ref)
    with pytest.raises(CompressionError, match="冲突"):
        await kernel.build_plan(node_ref=node_ref, covered_message_ids=["m-user"],
                                preserved_message_ids=["m-user"], summary_ref=summary_ref)
    with pytest.raises(CompressionError, match="不存在"):
        await kernel.build_plan(node_ref=node_ref, covered_message_ids=["m-missing"],
                                summary_ref=summary_ref)
    with pytest.raises(CompressionError, match="不能为空"):
        await kernel.build_plan(node_ref=node_ref, covered_message_ids=[], summary_ref=summary_ref)
    with pytest.raises(CompressionError, match="summary_digest"):
        await kernel.build_plan(node_ref=node_ref, covered_message_ids=["m-user"],
                                summary_ref=summary_ref, summary_digest="sha256:" + "0" * 64)

    draft = kernel.build_draft(plan)
    await kernel.validate_draft(draft, view=view, node_ref=node_ref)
    tampered_payload = dict(draft.payload)
    tampered_payload["covered_digests"] = ["sha256:" + "0" * 64]
    tampered = EventDraft(event_id=draft.event_id, type=draft.type, payload=tampered_payload,
                          branch_id=draft.branch_id, node_id=draft.node_id, visit=draft.visit,
                          role=draft.role, stage=draft.stage, owner_scope=draft.owner_scope,
                          target_url=draft.target_url, actor=draft.actor, refs=draft.refs)
    with pytest.raises(CompressionError):
        await kernel.validate_draft(tampered, view=view, node_ref=node_ref)

    committed = await kernel.commit_plan(plan, fence, view=view)
    assert committed.committed is True and committed.policy_decision_id is not None
    assert committed.event_id == draft.event_id and committed.commit_id is not None
    view_after = await store.load(task_id)
    decision_events = [event for event in view_after.history if event.type == "policy.decision"]
    compressed_events = [event for event in view_after.history if event.type == "context.compressed"]
    assert len(decision_events) == 1 and len(compressed_events) == 1
    decision, compressed = decision_events[0], compressed_events[0]
    assert decision.payload["hook"] == "context" and decision.payload["decision"] == "allow"
    assert decision.payload["subject_ref"] == plan.compression_id
    assert decision.payload["decision_id"] == committed.policy_decision_id
    assert decision.commit_id == compressed.commit_id == committed.commit_id
    assert compressed.payload["compression_id"] == plan.compression_id
    assert compressed.payload["covered_message_ids"] == ["m-user", "m-ref-compressible"]
    assert compressed.payload["preserved_message_ids"] == ["m-ref-protected"]
    assert compressed.payload["policy_decision_id"] == committed.policy_decision_id
    assert compressed.payload["summary_digest"] == summary_ref.digest
    assert compressed.payload["covered_seq_range"] == {"from": plan.seq_from, "to": plan.seq_to}
    assert compressed.payload["tokens_before"] == plan.tokens_before
    assert compressed.payload["tokens_after"] == plan.tokens_after
    assert protection.calls >= 2  # build_plan 与 commit validate 都调用保护

    projector = EventMessageProjector()
    effective = projector.project(view_after, node_id="n1", visit=1)
    assert [message.message_id for message in effective] == ["compressed:" + plan.compression_id, "m-ref-protected"]
    assert effective[0].compression_overlay is True and effective[0].runtime_reference is True
    assert effective[0].kind == "history_summary" and effective[0].content_ref == summary_ref
    raw = projector.project_raw(view_after, node_id="n1", visit=1)
    assert [message.message_id for message in raw] == ["m-user", "m-ref-protected", "m-ref-compressible"]
    assert await store.get_content(effective[0].content_ref) == b"summary of covered messages"
    assert await store.get_content(refs["user_ref"]) == b"user message one two three four five six seven"


async def test_compression_policy_deny_direct_draft_commit_and_crash_safe_summarize() -> None:
    # 1) 策略 deny：不落 context.compressed，只落 policy.decision deny
    task_deny = "task-compress-deny"
    store, _backend, lease = await _setup(task_deny)
    refs = await _conversation(store, lease)
    summary_ref = await store.put_content(b"denied summary", encoding="utf-8", media_type="text/plain")
    policy = AllowPolicy()
    policy.context_decisions = ["deny"]
    committer = PolicyCommitter(store, policy, timeout=2.0)
    kernel = CompressionKernel(store, committer=committer)
    plan = await kernel.build_plan(node_ref=_node_ref(task_deny), covered_message_ids=["m-user", "m-ref-compressible"],
                                   summary_ref=summary_ref)
    denied = await kernel.commit_plan(plan, _fence(lease))
    assert denied.committed is False and denied.reason_code == "context_denied"
    view = await store.load(task_deny)
    assert not any(event.type == "context.compressed" for event in view.history)
    assert any(event.type == "policy.decision" and event.payload["decision"] == "deny"
               for event in view.history)

    # 2) 无 committer：直接原子提交 context.compressed 草稿（policy_decision_id=None）
    task_direct = "task-compress-direct"
    store2, _backend2, lease2 = await _setup(task_direct)
    await _conversation(store2, lease2)
    summary2 = await store2.put_content(b"direct summary", encoding="utf-8", media_type="text/plain")
    kernel2 = CompressionKernel(store2)
    plan2 = await kernel2.build_plan(node_ref=_node_ref(task_direct), covered_message_ids=["m-user"],
                                      summary_ref=summary2)
    draft2 = kernel2.build_draft(plan2)
    direct = await kernel2.commit_draft(draft2, _fence(lease2), node_ref=_node_ref(task_direct))
    assert direct.committed is True and direct.policy_decision_id is None
    view2 = await store2.load(task_direct)
    compressed2 = [event for event in view2.history if event.type == "context.compressed"]
    assert len(compressed2) == 1 and compressed2[0].payload["policy_decision_id"] is None
    assert compressed2[0].commit_id == direct.commit_id
    # 非法草稿在提交前 fail-closed，不落事件
    bad = EventDraft(event_id="ev:bad-compressed", type="context.compressed",
                     payload={**dict(draft2.payload), "compression_id": "bad", "covered_digests": ["sha256:" + "1" * 64]},
                     branch_id=draft2.branch_id, node_id=draft2.node_id, visit=draft2.visit,
                     role=draft2.role, stage=draft2.stage, owner_scope=draft2.owner_scope,
                     target_url=draft2.target_url, actor=draft2.actor)
    before_last = view2.last_seq
    with pytest.raises(CompressionError):
        await kernel2.commit_draft(bad, _fence(lease2), view=view2, node_ref=_node_ref(task_direct))
    assert (await store2.load(task_direct)).last_seq == before_last

    # 3) summarize_and_commit：摘要辅助调用 purpose=summary 不污染节点对话，摘要去空白后写 blob 并原子压缩
    task_sum = "task-compress-summary"
    store3, _backend3, lease3 = await _setup(task_sum)
    await _conversation(store3, lease3)
    policy3 = AllowPolicy()
    committer3 = PolicyCommitter(store3, policy3, timeout=2.0)
    protection3 = ProtectMessages({"m-ref-protected"})
    kernel3 = CompressionKernel(store3, committer=committer3, protection=protection3,
                                token_counter=lambda text: len(text.split()))
    model = FakeModel([ModelResponse(content="  trimmed summary text  ", finish_reason="stop",
                                     usage={"prompt_tokens": 5, "completion_tokens": 3, "total_tokens": 8,
                                            "model": "aux-model"})])
    caller = AuxiliaryModelCaller(store3, committer3, model)
    input_ref = await store3.put_content(b"summary input material", encoding="utf-8", media_type="text/plain")
    summary_messages = (ProjectedMessage(role="user", message_id="summary-input", content_ref=input_ref,
                                         is_model_reply=False, runtime_reference=False, kind="instruction"),)
    binding = {"model": "aux-model", "channel": "test", "tokenizer_digest": "sha256:" + "b" * 64}
    workflow = await kernel3.summarize_and_commit(
        caller=caller, fence=_fence(lease3), node_ref=_node_ref(task_sum), request_id="req-summary-1",
        covered_message_ids=["m-user", "m-ref-compressible"],
        summary_system_prompt="AUG SUMMARY TASK SYS", summary_messages=summary_messages,
        binding=binding, purpose="summary", method="summary",
    )
    assert isinstance(workflow, CompressionWorkflowResult)
    assert workflow.summary.ok is True and workflow.summary.purpose == "summary"
    assert workflow.plan is not None and workflow.commit is not None and workflow.commit.committed is True
    assert len(model.calls) == 1 and model.calls[0].purpose == "summary"
    assert workflow.plan.preserved_message_ids == ("m-ref-protected",)
    summary_ref_written = workflow.plan.summary_ref
    assert await store3.get_content(summary_ref_written) == b"trimmed summary text"
    context_calls = [request for name, request in policy3.calls if name == "context"]
    assert len(context_calls) == 2
    assert context_calls[0].purpose == "summary" and context_calls[0].request_id == "req-summary-1"
    assert context_calls[1].purpose == "compression" and context_calls[1].request_id == workflow.plan.compression_id
    assert context_calls[1].facts["operation"] == "context.compression"
    view3 = await store3.load(task_sum)
    assert any(event.type == "model.requested" and event.payload["purpose"] == "summary"
               for event in view3.history)
    assert any(event.type == "model.responded" and event.payload["request_id"] == "req-summary-1"
               for event in view3.history)
    assert len([event for event in view3.history if event.type == "context.compressed"]) == 1
    projector = EventMessageProjector()
    effective = projector.project(view3, node_id="n1", visit=1)
    assert [message.message_id for message in effective] == [
        "compressed:" + workflow.plan.compression_id, "m-ref-protected",
    ]
    raw = projector.project_raw(view3, node_id="n1", visit=1)
    assert [message.message_id for message in raw] == ["m-user", "m-ref-protected", "m-ref-compressible"]

    # 4) 摘要模型失败：不产生压缩事件/计划，model.failed 留证，无伪造 summary
    task_fail = "task-compress-summary-fail"
    store4, _backend4, lease4 = await _setup(task_fail)
    await _conversation(store4, lease4)
    policy4 = AllowPolicy()
    committer4 = PolicyCommitter(store4, policy4, timeout=2.0)
    kernel4 = CompressionKernel(store4, committer=committer4)
    caller4 = AuxiliaryModelCaller(store4, committer4, FakeModel([RuntimeError("summary provider down")]))
    input_ref4 = await store4.put_content(b"summary input 2", encoding="utf-8", media_type="text/plain")
    failed = await kernel4.summarize_and_commit(
        caller=caller4, fence=_fence(lease4), node_ref=_node_ref(task_fail), request_id="req-summary-fail",
        covered_message_ids=["m-user", "m-ref-compressible"],
        summary_system_prompt="AUG SUMMARY TASK SYS",
        summary_messages=(ProjectedMessage(role="user", message_id="sum-input-2", content_ref=input_ref4),),
        binding=binding, purpose="summary", method="summary",
    )
    assert failed.summary.ok is False and failed.plan is None and failed.commit is None
    view4 = await store4.load(task_fail)
    assert len([event for event in view4.history if event.type == "model.failed"]) == 1
    assert not any(event.type == "context.compressed" for event in view4.history)
    assert not any(event.type == "model.responded" for event in view4.history)

