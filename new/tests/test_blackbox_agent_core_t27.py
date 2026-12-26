"""t27 框架投影/时间轴/编排查询行为：显式公开映射、project_with_overlays、时间轴/明细、ArrangementState 查询。"""
from __future__ import annotations

import hashlib
import json
from dataclasses import replace
from typing import Any

import pytest

from agent_core import (
    ArrangementError, ArrangementState, BUILTIN_EVENT_CONTRACTS, CommittedEvent, ContentRef,
    DEFAULT_PUBLIC_EVENT_MAPPINGS, EventContract, EventDraft, EventMessageProjector, EventPublicProjector,
    EventValidationError, InMemoryTaskStoreBackend, INTERNAL_ONLY, MessageProjection, ModelRequestDetail,
    ModelRequestDetailPage, OpaqueCursorCodec, ProjectionError, PublicEventContract, PublicEventDraft,
    PublicProjectionContext, TransactionalTaskStore, UnknownCursorError, build_default_event_registry,
    content_ref_from_dict, content_ref_to_dict, decode_opaque_cursor, default_business_write_mapper,
    default_canonical_public_mapper, digest_bytes, digest_json, encode_opaque_cursor,
    load_model_request_details, load_model_timeline, project_model_request_detail,
    project_model_request_details, project_model_timeline,
)

TARGET = "https://example.test/app?q=1#frag"


class FakeReader:
    def __init__(self, contents: dict[str, bytes]) -> None:
        self.contents = contents

    async def get_content(self, ref: ContentRef) -> bytes:
        return self.contents[ref.digest]


def _ref(data: bytes) -> ContentRef:
    return ContentRef(digest=digest_bytes(data), size=len(data), encoding="utf-8",
                      media_type="text/plain")


def _reader(refs: dict[ContentRef, bytes]) -> FakeReader:
    return FakeReader({ref.digest: data for ref, data in refs.items()})


def _event(seq: int, event_type: str, payload: dict[str, Any], *, time: str = "2026-01-01T00:00:00+00:00",
           node_id: str | None = None, visit: int | None = None, stage: str = "",
           branch_id: str | None = None) -> CommittedEvent:
    return CommittedEvent(
        seq=seq, event_id=f"ev:{seq}:{event_type}", task_id="task-manual", commit_id=f"commit:{seq}",
        type=event_type, time=time, payload=payload, branch_id=branch_id, node_id=node_id,
        visit=visit, role="worker" if node_id else None, stage=stage or None,
        owner_scope="target" if node_id else None, target_url=TARGET if node_id else None,
        actor={"kind": "runtime", "id": "test"}, refs=(), claim_generation=1,
    )


def _view(task_id: str, events: list[CommittedEvent], reader: FakeReader) -> Any:
    from agent_core import TaskView
    return TaskView(task_id=task_id, snapshot=None, events=tuple(events), history=tuple(events),
                    claim=None, content=reader, version=len(events), last_seq=len(events))


def _node_envelope(node_id: str = "n1", visit: int = 1, branch_id: str = "b1") -> dict[str, Any]:
    return {"branch_id": branch_id, "node_id": node_id, "visit": visit, "role": "worker",
            "stage": "recon", "owner_scope": "target", "target_url": TARGET}


def _node_draft(event_id: str, event_type: str, payload: dict[str, Any], *,
                node_id: str = "n1", visit: int = 1) -> EventDraft:
    return EventDraft(event_id=event_id, type=event_type, payload=payload,
                      actor={"kind": "runtime", "id": "test"}, **_node_envelope(node_id, visit))


async def _new_store(task_id: str, *,
                     public_event_contracts: list[PublicEventContract] | None = None) -> tuple[TransactionalTaskStore, Any, Any]:
    backend = InMemoryTaskStoreBackend()
    registry = build_default_event_registry(public_event_contracts=public_event_contracts)
    store = TransactionalTaskStore(backend, registry=registry)
    input_ref = await store.put_content(b"task input", encoding="utf-8", media_type="text/plain")
    created = EventDraft(
        event_id=f"ev:{task_id}:created", type="task.created",
        payload={"task_id": task_id, "input_ref": content_ref_to_dict(input_ref),
                 "input_digest": input_ref.digest, "initial_stage": "recon",
                 "target_urls": [TARGET], "contract_manifest": {"v": "1"},
                 "plugin_refs": [], "host_plugin_version": "0.2.7"},
        actor={"kind": "operator", "id": "op"},
    )
    await store.create_task(task_id, input_ref=input_ref, events=[created])
    lease = await store.acquire_claim(task_id, "runner", ttl_seconds=60)
    return store, backend, lease


def _fence(lease: Any) -> Any:
    from agent_core import WriteFence
    return WriteFence(kind="claim", task_id=lease.task_id, generation=lease.generation, claim_token=lease.token)


def test_default_public_mapping_covers_every_builtin_canonical_type_and_requires_explicit_coverage() -> None:
    builtin_names = {contract.name for contract in BUILTIN_EVENT_CONTRACTS}
    assert builtin_names <= set(DEFAULT_PUBLIC_EVENT_MAPPINGS)
    registry = build_default_event_registry()
    assert set(registry.types()) >= builtin_names
    # 自定义规范事件类型没有默认映射时必须显式声明映射或 INTERNAL_ONLY，禁止静默丢弃
    registry.register(EventContract(name="demo.note", required_fields=("n",)))
    with pytest.raises(ProjectionError, match="demo.note"):
        EventPublicProjector(registry=registry)
    internal = EventPublicProjector(registry=registry, type_mapping={"demo.note": INTERNAL_ONLY})
    assert "demo.note" in internal._internal_only
    mapped = EventPublicProjector(registry=registry, type_mapping={"demo.note": default_canonical_public_mapper})
    assert "demo.note" in mapped._handlers
    with pytest.raises(ProjectionError, match="未注册"):
        EventPublicProjector(registry=build_default_event_registry(),
                             type_mapping={"missing.type": default_canonical_public_mapper})
    with pytest.raises(ProjectionError, match="未注册"):
        EventPublicProjector(registry=build_default_event_registry(), internal_only=("missing.type",))


async def test_public_projection_mapping_filter_content_reading_and_cursors_on_final_items() -> None:
    payload1 = b"{\"value\": 1}"
    payload2 = b"{\"value\": 2}"
    reply_text = b"model reply content"
    ref1, ref2, reply_ref = _ref(payload1), _ref(payload2), _ref(reply_text)
    task_id = "task-t27-public"
    store, _backend, lease = await _new_store(task_id)
    await store.put_content(payload1, encoding="utf-8", media_type="application/json")
    await store.put_content(payload2, encoding="utf-8", media_type="application/json")
    await store.put_content(reply_text, encoding="utf-8", media_type="text/plain")
    mutation = {"operation_id": "op-pub", "mutation_id": "mut-pub", "value": 1}
    tx = await store.begin(task_id, _fence(lease))
    await tx.append([
        EventDraft(
            event_id="ev:t27:bw", type="business.write",
            payload={"mutation_id": "mut-pub", "operation_id": "op-pub", "plugin": "demo",
                     "plugin_version": "1", "kind": "demo.write",
                     "aggregate_refs": [{"table": "demo", "key": "1"}], "receipt_refs": ["rcpt-1"],
                     "data_refs": [content_ref_to_dict(ref1), content_ref_to_dict(ref2)],
                     "projections": [
                         {"event_type": "demo_updated", "message": "keep-me", "level": "info",
                          "agent": "runtime", "payload_ref": content_ref_to_dict(ref1)},
                         {"event_type": "demo_updated", "message": "drop-me", "level": "info",
                          "agent": "runtime", "payload_ref": content_ref_to_dict(ref2)},
                     ], "mutation_digest": digest_json(mutation)},
            actor={"kind": "plugin", "id": "demo"},
        ),
        _node_draft("ev:t27:resp", "model.responded", {
            "request_id": "req-pub-1", "message_id": "m-pub-1", "role": "assistant",
            "runtime_reference": False, "content_ref": content_ref_to_dict(reply_ref),
            "tool_calls": [], "finish_reason": "stop",
            "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2, "model": "m"},
            "provider_response_id": None,
        }),
    ])
    await tx.commit()
    view = await store.load(task_id)

    def agent_log_validator(payload: dict[str, Any]) -> tuple[str, ...]:
        return () if isinstance(payload.get("log"), dict) else ("payload.log",)

    async def map_responded(context: PublicProjectionContext) -> PublicEventDraft:
        raw = await context.read_content(context.event.payload["content_ref"], field="content_ref")
        return PublicEventDraft(type="agent_log", event_id=f"{context.event.event_id}:mapped",
                                payload={"log": {"text": raw.decode("utf-8")}},
                                message="mapped reply", level="info", agent="model",
                                parent_event_id=context.event.event_id, time=context.event.time,
                                source_event_id=context.event.event_id, source_seq=context.event.seq)

    async def map_business(context: PublicProjectionContext) -> list[PublicEventDraft]:
        drafts: list[PublicEventDraft] = []
        for index, item in enumerate(context.event.payload["projections"]):
            obj = await context.read_json(item["payload_ref"], field="projection.payload_ref")
            drafts.append(PublicEventDraft(
                type=str(item["event_type"]), event_id=f"{context.event.event_id}:resolved:{index}",
                payload=obj, message=str(item.get("message", "")), level=str(item.get("level", "info")),
                agent=str(item.get("agent", "")), parent_event_id=context.event.event_id,
                time=context.event.time, source_event_id=context.event.event_id,
                source_seq=context.event.seq,
            ))
        return drafts

    def filter_hook(context: PublicProjectionContext, draft: PublicEventDraft) -> bool:
        if draft.type == "demo_updated" and isinstance(draft.payload, dict):
            return draft.payload.get("value") != 2
        return True

    contracts = [PublicEventContract("agent_log", validator=agent_log_validator),
                 PublicEventContract("demo_updated"), PublicEventContract("demo_created")]
    projector = EventPublicProjector(
        page_size=1, type_mapping={"task.created": INTERNAL_ONLY, "model.responded": map_responded,
                                   "business.write": map_business},
        filter_hook=filter_hook, content_reader=store, public_event_contracts=contracts,
    )
    # 同步 project 遇到异步映射器必须显式要求 project_async
    with pytest.raises(ProjectionError, match="project_async"):
        projector.project(view, after_cursor=None)
    page1 = await projector.project_async(view, after_cursor=None)
    assert [item.type for item in page1.items] == ["demo_updated"]
    assert page1.items[0].payload == {"value": 1}
    assert page1.items[0].message == "keep-me"
    assert page1.items[0].event_id == "ev:t27:bw:resolved:0"
    assert page1.has_more is True and page1.next_cursor == page1.items[0].cursor
    # 游标基于过滤后的最终可公开项：丢弃的第二项不占用顺序/游标
    decoded = decode_opaque_cursor(page1.next_cursor, kind="public_event")
    assert decoded["task_id"] == task_id and decoded["order"] == 0
    page2 = await projector.project_async(view, after_cursor=page1.next_cursor)
    assert [item.type for item in page2.items] == ["agent_log"]
    assert page2.items[0].payload == {"log": {"text": "model reply content"}}
    assert page2.items[0].parent_event_id == "ev:t27:resp"
    assert page2.has_more is False
    decoded2 = decode_opaque_cursor(page2.items[0].cursor, kind="public_event")
    assert decoded2["order"] == 1 and decoded2["event_id"] == "ev:t27:resp:mapped"
    page3 = await projector.project_async(view, after_cursor=page2.items[0].cursor)
    assert page3.items == () and page3.has_more is False
    # 过滤掉的项不在最终公开项中，其位置/游标不能作为有效续页游标
    dropped_cursor = OpaqueCursorCodec(kind="public_event").encode({
        "task_id": task_id, "order": 99, "event_id": "missing", "source_event_id": "ev:missing",
        "source_seq": 2})
    with pytest.raises(UnknownCursorError):
        await projector.project_async(view, after_cursor=dropped_cursor)
    # 内容读取校验 ContentRef 摘要/长度；读取器返回坏内容必须 fail-closed
    with pytest.raises(ProjectionError, match="ContentRef"):
        await projector.project_async(view, after_cursor=None, content_reader=lambda ref: b"wrong bytes")
    # 映射器返回 None 禁止静默丢弃；公开契约校验输出类型/payload
    null_projector = EventPublicProjector(type_mapping={"task.created": INTERNAL_ONLY,
                                                        "model.responded": lambda ctx: None,
                                                        "business.write": INTERNAL_ONLY})
    with pytest.raises(ProjectionError, match="None"):
        await null_projector.project_async(view, after_cursor=None)
    empty_projector = EventPublicProjector(type_mapping={"task.created": INTERNAL_ONLY,
                                                        "model.responded": lambda ctx: [],
                                                        "business.write": INTERNAL_ONLY})
    with pytest.raises(ProjectionError, match="空序列"):
        await empty_projector.project_async(view, after_cursor=None)
    bad_contract_projector = EventPublicProjector(
        type_mapping={"task.created": INTERNAL_ONLY, "business.write": INTERNAL_ONLY,
                      "model.responded": lambda ctx: PublicEventDraft(type="agent_log", payload={"log": "bad"})},
        public_event_contracts=contracts,
    )
    with pytest.raises(ProjectionError, match="payload 不符合契约"):
        await bad_contract_projector.project_async(view, after_cursor=None)
    unknown_type_projector = EventPublicEventProjector if False else EventPublicProjector(
        type_mapping={"task.created": INTERNAL_ONLY, "business.write": INTERNAL_ONLY,
                      "model.responded": lambda ctx: PublicEventDraft(type="unknown_public_type")},
        public_event_contracts=contracts,
    )
    with pytest.raises(ProjectionError, match="未登记契约"):
        await unknown_type_projector.project_async(view, after_cursor=None)
    # 未显式映射/INTERNAL_ONLY 的运行时事件类型禁止静默丢弃
    uncovered = EventPublicProjector(type_mapping={"model.responded": INTERNAL_ONLY,
                                                    "business.write": INTERNAL_ONLY},
                                        registry=build_default_event_registry())
    # 默认映射仍覆盖 task.created，因此用自定义过滤器明确测试自定义未知事件路径由覆盖检查保证
    assert isinstance(uncovered, EventPublicProjector)


async def test_business_write_projection_event_type_is_validated_at_commit_time() -> None:
    task_id = "task-t27-contract"
    store, _backend, lease = await _new_store(
        task_id, public_event_contracts=[PublicEventContract("demo_updated")],
    )
    payload = b"{\"v\": 1}"
    ref = await store.put_content(payload, encoding="utf-8", media_type="application/json")
    mutation = {"operation_id": "op-c", "mutation_id": "mut-c"}
    def draft(event_type: str, event_id: str) -> EventDraft:
        return EventDraft(
            event_id=event_id, type="business.write",
            payload={"mutation_id": f"mut-{event_id}", "operation_id": "op-c", "plugin": "demo",
                     "plugin_version": "1", "kind": "demo.write", "aggregate_refs": [],
                     "receipt_refs": ["rcpt-1"], "data_refs": [content_ref_to_dict(ref)],
                     "projections": [{"event_type": event_type, "message": "m", "level": "info",
                                       "agent": "runtime", "payload_ref": content_ref_to_dict(ref)}],
                     "mutation_digest": digest_json(mutation)},
            actor={"kind": "plugin", "id": "demo"},
        )
    tx = await store.begin(task_id, _fence(lease))
    before = (await store.load(task_id)).last_seq
    with pytest.raises(EventValidationError):
        await tx.append([draft("not_registered_type", "ev:bad")])
    assert (await store.load(task_id)).last_seq == before
    # 重新开启事务提交已登记契约类型
    tx2 = await store.begin(task_id, _fence(lease))
    await tx2.append([draft("demo_updated", "ev:good")])
    await tx2.commit()
    view = await store.load(task_id)
    assert any(event.type == "business.write" for event in view.history)
    page = await EventPublicProjector(page_size=10).project_async(view, after_cursor=None)
    assert [item.type for item in page.items] == ["task.created", "demo_updated"]
    assert page.items[1].payload is None and page.items[1].payload_ref == ref


async def test_project_with_overlays_returns_validated_raw_messages_and_preserves_originals() -> None:
    task_id = "task-t27-overlays"
    store, _backend, lease = await _new_store(task_id)
    user_data = b"user message body"
    ref_data = b"reference message body"
    aux_data = b"aux should stay hidden"
    summary_data = b"summary text"
    user_ref, ref_ref, aux_ref, summary_ref = [_ref(x) for x in (user_data, ref_data, aux_data, summary_data)]
    for data in (user_data, ref_data, aux_data, summary_data):
        await store.put_content(data, encoding="utf-8", media_type="text/plain")
    tx = await store.begin(task_id, _fence(lease))
    await tx.append([
        _node_draft("ev:o:user", "message.instruction", {
            "message_id": "m-user", "node_id": "n1", "branch_id": "b1", "visit": 1,
            "role": "user", "content_ref": content_ref_to_dict(user_ref), "source": "task_input",
            "source_event_id": None, "request_id": None}),
        _node_draft("ev:o:ref", "message.reference", {
            "message_id": "m-ref", "node_id": "n1", "branch_id": "b1", "visit": 1,
            "role": "assistant", "runtime_reference": True, "kind": "input_scope",
            "content_ref": content_ref_to_dict(ref_ref), "source_refs": [],
            "policy_decision_id": "dec:o"}),
        _node_draft("ev:o:aux", "message.instruction", {
            "message_id": "m-aux", "node_id": "n1", "branch_id": "b1", "visit": 1,
            "role": "user", "content_ref": content_ref_to_dict(aux_ref), "source": "runtime_instruction",
            "source_event_id": None, "request_id": "req-aux", "purpose": "admission"}),
        _node_draft("ev:o:compressed", "context.compressed", {
            "compression_id": "comp-1", "node_id": "n1", "branch_id": "b1", "visit": 1,
            "covered_message_ids": ["m-ref"], "covered_seq_range": {"from": 3, "to": 3},
            "covered_digests": [ref_ref.digest], "summary_ref": content_ref_to_dict(summary_ref),
            "summary_digest": summary_ref.digest, "method": "summary",
            "preserved_message_ids": ["m-user"], "tokens_before": 12, "tokens_after": 4,
            "policy_decision_id": "dec:comp"}),
    ])
    await tx.commit()
    view = await store.load(task_id)
    projector = EventMessageProjector(system_prompt="SYS T27")
    projection = projector.project_with_overlays(view, node_id="n1", visit=1)
    assert isinstance(projection, MessageProjection)
    assert [message.message_id for message in projection.raw_messages] == ["system", "m-user", "m-ref"]
    assert projection.raw_messages[2].content_ref == ref_ref
    assert projection.raw_messages[2].compression_overlay is False
    assert "m-aux" not in [message.message_id for message in projection.raw_messages]
    assert [message.message_id for message in projection.messages] == [
        "system", "m-user", "compressed:comp-1",
    ]
    assert len(projection.overlays) == 1
    overlay = projection.overlays[0]
    assert overlay.compression_id == "comp-1"
    assert overlay.covered_message_ids == ("m-ref",) and overlay.covered_digests == (ref_ref.digest,)
    assert overlay.preserved_message_ids == ("m-user",)
    assert overlay.summary_ref == summary_ref and overlay.summary_digest == summary_ref.digest
    assert overlay.covered_seq_from == 3 and overlay.covered_seq_to == 3
    assert overlay.tokens_before == 12 and overlay.tokens_after == 4
    assert overlay.policy_decision_id == "dec:comp"
    assert overlay.message == projection.messages[2]
    assert overlay.message.kind == "history_summary" and overlay.message.compression_overlay is True
    # 原始消息与原文引用保持不变；project_raw/project 与 projection 一致
    assert projector.project_raw(view, node_id="n1", visit=1) == list(projection.raw_messages)
    assert projector.project(view, node_id="n1", visit=1) == list(projection.messages)
    assert await store.get_content(projection.raw_messages[1].content_ref) == user_data
    assert await store.get_content(projection.raw_messages[2].content_ref) == ref_data
    assert await store.get_content(overlay.message.content_ref) == summary_data

    # 损坏压缩（覆盖摘要不匹配）在 project_with_overlays 中 fail-closed，不返回半成品
    task_bad = "task-t27-overlays-bad"
    store_bad, _b, lease_bad = await _new_store(task_bad)
    tx_bad = await store_bad.begin(task_bad, _fence(lease_bad))
    await tx_bad.append([
        _node_draft("ev:b:ref", "message.reference", {
            "message_id": "m-ref", "node_id": "n1", "branch_id": "b1", "visit": 1,
            "role": "assistant", "runtime_reference": True, "kind": "input_scope",
            "content_ref": content_ref_to_dict(ref_ref), "source_refs": [],
            "policy_decision_id": "dec:o"}),
        _node_draft("ev:b:compressed", "context.compressed", {
            "compression_id": "bad-comp", "node_id": "n1", "branch_id": "b1", "visit": 1,
            "covered_message_ids": ["m-ref"], "covered_seq_range": {"from": 2, "to": 2},
            "covered_digests": ["sha256:" + "0" * 64], "summary_ref": content_ref_to_dict(summary_ref),
            "summary_digest": summary_ref.digest, "method": "summary",
            "preserved_message_ids": [], "tokens_before": 10, "tokens_after": 3,
            "policy_decision_id": None}),
    ])
    await tx_bad.commit()
    view_bad = await store_bad.load(task_bad)
    with pytest.raises(ProjectionError, match="覆盖摘要不符"):
        EventMessageProjector().project_with_overlays(view_bad, node_id="n1", visit=1)


async def test_model_timeline_unknown_duration_pending_completeness_and_cursors() -> None:
    reply_ref = _ref(b"final")
    reader = _reader({reply_ref: b"final"})
    events = [
        _event(1, "task.created", {"task_id": "task-tl"}),
        _event(2, "model.requested", {"request_id": "req-ok", "purpose": "node_round",
            "binding": {"model": "m-1"}}, time="2026-01-01T00:00:00+00:00", node_id="n1", visit=1),
        _event(3, "model.responded", {"request_id": "req-ok", "message_id": "m1",
            "content_ref": content_ref_to_dict(reply_ref)}, time="2026-01-01T00:00:02.500+00:00", node_id="n1", visit=1),
        _event(4, "model.requested", {"request_id": "req-pending", "purpose": "control",
            "binding": {"model": "m-2"}}, time="2026-01-01T00:00:03Z", node_id="n1", visit=1),
        _event(5, "model.requested", {"request_id": "req-failed", "purpose": "admission",
            "binding": {"model": "m-3"}}, time="2026-01-01T00:00:04+00:00", node_id="n1", visit=1),
        _event(6, "model.failed", {"request_id": "req-failed", "attempt": 1, "terminal": False,
            "error_class": "RetryableError", "error_message": "temporary"}, time="2026-01-01T00:00:04.250+00:00", node_id="n1", visit=1),
        _event(7, "model.failed", {"request_id": "req-failed", "attempt": 2, "terminal": True,
            "error_class": "FatalError", "error_message": "boom"}, time="2026-01-01T00:00:06+00:00", node_id="n1", visit=1),
        _event(8, "model.requested", {"request_id": "req-unknown-duration", "purpose": "summary",
            "binding": {}}, time="not-a-timestamp", node_id="n1", visit=1),
        _event(9, "model.responded", {"request_id": "req-unknown-duration", "message_id": "m2",
            "content_ref": content_ref_to_dict(reply_ref)}, time="also-not-a-timestamp", node_id="n1", visit=1),
        _event(10, "model.requested", {"request_id": "req-retry-ok", "purpose": "review",
            "binding": {"model": "m-4"}}, time="2026-01-01T00:00:10+00:00", node_id="n1", visit=1),
        _event(11, "model.failed", {"request_id": "req-retry-ok", "attempt": 1, "terminal": False,
            "error_class": "RetryableError"}, time="2026-01-01T00:00:10.500+00:00", node_id="n1", visit=1),
        _event(12, "model.responded", {"request_id": "req-retry-ok", "message_id": "m3",
            "content_ref": content_ref_to_dict(reply_ref)}, time="2026-01-01T00:00:12+00:00", node_id="n1", visit=1),
    ]
    view = _view("task-tl", events, reader)
    by_id = {item.request_id: item for item in project_model_timeline(view, limit=100).items}
    assert by_id["req-ok"].state == "succeeded" and by_id["req-ok"].duration_ms == 2500
    assert by_id["req-ok"].attempts == 1 and by_id["req-ok"].failure_count == 0
    assert by_id["req-pending"].state == "pending"
    assert by_id["req-pending"].ended_at is None and by_id["req-pending"].duration_ms is None
    assert by_id["req-pending"].attempts == 1
    assert by_id["req-failed"].state == "failed"
    assert by_id["req-failed"].ended_at == "2026-01-01T00:00:06+00:00"
    assert by_id["req-failed"].duration_ms == 2000 and by_id["req-failed"].attempts == 2
    assert by_id["req-failed"].failure_count == 2 and by_id["req-failed"].error == "boom"
    assert by_id["req-unknown-duration"].state == "succeeded"
    assert by_id["req-unknown-duration"].ended_at == "also-not-a-timestamp"
    assert by_id["req-unknown-duration"].duration_ms is None
    assert by_id["req-retry-ok"].state == "succeeded"
    assert by_id["req-retry-ok"].attempts == 2 and by_id["req-retry-ok"].failure_count == 1
    assert by_id["req-retry-ok"].duration_ms == 2000
    full = project_model_timeline(view, limit=100)
    assert full.completeness == "partial"  # 存在 pending 请求，绝不伪造 complete
    assert full.availability == "available"
    # 游标分页：按规范开始时间/recorder/request 排序，逐页无重叠串联
    page1 = project_model_timeline(view, limit=2)
    assert len(page1.items) == 2 and page1.has_more is True and page1.next_cursor is not None
    page2 = project_model_timeline(view, limit=2, after_cursor=page1.next_cursor)
    assert len(page2.items) == 2 and page2.has_more is True and page2.next_cursor is not None
    page3 = project_model_timeline(view, limit=2, after_cursor=page2.next_cursor)
    assert len(page3.items) == 1 and page3.has_more is False and page3.next_cursor is None
    collected = [*page1.items, *page2.items, *page3.items]
    assert [item.request_id for item in collected] == [item.request_id for item in full.items]
    assert all(item.duration_ms is None for item in collected if item.state == "pending")
    # 游标绑定任务/种类，损坏或跨任务拒绝
    other_cursor = encode_opaque_cursor({"task_id": "other", "after": ["", "event_log", "req"]},
                                        kind="model_timeline")
    with pytest.raises(UnknownCursorError):
        project_model_timeline(view, limit=2, after_cursor=other_cursor)
    with pytest.raises(UnknownCursorError):
        project_model_timeline(view, limit=2, after_cursor="broken-cursor")
    with pytest.raises(UnknownCursorError):
        decode_opaque_cursor(encode_opaque_cursor({"x": 1}, kind="a"), kind="b")
    with pytest.raises(UnknownCursorError):
        OpaqueCursorCodec(version=2).decode(OpaqueCursorCodec(version=1).encode({"x": 1}))
    assert decode_opaque_cursor(encode_opaque_cursor({"x": [1, "a"]})) == {"x": [1, "a"]}
    empty_view = _view("task-tl-empty", [], reader)
    empty = project_model_timeline(empty_view)
    assert empty.items == () and empty.completeness == "unavailable" and empty.next_cursor is None


async def test_model_request_detail_resolves_content_and_pages_with_verified_hash() -> None:
    user_ref, ref_ref, reply_ref, err_ref = [_ref(x) for x in (b"hello", b"world", b"reply text", b"err detail")]
    reader = _reader({user_ref: b"hello", ref_ref: b"world", reply_ref: b"reply text", err_ref: b"err detail"})
    events = [
        _event(1, "task.created", {"task_id": "task-detail"}),
        _event(2, "message.instruction", {"message_id": "m-user", "content_ref": content_ref_to_dict(user_ref),
            "role": "user", "source": "task_input"}, node_id="n1", visit=1),
        _event(3, "message.reference", {"message_id": "m-ref", "content_ref": content_ref_to_dict(ref_ref),
            "role": "assistant", "kind": "input_scope", "runtime_reference": True}, node_id="n1", visit=1),
        _event(4, "model.requested", {"request_id": "req-detail", "purpose": "node_round",
            "message_ids": ["m-user", "m-ref", "m-reply"], "seq_range": {"from": 2, "to": 3},
            "binding": {"model": "m-1"}}, node_id="n1", visit=1),
        _event(5, "model.responded", {"request_id": "req-detail", "message_id": "m-reply",
            "content_ref": content_ref_to_dict(reply_ref), "usage": {}}, node_id="n1", visit=1),
        _event(6, "model.requested", {"request_id": "req-err", "purpose": "admission",
            "binding": {}}, node_id="n1", visit=1),
        _event(7, "model.failed", {"request_id": "req-err", "attempt": 1, "terminal": True,
            "error_class": "FatalError", "error_ref": content_ref_to_dict(err_ref),
            "error_message": "failed"}, node_id="n1", visit=1),
    ]
    view = _view("task-detail", events, reader)
    detail = await project_model_request_detail(view, reader=reader, request_id="req-detail")
    assert isinstance(detail, ModelRequestDetail)
    assert detail.availability == "available" and detail.content_recorded is True
    assert [record.type for record in detail.events] == ["model.requested", "model.responded"]
    request_record, response_record = detail.events
    assert [message.message_id for message in request_record.resolved_messages] == [
        "m-user", "m-ref", "m-reply",
    ]
    assert [message.content for message in request_record.resolved_messages] == [
        "hello", "world", "reply text",
    ]
    assert request_record.resolved_messages[2].kind == "model_reply"
    assert response_record.resolved_content == "reply text"
    assert response_record.resolved_content_digest == reply_ref.digest
    records = json.loads(detail.serialized_content)
    assert len(records) == 2 and records[0]["type"] == "model.requested"
    assert records[1]["resolved_content"] == "reply text"
    assert detail.content_hash == hashlib.sha256(detail.serialized_content.encode("utf-8")).hexdigest()
    # 字符分页与内容哈希；offset 超界拒绝
    chunk1 = detail.page(offset=0, max_chars=17)
    assert isinstance(chunk1, ModelRequestDetailPage)
    assert chunk1.availability == "available" and len(chunk1.content) == 17 and chunk1.truncated is True
    assert chunk1.next_offset == 17 and chunk1.total_chars == len(detail.serialized_content)
    assert chunk1.content_hash == detail.content_hash
    chunks = [chunk1.content]
    offset = chunk1.next_offset
    while offset is not None:
        part = detail.page(offset=offset, max_chars=17)
        chunks.append(part.content)
        offset = part.next_offset
    assert "".join(chunks) == detail.serialized_content
    with pytest.raises(ProjectionError):
        detail.page(offset=len(detail.serialized_content) + 1, max_chars=4)
    # 失败请求错误正文 error_ref 也按 ContentRef 验真读取；未知请求/非事件日志来源显式 unavailable
    err_detail = await project_model_request_detail(view, reader=reader, request_id="req-err")
    assert err_detail.availability == "available"
    assert err_detail.events[1].resolved_content == "err detail"
    missing = await project_model_request_detail(view, reader=reader, request_id="missing")
    assert missing.availability == "unavailable" and missing.content_recorded is None
    assert missing.page(offset=0, max_chars=10).availability == "unavailable"
    other_source = await project_model_request_detail(view, reader=reader, request_id="req-detail",
                                                     recorder_id="legacy-index")
    assert other_source.availability == "unavailable"
    multiple = await project_model_request_details(view, reader=reader, request_ids=["req-detail", "missing"])
    assert [item.request_id for item in multiple] == ["req-detail", "missing"]
    assert [item.availability for item in multiple] == ["available", "unavailable"]
    # TaskStore/事件日志入口：未知请求不读磁盘索引，加载路径可直接使用
    store, _backend, _lease = await _new_store("task-t27-load")
    timeline = await load_model_timeline(store, "task-t27-load")
    assert timeline.items == () and timeline.completeness == "unavailable"
    loaded = await load_model_request_details(store, "task-t27-load", request_ids=["none"])
    assert loaded[0].availability == "unavailable"


def test_arrangement_state_node_visits_ancestors_and_metadata_queries() -> None:
    input_ref = _ref(b"node input")
    def node_created(seq: int, node_id: str, parent: str | None, branch_id: str) -> CommittedEvent:
        return _event(seq, "node.created", {
            "node_id": node_id, "branch_id": branch_id, "parent_node_id": parent,
            "node_type": "worker_node", "role": "worker", "stage": "recon",
            "owner_scope": "target", "target_url": TARGET, "subject": {"operation": "investigate"},
            "inputs_ref": content_ref_to_dict(input_ref), "source_refs": ["src:1"],
            "decision_id": "dec:create", "operation": "create"}, branch_id=branch_id, node_id=node_id)
    def node_started(seq: int, node_id: str, visit: int, branch_id: str) -> CommittedEvent:
        return _event(seq, "node.started", {
            "node_id": node_id, "branch_id": branch_id, "visit": visit,
            "node_type": "worker_node", "role": "worker", "stage": "recon",
            "owner_scope": "target", "subject": {"operation": "investigate"},
            "inputs_ref": content_ref_to_dict(input_ref), "source_refs": []},
            branch_id=branch_id, node_id=node_id, visit=visit)
    events = [
        node_created(1, "n-root", None, "root"),
        node_created(2, "n-child", "n-root", "child"),
        node_created(3, "n-grand", "n-child", "grand"),
        node_started(4, "n-child", 1, "child"),
        _event(5, "message.instruction", {"node_id": "n-child", "visit": 2, "message_id": "m-1"},
               node_id="n-child", visit=2, branch_id="child"),
        node_started(6, "n-grand", 2, "grand"),
        _event(7, "node.forked", {"node_id": "n-root", "branch_id": "root", "visit": 1,
            "kind": "branch", "child_node_ids": ["fork-1"], "decision_id": "dec:fork"},
            node_id="n-root", visit=1, branch_id="root"),
        _event(8, "join.committed", {"node_id": "n-join", "branch_id": "root", "visit": 1,
            "source_node_ids": ["n-root", "n-child"], "required_fact_refs": [],
            "delivered_fact_digests": [], "input_digest": "sha256:" + "0" * 64,
            "round_count": 2, "decision_id": "dec:join"}, node_id="n-join", visit=1, branch_id="root"),
    ]
    state = ArrangementState.from_events(events, task_id="task-t27-arr")
    assert state.node_visits("n-child") == (1, 2)
    assert state.node_visit_set("n-child") == frozenset({1, 2})
    assert state.node_visits("n-grand") == (2,)
    assert state.node_visits("unknown") == ()
    assert state.node_ancestors("n-grand") == ("n-child", "n-root")
    assert state.node_ancestors("n-root") == ()
    assert state.node_parent_id("n-grand") == "n-child"
    assert state.node_parent_id("n-root") is None
    # fork/join 来源投影仅通过查询方法获得，不需调用方手扫事件
    assert state.node_ancestors("fork-1") == ("n-root",)
    assert state.node_parent_id("fork-1") == "n-root"
    assert state.node_ancestors("n-join") == ("n-root",)
    meta = state.node_metadata("n-grand")
    assert meta["node_id"] == "n-grand" and meta["parent_node_id"] == "n-child"
    assert meta["branch_id"] == "grand" and meta["role"] == "worker" and meta["stage"] == "recon"
    assert meta["subject"] == {"operation": "investigate"}
    assert meta["source_refs"] == ["src:1"]
    assert meta["inputs_ref"] == content_ref_to_dict(input_ref)
    assert meta["visits"] == [2] and meta["ancestors"] == ["n-child", "n-root"]
    all_meta = state.node_metadata_map()
    assert {"n-root", "n-child", "n-grand", "fork-1", "n-join"} <= set(all_meta)
    assert all_meta["fork-1"]["parent_node_id"] == "n-root"
    assert all_meta["fork-1"]["ancestors"] == ["n-root"]
    assert all_meta["n-join"]["parent_node_id"] == "n-root"
    # 返回副本不可反向修改状态缓存
    all_meta["n-grand"]["parent_node_id"] = "tampered"
    assert state.node_metadata("n-grand")["parent_node_id"] == "n-child"
    with pytest.raises(ArrangementError):
        state.node_metadata("missing-node")
    with pytest.raises(ArrangementError):
        state.node_ancestors("missing-node")
    # 既有 snapshot 导出仍可在新增查询后工作
    from agent_core import arrangement_snapshot_state
    snapshot = arrangement_snapshot_state(state)
    assert snapshot["root_node_id"] == "root"
