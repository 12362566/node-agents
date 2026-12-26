"""事件投影：模型消息重建、压缩 overlay 保留原文与公开事件游标分页。"""
from __future__ import annotations

import json
from typing import Any

import pytest

from agent_core import (
    EventContract, EventDraft, EventMessageProjector, EventPublicProjector, InMemoryTaskStoreBackend,
    ProjectionError, TransactionalTaskStore, UnknownCursorError, build_default_event_registry,
    content_ref_to_dict, default_canonical_public_mapper, digest_bytes, digest_json, make_snapshot, utc_now_iso,
)

TARGET = "https://example.test/app?x=1#frag"
SYSTEM = "SYSTEM RULES: stay authorized"


def _node_draft(event_id: str, event_type: str, payload: dict[str, Any], *, node_id: str = "n1",
                visit: int = 1, branch_id: str = "b1", role: str = "worker", stage: str = "recon",
                actor: dict[str, Any] | None = None) -> EventDraft:
    return EventDraft(
        event_id=event_id, type=event_type, payload=payload, branch_id=branch_id, node_id=node_id,
        visit=visit, role=role, stage=stage, owner_scope="target", target_url=TARGET,
        actor=actor or {"kind": "runtime", "id": "node-session"}, refs=(),
    )


def _claim_fence(lease: Any) -> Any:
    from agent_core import WriteFence
    return WriteFence(kind="claim", task_id=lease.task_id, generation=lease.generation, claim_token=lease.token)


async def _new_store(task_id: str, *, custom: bool = False) -> tuple[TransactionalTaskStore, Any, Any]:
    backend = InMemoryTaskStoreBackend()
    registry = build_default_event_registry()
    if custom:
        registry.register(EventContract(name="demo.note", required_fields=("n",)))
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
    return store, backend, lease


async def test_message_projection_compression_overlay_and_snapshot_boundary() -> None:
    store, backend, lease = await _new_store("task-proj")
    user_ref = await store.put_content(b"check the target", encoding="utf-8", media_type="text/plain; charset=utf-8")
    ref_text_ref = await store.put_content(b"reference text body", encoding="utf-8", media_type="text/plain; charset=utf-8")
    assistant_ref = await store.put_content(b"calling echo", encoding="utf-8", media_type="text/plain; charset=utf-8")
    args_ref = await store.put_content(b"{\"x\":1}", encoding="utf-8", media_type="application/json")
    tool_ref = await store.put_content(b"echo: ok", encoding="utf-8", media_type="text/plain; charset=utf-8")
    summary_ref = await store.put_content(b"summary of reference", encoding="utf-8", media_type="text/plain; charset=utf-8")
    sys_digest = digest_bytes(SYSTEM.encode("utf-8"))
    binding = {"model": "fake", "channel": "test", "tokenizer_digest": "sha256:" + "b" * 64,
               "max_output_tokens": 128}
    payload_ref = await store.put_content(b"{\"value\":42}", encoding="utf-8", media_type="application/json")

    tx = await store.begin("task-proj", _claim_fence(lease))
    await tx.append([
        _node_draft("ev-node-started", "node.started", {
            "node_id": "n1", "branch_id": "b1", "visit": 1, "node_type": "worker_node", "role": "worker",
            "stage": "recon", "owner_scope": "target", "subject": {"operation": "investigate"},
            "inputs_ref": content_ref_to_dict(user_ref), "source_refs": [],
        }),
        _node_draft("ev-msg-user", "message.instruction", {
            "message_id": "m-user-1", "node_id": "n1", "branch_id": "b1", "visit": 1, "role": "user",
            "content_ref": content_ref_to_dict(user_ref), "source": "task_input", "source_event_id": None,
            "request_id": None,
        }),
        _node_draft("ev-msg-ref", "message.reference", {
            "message_id": "m-ref-1", "node_id": "n1", "branch_id": "b1", "visit": 1, "role": "assistant",
            "runtime_reference": True, "kind": "input_scope", "content_ref": content_ref_to_dict(ref_text_ref),
            "source_refs": [], "policy_decision_id": "dec:ctx-1",
        }),
        _node_draft("ev-model-req", "model.requested", {
            "request_id": "req-1", "node_id": "n1", "branch_id": "b1", "visit": 1, "purpose": "node_round",
            "message_ids": ["m-user-1", "m-ref-1"], "system_digest": sys_digest,
            "tool_schema_digest": "sha256:" + "c" * 64, "binding": binding, "bind_digest": digest_json(binding),
            "estimated_input_tokens": 32, "max_output_tokens": 128,
        }),
        _node_draft("ev-model-resp", "model.responded", {
            "request_id": "req-1", "message_id": "m-assistant-1", "role": "assistant",
            "runtime_reference": False, "content_ref": content_ref_to_dict(assistant_ref),
            "tool_calls": [{"call_id": "call-1", "native_call_id": "native-1", "name": "echo",
                             "arguments_ref": content_ref_to_dict(args_ref), "arguments_digest": args_ref.digest}],
            "finish_reason": "tool_calls",
            "usage": {"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15, "model": "fake"},
            "provider_response_id": None,
        }),
        _node_draft("ev-tool-call", "tool.call", {
            "call_id": "call-1", "native_call_id": "native-1", "node_id": "n1", "branch_id": "b1",
            "visit": 1, "turn_id": "turn-1", "request_id": "req-1", "assistant_message_id": "m-assistant-1",
            "tool_name": "echo", "raw_arguments_ref": content_ref_to_dict(args_ref),
            "raw_arguments_digest": args_ref.digest,
        }),
        _node_draft("ev-tool-result", "tool.result", {
            "call_id": "call-1", "tool_name": "echo", "receipt_id": "receipt-1", "admission_id": "adm-1",
            "effect_identity_digest": "sha256:" + "d" * 64, "state": "native_succeeded", "terminal": True,
            "success": True, "model_message_ref": content_ref_to_dict(tool_ref), "artifact_ref": None,
            "exec_handle_ref": None,
            "error_code": "", "error_message": "", "failure_provenance": "after_transport",
            "duration_ms": 1.5, "receipt_digest": "sha256:" + "e" * 64,
        }),
        _node_draft("ev-compress-1", "context.compressed", {
            "compression_id": "comp-1", "node_id": "n1", "branch_id": "b1", "visit": 1,
            "covered_message_ids": ["m-ref-1"], "covered_seq_range": {"from": 4, "to": 4},
            "covered_digests": [ref_text_ref.digest], "summary_ref": content_ref_to_dict(summary_ref),
            "summary_digest": summary_ref.digest, "method": "summary", "preserved_message_ids": ["m-user-1"],
            "tokens_before": 64, "tokens_after": 24, "policy_decision_id": None,
        }),
    ])
    last_seq = 9
    snap = make_snapshot(task_id="task-proj", snapshot_seq=last_seq, version=2, status="running",
                         state={"cursor": {"last_seq": last_seq}, "nodes": {"n1": {"state": "running", "visit": 1}},
                                "input": content_ref_to_dict(user_ref)})
    await tx.put_snapshot(snap)
    await tx.commit()

    view = await store.load("task-proj")
    assert view.snapshot is not None and view.snapshot.snapshot_seq == last_seq and view.events == ()
    assert len(view.history) == last_seq
    serialized_snapshot = json.dumps(dict(view.snapshot.state), ensure_ascii=False)
    assert "reference text body" not in serialized_snapshot and "SYSTEM RULES" not in serialized_snapshot
    assert "check the target" not in serialized_snapshot

    projector = EventMessageProjector(system_prompt=SYSTEM)
    raw = projector.project_raw(view, node_id="n1", visit=1)
    assert [message.role for message in raw] == ["system", "user", "assistant", "assistant", "tool"]
    assert [message.message_id for message in raw] == ["system", "m-user-1", "m-ref-1", "m-assistant-1", "tool-result:call-1"]
    system_msg, user_msg, ref_msg, assistant_msg, tool_msg = raw
    assert system_msg.content == SYSTEM and system_msg.content_ref is not None
    assert system_msg.content_ref.digest == sys_digest
    assert user_msg.is_model_reply is False and user_msg.runtime_reference is False
    assert ref_msg.runtime_reference is True and ref_msg.is_model_reply is False and ref_msg.kind == "input_scope"
    assert assistant_msg.is_model_reply is True and assistant_msg.runtime_reference is False
    assert assistant_msg.tool_calls[0]["call_id"] == "call-1"
    assert tool_msg.tool_call_id == "call-1" and tool_msg.native_call_id == "native-1"
    assert tool_msg.tool_state == "native_succeeded" and tool_msg.success is True
    assert tool_msg.receipt_id == "receipt-1"

    effective = projector.project(view, node_id="n1", visit=1)
    assert [message.role for message in effective] == ["system", "user", "assistant", "assistant", "tool"]
    overlay = effective[2]
    assert overlay.compression_overlay is True and overlay.runtime_reference is True
    assert overlay.is_model_reply is False and overlay.kind == "history_summary"
    assert overlay.content_ref == summary_ref and overlay.message_id == "compressed:comp-1"
    assert "m-ref-1" not in [message.message_id for message in effective]
    assert "m-ref-1" in [message.message_id for message in raw]  # 旧消息与原文仍保留
    # 原文 ContentRef 仍可从不可变 blob 校验读回
    assert await view.content.get_content(ref_msg.content_ref) == b"reference text body"
    assert await view.content.get_content(summary_ref) == b"summary of reference"
    assert await view.content.get_content(tool_msg.content_ref) == b"echo: ok"

    wrong_system = EventMessageProjector(system_prompt="WRONG SYSTEM")
    with pytest.raises(ProjectionError, match="system_digest"):
        wrong_system.project(view, node_id="n1", visit=1)


async def test_projection_rejects_unpaired_tool_result_and_missing_tool_event() -> None:
    store, backend, lease = await _new_store("task-bad")
    tool_ref = await store.put_content(b"ghost result", encoding="utf-8", media_type="text/plain")
    tx = await store.begin("task-bad", _claim_fence(lease))
    await tx.append([_node_draft("ev-ghost-result", "tool.result", {
        "call_id": "call-ghost", "tool_name": "echo", "receipt_id": "receipt-g", "admission_id": None,
        "effect_identity_digest": "sha256:" + "d" * 64, "state": "native_failed", "terminal": True,
        "success": False, "model_message_ref": content_ref_to_dict(tool_ref), "artifact_ref": None,
        "exec_handle_ref": None,
        "error_code": "boom", "error_message": "failed", "failure_provenance": "after_transport",
        "duration_ms": None, "receipt_digest": "sha256:" + "e" * 64,
    })])
    await tx.commit()
    view = await store.load("task-bad")
    with pytest.raises(ProjectionError, match="tool.call"):
        EventMessageProjector(system_prompt=SYSTEM).project_raw(view, node_id="n1", visit=1)


async def test_public_projection_atomic_visibility_cursor_order_and_idempotent_payload() -> None:
    store, backend, lease = await _new_store("task-public", custom=True)
    payload1 = await store.put_content(b"{\"value\":1}", encoding="utf-8", media_type="application/json")
    payload2 = await store.put_content(b"{\"value\":2}", encoding="utf-8", media_type="application/json")
    mutation = {"operation_id": "op-pub", "mutation_id": "mut-pub", "value": 1}
    tx = await store.begin("task-public", _claim_fence(lease))
    receipt = await tx.plugin_write("demo", mutation)
    await tx.append([EventDraft(
        event_id="ev-bw-1", type="business.write", payload={
            "mutation_id": "mut-pub", "operation_id": "op-pub", "plugin": "demo", "plugin_version": "1",
            "kind": "demo.write", "aggregate_refs": [{"table": "demo_items", "key": "1"}],
            "receipt_refs": [str(receipt["receipt_id"])], "data_refs": [content_ref_to_dict(payload1)],
            "projections": [
                {"event_type": "demo_updated", "payload_ref": content_ref_to_dict(payload1), "level": "info",
                 "message": "one", "agent": "runtime"},
                {"event_type": "demo_created", "payload_ref": content_ref_to_dict(payload2), "level": "info",
                 "message": "two", "agent": "runtime"},
            ],
            "mutation_digest": digest_json(mutation),
        }, actor={"kind": "plugin", "id": "demo"},
    )])
    await tx.append([EventDraft(event_id="ev-note-1", type="demo.note", payload={"n": 9},
                                actor={"kind": "runtime", "id": "runtime"})])
    # 提交前不可见：load 仍是旧前沿
    before = await store.load("task-public")
    assert before.last_seq == 1
    await tx.commit()
    view = await store.load("task-public")
    assert view.last_seq == 3 and len(view.history) == 3
    business_events = [event for event in view.history if event.type == "business.write"]
    assert len(business_events) == 1
    # 重复 mutation 不新增业务写/事件
    tx2 = await store.begin("task-public", _claim_fence(lease))
    receipt2 = await tx2.plugin_write("demo", mutation)
    assert receipt2["receipt_id"] == receipt["receipt_id"]
    dup_event = EventDraft(
        event_id="ev-bw-1", type="business.write", payload=business_events[0].payload,
        actor={"kind": "plugin", "id": "demo"},
    )
    replay = (await tx2.append([dup_event]))[0]
    assert replay.seq == business_events[0].seq
    await tx2.commit()
    assert (await store.load("task-public")).last_seq == 3

    projector = EventPublicProjector(page_size=2, registry=store.registry,
                                     type_mapping={"demo.note": default_canonical_public_mapper})
    page1 = projector.project(view, after_cursor=None)
    assert [item.type for item in page1.items] == ["task.created", "demo_updated"]
    assert page1.has_more is True and page1.next_cursor == page1.items[-1].cursor
    page2 = projector.project(view, after_cursor=page1.next_cursor)
    assert [item.type for item in page2.items] == ["demo_created", "demo.note"]
    assert page2.has_more is False and page2.next_cursor == page2.items[-1].cursor
    page3 = projector.project(view, after_cursor=page2.next_cursor)
    assert page3.items == () and page3.has_more is False and page3.next_cursor == page2.next_cursor
    all_items = list(page1.items) + list(page2.items)
    assert len({item.cursor for item in all_items}) == 4
    assert [item.source_seq for item in all_items] == [1, 2, 2, 3]
    updated = all_items[1]
    assert updated.parent_event_id == business_events[0].event_id
    assert updated.event_id == f"{business_events[0].event_id}:p:0"
    assert updated.payload is None and updated.payload_ref is not None
    assert await view.content.get_content(updated.payload_ref) == b"{\"value\":1}"
    assert await view.content.get_content(all_items[2].payload_ref) == b"{\"value\":2}"
    assert all_items[3].payload == {"n": 9}
    with pytest.raises(UnknownCursorError):
        projector.project(view, after_cursor="not-a-cursor")
    with pytest.raises(UnknownCursorError):
        projector.project(view, after_cursor="eyJ2IjoxLCJzIjo5OSwiaSI6MH0")
