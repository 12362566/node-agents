"""事件化 TaskStore：原子提交、领取代次 fencing、快照边界与恢复校验。"""
from __future__ import annotations

from dataclasses import replace
from typing import Any

import pytest

from agent_core import (
    ContentIntegrityError,
    ContentRef,
    EventContract,
    EventDraft,
    EventRegistry,
    EventValidationError,
    IdempotencyConflictError,
    InMemoryTaskStoreBackend,
    NotificationBus,
    SeqConflictError,
    SnapshotValidationError,
    StaleClaimError,
    TaskSnapshot,
    TransactionalTaskStore,
    VersionConflictError,
    WriteFence,
    build_default_event_registry,
    content_ref_to_dict,
    digest_bytes,
    digest_json,
    make_snapshot,
)

ACTOR = {"kind": "runtime", "id": "runtime-test"}


def _draft(event_id: str, event_type: str, payload: dict[str, Any], **kwargs: Any) -> EventDraft:
    kwargs.setdefault("actor", ACTOR)
    return EventDraft(event_id=event_id, type=event_type, payload=payload, **kwargs)


async def _make_store() -> tuple[TransactionalTaskStore, InMemoryTaskStoreBackend, str, ContentRef, Any]:
    backend = InMemoryTaskStoreBackend()
    registry = build_default_event_registry()
    registry.register(EventContract(name="demo.note", required_fields=("n",)))
    store = TransactionalTaskStore(backend, registry=registry)
    task_id = "task-1"
    input_ref = await store.put_content(b"task input bytes\x00", encoding="utf-8", media_type="text/plain; charset=utf-8")
    created = _draft(
        f"ev-{task_id}-created",
        "task.created",
        {
            "task_id": task_id,
            "input_ref": content_ref_to_dict(input_ref),
            "input_digest": input_ref.digest,
            "initial_stage": "recon",
            "target_urls": ["https://example.test/app#frag"],
            "contract_manifest": {"engine": "agent-core", "contract": "t2"},
            "plugin_refs": [{"name": "demo", "version": "1", "content_hash": "sha256:" + "a" * 64}],
            "host_plugin_version": "0.2.0",
        },
        actor={"kind": "operator", "id": "operator-1"},
    )
    created_event = await store.create_task(task_id, input_ref=input_ref, events=[created])
    return store, backend, task_id, input_ref, created_event


def _claim_fence(lease: Any) -> WriteFence:
    return WriteFence(kind="claim", task_id=lease.task_id, generation=lease.generation, claim_token=lease.token)


async def test_create_task_atomic_event_append_and_snapshot_cursor() -> None:
    store, backend, task_id, input_ref, created = await _make_store()
    assert created.seq == 1
    assert created.task_id == task_id
    assert created.type == "task.created"
    assert created.time and created.time.endswith("Z")
    view0 = await store.load(task_id)
    assert view0.snapshot is None and view0.version == 1 and view0.last_seq == 1
    assert [event.seq for event in view0.history] == [1]
    assert view0.claim is None

    lease = await store.acquire_claim(task_id, "runner-a", ttl_seconds=60)
    assert lease.generation == 1 and lease.token
    fence = _claim_fence(lease)

    bus = NotificationBus()
    notified: list[int] = []
    bus.subscribe(lambda event: notified.append(event.seq), wait=True)
    store.set_notifier(bus)

    tx = await store.begin(task_id, fence, expected_version=1, expected_seq=1)
    started = (await tx.append([_draft("ev-task-started", "task.started", {"claim_generation": 1, "started_by": "runner-a"})]))[0]
    state_changed = (await tx.append([_draft("ev-state-1", "task.state_changed", {
        "status": "running", "previous_status": "created", "reasons": [], "decision_id": "dec:1", "terminal": False,
    })]))[0]
    assert started.seq == 2 and state_changed.seq == 3
    assert started.commit_id == state_changed.commit_id and started.claim_generation == 1
    assert notified == []  # 提交前不通知

    payload_ref = await store.put_content(b"{\"value\":42}", encoding="utf-8", media_type="application/json")
    mutation = {"operation_id": "op-1", "mutation_id": "mut-1", "kind": "demo.write", "value": 42}
    receipt = await tx.plugin_write("demo", mutation)
    assert receipt["receipt_id"] and receipt["mutation_id"] == "mut-1"

    snapshot = make_snapshot(
        task_id=task_id,
        snapshot_seq=3,
        version=2,
        status="running",
        state={"nodes": {"n1": {"state": "running", "visit": 1}}, "cursor": {"last_seq": 3},
               "obligations": [], "input": content_ref_to_dict(input_ref)},
    )
    await tx.put_snapshot(snapshot)
    result = await tx.commit()
    assert result["commit_id"] == started.commit_id
    assert set(result["seqs"]) == {2, 3} and result["snapshot_seq"] == 3
    # 提交后才通知，且只通知新事件
    assert notified == [2, 3]

    view = await store.load(task_id)
    assert view.snapshot is not None and view.snapshot.snapshot_seq == 3 and view.snapshot.version == 2
    assert view.version == 2 and view.last_seq == 3
    assert view.events == () and [event.seq for event in view.history] == [1, 2, 3]
    assert view.claim is not None and view.claim.generation == 1
    writes = await backend.read_plugin_writes(task_id)
    assert len(writes) == 1 and receipt["receipt_id"] in writes
    # 原文逐字节保留并校验 digest/size
    assert await store.get_content(input_ref) == b"task input bytes\x00"


async def test_atomic_rollback_on_failure_and_commit_before_notify() -> None:
    store, backend, task_id, input_ref, _ = await _make_store()
    lease = await store.acquire_claim(task_id, "runner-a", ttl_seconds=60)
    fence = _claim_fence(lease)
    bus = NotificationBus()
    seen: list[int] = []
    bus.subscribe(lambda event: seen.append(event.seq))
    store.set_notifier(bus)

    before = await store.load(task_id)
    backend.fail_next_commit = RuntimeError("injected crash before commit")
    tx = await store.begin(task_id, fence)
    await tx.append([_draft("ev-note-1", "demo.note", {"n": 1})])
    receipt = await tx.plugin_write("demo", {"operation_id": "op-x", "mutation_id": "mut-x", "value": 1})
    assert receipt["receipt_id"]
    with pytest.raises(RuntimeError, match="injected crash"):
        await tx.commit()
    after = await store.load(task_id)
    assert after.version == before.version and after.last_seq == before.last_seq
    assert [event.seq for event in after.history] == [1]
    assert seen == []  # 失败无提交、无通知
    assert await backend.read_plugin_writes(task_id) == {}


async def test_claim_generation_fencing_rejects_stale_writer_and_renew() -> None:
    store, backend, task_id, _, _ = await _make_store()
    first = await store.acquire_claim(task_id, "runner-a", ttl_seconds=60)
    assert first.generation == 1 and first.token is not None
    assert first.token_digest == digest_bytes(first.token.encode("utf-8"))
    fence1 = _claim_fence(first)
    tx1 = await store.begin(task_id, fence1)
    await tx1.append([_draft("ev-note-a", "demo.note", {"n": 1})])

    second = await store.acquire_claim(task_id, "runner-b", ttl_seconds=60)
    assert second.generation == 2 and second.token != first.token
    # 接管后旧代次已开启事务也不能提交/写插件/续租/释放
    with pytest.raises(StaleClaimError):
        await tx1.commit()
    with pytest.raises(StaleClaimError):
        await store.begin(task_id, fence1)
    with pytest.raises(StaleClaimError):
        await store.renew_claim(first, ttl_seconds=60)
    with pytest.raises(StaleClaimError):
        await store.release_claim(first)
    view = await store.load(task_id)
    assert view.last_seq == 1 and view.claim is not None and view.claim.generation == 2
    # 旧事务失败内部无半写；新代次可以继续
    new_tx = await store.begin(task_id, _claim_fence(second))
    await new_tx.append([_draft("ev-note-b", "demo.note", {"n": 2})])
    await new_tx.commit()
    view = await store.load(task_id)
    assert [event.payload["n"] for event in view.history[-1:]] == [2]
    renewed = await store.renew_claim(second, ttl_seconds=120)
    assert renewed.generation == 2 and renewed.token_digest == second.token_digest
    await store.release_claim(renewed)
    assert await store.observe_claim(task_id) is None
    with pytest.raises(StaleClaimError):
        await store.begin(task_id, _claim_fence(renewed))


async def test_stale_claim_generation_rejected_after_expiry_and_bad_token() -> None:
    store, backend, task_id, _, _ = await _make_store()
    lease = await store.acquire_claim(task_id, "runner-a", ttl_seconds=0)
    # ttl=0 立即过期（使用后端权威时间）
    assert await store.observe_claim(task_id) is None
    with pytest.raises(StaleClaimError):
        await store.begin(task_id, _claim_fence(lease))
    fresh = await store.acquire_claim(task_id, "runner-b", ttl_seconds=60)
    bad = WriteFence(kind="claim", task_id=task_id, generation=fresh.generation, claim_token="not-the-token")
    with pytest.raises(StaleClaimError):
        await store.begin(task_id, bad)


async def test_control_fence_cas_survives_without_runner_and_checks_version() -> None:
    store, backend, task_id, _, _ = await _make_store()
    control = WriteFence(kind="control", task_id=task_id, expected_version=1)
    tx = await store.begin(task_id, control, expected_version=1)
    await tx.append([_draft("ev-control-1", "control.requested", {
        "request_id": "req-pause-1", "kind": "pause", "scope": "task", "scope_refs": [], "stage": None,
        "payload_ref": None, "actor": {"kind": "operator", "id": "op-1"}, "expected_version": 1,
        "resume_policy": None,
    }, actor={"kind": "operator", "id": "op-1"})])
    result = await tx.commit()
    assert result["seqs"] == [2]
    assert await store.observe_claim(task_id) is None  # 控制写不伪造租约
    with pytest.raises(VersionConflictError):
        tx2 = await store.begin(task_id, WriteFence(kind="control", task_id=task_id, expected_version=1), expected_version=1)
    with pytest.raises(VersionConflictError):
        await store.begin(task_id, WriteFence(kind="control", task_id=task_id, expected_version=99))
    # 持有 runner 租约时 control 仍可不依赖 runner 写入，且不改 lease generation
    lease = await store.acquire_claim(task_id, "runner-a", ttl_seconds=60)
    tx3 = await store.begin(task_id, WriteFence(kind="control", task_id=task_id, expected_version=2), expected_version=2)
    await tx3.append([_draft("ev-control-2", "control.requested", {
        "request_id": "req-stop-1", "kind": "stop", "scope": "task", "scope_refs": [], "stage": None,
        "payload_ref": None, "actor": {"kind": "operator", "id": "op-1"}, "expected_version": 2,
        "resume_policy": None,
    }, actor={"kind": "operator", "id": "op-1"})])
    await tx3.commit()
    observed = await store.observe_claim(task_id)
    assert observed is not None and observed.generation == lease.generation


async def test_duplicate_event_id_and_plugin_operation_id_are_idempotent_but_conflicts_reject() -> None:
    store, backend, task_id, _, _ = await _make_store()
    lease = await store.acquire_claim(task_id, "runner-a", ttl_seconds=60)
    fence = _claim_fence(lease)
    tx = await store.begin(task_id, fence)
    first = (await tx.append([_draft("ev-note-dup", "demo.note", {"n": 7})]))[0]
    assert first.seq == 2
    await tx.commit()
    view_before = await store.load(task_id)

    tx2 = await store.begin(task_id, fence)
    replay = (await tx2.append([_draft("ev-note-dup", "demo.note", {"n": 7})]))[0]
    assert replay.seq == 2 and replay.commit_id == first.commit_id
    await tx2.commit()
    view_after = await store.load(task_id)
    assert [event.seq for event in view_after.history] == [event.seq for event in view_before.history]

    tx3 = await store.begin(task_id, fence)
    with pytest.raises(IdempotencyConflictError):
        await tx3.append([_draft("ev-note-dup", "demo.note", {"n": 8})])

    mutation = {"operation_id": "op-dup", "mutation_id": "mut-dup", "value": 1}
    tx4 = await store.begin(task_id, fence)
    receipt1 = await tx4.plugin_write("demo", mutation)
    await tx4.commit()
    tx5 = await store.begin(task_id, fence)
    receipt2 = await tx5.plugin_write("demo", mutation)
    assert receipt2["receipt_id"] == receipt1["receipt_id"]
    await tx5.commit()
    assert len(await backend.read_plugin_writes(task_id)) == 1
    tx6 = await store.begin(task_id, fence)
    with pytest.raises(IdempotencyConflictError):
        await tx6.plugin_write("demo", {**mutation, "value": 2})


async def test_expected_seq_and_version_conflicts_reject_without_writes() -> None:
    store, backend, task_id, _, _ = await _make_store()
    lease = await store.acquire_claim(task_id, "runner-a", ttl_seconds=60)
    fence = _claim_fence(lease)
    with pytest.raises(SeqConflictError):
        await store.begin(task_id, fence, expected_seq=5)
    with pytest.raises(VersionConflictError):
        await store.begin(task_id, fence, expected_version=5)
    with pytest.raises(EventValidationError):
        await (await store.begin(task_id, fence)).append([_draft("ev-bad", "demo.unknown", {"n": 1})])
    view = await store.load(task_id)
    assert view.last_seq == 1 and view.version == 1


async def test_snapshot_state_rejects_dialogue_and_live_objects_and_load_fails_closed() -> None:
    store, backend, task_id, input_ref, created = await _make_store()
    # 快照 state 白名单边界：禁止消息/对话正文/工具原文/活对象
    with pytest.raises(SnapshotValidationError):
        make_snapshot(task_id=task_id, snapshot_seq=1, version=2, status="running",
                      state={"messages": [{"role": "user", "content": "hello"}]})
    with pytest.raises(SnapshotValidationError):
        make_snapshot(task_id=task_id, snapshot_seq=1, version=2, status="running",
                      state={"transcript": [{"role": "assistant", "text": "hi"}]})
    with pytest.raises(SnapshotValidationError):
        make_snapshot(task_id=task_id, snapshot_seq=1, version=2, status="running",
                      state={"raw_arguments": "{\"a\":1}"})
    with pytest.raises(SnapshotValidationError):
        make_snapshot(task_id=task_id, snapshot_seq=1, version=2, status="running",
                      state={"live": object()})
    # 合法的引用形状可通过，快照字段只有状态引用不含正文
    snap = make_snapshot(task_id=task_id, snapshot_seq=1, version=2, status="running",
                         state={"input": content_ref_to_dict(input_ref), "nodes": {"n1": {"state": "pending"}}})
    serialized = repr(snap)
    assert "messages" not in serialized and "hello" not in serialized

    lease = await store.acquire_claim(task_id, "runner-a", ttl_seconds=60)
    fence = _claim_fence(lease)
    tx = await store.begin(task_id, fence)
    await tx.put_snapshot(snap)
    await tx.commit()
    good = await store.load(task_id)
    assert good.snapshot is not None and good.snapshot.snapshot_seq == 1

    # 篡改 version（即使重算 fingerprint）-> 校验锚点拒绝
    def tamper_version(record: Any) -> None:
        assert record.snapshot is not None
        object.__setattr__(record.snapshot, "version", 99)
    await backend.mutate_record(task_id, tamper_version)
    with pytest.raises(SnapshotValidationError):
        await store.load(task_id)

    # 恢复正确快照后篡改 snapshot_seq 超界并重算 fingerprint -> 拒绝
    def restore_and_tamper_seq(record: Any) -> None:
        record.snapshot = snap
        new_fp = make_snapshot(task_id=task_id, snapshot_seq=5, version=2, status="running",
                               state=record.snapshot.state).fingerprint
        record.snapshot = replace(record.snapshot, snapshot_seq=5, fingerprint=new_fp)
    await backend.mutate_record(task_id, restore_and_tamper_seq)
    with pytest.raises(SnapshotValidationError):
        await store.load(task_id)

    # 恢复正确快照后删除被快照覆盖的事件 -> 拒绝
    def restore_then_missing_event(record: Any) -> None:
        record.snapshot = snap
        record.events = []
    await backend.mutate_record(task_id, restore_then_missing_event)
    with pytest.raises(SnapshotValidationError):
        await store.load(task_id)

    # 事件序号缺口 -> 拒绝
    def restore_then_gap(record: Any) -> None:
        record.snapshot = snap
        gap = replace(created, seq=3, event_id="ev-gap")
        record.events = [created, gap]
    await backend.mutate_record(task_id, restore_then_gap)
    with pytest.raises(SnapshotValidationError):
        await store.load(task_id)

    # 快照版本与锚点不符 -> 拒绝
    def restore_anchor_mismatch(record: Any) -> None:
        record.snapshot = snap
        record.events = [created]
        record.snapshot_anchor_version = 7
    await backend.mutate_record(task_id, restore_anchor_mismatch)
    with pytest.raises(SnapshotValidationError):
        await store.load(task_id)


async def test_content_addressing_rejects_missing_and_corrupted_blob() -> None:
    store, backend, _, input_ref, _ = await _make_store()
    assert len(input_ref.digest) == 71 and input_ref.digest.startswith("sha256:")
    wrong = replace(input_ref, digest="sha256:" + "f" * 64)
    with pytest.raises(ContentIntegrityError):
        await store.get_content(wrong)
    await backend.corrupt_content(input_ref.digest, b"short")
    with pytest.raises(ContentIntegrityError):
        await store.get_content(input_ref)


async def test_snapshot_cannot_cover_uncommitted_seq_and_version_must_match_commit() -> None:
    store, backend, task_id, _, _ = await _make_store()
    lease = await store.acquire_claim(task_id, "runner-a", ttl_seconds=60)
    fence = _claim_fence(lease)
    tx = await store.begin(task_id, fence)
    bad_seq = make_snapshot(task_id=task_id, snapshot_seq=9, version=2, status="running", state={"cursor": {"last_seq": 9}})
    with pytest.raises(SnapshotValidationError):
        await tx.put_snapshot(bad_seq)
    await tx.rollback()
    tx2 = await store.begin(task_id, fence)
    bad_version = make_snapshot(task_id=task_id, snapshot_seq=1, version=5, status="running", state={})
    with pytest.raises(SnapshotValidationError):
        await tx2.put_snapshot(bad_version)
    await tx2.rollback()


async def test_file_backend_persists_events_snapshot_content_and_fences(tmp_path: Any) -> None:
    from agent_core import FileTaskStoreBackend
    backend = FileTaskStoreBackend(tmp_path)
    registry = build_default_event_registry()
    registry.register(EventContract(name="demo.note", required_fields=("n",)))
    store = TransactionalTaskStore(backend, registry=registry)
    task_id = "task-file"
    input_ref = await store.put_content(b"file input", encoding="utf-8", media_type="text/plain")
    created = _draft(f"ev-{task_id}-created", "task.created", {
        "task_id": task_id, "input_ref": content_ref_to_dict(input_ref), "input_digest": input_ref.digest,
        "initial_stage": "recon", "target_urls": [],
        "contract_manifest": {"engine": "agent-core"},
        "plugin_refs": [], "host_plugin_version": "0.2.0",
    }, actor={"kind": "operator", "id": "op"})
    await store.create_task(task_id, input_ref=input_ref, events=[created])
    lease = await store.acquire_claim(task_id, "runner-f", ttl_seconds=60)
    tx = await store.begin(task_id, _claim_fence(lease))
    await tx.append([_draft("ev-file-note", "demo.note", {"n": 5})])
    await tx.commit()
    # 重新构造 backend/store 模拟进程重启读回
    reopened = TransactionalTaskStore(FileTaskStoreBackend(tmp_path), registry=store.registry)
    view = await reopened.load(task_id)
    assert view.last_seq == 2 and view.claim is not None and view.claim.generation == 1
    assert view.history[-1].payload["n"] == 5
    assert await reopened.get_content(input_ref) == b"file input"
    renewed = await reopened.renew_claim(lease, ttl_seconds=60)
    assert renewed.generation == 1
