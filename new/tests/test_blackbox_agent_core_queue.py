"""TaskStore 唯一任务队列：待领取视图、原子 claim-next、并发/过期接管/终态排除。"""
from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from agent_core import (
    ClaimLease, EventDraft, FileTaskStoreBackend, InMemoryTaskStoreBackend, IssuedClaimLease,
    NotificationBus, StaleClaimError, TaskQueueEntry, TaskQueueView, TaskStore, TransactionalTaskStore,
    WriteFence, build_default_event_registry, canonical_json_bytes, content_ref_to_dict,
    derive_task_status, make_snapshot,
)

TARGET = "https://example.test/app?q=1#frag"


class FrozenClockBackend(InMemoryTaskStoreBackend):
    """可控后端时钟替身，验证队列过期判定只使用后端时钟。"""

    def __init__(self, start: datetime) -> None:
        super().__init__()
        self._clock = start

    async def now(self) -> str:
        return self._clock.astimezone(UTC).isoformat().replace("+00:00", "Z")

    def advance(self, seconds: int) -> None:
        self._clock = self._clock + timedelta(seconds=seconds)


def _fence(lease: Any) -> WriteFence:
    return WriteFence(kind="claim", task_id=lease.task_id, generation=lease.generation, claim_token=lease.token)


async def _create(store: TransactionalTaskStore, task_id: str) -> Any:
    input_ref = await store.put_content(canonical_json_bytes({"task_id": task_id}), encoding="utf-8",
                                        media_type="application/json")
    event = EventDraft(
        event_id=f"ev:task.created:{task_id}", type="task.created",
        payload={"task_id": task_id, "input_ref": content_ref_to_dict(input_ref),
                 "input_digest": input_ref.digest, "initial_stage": "recon",
                 "target_urls": [TARGET], "contract_manifest": {"engine": "agent-core"},
                 "plugin_refs": [], "host_plugin_version": "0.2.1"},
        actor={"kind": "operator", "id": "test"},
    )
    await store.create_task(task_id, input_ref=input_ref, events=[event])
    return input_ref


async def _mark_terminal(store: TransactionalTaskStore, task_id: str, *, status: str = "completed") -> None:
    lease = await store.acquire_claim(task_id, "marker-runner", ttl_seconds=300)
    tx = await store.begin(task_id, _fence(lease))
    await tx.append([EventDraft(
        event_id=f"ev:task.finished:{task_id}", type="task.finished",
        payload={"status": status, "reasons": [], "decision_id": "dec:finish",
                 "horizon_ref": "sha256:" + "f" * 64, "deliveries": [], "terminal": True},
        actor={"kind": "runtime", "id": "test"},
    )])
    await tx.commit()
    await store.release_claim(lease)


async def test_queue_view_classifies_pending_active_expired_recovery_and_terminal_by_backend_clock() -> None:
    clock = FrozenClockBackend(datetime(2026, 12, 21, 9, 0, 0, tzinfo=UTC))
    store = TransactionalTaskStore(clock)
    for task_id in ("task-a", "task-b", "task-c", "task-d", "task-e", "task-f", "task-g"):
        await _create(store, task_id)
    await store.acquire_claim("task-b", "runner-active", ttl_seconds=300)
    await store.acquire_claim("task-c", "runner-stale", ttl_seconds=10)
    # d / e / f 用不同规范证据标记终态：task.finished 事件、终态快照、state_changed terminal=true
    await _mark_terminal(store, "task-d")
    lease_e = await store.acquire_claim("task-e", "snapshot-runner", ttl_seconds=60)
    tx_e = await store.begin("task-e", _fence(lease_e))
    await tx_e.put_snapshot(make_snapshot(task_id="task-e", snapshot_seq=1, version=2, status="completed",
                                         state={"task_terminal": True, "cursor": {"last_seq": 1}}))
    await tx_e.commit()
    await store.release_claim(lease_e)
    lease_f = await store.acquire_claim("task-f", "state-runner", ttl_seconds=60)
    tx_f = await store.begin("task-f", _fence(lease_f))
    await tx_f.append([EventDraft(
        event_id="ev:task.state_changed:task-f", type="task.state_changed",
        payload={"status": "failed", "previous_status": "running", "reasons": [],
                 "decision_id": "dec:f", "terminal": True},
        actor={"kind": "runtime", "id": "test"},
    )])
    await tx_f.commit()
    await store.release_claim(lease_f)
    # g：非终态 paused，且无活跃 claim，但 paused 不可领取
    lease_g = await store.acquire_claim("task-g", "state-runner", ttl_seconds=60)
    tx_g = await store.begin("task-g", _fence(lease_g))
    await tx_g.append([EventDraft(
        event_id="ev:task.state_changed:task-g", type="task.state_changed",
        payload={"status": "paused", "previous_status": "pending", "reasons": [],
                 "decision_id": "dec:g", "terminal": False},
        actor={"kind": "runtime", "id": "test"},
    )])
    await tx_g.commit()
    await store.release_claim(lease_g)

    clock.advance(31)  # c 的 10s claim 过期；b 的 300s claim 仍活跃
    view = await store.task_queue_view()
    assert isinstance(view, TaskQueueView) and view.generated_at == await clock.now()
    # recovery 候选优先，其余按 task_id；paused task-g 不可领取
    assert [entry.task_id for entry in view.claimable] == ["task-c", "task-a"]
    assert [entry.task_id for entry in view.recovery] == ["task-c"]
    assert [entry.task_id for entry in view.active] == ["task-b"]
    assert [entry.task_id for entry in view.terminal] == ["task-d", "task-e", "task-f"]
    by_id = {entry.task_id: entry for group in (view.claimable, view.active, view.terminal) for entry in group}
    assert "task-g" not in by_id
    assert by_id["task-a"].claimable is True and by_id["task-a"].claim_active is False
    assert by_id["task-b"].claim_active is True and by_id["task-b"].claimable is False
    assert by_id["task-b"].recovery_candidate is False and by_id["task-b"].claim_owner == "runner-active"
    expired = by_id["task-c"]
    assert isinstance(expired, TaskQueueEntry)
    assert expired.claimable is True and expired.claim_active is False and expired.recovery_candidate is True
    assert expired.claim_owner == "runner-stale" and expired.claim_generation == 1
    assert expired.claim_expires_at is not None and expired.terminal is False
    assert by_id["task-d"].terminal is True and by_id["task-d"].status == "completed"
    assert by_id["task-e"].terminal is True and by_id["task-e"].status == "completed"
    assert by_id["task-f"].terminal is True and by_id["task-f"].status == "failed"
    assert not any(entry.task_id == "task-g" for entry in view.claimable)
    for terminal_entry in view.terminal:
        assert terminal_entry not in view.claimable and terminal_entry not in view.active
    # 后端时钟推进后 b 也过期，进入 recovery 候选；不依赖宿主墙钟或通知
    clock.advance(301)
    view2 = await store.task_queue_view()
    assert view2.generated_at != view.generated_at
    assert [entry.task_id for entry in view2.recovery] == ["task-b", "task-c"]
    assert [entry.task_id for entry in view2.active] == []
    assert [entry.task_id for entry in view2.claimable] == ["task-b", "task-c", "task-a"]
    assert [entry.task_id for entry in await store.list_claimable_tasks()] == ["task-b", "task-c", "task-a"]


async def test_concurrent_claim_next_no_duplicate_and_expired_claim_takeover_fences_old_runner() -> None:
    clock = FrozenClockBackend(datetime(2026, 12, 21, 10, 0, 0, tzinfo=UTC))
    store = TransactionalTaskStore(clock)
    for task_id in ("task-q-1", "task-q-2", "task-q-3", "task-q-4", "task-q-5"):
        await _create(store, task_id)
    active_lease = await store.acquire_claim("task-q-4", "already-active", ttl_seconds=600)
    await _mark_terminal(store, "task-q-5")

    leases = await asyncio.gather(*(
        store.claim_next_task(f"runner-{index}", ttl_seconds=60) for index in range(5)
    ))
    claimed = [lease for lease in leases if lease is not None]
    assert len(claimed) == 3
    assert len({lease.task_id for lease in claimed}) == 3
    assert {lease.task_id for lease in claimed} == {"task-q-1", "task-q-2", "task-q-3"}
    assert all(isinstance(lease, IssuedClaimLease) and lease.generation == 1 for lease in claimed)
    assert all(lease.token is not None and lease.token_digest for lease in claimed)
    for lease in claimed:
        observed = await store.observe_claim(lease.task_id)
        assert observed is not None and observed.owner == lease.owner and observed.generation == lease.generation
    view = await store.task_queue_view()
    assert view.claimable == () and view.recovery == ()
    assert [entry.task_id for entry in view.active] == ["task-q-1", "task-q-2", "task-q-3", "task-q-4"]
    assert [entry.task_id for entry in view.terminal] == ["task-q-5"]

    # exclude_task_ids 生效：跳过指定任务后可返回后续候选或 None
    await _create(store, "task-q-6")
    assert await store.claim_next_task("runner-x", ttl_seconds=60, exclude_task_ids=("task-q-6",)) is None
    lease6 = await store.claim_next_task("runner-x", ttl_seconds=60, exclude_task_ids=("task-q-5",))
    assert lease6 is not None and lease6.task_id == "task-q-6" and lease6.generation == 1

    old_lease = next(lease for lease in claimed if lease.task_id == "task-q-1")
    old_token = old_lease.token
    clock.advance(61)  # q-1..q-3/q-6 的 60s 租约过期；q-4 仍活跃
    view = await store.task_queue_view()
    assert [entry.task_id for entry in view.recovery] == ["task-q-1", "task-q-2", "task-q-3", "task-q-6"]
    assert [entry.task_id for entry in view.active] == ["task-q-4"]
    assert [entry.task_id for entry in view.claimable] == ["task-q-1", "task-q-2", "task-q-3", "task-q-6"]
    with pytest.raises(StaleClaimError):
        await store.renew_claim(old_lease, ttl_seconds=60)
    with pytest.raises(StaleClaimError):
        await store.begin("task-q-1", _fence(old_lease))
    takeover = await store.claim_next_task("new-runner", ttl_seconds=120)
    assert takeover is not None and takeover.task_id == "task-q-1"
    assert takeover.generation == old_lease.generation + 1 == 2
    assert takeover.token is not None and takeover.token != old_token
    observed = await store.observe_claim("task-q-1")
    assert observed is not None and observed.owner == "new-runner" and observed.generation == 2
    with pytest.raises(StaleClaimError):
        await store.release_claim(old_lease)
    with pytest.raises(StaleClaimError):
        await store.begin("task-q-1", _fence(old_lease))
    # 旧活跃 q-4 永不被 claim_next 抢占
    assert active_lease.task_id == "task-q-4"
    observed_active = await store.observe_claim("task-q-4")
    assert observed_active is not None and observed_active.owner == "already-active"


async def test_claim_next_skips_terminal_and_does_not_emit_events_or_depend_on_notifications() -> None:
    backend = FrozenClockBackend(datetime(2026, 12, 21, 11, 0, 0, tzinfo=UTC))
    bus = NotificationBus()
    notified: list[str] = []
    bus.subscribe(lambda event: notified.append(event.type))
    store = TransactionalTaskStore(backend, notifier=bus)
    await _create(store, "task-n-1")
    await _create(store, "task-n-2")
    await _mark_terminal(store, "task-n-2")
    assert "task.created" in notified and "task.finished" in notified
    notified_before = list(notified)
    last_seq_before = (await store.load("task-n-1")).last_seq
    view_before = await store.task_queue_view()
    assert [entry.task_id for entry in view_before.claimable] == ["task-n-1"]
    assert [entry.task_id for entry in view_before.terminal] == ["task-n-2"]

    lease = await store.claim_next_task("runner-n", ttl_seconds=30)
    assert lease is not None and lease.task_id == "task-n-1"
    # 领取只更新规范 claim 记录，不追加事件、不触发提交后通知；唤醒不是队列事实
    assert notified == notified_before
    assert (await store.load("task-n-1")).last_seq == last_seq_before
    assert await store.claim_next_task("runner-other", ttl_seconds=30) is None
    store.set_notifier(None)  # 去掉通知器后队列视图/原子领取仍只依赖 Store 事实
    backend.advance(31)
    view_after = await store.task_queue_view()
    assert [entry.task_id for entry in view_after.recovery] == ["task-n-1"]
    assert [entry.task_id for entry in view_after.claimable] == ["task-n-1"]
    takeover = await store.claim_next_task("runner-new", ttl_seconds=30)
    assert takeover is not None and takeover.task_id == "task-n-1" and takeover.generation == 2
    assert notified == notified_before


async def test_file_backend_queue_view_claim_next_expiry_and_terminal_exclusion(tmp_path: Any) -> None:
    backend = FileTaskStoreBackend(tmp_path)
    store = TransactionalTaskStore(backend)
    for task_id in ("file-a", "file-b", "file-c"):
        await _create(store, task_id)
    await _mark_terminal(store, "file-c")
    stale = await store.acquire_claim("file-b", "stale-file-runner", ttl_seconds=0)
    view = await store.task_queue_view()
    assert [entry.task_id for entry in view.terminal] == ["file-c"]
    assert [entry.task_id for entry in view.claimable] == ["file-b", "file-a"]
    assert [entry.task_id for entry in view.recovery] == ["file-b"]
    first = await store.claim_next_task("file-runner-1", ttl_seconds=60)
    assert first is not None and first.task_id == "file-b" and first.generation == stale.generation + 1
    # file-a 随后被领取 generation 1；旧租约被 fencing 拒绝
    second = await store.claim_next_task("file-runner-2", ttl_seconds=60)
    assert second is not None and second.task_id == "file-a" and second.generation == 1
    assert second.token is not None and second.token != stale.token
    with pytest.raises(StaleClaimError):
        await store.renew_claim(stale, ttl_seconds=30)
    assert await store.claim_next_task("file-runner-3", ttl_seconds=60) is None  # 终态 file-c 永不被领取
    view2 = await store.task_queue_view()
    assert [entry.task_id for entry in view2.active] == ["file-a", "file-b"]
    assert [entry.task_id for entry in view2.terminal] == ["file-c"]
    # 重新构造后端/Store 读回 claim 记录与队列视图
    reopened = TransactionalTaskStore(FileTaskStoreBackend(tmp_path))
    reopened_view = await reopened.task_queue_view()
    assert [entry.task_id for entry in reopened_view.active] == ["file-a", "file-b"]
    assert [entry.task_id for entry in reopened_view.claimable] == []
    observed = await reopened.observe_claim("file-a")
    assert observed is not None and observed.owner == "file-runner-2" and observed.generation == 1


def test_derive_task_status_prefers_terminal_evidence_and_newer_events() -> None:
    from agent_core import CommittedEvent

    def event(seq: int, event_type: str, payload: dict[str, Any]) -> CommittedEvent:
        return CommittedEvent(
            seq=seq, event_id=f"ev-{seq}", task_id="t", commit_id="c", type=event_type, time="2026-12-21T00:00:00Z",
            payload=payload, branch_id=None, node_id=None, visit=None, role=None, stage=None,
            owner_scope=None, target_url=None, actor={"kind": "runtime", "id": "t"}, refs=(),
            claim_generation=None,
        )

    assert derive_task_status(None, []) == ("pending", False)
    status, terminal = derive_task_status(None, [
        event(1, "task.state_changed", {"status": "running", "previous_status": "pending", "reasons": [],
                                         "decision_id": "d1", "terminal": False}),
        event(2, "task.state_changed", {"status": "paused", "previous_status": "running", "reasons": [],
                                         "decision_id": "d2", "terminal": False}),
    ])
    assert status == "paused" and terminal is False
    snap = make_snapshot(task_id="t", snapshot_seq=2, version=3, status="running", state={"task_terminal": False})
    assert derive_task_status(snap, [
        event(1, "task.state_changed", {"status": "running", "previous_status": "pending", "reasons": [],
                                         "decision_id": "d1", "terminal": False}),
    ]) == ("running", False)
    # 任何终态证据（快照或事件）都按终态排除，即使后续状态文本非终态
    assert derive_task_status(snap, [
        event(3, "task.finished", {"status": "completed", "reasons": [], "decision_id": "d3",
                                    "horizon_ref": "sha256:" + "f" * 64, "deliveries": [], "terminal": True}),
    ]) == ("completed", True)
    terminal_snap = make_snapshot(task_id="t", snapshot_seq=2, version=3, status="completed", state={"task_terminal": True})
    status2, terminal2 = derive_task_status(terminal_snap, [])
    assert status2 == "completed" and terminal2 is True
    # 后续事件可更新快照之后的状态文本
    status3, terminal3 = derive_task_status(snap, [
        event(4, "task.state_changed", {"status": "paused", "previous_status": "running", "reasons": [],
                                         "decision_id": "d4", "terminal": False}),
    ])
    assert status3 == "paused" and terminal3 is False

