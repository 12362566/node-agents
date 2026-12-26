"""事务化 TaskStore 端口、内存/文件测试后端：事件追加、快照、fencing 与原子提交。"""
from __future__ import annotations

import asyncio
import copy
import hashlib
import json
import os
import secrets
import tempfile
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Protocol, TypeVar
from uuid import uuid4

from .contracts import (
    ClaimLease, ClaimLease as _ClaimLease, CommittedEvent, ContentReader, ContentRef, EventDraft,
    IssuedClaimLease, JsonValue, TaskSnapshot, TaskView, WriteFence, content_ref_from_dict,
    content_ref_to_dict, digest_bytes, digest_json, normalize_json, snapshot_fingerprint, utc_now_iso,
    validate_snapshot_state,
)
from .errors import (
    BackendRevisionConflict, ContentIntegrityError, EventConflictError, EventValidationError,
    IdempotencyConflictError, SeqConflictError, SnapshotValidationError, StaleClaimError,
    TaskAlreadyExistsError, TaskNotFoundError, TaskStoreConflictError, VersionConflictError,
)
from .events import EventRegistry, build_default_event_registry

T = TypeVar("T")


@dataclass(frozen=True)
class StoredClaim:
    owner: str
    generation: int
    token_digest: str
    expires_at: str


@dataclass
class PluginWriteRecord:
    plugin: str
    key: str
    operation_id: str
    mutation_id: str
    mutation_digest: str
    mutation: dict[str, JsonValue]
    receipt: dict[str, JsonValue]


@dataclass
class TaskRecord:
    """后端持久化单元：任务行 + 事件日志 + 快照 + claim + 插件写回执（测试后端）。"""

    task_id: str
    input_ref: ContentRef | None = None
    version: int = 0
    revision: int = 0
    snapshot: TaskSnapshot | None = None
    snapshot_anchor_version: int | None = None
    events: list[CommittedEvent] = field(default_factory=list)
    claim: StoredClaim | None = None
    claim_generation: int = 0
    plugin_writes: dict[str, PluginWriteRecord] = field(default_factory=dict)


def _parse_iso(value: str) -> datetime:
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError("时间必须是带时区的 ISO-8601")
    return parsed.astimezone(UTC)


def _format_iso(value: datetime) -> str:
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


TERMINAL_TASK_STATUSES: frozenset[str] = frozenset({"completed", "failed", "terminated", "cancelled"})
NON_CLAIMABLE_TASK_STATUSES: frozenset[str] = frozenset({
    "paused", "blocked", "external_wait", "external-wait", "waiting", "stopped",
})


def _task_queue_fields(events: Sequence[CommittedEvent]) -> tuple[str | None, int]:
    """从最新任务状态事件派生 next_run_at/retry_count（缺省表示立即就绪）。"""
    next_run_at: str | None = None
    retry_count = 0
    for event in sorted(events, key=lambda item: item.seq):
        if event.type not in ("task.state_changed", "task.finished"):
            continue
        payload = event.payload
        candidate = None
        for key in ("next_run_at", "not_before", "retry_at"):
            value = payload.get(key)
            if isinstance(value, str) and value:
                candidate = value
                break
        next_run_at = candidate
        raw_retry = payload.get("retry_count")
        if type(raw_retry) is int and raw_retry >= 0:
            retry_count = raw_retry
    return next_run_at, retry_count


def derive_task_queue_state(snapshot: TaskSnapshot | None, events: Sequence[CommittedEvent]) -> tuple[str, bool, str | None, int]:
    status, terminal = derive_task_status(snapshot, events)
    next_run_at, retry_count = _task_queue_fields(events)
    return status, terminal, next_run_at, retry_count


def derive_task_status(snapshot: TaskSnapshot | None,
                       events: Sequence[CommittedEvent]) -> tuple[str, bool]:
    """从规范任务事件与快照派生 (status, terminal)；任何终态证据都按终态排除。"""
    status = "pending"
    terminal = False
    last_state_event_seq = 0
    for event in sorted(events, key=lambda item: item.seq):
        if event.type == "task.state_changed":
            payload = event.payload
            candidate = payload.get("status")
            if isinstance(candidate, str) and candidate:
                status = candidate
            if payload.get("terminal") is True:
                terminal = True
            last_state_event_seq = max(last_state_event_seq, event.seq)
        elif event.type == "task.finished":
            payload = event.payload
            candidate = payload.get("status")
            if isinstance(candidate, str) and candidate:
                status = candidate
            terminal = True
            last_state_event_seq = max(last_state_event_seq, event.seq)
    if snapshot is not None:
        if isinstance(snapshot.state, Mapping) and snapshot.state.get("task_terminal") is True:
            terminal = True
        if snapshot.status in TERMINAL_TASK_STATUSES:
            terminal = True
        if snapshot.status and snapshot.snapshot_seq >= last_state_event_seq:
            status = snapshot.status
    return status, terminal


@dataclass(frozen=True)
class TaskQueueRecord:
    """后端队列记录：状态/终态 + 现有 claim + 版本/游标（时间判定由 TaskStore 用后端时钟完成）。"""

    task_id: str
    status: str
    terminal: bool
    claim: StoredClaim | None
    claim_generation: int
    version: int
    revision: int
    last_seq: int
    next_run_at: str | None = None
    retry_count: int = 0


@dataclass(frozen=True)
class ClaimNextResult:
    """后端原子领取结果：task_id/generation/expires_at 由后端的原子事务与时钟决定。"""

    task_id: str
    generation: int
    expires_at: str


@dataclass(frozen=True)
class ClaimNotification:
    """claim/renew/release 的进程内唤醒通知（非事件、非队列事实）。"""

    action: str
    task_id: str
    owner: str
    generation: int
    lease: ClaimLease | None = None


@dataclass(frozen=True)
class TaskQueueEntry:
    """待领取/运行/恢复候选/终态视图项（只读投影，不另存队列事实）。"""

    task_id: str
    status: str
    terminal: bool
    claim_owner: str | None
    claim_generation: int
    claim_expires_at: str | None
    claim_active: bool
    recovery_candidate: bool
    version: int
    revision: int
    last_seq: int
    next_run_at: str | None = None
    retry_count: int = 0
    ready: bool = True

    @property
    def claimable(self) -> bool:
        return (not self.terminal) and (not self.claim_active) and self.ready             and self.status not in NON_CLAIMABLE_TASK_STATUSES


@dataclass(frozen=True)
class TaskQueueView:
    """基于规范任务状态/claim 的只读队列视图；generated_at 来自后端权威时钟。"""

    generated_at: str
    claimable: tuple[TaskQueueEntry, ...]
    recovery: tuple[TaskQueueEntry, ...]
    active: tuple[TaskQueueEntry, ...]
    terminal: tuple[TaskQueueEntry, ...]


def _claim_state(claim: StoredClaim | None, now_dt: datetime) -> tuple[bool, bool]:
    """返回 (active, expired)；过期时间损坏时 fail-closed 视为活跃、不可领取。"""
    if claim is None:
        return False, False
    try:
        expires = _parse_iso(claim.expires_at)
    except ValueError:
        return True, False
    if now_dt < expires:
        return True, False
    return False, True


def _queue_record_from_task_record(record: TaskRecord) -> TaskQueueRecord:
    status, terminal, next_run_at, retry_count = derive_task_queue_state(record.snapshot, record.events)
    return TaskQueueRecord(
        task_id=record.task_id, status=status, terminal=terminal, claim=copy.deepcopy(record.claim),
        claim_generation=int(record.claim_generation), version=int(record.version),
        revision=int(record.revision), last_seq=record.events[-1].seq if record.events else 0,
        next_run_at=next_run_at, retry_count=retry_count,
    )


def _queue_ready(next_run_at: str | None, now_dt: datetime) -> bool:
    if next_run_at is None:
        return True
    try:
        return _parse_iso(next_run_at) <= now_dt
    except ValueError:
        return False  # 时间损坏 fail-closed，不得提前领取


def _claim_candidate_key(record: TaskQueueRecord, now_dt: datetime) -> tuple[int, str, str]:
    _active, expired = _claim_state(record.claim, now_dt)
    recovery = 0 if (expired and not record.terminal) else 1
    return (recovery, record.next_run_at or "", record.task_id)


def _claimable_record(record: TaskQueueRecord, now_dt: datetime) -> bool:
    if record.terminal or record.status in NON_CLAIMABLE_TASK_STATUSES:
        return False
    active, _expired = _claim_state(record.claim, now_dt)
    if active:
        return False
    return _queue_ready(record.next_run_at, now_dt)


class BackendTransaction(Protocol):
    async def task_exists(self) -> bool: ...
    async def read_input_ref(self) -> ContentRef | None: ...
    async def create_task(self, input_ref: ContentRef) -> None: ...
    async def read_version(self) -> int: ...
    async def set_version(self, version: int) -> None: ...
    async def read_snapshot(self) -> TaskSnapshot | None: ...
    async def read_snapshot_anchor_version(self) -> int | None: ...
    async def write_snapshot(self, snapshot: TaskSnapshot, anchor_version: int) -> None: ...
    async def read_claim(self) -> StoredClaim | None: ...
    async def write_claim(self, claim: StoredClaim | None) -> None: ...
    async def read_claim_generation(self) -> int: ...
    async def write_claim_generation(self, generation: int) -> None: ...
    async def read_last_seq(self) -> int: ...
    async def read_events(self, after_seq: int = 0) -> tuple[CommittedEvent, ...]: ...
    async def read_event_at(self, seq: int) -> CommittedEvent | None: ...
    async def find_event_by_id(self, event_id: str) -> CommittedEvent | None: ...
    async def find_events_by_type(self, event_type: str) -> tuple[CommittedEvent, ...]: ...
    async def insert_event(self, event: CommittedEvent) -> None: ...
    async def read_plugin_write(self, key: str) -> PluginWriteRecord | None: ...
    async def apply_plugin_write(self, plugin: str, mutation: Mapping[str, JsonValue], *, key: str,
                                 mutation_digest: str) -> Mapping[str, JsonValue]: ...
    async def commit(self) -> None: ...
    async def rollback(self) -> None: ...


class TaskStoreBackend(Protocol):
    async def now(self) -> str: ...
    async def put_content(self, ref: ContentRef, data: bytes) -> None: ...
    async def get_content(self, ref: ContentRef) -> bytes | None: ...
    async def load_record(self, task_id: str) -> TaskRecord | None: ...
    async def begin(self, task_id: str) -> BackendTransaction: ...
    async def list_queue_records(self) -> tuple[TaskQueueRecord, ...]: ...
    async def claim_next_available(self, *, owner: str, token_digest: str, ttl_seconds: int,
                                   exclude_task_ids: tuple[str, ...]) -> ClaimNextResult | None: ...


class TaskTransaction(Protocol):
    async def append(self, events: Sequence[EventDraft]) -> tuple[CommittedEvent, ...]: ...
    async def put_snapshot(self, snapshot: TaskSnapshot) -> None: ...
    async def plugin_write(self, plugin: str, mutation: Mapping[str, JsonValue]) -> Mapping[str, JsonValue]: ...
    async def commit(self) -> Mapping[str, JsonValue]: ...


class TaskStore(Protocol):
    async def create_task(self, task_id: str, *, input_ref: ContentRef,
                          events: Sequence[EventDraft]) -> CommittedEvent: ...
    async def load(self, task_id: str, *, snapshot: bool = True) -> TaskView: ...
    async def begin(self, task_id: str, fence: WriteFence, *, expected_seq: int | None = None,
                    expected_version: int | None = None) -> TaskTransaction: ...
    async def acquire_claim(self, task_id: str, owner: str, *, ttl_seconds: int) -> ClaimLease: ...
    async def renew_claim(self, lease: ClaimLease, *, ttl_seconds: int) -> ClaimLease: ...
    async def release_claim(self, lease: ClaimLease) -> None: ...
    async def observe_claim(self, task_id: str) -> ClaimLease | None: ...
    async def put_content(self, data: bytes, *, encoding: str, media_type: str) -> ContentRef: ...
    async def get_content(self, ref: ContentRef) -> bytes: ...
    async def task_queue_view(self) -> TaskQueueView: ...
    async def list_claimable_tasks(self) -> tuple[TaskQueueEntry, ...]: ...
    async def claim_next_task(self, owner: str, *, ttl_seconds: int,
                              exclude_task_ids: Sequence[str] = ()) -> ClaimLease | None: ...


def _copy_committed(event: CommittedEvent) -> CommittedEvent:
    return CommittedEvent(
        seq=event.seq, event_id=event.event_id, task_id=event.task_id, commit_id=event.commit_id,
        type=event.type, time=event.time, payload=copy.deepcopy(dict(event.payload)),
        branch_id=event.branch_id, node_id=event.node_id, visit=event.visit, role=event.role,
        stage=event.stage, owner_scope=event.owner_scope, target_url=event.target_url,
        actor=copy.deepcopy(dict(event.actor)), refs=tuple(event.refs), claim_generation=event.claim_generation,
    )


def _event_to_dict(event: CommittedEvent) -> dict[str, Any]:
    return {
        "seq": event.seq, "event_id": event.event_id, "task_id": event.task_id, "commit_id": event.commit_id,
        "type": event.type, "time": event.time, "payload": dict(event.payload), "branch_id": event.branch_id,
        "node_id": event.node_id, "visit": event.visit, "role": event.role, "stage": event.stage,
        "owner_scope": event.owner_scope, "target_url": event.target_url, "actor": dict(event.actor),
        "refs": list(event.refs), "claim_generation": event.claim_generation,
    }


def _event_from_dict(data: Mapping[str, Any]) -> CommittedEvent:
    return CommittedEvent(
        seq=data["seq"], event_id=data["event_id"], task_id=data["task_id"], commit_id=data["commit_id"],
        type=data["type"], time=data["time"], payload=dict(data["payload"]), branch_id=data.get("branch_id"),
        node_id=data.get("node_id"), visit=data.get("visit"), role=data.get("role"), stage=data.get("stage"),
        owner_scope=data.get("owner_scope"), target_url=data.get("target_url"), actor=dict(data["actor"]),
        refs=tuple(data.get("refs", [])), claim_generation=data.get("claim_generation"),
    )


def _snapshot_to_dict(snapshot: TaskSnapshot) -> dict[str, Any]:
    return {"task_id": snapshot.task_id, "snapshot_seq": snapshot.snapshot_seq, "version": snapshot.version,
            "status": snapshot.status, "state": dict(snapshot.state), "fingerprint": snapshot.fingerprint,
            "saved_at": snapshot.saved_at}


def _snapshot_from_dict(data: Mapping[str, Any]) -> TaskSnapshot:
    return TaskSnapshot(task_id=data["task_id"], snapshot_seq=data["snapshot_seq"], version=data["version"],
                        status=data["status"], state=dict(data["state"]), fingerprint=data["fingerprint"],
                        saved_at=data["saved_at"])


def _plugin_write_to_dict(record: PluginWriteRecord) -> dict[str, Any]:
    return {"plugin": record.plugin, "key": record.key, "operation_id": record.operation_id,
            "mutation_id": record.mutation_id, "mutation_digest": record.mutation_digest,
            "mutation": dict(record.mutation), "receipt": dict(record.receipt)}


def _plugin_write_from_dict(data: Mapping[str, Any]) -> PluginWriteRecord:
    return PluginWriteRecord(plugin=data["plugin"], key=data["key"], operation_id=data["operation_id"],
                             mutation_id=data["mutation_id"], mutation_digest=data["mutation_digest"],
                             mutation=dict(data["mutation"]), receipt=dict(data["receipt"]))


def _record_to_dict(record: TaskRecord) -> dict[str, Any]:
    return {
        "task_id": record.task_id,
        "input_ref": content_ref_to_dict(record.input_ref) if record.input_ref is not None else None,
        "version": record.version, "revision": record.revision,
        "snapshot": _snapshot_to_dict(record.snapshot) if record.snapshot is not None else None,
        "snapshot_anchor_version": record.snapshot_anchor_version,
        "events": [_event_to_dict(event) for event in record.events],
        "claim": ({"owner": record.claim.owner, "generation": record.claim.generation,
                   "token_digest": record.claim.token_digest, "expires_at": record.claim.expires_at}
                  if record.claim is not None else None),
        "claim_generation": record.claim_generation,
        "plugin_writes": {key: _plugin_write_to_dict(value) for key, value in record.plugin_writes.items()},
    }


def _record_from_dict(data: Mapping[str, Any]) -> TaskRecord:
    snapshot_data = data.get("snapshot")
    claim_data = data.get("claim")
    claim = StoredClaim(**claim_data) if claim_data is not None else None
    return TaskRecord(
        task_id=data["task_id"],
        input_ref=content_ref_from_dict(data["input_ref"]) if data.get("input_ref") is not None else None,
        version=data.get("version", 0), revision=data.get("revision", 0),
        snapshot=_snapshot_from_dict(snapshot_data) if snapshot_data is not None else None,
        snapshot_anchor_version=data.get("snapshot_anchor_version"),
        events=[_event_from_dict(item) for item in data.get("events", [])],
        claim=claim, claim_generation=data.get("claim_generation", 0),
        plugin_writes={key: _plugin_write_from_dict(value) for key, value in data.get("plugin_writes", {}).items()},
    )


class _MemoryBackendTx:
    def __init__(self, backend: "InMemoryTaskStoreBackend", task_id: str, base: TaskRecord | None) -> None:
        self._backend = backend
        self._task_id = task_id
        self._base = copy.deepcopy(base)
        self._base_revision = base.revision if base is not None else None
        self._record = copy.deepcopy(base)
        self._closed = False

    def _require_record(self) -> TaskRecord:
        if self._record is None:
            raise TaskNotFoundError(self._task_id)
        return self._record

    async def task_exists(self) -> bool:
        return self._record is not None

    async def read_input_ref(self) -> ContentRef | None:
        return self._require_record().input_ref

    async def create_task(self, input_ref: ContentRef) -> None:
        if self._record is not None:
            raise TaskAlreadyExistsError(self._task_id)
        self._record = TaskRecord(task_id=self._task_id, input_ref=input_ref)

    async def read_version(self) -> int:
        return self._require_record().version

    async def set_version(self, version: int) -> None:
        self._require_record().version = version

    async def read_snapshot(self) -> TaskSnapshot | None:
        return self._require_record().snapshot

    async def read_snapshot_anchor_version(self) -> int | None:
        return self._require_record().snapshot_anchor_version

    async def write_snapshot(self, snapshot: TaskSnapshot, anchor_version: int) -> None:
        record = self._require_record()
        record.snapshot = copy.deepcopy(snapshot)
        record.snapshot_anchor_version = anchor_version

    async def read_claim(self) -> StoredClaim | None:
        return self._require_record().claim

    async def write_claim(self, claim: StoredClaim | None) -> None:
        self._require_record().claim = copy.deepcopy(claim)

    async def read_claim_generation(self) -> int:
        return self._require_record().claim_generation

    async def write_claim_generation(self, generation: int) -> None:
        self._require_record().claim_generation = generation

    async def read_last_seq(self) -> int:
        events = self._require_record().events
        return events[-1].seq if events else 0

    async def read_events(self, after_seq: int = 0) -> tuple[CommittedEvent, ...]:
        events = self._require_record().events
        return tuple(_copy_committed(event) for event in events if event.seq > after_seq)

    async def read_event_at(self, seq: int) -> CommittedEvent | None:
        for event in self._require_record().events:
            if event.seq == seq:
                return _copy_committed(event)
        return None

    async def find_event_by_id(self, event_id: str) -> CommittedEvent | None:
        for event in self._require_record().events:
            if event.event_id == event_id:
                return _copy_committed(event)
        return None

    async def find_events_by_type(self, event_type: str) -> tuple[CommittedEvent, ...]:
        return tuple(_copy_committed(event) for event in self._require_record().events if event.type == event_type)

    async def insert_event(self, event: CommittedEvent) -> None:
        record = self._require_record()
        if event.task_id != self._task_id:
            raise EventValidationError("事件不属于当前任务")
        if any(item.seq == event.seq for item in record.events):
            raise EventConflictError(f"事件 seq 已存在: {event.seq}")
        if any(item.event_id == event.event_id for item in record.events):
            raise EventConflictError(f"事件 event_id 已存在: {event.event_id}")
        expected_seq = record.events[-1].seq + 1 if record.events else 1
        if event.seq != expected_seq:
            raise EventConflictError(f"事件 seq 必须连续: 期望 {expected_seq}, 实际 {event.seq}")
        record.events.append(event)

    async def read_plugin_write(self, key: str) -> PluginWriteRecord | None:
        value = self._require_record().plugin_writes.get(key)
        return copy.deepcopy(value) if value is not None else None

    async def apply_plugin_write(self, plugin: str, mutation: Mapping[str, JsonValue], *, key: str,
                                 mutation_digest: str) -> Mapping[str, JsonValue]:
        record = self._require_record()
        existing = record.plugin_writes.get(key)
        if existing is not None:
            if existing.plugin != plugin or existing.mutation_digest != mutation_digest:
                raise IdempotencyConflictError(f"插件写身份冲突: {key}")
            return copy.deepcopy(dict(existing.receipt))
        normalized = normalize_json(mutation)
        assert isinstance(normalized, dict)
        receipt_id = "receipt:" + hashlib.sha256(
            f"{record.task_id}:{plugin}:{key}:{mutation_digest}".encode("utf-8")).hexdigest()[:32]
        receipt: dict[str, JsonValue] = {
            "receipt_id": receipt_id, "plugin": plugin, "key": key,
            "operation_id": str(normalized.get("operation_id") or ""),
            "mutation_id": str(normalized.get("mutation_id") or ""),
            "mutation_digest": mutation_digest, "committed": True,
        }
        record.plugin_writes[key] = PluginWriteRecord(
            plugin=plugin, key=key, operation_id=str(normalized.get("operation_id") or ""),
            mutation_id=str(normalized.get("mutation_id") or ""), mutation_digest=mutation_digest,
            mutation=normalized, receipt=copy.deepcopy(receipt),
        )
        return copy.deepcopy(receipt)

    async def commit(self) -> None:
        if self._closed:
            raise TaskStoreConflictError("交易已关闭")
        self._closed = True
        await self._backend._commit_tx(self)

    async def rollback(self) -> None:
        self._closed = True


class InMemoryTaskStoreBackend:
    """内存测试后端：乐观 revision 提交，提交瞬间整体替换；故障可注入。"""

    def __init__(self) -> None:
        self._records: dict[str, TaskRecord] = {}
        self._content: dict[str, bytes] = {}
        self._locks: dict[str, asyncio.Lock] = {}
        self._content_lock = asyncio.Lock()
        self._queue_lock = asyncio.Lock()
        self.fail_next_commit: BaseException | None = None

    def _lock(self, task_id: str) -> asyncio.Lock:
        lock = self._locks.get(task_id)
        if lock is None:
            lock = asyncio.Lock()
            self._locks[task_id] = lock
        return lock

    async def now(self) -> str:
        return utc_now_iso()

    async def put_content(self, ref: ContentRef, data: bytes) -> None:
        async with self._content_lock:
            existing = self._content.get(ref.digest)
            if existing is not None and existing != data:
                raise ContentIntegrityError(f"内容摘要碰撞/损坏: {ref.digest}")
            self._content[ref.digest] = bytes(data)

    async def get_content(self, ref: ContentRef) -> bytes | None:
        async with self._content_lock:
            value = self._content.get(ref.digest)
            return bytes(value) if value is not None else None

    async def load_record(self, task_id: str) -> TaskRecord | None:
        async with self._lock(task_id):
            record = self._records.get(task_id)
            return copy.deepcopy(record) if record is not None else None

    async def begin(self, task_id: str) -> BackendTransaction:
        async with self._lock(task_id):
            base = copy.deepcopy(self._records.get(task_id))
        return _MemoryBackendTx(self, task_id, base)

    async def list_queue_records(self) -> tuple[TaskQueueRecord, ...]:
        async with self._queue_lock:
            task_ids = sorted(self._records)
            records: list[TaskQueueRecord] = []
            for task_id in task_ids:
                async with self._lock(task_id):
                    record = self._records.get(task_id)
                    if record is not None:
                        records.append(_queue_record_from_task_record(record))
            return tuple(records)

    async def claim_next_available(self, *, owner: str, token_digest: str, ttl_seconds: int,
                                   exclude_task_ids: tuple[str, ...]) -> ClaimNextResult | None:
        if type(owner) is not str or not owner:
            raise ValueError("claim_next 需要非空 owner")
        if type(ttl_seconds) is not int or ttl_seconds < 0:
            raise ValueError("ttl_seconds 必须是非负整数")
        excluded = set(exclude_task_ids)
        async with self._queue_lock:
            now = await self.now()
            now_dt = _parse_iso(now)
            expires_at = _format_iso(now_dt + timedelta(seconds=ttl_seconds))
            candidates: list[TaskQueueRecord] = []
            for task_id in sorted(self._records):
                if task_id in excluded:
                    continue
                async with self._lock(task_id):
                    item = self._records.get(task_id)
                    if item is not None:
                        candidates.append(_queue_record_from_task_record(item))
            candidates = [item for item in candidates if _claimable_record(item, now_dt)]
            candidates.sort(key=lambda item: _claim_candidate_key(item, now_dt))
            for candidate in candidates:
                task_id = candidate.task_id
                async with self._lock(task_id):
                    record = self._records.get(task_id)
                    if record is None:
                        continue
                    fresh = _queue_record_from_task_record(record)
                    if not _claimable_record(fresh, now_dt):
                        continue
                    generation = int(record.claim_generation) + 1
                    updated = copy.deepcopy(record)
                    updated.claim = StoredClaim(owner=owner, generation=generation,
                                                token_digest=token_digest, expires_at=expires_at)
                    updated.claim_generation = generation
                    updated.revision = int(record.revision) + 1
                    self._records[task_id] = updated
                    return ClaimNextResult(task_id=task_id, generation=generation, expires_at=expires_at)
            return None

    async def _commit_tx(self, tx: _MemoryBackendTx) -> None:
        async with self._lock(tx._task_id):
            if self.fail_next_commit is not None:
                exc = self.fail_next_commit
                self.fail_next_commit = None
                raise exc
            current = self._records.get(tx._task_id)
            current_revision = current.revision if current is not None else None
            if current_revision != tx._base_revision:
                raise BackendRevisionConflict(f"并发 revision 冲突: {tx._task_id}")
            if tx._record is None:
                raise TaskNotFoundError(tx._task_id)
            tx._record.revision = (tx._base_revision or 0) + 1
            self._records[tx._task_id] = copy.deepcopy(tx._record)

    async def read_plugin_writes(self, task_id: str) -> dict[str, dict[str, JsonValue]]:
        """测试观察口：按 receipt_id 返回插件写记录。"""
        async with self._lock(task_id):
            record = self._records.get(task_id)
            if record is None:
                return {}
            result: dict[str, dict[str, JsonValue]] = {}
            for write in record.plugin_writes.values():
                receipt_id = str(write.receipt.get("receipt_id"))
                result[receipt_id] = {"plugin": write.plugin, "key": write.key,
                                      "mutation": dict(write.mutation), "receipt": dict(write.receipt)}
            return result

    async def mutate_record(self, task_id: str, mutator: Callable[[TaskRecord], None]) -> None:
        """测试观察口：模拟存储损坏（不经过正常提交路径）。"""
        async with self._lock(task_id):
            record = copy.deepcopy(self._records[task_id])
            mutator(record)
            self._records[task_id] = record

    async def corrupt_content(self, digest: str, data: bytes) -> None:
        async with self._content_lock:
            self._content[digest] = bytes(data)


class _FileBackendTx:
    def __init__(self, backend: "FileTaskStoreBackend", task_id: str, base: TaskRecord | None) -> None:
        self._backend = backend
        self._task_id = task_id
        self._base_revision = base.revision if base is not None else None
        self._record = copy.deepcopy(base)
        self._closed = False

    def _require_record(self) -> TaskRecord:
        if self._record is None:
            raise TaskNotFoundError(self._task_id)
        return self._record

    async def task_exists(self) -> bool:
        return self._record is not None

    async def read_input_ref(self) -> ContentRef | None:
        return self._require_record().input_ref

    async def create_task(self, input_ref: ContentRef) -> None:
        if self._record is not None:
            raise TaskAlreadyExistsError(self._task_id)
        self._record = TaskRecord(task_id=self._task_id, input_ref=input_ref)

    async def read_version(self) -> int:
        return self._require_record().version

    async def set_version(self, version: int) -> None:
        self._require_record().version = version

    async def read_snapshot(self) -> TaskSnapshot | None:
        return self._require_record().snapshot

    async def read_snapshot_anchor_version(self) -> int | None:
        return self._require_record().snapshot_anchor_version

    async def write_snapshot(self, snapshot: TaskSnapshot, anchor_version: int) -> None:
        record = self._require_record()
        record.snapshot = copy.deepcopy(snapshot)
        record.snapshot_anchor_version = anchor_version

    async def read_claim(self) -> StoredClaim | None:
        return self._require_record().claim

    async def write_claim(self, claim: StoredClaim | None) -> None:
        self._require_record().claim = copy.deepcopy(claim)

    async def read_claim_generation(self) -> int:
        return self._require_record().claim_generation

    async def write_claim_generation(self, generation: int) -> None:
        self._require_record().claim_generation = generation

    async def read_last_seq(self) -> int:
        events = self._require_record().events
        return events[-1].seq if events else 0

    async def read_events(self, after_seq: int = 0) -> tuple[CommittedEvent, ...]:
        return tuple(_copy_committed(event) for event in self._require_record().events if event.seq > after_seq)

    async def read_event_at(self, seq: int) -> CommittedEvent | None:
        for event in self._require_record().events:
            if event.seq == seq:
                return _copy_committed(event)
        return None

    async def find_event_by_id(self, event_id: str) -> CommittedEvent | None:
        for event in self._require_record().events:
            if event.event_id == event_id:
                return _copy_committed(event)
        return None

    async def find_events_by_type(self, event_type: str) -> tuple[CommittedEvent, ...]:
        return tuple(_copy_committed(event) for event in self._require_record().events if event.type == event_type)

    async def insert_event(self, event: CommittedEvent) -> None:
        record = self._require_record()
        if event.task_id != self._task_id:
            raise EventValidationError("事件不属于当前任务")
        if any(item.seq == event.seq for item in record.events):
            raise EventConflictError(f"事件 seq 已存在: {event.seq}")
        if any(item.event_id == event.event_id for item in record.events):
            raise EventConflictError(f"事件 event_id 已存在: {event.event_id}")
        expected_seq = record.events[-1].seq + 1 if record.events else 1
        if event.seq != expected_seq:
            raise EventConflictError(f"事件 seq 必须连续: 期望 {expected_seq}, 实际 {event.seq}")
        record.events.append(_copy_committed(event))

    async def read_plugin_write(self, key: str) -> PluginWriteRecord | None:
        value = self._require_record().plugin_writes.get(key)
        return copy.deepcopy(value) if value is not None else None

    async def apply_plugin_write(self, plugin: str, mutation: Mapping[str, JsonValue], *, key: str,
                                 mutation_digest: str) -> Mapping[str, JsonValue]:
        record = self._require_record()
        existing = record.plugin_writes.get(key)
        if existing is not None:
            if existing.plugin != plugin or existing.mutation_digest != mutation_digest:
                raise IdempotencyConflictError(f"插件写身份冲突: {key}")
            return copy.deepcopy(dict(existing.receipt))
        normalized = normalize_json(mutation)
        assert isinstance(normalized, dict)
        receipt_id = "receipt:" + hashlib.sha256(
            f"{record.task_id}:{plugin}:{key}:{mutation_digest}".encode("utf-8")).hexdigest()[:32]
        receipt: dict[str, JsonValue] = {
            "receipt_id": receipt_id, "plugin": plugin, "key": key,
            "operation_id": str(normalized.get("operation_id") or ""),
            "mutation_id": str(normalized.get("mutation_id") or ""),
            "mutation_digest": mutation_digest, "committed": True,
        }
        record.plugin_writes[key] = PluginWriteRecord(
            plugin=plugin, key=key, operation_id=str(normalized.get("operation_id") or ""),
            mutation_id=str(normalized.get("mutation_id") or ""), mutation_digest=mutation_digest,
            mutation=normalized, receipt=copy.deepcopy(receipt),
        )
        return copy.deepcopy(receipt)

    async def commit(self) -> None:
        if self._closed:
            raise TaskStoreConflictError("交易已关闭")
        self._closed = True
        await self._backend._commit_tx(self)

    async def rollback(self) -> None:
        self._closed = True


class FileTaskStoreBackend:
    """文件测试后端：每任务 JSON 文档原子替换、内容 blob 不可变。"""

    def __init__(self, directory: str | os.PathLike[str]) -> None:
        self.directory = Path(directory)
        self.tasks_dir = self.directory / "tasks"
        self.content_dir = self.directory / "content"
        self._locks: dict[str, asyncio.Lock] = {}
        self._content_lock = asyncio.Lock()
        self._queue_lock = asyncio.Lock()
        self.fail_next_commit: BaseException | None = None

    def _ensure_dirs(self) -> None:
        self.tasks_dir.mkdir(parents=True, exist_ok=True)
        self.content_dir.mkdir(parents=True, exist_ok=True)

    def _lock(self, task_id: str) -> asyncio.Lock:
        lock = self._locks.get(task_id)
        if lock is None:
            lock = asyncio.Lock()
            self._locks[task_id] = lock
        return lock

    def _task_path(self, task_id: str) -> Path:
        filename = hashlib.sha256(task_id.encode("utf-8")).hexdigest() + ".json"
        return self.tasks_dir / filename

    def _content_path(self, digest: str) -> Path:
        return self.content_dir / (digest.split(":", 1)[1] + ".bin")

    async def now(self) -> str:
        return utc_now_iso()

    async def _atomic_write(self, path: Path, data: bytes) -> None:
        self._ensure_dirs()
        descriptor, temporary = tempfile.mkstemp(dir=path.parent, prefix=".tmp-")
        try:
            with os.fdopen(descriptor, "wb") as stream:
                stream.write(data)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temporary, path)
        finally:
            try:
                os.unlink(temporary)
            except FileNotFoundError:
                pass

    async def put_content(self, ref: ContentRef, data: bytes) -> None:
        async with self._content_lock:
            self._ensure_dirs()
            path = self._content_path(ref.digest)
            if path.exists():
                existing = path.read_bytes()
                if existing != data:
                    raise ContentIntegrityError(f"内容摘要碰撞/损坏: {ref.digest}")
                return
            await self._atomic_write(path, data)

    async def get_content(self, ref: ContentRef) -> bytes | None:
        async with self._content_lock:
            path = self._content_path(ref.digest)
            if not path.exists():
                return None
            return path.read_bytes()

    def _read_record_sync(self, task_id: str) -> TaskRecord | None:
        path = self._task_path(task_id)
        if not path.exists():
            return None
        data = json.loads(path.read_text(encoding="utf-8"))
        return _record_from_dict(data)

    async def load_record(self, task_id: str) -> TaskRecord | None:
        async with self._lock(task_id):
            record = self._read_record_sync(task_id)
            return copy.deepcopy(record) if record is not None else None

    async def begin(self, task_id: str) -> BackendTransaction:
        async with self._lock(task_id):
            base = self._read_record_sync(task_id)
        return _FileBackendTx(self, task_id, base)

    def _all_records_sync(self) -> list[TaskRecord]:
        self._ensure_dirs()
        records: list[TaskRecord] = []
        for path in sorted(self.tasks_dir.glob("*.json")):
            try:
                data = json.loads(path.read_text(encoding="utf-8"))
                records.append(_record_from_dict(data))
            except Exception as exc:
                raise TaskStoreConflictError(f"任务文件损坏: {path.name}: {exc}") from None
        records.sort(key=lambda item: item.task_id)
        return records

    async def list_queue_records(self) -> tuple[TaskQueueRecord, ...]:
        async with self._queue_lock:
            return tuple(_queue_record_from_task_record(record) for record in self._all_records_sync())

    async def claim_next_available(self, *, owner: str, token_digest: str, ttl_seconds: int,
                                   exclude_task_ids: tuple[str, ...]) -> ClaimNextResult | None:
        if type(owner) is not str or not owner:
            raise ValueError("claim_next 需要非空 owner")
        if type(ttl_seconds) is not int or ttl_seconds < 0:
            raise ValueError("ttl_seconds 必须是非负整数")
        excluded = set(exclude_task_ids)
        async with self._queue_lock:
            now = await self.now()
            now_dt = _parse_iso(now)
            expires_at = _format_iso(now_dt + timedelta(seconds=ttl_seconds))
            candidates = [
                _queue_record_from_task_record(item) for item in self._all_records_sync()
                if item.task_id not in excluded
            ]
            candidates = [item for item in candidates if _claimable_record(item, now_dt)]
            candidates.sort(key=lambda item: _claim_candidate_key(item, now_dt))
            for candidate in candidates:
                task_id = candidate.task_id
                async with self._lock(task_id):
                    record = self._read_record_sync(task_id)
                    if record is None:
                        continue
                    fresh = _queue_record_from_task_record(record)
                    if not _claimable_record(fresh, now_dt):
                        continue
                    generation = int(record.claim_generation) + 1
                    updated = copy.deepcopy(record)
                    updated.claim = StoredClaim(owner=owner, generation=generation,
                                                token_digest=token_digest, expires_at=expires_at)
                    updated.claim_generation = generation
                    updated.revision = int(record.revision) + 1
                    encoded = json.dumps(_record_to_dict(updated), ensure_ascii=False,
                                         sort_keys=True, indent=2).encode("utf-8")
                    await self._atomic_write(self._task_path(task_id), encoded)
                    return ClaimNextResult(task_id=task_id, generation=generation, expires_at=expires_at)
            return None

    async def _commit_tx(self, tx: _FileBackendTx) -> None:
        async with self._lock(tx._task_id):
            if self.fail_next_commit is not None:
                exc = self.fail_next_commit
                self.fail_next_commit = None
                raise exc
            current = self._read_record_sync(tx._task_id)
            current_revision = current.revision if current is not None else None
            if current_revision != tx._base_revision:
                raise BackendRevisionConflict(f"并发 revision 冲突: {tx._task_id}")
            if tx._record is None:
                raise TaskNotFoundError(tx._task_id)
            tx._record.revision = (tx._base_revision or 0) + 1
            encoded = json.dumps(_record_to_dict(tx._record), ensure_ascii=False, sort_keys=True, indent=2).encode("utf-8")
            await self._atomic_write(self._task_path(tx._task_id), encoded)

    async def read_plugin_writes(self, task_id: str) -> dict[str, dict[str, JsonValue]]:
        async with self._lock(task_id):
            record = self._read_record_sync(task_id)
            if record is None:
                return {}
            return {str(write.receipt.get("receipt_id")): {"plugin": write.plugin, "key": write.key,
                                                           "mutation": dict(write.mutation),
                                                           "receipt": dict(write.receipt)}
                    for write in record.plugin_writes.values()}


class _StoreContentReader:
    def __init__(self, store: "TransactionalTaskStore") -> None:
        self._store = store

    async def get_content(self, ref: ContentRef) -> bytes:
        return await self._store.get_content(ref)


def _same_event_identity(event: CommittedEvent, draft: EventDraft, task_id: str) -> bool:
    return (
        event.task_id == task_id,
        event.type == draft.type,
        digest_json(event.payload) == digest_json(normalize_json(draft.payload)),
        event.branch_id == draft.branch_id,
        event.node_id == draft.node_id,
        event.visit == draft.visit,
        event.role == draft.role,
        event.stage == draft.stage,
        event.owner_scope == draft.owner_scope,
        event.target_url == draft.target_url,
        digest_json(event.actor) == digest_json(normalize_json(draft.actor)),
        tuple(event.refs) == tuple(draft.refs),
    ) == (True,) * 12


def _unique_key(event_type: str, payload: Mapping[str, JsonValue]) -> str | None:
    if event_type in ("tool.result", "tool.admitted", "tool.transport_started"):
        value = payload.get("call_id")
        return f"call_id:{value}" if isinstance(value, str) and value else None
    if event_type == "model.responded":
        value = payload.get("request_id")
        return f"request_id:{value}" if isinstance(value, str) and value else None
    if event_type == "obligation.satisfied":
        value = payload.get("obligation_id")
        return f"obligation_id:{value}" if isinstance(value, str) and value else None
    if event_type == "business.write":
        value = payload.get("mutation_id")
        return f"mutation_id:{value}" if isinstance(value, str) and value else None
    if event_type == "node.finished":
        node_id = payload.get("node_id")
        visit = payload.get("visit")
        if isinstance(node_id, str) and isinstance(visit, int):
            return f"node:{node_id}:visit:{visit}"
    return None


class _TaskTransactionImpl:
    def __init__(self, store: "TransactionalTaskStore", tx: BackendTransaction, task_id: str, fence: WriteFence,
                 *, expected_seq: int | None, expected_version: int | None) -> None:
        self._store = store
        self._tx = tx
        self._task_id = task_id
        self._fence = fence
        self._expected_seq = expected_seq
        self._expected_version = expected_version
        self._commit_id = "commit:" + uuid4().hex
        self._time: str | None = None
        self._new_events: list[CommittedEvent] = []
        self._result_seqs: list[int] = []
        self._reused_commit_ids: list[str] = []
        self._pending_snapshot: TaskSnapshot | None = None
        self._has_plugin_write = False
        self._closed = False
        self._failed = False

    async def _now(self) -> str:
        if self._time is None:
            self._time = await self._store._backend.now()  # pyright: ignore[reportPrivateUsage]
        return self._time

    async def _abort(self, exc: BaseException) -> None:
        if not self._closed:
            self._closed = True
            self._failed = True
            try:
                await self._tx.rollback()
            except Exception:
                pass
        return exc

    def _ensure_open(self) -> None:
        if self._closed or self._failed:
            raise TaskStoreConflictError("事务已关闭或失败，不能继续写入")

    async def append(self, events: Sequence[EventDraft]) -> tuple[CommittedEvent, ...]:
        self._ensure_open()
        drafts = tuple(events)
        for draft in drafts:
            if not isinstance(draft, EventDraft):
                exc = EventValidationError("append 只接受 EventDraft")
                await self._abort(exc)
                raise exc
            violations = self._store.registry.validate(draft)
            if violations:
                exc = EventValidationError(f"事件 {draft.type!r} 非法: {', '.join(violations)}")
                await self._abort(exc)
                raise exc
        results: list[CommittedEvent] = []
        batch_seen: dict[str, CommittedEvent] = {}
        try:
            for draft in drafts:
                existing = await self._tx.find_event_by_id(draft.event_id)
                if existing is not None:
                    if not _same_event_identity(existing, draft, self._task_id):
                        raise IdempotencyConflictError(f"event_id 重复但内容冲突: {draft.event_id}")
                    results.append(existing)
                    self._result_seqs.append(existing.seq)
                    self._reused_commit_ids.append(existing.commit_id)
                    continue
                if draft.event_id in batch_seen:
                    prev = batch_seen[draft.event_id]
                    if not _same_event_identity(prev, draft, self._task_id):
                        raise IdempotencyConflictError(f"同批 event_id 重复但内容冲突: {draft.event_id}")
                    results.append(prev)
                    self._result_seqs.append(prev.seq)
                    self._reused_commit_ids.append(prev.commit_id)
                    continue
                normalized_payload = normalize_json(draft.payload)
                assert isinstance(normalized_payload, dict)
                normalized_actor = normalize_json(draft.actor)
                assert isinstance(normalized_actor, dict)
                unique = _unique_key(draft.type, normalized_payload)
                if unique is not None:
                    same_type = await self._tx.find_events_by_type(draft.type)
                    matched = next((item for item in same_type if _unique_key(item.type, item.payload) == unique), None)
                    if matched is not None:
                        if matched.payload == normalized_payload and matched.branch_id == draft.branch_id and matched.node_id == draft.node_id:
                            results.append(matched)
                            self._result_seqs.append(matched.seq)
                            self._reused_commit_ids.append(matched.commit_id)
                            continue
                        raise EventConflictError(f"{draft.type} 唯一键冲突: {unique}")
                seq = await self._tx.read_last_seq() + 1
                committed = CommittedEvent(
                    seq=seq, event_id=draft.event_id, task_id=self._task_id, commit_id=self._commit_id,
                    type=draft.type, time=await self._now(), payload=normalized_payload,
                    branch_id=draft.branch_id, node_id=draft.node_id, visit=draft.visit, role=draft.role,
                    stage=draft.stage, owner_scope=draft.owner_scope, target_url=draft.target_url,
                    actor=normalized_actor, refs=tuple(draft.refs),
                    claim_generation=self._fence.generation if self._fence.kind == "claim" else None,
                )
                await self._tx.insert_event(committed)
                self._new_events.append(committed)
                self._result_seqs.append(seq)
                results.append(committed)
                batch_seen[draft.event_id] = committed
            return tuple(results)
        except BaseException as exc:
            await self._abort(exc)
            raise

    async def put_snapshot(self, snapshot: TaskSnapshot) -> None:
        self._ensure_open()
        try:
            if not isinstance(snapshot, TaskSnapshot):
                raise SnapshotValidationError("put_snapshot 需要 TaskSnapshot")
            if snapshot.task_id != self._task_id:
                raise SnapshotValidationError("快照 task_id 与事务任务不符")
            if self._pending_snapshot is not None:
                raise SnapshotValidationError("同一事务只允许写入一个快照")
            validate_snapshot_state(snapshot.state)
            if snapshot.fingerprint != snapshot_fingerprint(
                task_id=snapshot.task_id, snapshot_seq=snapshot.snapshot_seq, version=snapshot.version,
                status=snapshot.status, state=snapshot.state,
            ):
                raise SnapshotValidationError("快照 fingerprint 不一致")
            new_version = await self._tx.read_version() + 1
            if snapshot.version != new_version:
                raise SnapshotValidationError(f"快照 version 必须等于本次提交后的任务版本 {new_version}")
            last_seq = await self._tx.read_last_seq()
            if snapshot.snapshot_seq < 1 or snapshot.snapshot_seq > last_seq:
                raise SnapshotValidationError("快照 snapshot_seq 必须指向已提交事件")
            if await self._tx.read_event_at(snapshot.snapshot_seq) is None:
                raise SnapshotValidationError("快照 snapshot_seq 没有对应已提交事件")
            self._pending_snapshot = copy.deepcopy(snapshot)
        except BaseException as exc:
            await self._abort(exc)
            raise

    async def plugin_write(self, plugin: str, mutation: Mapping[str, JsonValue]) -> Mapping[str, JsonValue]:
        self._ensure_open()
        try:
            if type(plugin) is not str or not plugin:
                raise EventValidationError("plugin 名称不能为空")
            normalized = normalize_json(mutation)
            if not isinstance(normalized, dict):
                raise EventValidationError("plugin mutation 必须是 JSON 对象")
            operation_id = normalized.get("operation_id")
            mutation_id = normalized.get("mutation_id")
            valid_op = type(operation_id) is str and bool(operation_id)
            valid_mut = type(mutation_id) is str and bool(mutation_id)
            if not valid_op and not valid_mut:
                raise EventValidationError("plugin_write 需要稳定的 operation_id 或 mutation_id")
            stable = str(mutation_id) if valid_mut else str(operation_id)
            key = f"{plugin}:{stable}"
            mutation_digest = digest_json(normalized)
            existing = await self._tx.read_plugin_write(key)
            if existing is not None:
                if existing.plugin != plugin or existing.mutation_digest != mutation_digest:
                    raise IdempotencyConflictError(f"plugin_write 身份冲突: {key}")
                return copy.deepcopy(dict(existing.receipt))
            receipt = await self._tx.apply_plugin_write(plugin, normalized, key=key, mutation_digest=mutation_digest)
            self._has_plugin_write = True
            return copy.deepcopy(dict(receipt))
        except BaseException as exc:
            await self._abort(exc)
            raise

    async def commit(self) -> Mapping[str, JsonValue]:
        self._ensure_open()
        changes = bool(self._new_events) or self._has_plugin_write or self._pending_snapshot is not None
        try:
            if changes:
                new_version = await self._tx.read_version() + 1
                if self._pending_snapshot is not None:
                    if self._pending_snapshot.version != new_version:
                        raise SnapshotValidationError(f"快照 version 必须等于任务版本 {new_version}")
                    if self._pending_snapshot.snapshot_seq > await self._tx.read_last_seq():
                        raise SnapshotValidationError("快照不能超前于已提交事件")
                await self._tx.set_version(new_version)
                if self._pending_snapshot is not None:
                    await self._tx.write_snapshot(self._pending_snapshot, anchor_version=new_version)
            await self._tx.commit()
            self._closed = True
        except BackendRevisionConflict as exc:
            await self._abort(exc)
            current = await self._store._backend.load_record(self._task_id)  # pyright: ignore[reportPrivateUsage]
            if current is None:
                raise TaskNotFoundError(self._task_id) from None
            if self._fence.kind == "claim":
                now = await self._store._backend.now()  # pyright: ignore[reportPrivateUsage]
                valid = current.claim is not None and self._store._claim_fence_valid(
                    self._fence, current.claim, now,
                )
                if not valid:
                    raise StaleClaimError("提交时领取代次/令牌已失效") from None
                raise TaskStoreConflictError("并发提交冲突") from None
            if self._fence.kind == "control":
                if self._expected_version is not None and current.version != self._expected_version:
                    raise VersionConflictError("control expected_version CAS 失效") from None
                last_seq = current.events[-1].seq if current.events else 0
                if self._expected_seq is not None and last_seq != self._expected_seq:
                    raise SeqConflictError("control expected_seq 失效") from None
            raise TaskStoreConflictError("并发提交冲突") from None
        except BaseException as exc:
            await self._abort(exc)
            raise
        if self._new_events:
            await self._store._notify(tuple(self._new_events))  # pyright: ignore[reportPrivateUsage]
        result: dict[str, JsonValue] = {"commit_id": self._commit_id, "seqs": list(self._result_seqs)}
        if self._pending_snapshot is not None:
            result["snapshot_seq"] = self._pending_snapshot.snapshot_seq
        if not changes and self._reused_commit_ids:
            result["commit_id"] = self._reused_commit_ids[0]
        return result

    async def rollback(self) -> None:
        if not self._closed:
            self._closed = True
            await self._tx.rollback()


class _LockedTaskTransaction:
    """在 TransactionalTaskStore 的每任务事务锁上包裹后端事务，提交/回滚/异常释放。"""

    def __init__(self, tx: Any, lock: asyncio.Lock) -> None:
        self._tx = tx
        self._lock = lock
        self._released = False

    def _release(self) -> None:
        if not self._released:
            self._released = True
            self._lock.release()

    async def append(self, events: Sequence[EventDraft]) -> tuple[CommittedEvent, ...]:
        try:
            return await self._tx.append(events)
        except BaseException:
            self._release()
            raise

    async def put_snapshot(self, snapshot: TaskSnapshot) -> None:
        try:
            await self._tx.put_snapshot(snapshot)
        except BaseException:
            self._release()
            raise

    async def plugin_write(self, plugin: str, mutation: Mapping[str, JsonValue]) -> Mapping[str, JsonValue]:
        try:
            return await self._tx.plugin_write(plugin, mutation)
        except BaseException:
            self._release()
            raise

    async def commit(self) -> Mapping[str, JsonValue]:
        try:
            return await self._tx.commit()
        finally:
            self._release()

    async def rollback(self) -> None:
        try:
            if not getattr(self._tx, "_closed", False):
                await self._tx.rollback()
        finally:
            self._release()

    def __getattr__(self, name: str) -> Any:
        return getattr(self._tx, name)


class TransactionalTaskStore:
    """可注入后端的事务 TaskStore 实现。"""

    def __init__(self, backend: TaskStoreBackend, *, registry: EventRegistry | None = None,
                 notifier: Any = None) -> None:
        self._backend = backend
        self.registry = registry or build_default_event_registry()
        self._notifier = notifier
        self.notification_errors: list[BaseException] = []
        self.claim_notification_errors: list[BaseException] = []
        self._task_locks: dict[str, asyncio.Lock] = {}
        self._component_states: dict[tuple[str, int, str], dict[tuple[str, str], Any]] = {}

    def _task_lock(self, task_id: str) -> asyncio.Lock:
        lock = self._task_locks.get(task_id)
        if lock is None:
            lock = asyncio.Lock()
            self._task_locks[task_id] = lock
        return lock

    def set_notifier(self, notifier: Any) -> None:
        self._notifier = notifier

    @staticmethod
    def _claim_fence_valid(fence: WriteFence, claim: StoredClaim | None, now: str) -> bool:
        if claim is None:
            return False
        if fence.generation != claim.generation:
            return False
        if fence.claim_token is None:
            return False
        token_digest = digest_bytes(fence.claim_token.encode("utf-8"))
        if token_digest != claim.token_digest:
            return False
        try:
            return _parse_iso(now) < _parse_iso(claim.expires_at)
        except ValueError:
            return False

    async def _notify(self, events: Sequence[CommittedEvent]) -> None:
        if self._notifier is None or not events:
            return
        try:
            notify = getattr(self._notifier, "notify", None)
            if callable(notify):
                result = notify(events)
                if isinstance(result, Awaitable):
                    await result
            elif callable(self._notifier):
                result = self._notifier(events)
                if isinstance(result, Awaitable):
                    await result
        except Exception as exc:
            self.notification_errors.append(exc)

    async def _notify_claim(self, action: str, lease: ClaimLease) -> None:
        notifier = self._notifier
        if notifier is None:
            return
        handler = getattr(notifier, "notify_claim", None)
        if not callable(handler):
            return
        notification = ClaimNotification(
            action=action, task_id=lease.task_id, owner=lease.owner,
            generation=lease.generation, lease=lease if action != "released" else None,
        )
        try:
            result = handler(notification)
            if isinstance(result, Awaitable):
                await result
        except Exception as exc:
            self.claim_notification_errors.append(exc)

    async def put_content(self, data: bytes, *, encoding: str, media_type: str) -> ContentRef:
        if not isinstance(data, (bytes, bytearray)):
            raise TypeError("put_content 只接受 bytes")
        if encoding not in ("utf-8", "bytes"):
            raise ValueError("encoding 只能是 utf-8 或 bytes")
        if type(media_type) is not str or not media_type:
            raise ValueError("media_type 不能为空")
        raw = bytes(data)
        if encoding == "utf-8":
            try:
                raw.decode("utf-8")
            except UnicodeDecodeError:
                raise ValueError("声明 utf-8 编码但内容不可解码") from None
        ref = ContentRef(digest=digest_bytes(raw), size=len(raw), encoding=encoding, media_type=media_type)
        await self._backend.put_content(ref, raw)
        return ref

    async def get_content(self, ref: ContentRef) -> bytes:
        if not isinstance(ref, ContentRef):
            raise ContentIntegrityError("get_content 需要 ContentRef")
        data = await self._backend.get_content(ref)
        if data is None:
            raise ContentIntegrityError(f"内容不存在: {ref.digest}")
        if len(data) != ref.size or digest_bytes(data) != ref.digest:
            raise ContentIntegrityError(f"内容摘要/大小不符: {ref.digest}")
        return bytes(data)

    async def create_task(self, task_id: str, *, input_ref: ContentRef,
                          events: Sequence[EventDraft]) -> CommittedEvent:
        if type(task_id) is not str or not task_id:
            raise EventValidationError("task_id 不能为空")
        if not isinstance(input_ref, ContentRef):
            raise EventValidationError("input_ref 必须是 ContentRef")
        drafts = tuple(events)
        if not drafts:
            raise EventValidationError("create_task 至少需要一个事件（含 task.created）")
        if drafts[0].type != "task.created":
            raise EventValidationError("create_task 第一个事件必须是 task.created")
        task_created_count = sum(1 for draft in drafts if draft.type == "task.created")
        if task_created_count != 1:
            raise EventValidationError("create_task 只允许一个 task.created 事件")
        seen_ids: set[str] = set()
        for draft in drafts:
            violations = self.registry.validate(draft)
            if violations:
                raise EventValidationError(f"事件 {draft.type!r} 非法: {', '.join(violations)}")
            if draft.event_id in seen_ids:
                raise IdempotencyConflictError(f"create_task 中 event_id 重复: {draft.event_id}")
            seen_ids.add(draft.event_id)
        payload0 = normalize_json(drafts[0].payload)
        assert isinstance(payload0, dict)
        if payload0.get("task_id") != task_id:
            raise EventValidationError("task.created payload.task_id 与 create_task 不一致")
        if payload0.get("input_ref") != input_ref.as_dict():
            raise EventValidationError("task.created payload.input_ref 与 input_ref 不一致")
        if payload0.get("input_digest") != input_ref.digest:
            raise EventValidationError("task.created payload.input_digest 与 input_ref 不一致")
        await self.get_content(input_ref)
        tx = await self._backend.begin(task_id)
        committed: list[CommittedEvent] = []
        try:
            if await tx.task_exists():
                raise TaskAlreadyExistsError(task_id)
            await tx.create_task(input_ref)
            now = await self._backend.now()
            commit_id = "commit:" + uuid4().hex
            seq = 0
            for draft in drafts:
                seq += 1
                normalized_payload = normalize_json(draft.payload)
                normalized_actor = normalize_json(draft.actor)
                assert isinstance(normalized_payload, dict) and isinstance(normalized_actor, dict)
                event = CommittedEvent(
                    seq=seq, event_id=draft.event_id, task_id=task_id, commit_id=commit_id,
                    type=draft.type, time=now, payload=normalized_payload, branch_id=draft.branch_id,
                    node_id=draft.node_id, visit=draft.visit, role=draft.role, stage=draft.stage,
                    owner_scope=draft.owner_scope, target_url=draft.target_url, actor=normalized_actor,
                    refs=tuple(draft.refs), claim_generation=None,
                )
                await tx.insert_event(event)
                committed.append(event)
            await tx.set_version(1)
            await tx.commit()
        except TaskAlreadyExistsError:
            await tx.rollback()
            raise
        except BackendRevisionConflict:
            await tx.rollback()
            raise TaskAlreadyExistsError(task_id) from None
        except BaseException:
            await tx.rollback()
            raise
        await self._notify(tuple(committed))
        return committed[0]

    async def begin(self, task_id: str, fence: WriteFence, *, expected_seq: int | None = None,
                    expected_version: int | None = None) -> TaskTransaction:
        if not isinstance(fence, WriteFence):
            raise ValueError("begin 需要 WriteFence")
        if fence.task_id != task_id:
            raise ValueError("WriteFence.task_id 与任务不一致")
        if fence.kind == "create":
            raise ValueError("创建任务请使用 create_task（create fence 不用于 begin）")
        if expected_seq is not None and (type(expected_seq) is not int or expected_seq < 0):
            raise ValueError("expected_seq 必须是非负整数")
        lock = self._task_lock(task_id)
        await lock.acquire()
        tx = None
        try:
            tx = await self._backend.begin(task_id)
            if not await tx.task_exists():
                raise TaskNotFoundError(task_id)
            version = await tx.read_version()
            last_seq = await tx.read_last_seq()
            if expected_version is not None and version != expected_version:
                raise VersionConflictError(f"expected_version {expected_version} != {version}")
            if expected_seq is not None and last_seq != expected_seq:
                raise SeqConflictError(f"expected_seq {expected_seq} != {last_seq}")
            if fence.expected_version is not None and version != fence.expected_version:
                raise VersionConflictError(f"fence expected_version {fence.expected_version} != {version}")
            if fence.kind == "claim":
                claim = await tx.read_claim()
                now = await self._backend.now()
                if not self._claim_fence_valid(fence, claim, now):
                    raise StaleClaimError("领取代次/令牌无效或已过期")
            elif fence.kind == "control":
                pass
            else:
                raise ValueError(f"未知 fence.kind: {fence.kind}")
            return _LockedTaskTransaction(
                _TaskTransactionImpl(self, tx, task_id, fence, expected_seq=expected_seq,
                                     expected_version=expected_version), lock,
            )
        except BaseException:
            if tx is not None:
                try:
                    await tx.rollback()
                except Exception:
                    pass
            lock.release()
            raise

    def _drop_older_components(self, task_id: str, generation: int) -> None:
        for key in tuple(self._component_states):
            if key[0] == task_id and key[1] < generation:
                self._component_states.pop(key, None)

    async def acquire_claim(self, task_id: str, owner: str, *, ttl_seconds: int) -> ClaimLease:
        if type(owner) is not str or not owner:
            raise ValueError("owner 不能为空")
        if type(ttl_seconds) is not int or ttl_seconds < 0:
            raise ValueError("ttl_seconds 必须是非负整数")
        return await self._acquire_claim_locked(task_id, owner, ttl_seconds=ttl_seconds)

    async def _acquire_claim_locked(self, task_id: str, owner: str, *, ttl_seconds: int) -> ClaimLease:
        for _ in range(16):
            tx = await self._backend.begin(task_id)
            try:
                if not await tx.task_exists():
                    raise TaskNotFoundError(task_id)
                now = await self._backend.now()
                generation = await tx.read_claim_generation() + 1
                token = secrets.token_urlsafe(32)
                token_digest = digest_bytes(token.encode("utf-8"))
                expires_at = _format_iso(_parse_iso(now) + timedelta(seconds=ttl_seconds))
                await tx.write_claim(StoredClaim(owner=owner, generation=generation,
                                                  token_digest=token_digest, expires_at=expires_at))
                await tx.write_claim_generation(generation)
                await tx.commit()
                self._drop_older_components(task_id, generation)
                lease = IssuedClaimLease(task_id=task_id, owner=owner, generation=generation,
                                         token_digest=token_digest, expires_at=expires_at, _token=token)
                await self._notify_claim("claimed", lease)
                return lease
            except BackendRevisionConflict:
                await tx.rollback()
                continue
            except BaseException:
                await tx.rollback()
                raise
        raise TaskStoreConflictError("acquire_claim 并发冲突重试耗尽")

    async def renew_claim(self, lease: ClaimLease, *, ttl_seconds: int) -> ClaimLease:
        if not isinstance(lease, ClaimLease):
            raise ValueError("renew_claim 需要 ClaimLease")
        if type(ttl_seconds) is not int or ttl_seconds < 0:
            raise ValueError("ttl_seconds 必须是非负整数")
        return await self._renew_claim_locked(lease, ttl_seconds=ttl_seconds)

    async def _renew_claim_locked(self, lease: ClaimLease, *, ttl_seconds: int) -> ClaimLease:
        for _ in range(16):
            tx = await self._backend.begin(lease.task_id)
            try:
                if not await tx.task_exists():
                    raise TaskNotFoundError(lease.task_id)
                claim = await tx.read_claim()
                now = await self._backend.now()
                if (claim is None or claim.generation != lease.generation
                        or claim.token_digest != lease.token_digest or claim.owner != lease.owner):
                    raise StaleClaimError("续租失败：租约代次/令牌不匹配")
                if _parse_iso(now) >= _parse_iso(claim.expires_at):
                    raise StaleClaimError("续租失败：租约已过期")
                expires_at = _format_iso(_parse_iso(now) + timedelta(seconds=ttl_seconds))
                await tx.write_claim(StoredClaim(owner=claim.owner, generation=claim.generation,
                                                  token_digest=claim.token_digest, expires_at=expires_at))
                await tx.commit()
                token = lease.token
                if token is not None:
                    renewed = IssuedClaimLease(task_id=lease.task_id, owner=lease.owner,
                                               generation=lease.generation, token_digest=lease.token_digest,
                                               expires_at=expires_at, _token=token)
                else:
                    renewed = ClaimLease(task_id=lease.task_id, owner=lease.owner, generation=lease.generation,
                                         token_digest=lease.token_digest, expires_at=expires_at)
                await self._notify_claim("renewed", renewed)
                return renewed
            except BackendRevisionConflict:
                await tx.rollback()
                continue
            except BaseException:
                await tx.rollback()
                raise
        raise TaskStoreConflictError("renew_claim 并发冲突重试耗尽")

    async def release_claim(self, lease: ClaimLease) -> None:
        if not isinstance(lease, ClaimLease):
            raise ValueError("release_claim 需要 ClaimLease")
        await self._release_claim_locked(lease)

    async def _release_claim_locked(self, lease: ClaimLease) -> None:
        for _ in range(16):
            tx = await self._backend.begin(lease.task_id)
            try:
                if not await tx.task_exists():
                    raise TaskNotFoundError(lease.task_id)
                claim = await tx.read_claim()
                if (claim is None or claim.generation != lease.generation
                        or claim.token_digest != lease.token_digest or claim.owner != lease.owner):
                    raise StaleClaimError("释放失败：租约代次/令牌不匹配")
                await tx.write_claim(None)
                await tx.commit()
                self._component_states.pop((lease.task_id, lease.generation, lease.token_digest), None)
                await self._notify_claim("released", lease)
                return
            except BackendRevisionConflict:
                await tx.rollback()
                continue
            except BaseException:
                await tx.rollback()
                raise
        raise TaskStoreConflictError("release_claim 并发冲突重试耗尽")

    async def observe_claim(self, task_id: str) -> ClaimLease | None:
        record = await self._backend.load_record(task_id)
        if record is None:
            raise TaskNotFoundError(task_id)
        if record.claim is None:
            return None
        now = await self._backend.now()
        try:
            if _parse_iso(now) >= _parse_iso(record.claim.expires_at):
                return None
        except ValueError:
            return None
        return ClaimLease(task_id=task_id, owner=record.claim.owner, generation=record.claim.generation,
                          token_digest=record.claim.token_digest, expires_at=record.claim.expires_at)

    async def task_queue_view(self) -> TaskQueueView:
        now = await self._backend.now()
        try:
            now_dt = _parse_iso(now)
        except ValueError as exc:
            raise TaskStoreConflictError(f"后端时间非法: {exc}") from None
        records = await self._backend.list_queue_records()
        seen: set[str] = set()
        entries: list[TaskQueueEntry] = []
        for record in records:
            if not isinstance(record, TaskQueueRecord):
                raise TaskStoreConflictError("list_queue_records 返回非法记录")
            if type(record.task_id) is not str or not record.task_id or record.task_id in seen:
                raise TaskStoreConflictError("队列记录 task_id 非法或重复")
            seen.add(record.task_id)
            claim = record.claim
            active, expired = _claim_state(claim, now_dt)
            ready = _queue_ready(record.next_run_at, now_dt)
            status = str(record.status)
            recovery_candidate = ((not bool(record.terminal)) and claim is not None and expired
                                  and ready and status not in NON_CLAIMABLE_TASK_STATUSES)
            entries.append(TaskQueueEntry(
                task_id=record.task_id, status=status, terminal=bool(record.terminal),
                claim_owner=claim.owner if claim is not None else None,
                claim_generation=int(record.claim_generation),
                claim_expires_at=claim.expires_at if claim is not None else None,
                claim_active=active, recovery_candidate=recovery_candidate,
                version=int(record.version), revision=int(record.revision), last_seq=int(record.last_seq),
                next_run_at=record.next_run_at, retry_count=int(record.retry_count), ready=ready,
            ))
        entries.sort(key=lambda item: (0 if item.recovery_candidate else 1,
                                       item.next_run_at or "", item.task_id))
        return TaskQueueView(
            generated_at=now,
            claimable=tuple(item for item in entries if item.claimable),
            recovery=tuple(item for item in entries if item.recovery_candidate),
            active=tuple(item for item in entries if not item.terminal and item.claim_active),
            terminal=tuple(item for item in entries if item.terminal),
        )

    async def list_claimable_tasks(self) -> tuple[TaskQueueEntry, ...]:
        return (await self.task_queue_view()).claimable

    async def claim_next_task(self, owner: str, *, ttl_seconds: int,
                              exclude_task_ids: Sequence[str] = ()) -> ClaimLease | None:
        if type(owner) is not str or not owner:
            raise ValueError("owner 不能为空")
        if type(ttl_seconds) is not int or ttl_seconds < 0:
            raise ValueError("ttl_seconds 必须是非负整数")
        excludes = tuple(dict.fromkeys(exclude_task_ids))
        for item in excludes:
            if type(item) is not str or not item:
                raise ValueError("exclude_task_ids 必须是非空字符串序列")
        token = secrets.token_urlsafe(32)
        token_digest = digest_bytes(token.encode("utf-8"))
        result = await self._backend.claim_next_available(
            owner=owner, token_digest=token_digest, ttl_seconds=ttl_seconds, exclude_task_ids=excludes,
        )
        if result is None:
            return None
        if not isinstance(result, ClaimNextResult):
            raise TaskStoreConflictError("claim_next_available 返回非法结果")
        if (type(result.task_id) is not str or not result.task_id or result.task_id in excludes
                or type(result.generation) is not int or result.generation < 1
                or type(result.expires_at) is not str or not result.expires_at):
            raise TaskStoreConflictError("claim_next_available 返回结果字段非法")
        self._drop_older_components(result.task_id, result.generation)
        lease = IssuedClaimLease(task_id=result.task_id, owner=owner, generation=result.generation,
                                 token_digest=token_digest, expires_at=result.expires_at, _token=token)
        await self._notify_claim("claimed", lease)
        return lease

    async def load(self, task_id: str, *, snapshot: bool = True) -> TaskView:
        record = await self._backend.load_record(task_id)
        if record is None:
            raise TaskNotFoundError(task_id)
        if record.version < 1 and record.events:
            raise SnapshotValidationError("任务版本非法")
        seen_event_ids: set[str] = set()
        events: list[CommittedEvent] = []
        for index, event in enumerate(record.events, start=1):
            if event.seq != index:
                raise SnapshotValidationError(f"事件序号不连续: 期望 {index}, 实际 {event.seq}")
            if event.task_id != task_id:
                raise SnapshotValidationError("事件 task_id 与任务不符")
            if event.event_id in seen_event_ids:
                raise SnapshotValidationError(f"事件 event_id 重复: {event.event_id}")
            seen_event_ids.add(event.event_id)
            if not event.commit_id or not event.time:
                raise SnapshotValidationError("事件缺少 commit_id/time")
            draft = EventDraft(event_id=event.event_id, type=event.type, payload=event.payload,
                               branch_id=event.branch_id, node_id=event.node_id, visit=event.visit,
                               role=event.role, stage=event.stage, owner_scope=event.owner_scope,
                               target_url=event.target_url, actor=event.actor, refs=tuple(event.refs))
            violations = self.registry.validate(draft)
            if violations:
                raise SnapshotValidationError(f"事件 seq={event.seq} 无效: {', '.join(violations)}")
            events.append(event)
        last_seq = len(events)
        snap: TaskSnapshot | None = None
        if snapshot and record.snapshot is not None:
            candidate = record.snapshot
            try:
                validate_snapshot_state(candidate.state)
                expected_fp = snapshot_fingerprint(task_id=candidate.task_id, snapshot_seq=candidate.snapshot_seq,
                                                   version=candidate.version, status=candidate.status,
                                                   state=candidate.state)
                if candidate.fingerprint != expected_fp:
                    raise SnapshotValidationError("快照 fingerprint 不一致")
            except SnapshotValidationError:
                raise
            except Exception as exc:
                raise SnapshotValidationError(str(exc)) from None
            if candidate.task_id != task_id:
                raise SnapshotValidationError("快照 task_id 与任务不符")
            if record.snapshot_anchor_version != candidate.version:
                raise SnapshotValidationError("快照 version 与提交锚点不一致")
            if candidate.version > record.version or candidate.version < 1:
                raise SnapshotValidationError("快照 version 超出任务版本范围")
            if candidate.snapshot_seq < 1 or candidate.snapshot_seq > last_seq:
                raise SnapshotValidationError("快照 snapshot_seq 不在已提交事件范围内")
            if events[candidate.snapshot_seq - 1].seq != candidate.snapshot_seq:
                raise SnapshotValidationError("快照 snapshot_seq 缺少对应事件")
            snap = copy.deepcopy(candidate)
        if snap is not None:
            tail = tuple(_copy_committed(event) for event in events if event.seq > snap.snapshot_seq)
        else:
            tail = tuple(_copy_committed(event) for event in events)
        history = tuple(_copy_committed(event) for event in events)
        claim: ClaimLease | None = None
        if record.claim is not None:
            now = await self._backend.now()
            try:
                if _parse_iso(now) < _parse_iso(record.claim.expires_at):
                    claim = ClaimLease(task_id=task_id, owner=record.claim.owner,
                                       generation=record.claim.generation, token_digest=record.claim.token_digest,
                                       expires_at=record.claim.expires_at)
            except ValueError:
                claim = None
        return TaskView(task_id=task_id, snapshot=snap, events=tail, history=history, claim=claim,
                        content=_StoreContentReader(self), version=record.version, last_seq=last_seq)


__all__ = [
    "BackendTransaction", "ClaimNotification", "FileTaskStoreBackend", "InMemoryTaskStoreBackend",
    "NON_CLAIMABLE_TASK_STATUSES", "PluginWriteRecord", "StoredClaim", "TaskRecord", "TaskStore",
    "TaskStoreBackend", "TaskTransaction", "TransactionalTaskStore", "derive_task_queue_state",
]
