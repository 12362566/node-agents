"""只读模型时间轴与请求明细投影：仅来自 TaskStore/规范事件日志，不读磁盘旧索引。"""
from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import datetime
from typing import Any

from .contracts import (
    CommittedEvent, ContentRef, ContentReader, JsonValue, TaskView, content_ref_from_dict,
    digest_bytes, is_content_ref_shape, normalize_json,
)
from .cursors import OpaqueCursorCodec
from .errors import ProjectionError, UnknownCursorError
from .task_store import TaskStore

_MODEL_EVENT_TYPES = ("model.requested", "model.responded", "model.failed")
_MESSAGE_EVENT_TYPES = ("message.instruction", "message.reference", "model.responded", "tool.result")


def _iso_ms(value: str) -> int | None:
    if type(value) is not str or not value:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except (TypeError, ValueError):
        return None
    if parsed.tzinfo is None:
        return None
    return int(parsed.timestamp() * 1000)


@dataclass(frozen=True)
class ModelTimelineItem:
    """一次模型请求的逻辑时间轴条目；未知时间/耗时显式为 None，pending 不伪造结束。"""

    task_id: str
    recorder_id: str
    request_id: str
    purpose: str
    started_at: str
    ended_at: str | None
    duration_ms: int | None
    state: str
    attempts: int
    failure_count: int
    model: str
    target_url: str | None
    node_id: str | None
    visit: int | None
    phase: str
    error: str | None = None
    source: str = "llm_request"
    timing_scope: str = "logical_request"
    first_chunk_at: str | None = None
    execution_session_id: str | None = None
    content_recorded: bool = True
    detail_available: bool = True

    @property
    def method(self) -> str:
        return self.purpose

    def as_dict(self) -> dict[str, JsonValue]:
        result: dict[str, JsonValue] = {
            "task_id": self.task_id, "recorder_id": self.recorder_id,
            "request_id": self.request_id, "purpose": self.purpose, "method": self.purpose,
            "started_at": self.started_at, "ended_at": self.ended_at,
            "duration_ms": self.duration_ms, "state": self.state,
            "attempts": self.attempts, "failure_count": self.failure_count,
            "model": self.model, "target_url": self.target_url,
            "investigation_node_id": self.node_id, "node_id": self.node_id,
            "visit": self.visit, "phase": self.phase, "source": self.source,
            "timing_scope": self.timing_scope, "first_chunk_at": self.first_chunk_at,
            "execution_session_id": self.execution_session_id,
            "content_recorded": self.content_recorded, "detail_available": self.detail_available,
        }
        if self.error is not None:
            result["error"] = self.error
        return result


@dataclass(frozen=True)
class ModelTimelinePage:
    task_id: str
    items: tuple[ModelTimelineItem, ...]
    next_cursor: str | None
    has_more: bool
    completeness: str

    @property
    def availability(self) -> str:
        return "available" if self.items else "unavailable"


@dataclass(frozen=True)
class ResolvedModelMessage:
    seq: int
    event_id: str
    type: str
    message_id: str
    role: str
    kind: str | None
    content: str
    content_digest: str

    def as_dict(self) -> dict[str, JsonValue]:
        return {
            "seq": self.seq, "event_id": self.event_id, "type": self.type,
            "message_id": self.message_id, "role": self.role, "kind": self.kind,
            "content": self.content, "content_digest": self.content_digest,
        }


@dataclass(frozen=True)
class ModelRequestEventRecord:
    seq: int
    event_id: str
    type: str
    time: str
    payload: Mapping[str, JsonValue]
    resolved_content: str | None = None
    resolved_content_digest: str | None = None
    resolved_messages: tuple[ResolvedModelMessage, ...] = ()

    def as_dict(self) -> dict[str, JsonValue]:
        result: dict[str, JsonValue] = {
            "seq": self.seq, "event_id": self.event_id, "type": self.type,
            "time": self.time, "payload": dict(self.payload),
        }
        if self.resolved_content is not None:
            result["resolved_content"] = self.resolved_content
            result["resolved_content_digest"] = self.resolved_content_digest or ""
        if self.type == "model.requested":
            result["resolved_messages"] = [item.as_dict() for item in self.resolved_messages]
        return result


@dataclass(frozen=True)
class ModelRequestDetail:
    task_id: str
    recorder_id: str
    request_id: str
    availability: str
    events: tuple[ModelRequestEventRecord, ...] = ()
    serialized_content: str = ""
    content_hash: str = ""
    content_recorded: bool | None = None

    @property
    def total_chars(self) -> int:
        return len(self.serialized_content)

    def page(self, *, offset: int = 0, max_chars: int = 4096) -> "ModelRequestDetailPage":
        if type(offset) is not int or isinstance(offset, bool) or offset < 0:
            raise ProjectionError("请求明细 offset 必须是非负整数")
        if type(max_chars) is not int or isinstance(max_chars, bool) or max_chars < 1:
            raise ProjectionError("请求明细 max_chars 必须是正整数")
        if self.availability != "available":
            return ModelRequestDetailPage(
                task_id=self.task_id, recorder_id=self.recorder_id, request_id=self.request_id,
                availability="unavailable", content_recorded=None, content="", offset=offset,
                next_offset=None, total_chars=0, truncated=False, content_hash="",
            )
        total = len(self.serialized_content)
        if offset > total:
            raise ProjectionError("请求明细 offset 超过 total_chars")
        chunk = self.serialized_content[offset:offset + max_chars]
        next_offset = offset + len(chunk)
        more = next_offset < total
        return ModelRequestDetailPage(
            task_id=self.task_id, recorder_id=self.recorder_id, request_id=self.request_id,
            availability="available", content_recorded=True, content=chunk, offset=offset,
            next_offset=next_offset if more else None, total_chars=total, truncated=more,
            content_hash=self.content_hash,
        )


@dataclass(frozen=True)
class ModelRequestDetailPage:
    task_id: str
    recorder_id: str
    request_id: str
    availability: str
    content_recorded: bool | None
    content: str
    offset: int
    next_offset: int | None
    total_chars: int
    truncated: bool
    content_hash: str


def _assert_history(view: TaskView) -> tuple[CommittedEvent, ...]:
    history = tuple(view.history)
    if [event.seq for event in history] != list(range(1, len(history) + 1)):
        raise ProjectionError("事件历史 seq 不连续")
    return history


def _build_timeline_items(view: TaskView) -> list[ModelTimelineItem]:
    history = _assert_history(view)
    records: dict[str, dict[str, Any]] = {}
    order: list[str] = []
    for event in history:
        payload = event.payload if isinstance(event.payload, Mapping) else {}
        if event.type not in _MODEL_EVENT_TYPES:
            continue
        request_id = payload.get("request_id")
        if type(request_id) is not str or not request_id:
            raise ProjectionError(f"{event.type} 缺少 request_id")
        if event.type == "model.requested":
            if request_id in records:
                raise ProjectionError(f"model.requested 重复: {request_id}")
            raw_binding = payload.get("binding")
            binding: Mapping[str, Any] = raw_binding if isinstance(raw_binding, Mapping) else {}
            visit = event.visit if type(event.visit) is int and event.visit > 0 else None
            records[request_id] = {
                "request_id": request_id,
                "purpose": str(payload.get("purpose") or ""),
                "started_at": event.time, "ended_at": None, "state": "pending",
                "model": str(binding.get("model") or ""),
                "target_url": event.target_url, "node_id": event.node_id, "visit": visit,
                "phase": str(event.stage or ""),
                "failure_count": 0, "max_failure_attempt": 0,
                "responded": False, "terminal_failed": False, "error": None,
            }
            order.append(request_id)
        elif event.type == "model.failed":
            record = records.get(request_id)
            if record is None:
                raise ProjectionError(f"model.failed 没有对应 model.requested: {request_id}")
            if record["responded"] or record["terminal_failed"]:
                raise ProjectionError(f"model.failed 出现在终态之后: {request_id}")
            attempt = payload.get("attempt")
            if type(attempt) is not int or isinstance(attempt, bool) or attempt < 1:
                raise ProjectionError(f"model.failed attempt 非法: {request_id}")
            record["failure_count"] = int(record["failure_count"]) + 1
            record["max_failure_attempt"] = max(int(record["max_failure_attempt"]), attempt)
            if payload.get("terminal") is True:
                record["terminal_failed"] = True
                record["state"] = "failed"
                record["ended_at"] = event.time
                record["error"] = str(payload.get("error_message") or payload.get("error_class") or "")
        elif event.type == "model.responded":
            record = records.get(request_id)
            if record is None:
                raise ProjectionError(f"model.responded 没有对应 model.requested: {request_id}")
            if record["responded"] or record["terminal_failed"]:
                raise ProjectionError(f"model.responded 重复或出现在终态失败之后: {request_id}")
            record["responded"] = True
            record["state"] = "succeeded"
            record["ended_at"] = event.time
    items: list[ModelTimelineItem] = []
    for request_id in order:
        record = records[request_id]
        state = str(record["state"])
        failure_count = int(record["failure_count"])
        max_failure_attempt = int(record["max_failure_attempt"])
        if state == "succeeded":
            attempts = max(1, max_failure_attempt + 1, failure_count + 1)
        else:
            attempts = max(1, max_failure_attempt)
        started_at = str(record["started_at"])
        ended_at = record["ended_at"] if isinstance(record["ended_at"], str) else None
        duration_ms: int | None = None
        if state != "pending" and ended_at is not None:
            start_ms = _iso_ms(started_at)
            end_ms = _iso_ms(ended_at)
            if start_ms is not None and end_ms is not None and end_ms >= start_ms:
                duration_ms = end_ms - start_ms
        error = record["error"] if state == "failed" else None
        items.append(ModelTimelineItem(
            task_id=view.task_id, recorder_id="event_log", request_id=request_id,
            purpose=str(record["purpose"]), started_at=started_at, ended_at=ended_at,
            duration_ms=duration_ms, state=state, attempts=attempts,
            failure_count=failure_count, model=str(record["model"]),
            target_url=record["target_url"] if isinstance(record["target_url"], str) else None,
            node_id=record["node_id"] if isinstance(record["node_id"], str) else None,
            visit=record["visit"] if isinstance(record["visit"], int) else None,
            phase=str(record["phase"]), error=error,
            content_recorded=state == "succeeded", detail_available=True,
        ))
    return items


def project_model_timeline(view: TaskView, *, limit: int = 100, after_cursor: str | None = None,
                           ) -> ModelTimelinePage:
    """只读模型时间轴：规范事件日志单遍投影、不透明游标分页、未知耗时为 null。"""
    if type(limit) is not int or isinstance(limit, bool) or limit < 1:
        raise ProjectionError("模型时间轴 limit 必须是正整数")
    items = _build_timeline_items(view)
    items.sort(key=lambda item: (item.started_at, item.recorder_id, item.request_id))
    if not items:
        completeness = "unavailable"
    elif any(item.state == "pending" for item in items):
        completeness = "partial"
    else:
        completeness = "complete"
    codec = OpaqueCursorCodec(kind="model_timeline")
    if after_cursor is not None:
        payload = codec.decode(after_cursor)
        if payload.get("task_id") != view.task_id:
            raise UnknownCursorError("模型时间轴游标不属于当前任务")
        after = payload.get("after")
        if (not isinstance(after, list) or len(after) != 3
                or any(type(value) is not str for value in after)):
            raise UnknownCursorError("模型时间轴游标损坏")
        key = (after[0], after[1], after[2])
        items = [item for item in items
                 if (item.started_at, item.recorder_id, item.request_id) > key]
    page = items[:limit]
    has_more = len(items) > limit
    next_cursor: str | None = None
    if page and has_more:
        last = page[-1]
        next_cursor = codec.encode({
            "task_id": view.task_id,
            "after": [last.started_at, last.recorder_id, last.request_id],
        })
    return ModelTimelinePage(
        task_id=view.task_id, items=tuple(page), next_cursor=next_cursor,
        has_more=has_more, completeness=completeness,
    )


async def load_model_timeline(store: TaskStore, task_id: str, *, limit: int = 100,
                              after_cursor: str | None = None) -> ModelTimelinePage:
    view = await store.load(task_id)
    return project_model_timeline(view, limit=limit, after_cursor=after_cursor)


async def _read_model_text(reader: ContentReader, ref: ContentRef, cache: dict[str, str]) -> tuple[str, str]:
    cached = cache.get(ref.digest)
    if cached is not None:
        return cached, ref.digest
    method = getattr(reader, "get_content", None)
    if not callable(method):
        raise ProjectionError("请求明细需要提供 get_content 的内容读取端口")
    raw = method(ref)
    if hasattr(raw, "__await__"):
        raw = await raw
    if isinstance(raw, str):
        data = raw.encode("utf-8")
    elif isinstance(raw, (bytes, bytearray)):
        data = bytes(raw)
    else:
        raise ProjectionError("内容读取端口必须返回 bytes/bytearray/str")
    if len(data) != ref.size or digest_bytes(data) != ref.digest:
        raise ProjectionError("请求明细内容与 ContentRef 摘要/长度不一致")
    text = data.decode("utf-8", errors="replace")
    cache[ref.digest] = text
    return text, ref.digest


def _ref_from_payload(value: Any, *, field: str) -> ContentRef:
    if not is_content_ref_shape(value):
        raise ProjectionError(f"{field} 不是合法 ContentRef")
    return content_ref_from_dict(value, path=field)


async def _resolve_request_messages(view: TaskView, payload: Mapping[str, JsonValue],
                                    reader: ContentReader, cache: dict[str, str],
                                    ) -> tuple[ResolvedModelMessage, ...]:
    message_ids_value = payload.get("message_ids")
    message_ids: set[str] = set()
    if isinstance(message_ids_value, list):
        for item in message_ids_value:
            if type(item) is str and item:
                message_ids.add(item)
    seq_range: tuple[int, int] | None = None
    raw_range = payload.get("seq_range")
    if isinstance(raw_range, Mapping):
        start = raw_range.get("from")
        end = raw_range.get("to")
        if type(start) is int and type(end) is int and start <= end:
            seq_range = (start, end)
    selected: list[ResolvedModelMessage] = []
    for event in _assert_history(view):
        if event.type not in _MESSAGE_EVENT_TYPES:
            continue
        event_payload = event.payload if isinstance(event.payload, Mapping) else {}
        message_id: str | None = None
        role = ""
        kind: str | None = None
        content_ref_value: Any = None
        if event.type == "message.instruction":
            candidate = event_payload.get("message_id")
            if isinstance(candidate, str):
                message_id = candidate
            role = "user"
            content_ref_value = event_payload.get("content_ref")
        elif event.type == "message.reference":
            candidate = event_payload.get("message_id")
            if isinstance(candidate, str):
                message_id = candidate
            role = "assistant"
            candidate_kind = event_payload.get("kind")
            kind = candidate_kind if isinstance(candidate_kind, str) else None
            content_ref_value = event_payload.get("content_ref")
        elif event.type == "model.responded":
            candidate = event_payload.get("message_id")
            if isinstance(candidate, str):
                message_id = candidate
            role = "assistant"
            kind = "model_reply"
            content_ref_value = event_payload.get("content_ref")
        elif event.type == "tool.result":
            call_id = event_payload.get("call_id")
            if isinstance(call_id, str) and call_id:
                message_id = f"tool-result:{call_id}"
            role = "tool"
            kind = "tool_result"
            content_ref_value = event_payload.get("model_message_ref")
        matched = False
        if message_id is not None and message_id in message_ids:
            matched = True
        if seq_range is not None and seq_range[0] <= event.seq <= seq_range[1]:
            matched = True
        if not matched or message_id is None:
            continue
        ref = _ref_from_payload(content_ref_value, field=f"{event.type}.content_ref")
        content, digest = await _read_model_text(reader, ref, cache)
        selected.append(ResolvedModelMessage(
            seq=event.seq, event_id=event.event_id, type=event.type, message_id=message_id,
            role=role, kind=kind, content=content, content_digest=digest,
        ))
    return tuple(selected)


async def project_model_request_detail(
    view: TaskView, *, reader: ContentReader, request_id: str, recorder_id: str = "event_log",
    ) -> ModelRequestDetail:
    """读取一个模型请求的规范事件明细并解析 ContentRef（原文保留，不读磁盘索引）。"""
    if type(request_id) is not str or not request_id:
        raise ProjectionError("请求明细 request_id 不能为空")
    if recorder_id != "event_log":
        return ModelRequestDetail(
            task_id=view.task_id, recorder_id=recorder_id, request_id=request_id,
            availability="unavailable", content_recorded=None,
        )
    history = _assert_history(view)
    events = [event for event in history
              if event.type in _MODEL_EVENT_TYPES
              and isinstance(event.payload, Mapping)
              and event.payload.get("request_id") == request_id]
    if not events:
        return ModelRequestDetail(
            task_id=view.task_id, recorder_id=recorder_id, request_id=request_id,
            availability="unavailable", content_recorded=None,
        )
    cache: dict[str, str] = {}
    records: list[ModelRequestEventRecord] = []
    for event in events:
        payload = dict(event.payload)
        resolved_content: str | None = None
        resolved_digest: str | None = None
        resolved_messages: tuple[ResolvedModelMessage, ...] = ()
        if event.type == "model.responded":
            ref = _ref_from_payload(payload.get("content_ref"), field="model.responded.content_ref")
            resolved_content, resolved_digest = await _read_model_text(reader, ref, cache)
        elif event.type == "model.failed":
            error_ref_value = payload.get("error_ref")
            if error_ref_value is not None:
                ref = _ref_from_payload(error_ref_value, field="model.failed.error_ref")
                resolved_content, resolved_digest = await _read_model_text(reader, ref, cache)
        elif event.type == "model.requested":
            resolved_messages = await _resolve_request_messages(view, payload, reader, cache)
        records.append(ModelRequestEventRecord(
            seq=event.seq, event_id=event.event_id, type=event.type, time=event.time,
            payload=payload, resolved_content=resolved_content,
            resolved_content_digest=resolved_digest, resolved_messages=resolved_messages,
        ))
    serialized = json.dumps([record.as_dict() for record in records], ensure_ascii=False, indent=2)
    content_hash = hashlib.sha256(serialized.encode("utf-8")).hexdigest()
    return ModelRequestDetail(
        task_id=view.task_id, recorder_id=recorder_id, request_id=request_id,
        availability="available", events=tuple(records), serialized_content=serialized,
        content_hash=content_hash, content_recorded=True,
    )


async def project_model_request_details(
    view: TaskView, *, reader: ContentReader, request_ids: Sequence[str],
    recorder_id: str = "event_log",
    ) -> tuple[ModelRequestDetail, ...]:
    results: list[ModelRequestDetail] = []
    for request_id in request_ids:
        results.append(await project_model_request_detail(
            view, reader=reader, request_id=request_id, recorder_id=recorder_id))
    return tuple(results)


async def load_model_request_details(
    store: TaskStore, task_id: str, *, request_ids: Sequence[str],
    recorder_id: str = "event_log",
    ) -> tuple[ModelRequestDetail, ...]:
    view = await store.load(task_id)
    return await project_model_request_details(view, reader=store, request_ids=request_ids,
                                               recorder_id=recorder_id)


__all__ = [
    "ModelRequestDetail", "ModelRequestDetailPage", "ModelRequestEventRecord",
    "ModelTimelineItem", "ModelTimelinePage", "ResolvedModelMessage",
    "load_model_request_details", "load_model_timeline", "project_model_request_detail",
    "project_model_request_details", "project_model_timeline",
]
