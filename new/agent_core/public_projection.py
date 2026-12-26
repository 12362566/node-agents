"""公开事件投影：分页前的规范事件类型映射/过滤/内容读取、显式覆盖校验与最终游标。"""
from __future__ import annotations

import inspect
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from typing import Any

from .contracts import (
    CommittedEvent, ContentRef, ContentReader, JsonValue, PublicEvent, PublicEventPage, TaskView,
    content_ref_from_dict, digest_bytes, is_content_ref_shape, normalize_json,
)
from .cursors import OpaqueCursorCodec
from .errors import ProjectionError, UnknownCursorError
from .events import EventRegistry, PublicEventContract, build_default_event_registry


class _InternalOnlyMarker:
    """显式声明某规范事件类型不对外公开（唯一合法的类型级静态过滤）。"""

    def __repr__(self) -> str:
        return "INTERNAL_ONLY"


INTERNAL_ONLY = _InternalOnlyMarker()


@dataclass(frozen=True)
class PublicEventDraft:
    """映射器输出草稿；cursor 由投影器按最终可公开项统一计算，不接受映射器指定。"""

    type: str
    event_id: str = ""
    payload: Mapping[str, JsonValue] | None = None
    payload_ref: ContentRef | Mapping[str, JsonValue] | None = None
    parent_event_id: str | None = None
    message: str = ""
    level: str = "info"
    agent: str = ""
    time: str = ""
    source_event_id: str = ""
    source_seq: int = 0


@dataclass(frozen=True)
class PublicProjectionContext:
    """映射/过滤钩子上下文：只读视图+事件+内容读取端口，不授予任何写入/授权能力。"""

    view: TaskView
    event: CommittedEvent
    registry: EventRegistry
    content_reader: ContentReader | Callable[[ContentRef], Any] | None = None
    allow_async: bool = True

    def _parse_content_ref(self, value: ContentRef | Mapping[str, JsonValue], field: str) -> ContentRef:
        if isinstance(value, ContentRef):
            return value
        if not is_content_ref_shape(value):
            raise ProjectionError(f"{field} 不是合法 ContentRef")
        return content_ref_from_dict(value, path=field)

    def _read_raw_sync(self, ref: ContentRef) -> Any:
        if self.content_reader is None:
            raise ProjectionError("未配置 content_reader，无法读取投影正文")
        method = getattr(self.content_reader, "get_content", None)
        if callable(method):
            raw = method(ref)
        elif callable(self.content_reader):
            raw = self.content_reader(ref)
        else:
            raise ProjectionError("content_reader 必须提供 get_content 或可调用")
        if inspect.isawaitable(raw):
            raise ProjectionError("内容读取器是异步的，请使用 EventPublicProjector.project_async")
        return raw

    async def _read_raw_async(self, ref: ContentRef) -> Any:
        if self.content_reader is None:
            raise ProjectionError("未配置 content_reader，无法读取投影正文")
        method = getattr(self.content_reader, "get_content", None)
        if callable(method):
            raw = method(ref)
        elif callable(self.content_reader):
            raw = self.content_reader(ref)
        else:
            raise ProjectionError("content_reader 必须提供 get_content 或可调用")
        if inspect.isawaitable(raw):
            raw = await raw
        return raw

    @staticmethod
    def _validated_bytes(ref: ContentRef, raw: Any) -> bytes:
        if isinstance(raw, (bytes, bytearray)):
            data = bytes(raw)
        elif isinstance(raw, str):
            data = raw.encode("utf-8")
        else:
            raise ProjectionError("content_reader 必须返回 bytes/bytearray/str")
        if len(data) != ref.size or digest_bytes(data) != ref.digest:
            raise ProjectionError("内容读取结果与 ContentRef 摘要/长度不一致")
        return data

    def read_content_sync(self, ref: ContentRef | Mapping[str, JsonValue], *,
                          field: str = "content_ref") -> bytes:
        parsed = self._parse_content_ref(ref, field)
        return self._validated_bytes(parsed, self._read_raw_sync(parsed))

    async def read_content(self, ref: ContentRef | Mapping[str, JsonValue], *,
                           field: str = "content_ref") -> bytes:
        parsed = self._parse_content_ref(ref, field)
        return self._validated_bytes(parsed, await self._read_raw_async(parsed))

    @staticmethod
    def _parse_json_object(data: bytes, field: str) -> dict[str, JsonValue]:
        try:
            import json
            raw = json.loads(data.decode("utf-8"))
        except Exception:
            raise ProjectionError(f"{field} 正文不是合法 UTF-8 JSON") from None
        normalized = normalize_json(raw, path=field)
        if not isinstance(normalized, dict):
            raise ProjectionError(f"{field} 正文必须是 JSON 对象")
        return normalized

    def read_json_sync(self, ref: ContentRef | Mapping[str, JsonValue], *,
                       field: str = "payload_ref") -> dict[str, JsonValue]:
        return self._parse_json_object(self.read_content_sync(ref, field=field), field)

    async def read_json(self, ref: ContentRef | Mapping[str, JsonValue], *,
                        field: str = "payload_ref") -> dict[str, JsonValue]:
        return self._parse_json_object(await self.read_content(ref, field=field), field)


PublicEventHandler = Callable[[PublicProjectionContext], Any]
PublicEventFilter = Callable[[PublicProjectionContext, PublicEventDraft], bool | Awaitable[bool]]


def _default_message(event: CommittedEvent) -> str:
    payload = event.payload
    return str(payload.get("message", "") or payload.get("reason", "") or "")


def _default_level(event: CommittedEvent) -> str:
    payload = event.payload
    level = "info"
    if event.type == "policy.decision" and payload.get("decision") == "deny":
        level = "error"
    if event.type in ("orchestration.rejected", "model.failed"):
        level = "error"
    if event.type == "tool.result" and payload.get("state") in (
            "native_failed", "effect_unknown", "pre_transport_rejected"):
        level = "error"
    return level


def _default_agent(event: CommittedEvent) -> str:
    actor = event.actor if isinstance(event.actor, Mapping) else {}
    return str(actor.get("id") or actor.get("kind") or "")


def default_canonical_public_mapper(context: PublicProjectionContext) -> PublicEventDraft:
    """内置规范事件默认公开映射：显式列出每个类型，保持既有公开类型/载荷语义。"""
    event = context.event
    return PublicEventDraft(
        type=event.type, event_id=event.event_id, payload=dict(event.payload),
        payload_ref=None, parent_event_id=None, message=_default_message(event),
        level=_default_level(event), agent=_default_agent(event), time=event.time,
        source_event_id=event.event_id, source_seq=event.seq,
    )


def default_business_write_mapper(context: PublicProjectionContext) -> tuple[PublicEventDraft, ...]:
    event = context.event
    projections = event.payload.get("projections")
    if not isinstance(projections, list):
        raise ProjectionError("business.write.projections 必须是列表")
    drafts: list[PublicEventDraft] = []
    for index, item in enumerate(projections):
        if not isinstance(item, Mapping):
            raise ProjectionError("business.write projections 项必须是对象")
        payload_ref_value = item.get("payload_ref")
        if not is_content_ref_shape(payload_ref_value):
            raise ProjectionError("projections.payload_ref 不是合法 ContentRef")
        payload_ref = content_ref_from_dict(payload_ref_value, path="projections.payload_ref")
        event_type = item.get("event_type")
        if type(event_type) is not str or not event_type:
            raise ProjectionError("projection 缺少 event_type")
        parent = item.get("parent_event_id")
        drafts.append(PublicEventDraft(
            type=event_type, event_id=f"{event.event_id}:p:{index}", payload=None,
            payload_ref=payload_ref, parent_event_id=str(parent) if parent is not None else event.event_id,
            message=str(item.get("message", "")), level=str(item.get("level", "info")),
            agent=str(item.get("agent", "")), time=event.time, source_event_id=event.event_id,
            source_seq=event.seq,
        ))
    return tuple(drafts)


DEFAULT_PUBLIC_EVENT_MAPPINGS: dict[str, PublicEventHandler | _InternalOnlyMarker] = {
    "task.created": default_canonical_public_mapper,
    "task.started": default_canonical_public_mapper,
    "task.state_changed": default_canonical_public_mapper,
    "task.finished": default_canonical_public_mapper,
    "control.requested": default_canonical_public_mapper,
    "control.applied": default_canonical_public_mapper,
    "branch.spawned": default_canonical_public_mapper,
    "branch.waiting": default_canonical_public_mapper,
    "branch.finished": default_canonical_public_mapper,
    "branch.delivery_selected": default_canonical_public_mapper,
    "node.created": default_canonical_public_mapper,
    "node.started": default_canonical_public_mapper,
    "node.paused": default_canonical_public_mapper,
    "node.limited": default_canonical_public_mapper,
    "node.forked": default_canonical_public_mapper,
    "node.finished": default_canonical_public_mapper,
    "orchestration.selected": default_canonical_public_mapper,
    "orchestration.rejected": default_canonical_public_mapper,
    "join.committed": default_canonical_public_mapper,
    "obligation.declared": default_canonical_public_mapper,
    "obligation.scheduled": default_canonical_public_mapper,
    "obligation.satisfied": default_canonical_public_mapper,
    "message.instruction": default_canonical_public_mapper,
    "message.reference": default_canonical_public_mapper,
    "model.requested": default_canonical_public_mapper,
    "model.responded": default_canonical_public_mapper,
    "model.failed": default_canonical_public_mapper,
    "context.compressed": default_canonical_public_mapper,
    "tool.call": default_canonical_public_mapper,
    "tool.finalized": default_canonical_public_mapper,
    "policy.decision": default_canonical_public_mapper,
    "tool.admitted": default_canonical_public_mapper,
    "tool.transport_started": default_canonical_public_mapper,
    "tool.transport_sealed": default_canonical_public_mapper,
    "tool.result": default_canonical_public_mapper,
    "business.write": default_business_write_mapper,
    "plugin.mounted": default_canonical_public_mapper,
    "plugin.unmounted": default_canonical_public_mapper,
    "plugin.call.admitted": INTERNAL_ONLY,
    "plugin.call.result": INTERNAL_ONLY,
    "container.started": default_canonical_public_mapper,
    "container.stopped": default_canonical_public_mapper,
}


def _parse_public_ref(value: object, *, field: str) -> ContentRef | None:
    if value is None:
        return None
    if isinstance(value, ContentRef):
        return value
    if not is_content_ref_shape(value):
        raise ProjectionError(f"{field} 不是合法 ContentRef")
    return content_ref_from_dict(value, path=field)


def _normalize_public_contracts(
        value: Sequence[PublicEventContract] | Mapping[str, PublicEventContract],
        ) -> dict[str, PublicEventContract]:
    result: dict[str, PublicEventContract] = {}
    if isinstance(value, Mapping):
        items = list(value.values())
        for key, item in value.items():
            if not isinstance(item, PublicEventContract) or item.name != key:
                raise ProjectionError("public_event_contracts 映射键必须与契约 name 一致")
    else:
        items = list(value)
    for item in items:
        if not isinstance(item, PublicEventContract):
            raise ProjectionError("public_event_contracts 项必须是 PublicEventContract")
        if item.name in result:
            raise ProjectionError(f"公开事件契约重复: {item.name!r}")
        result[item.name] = item
    return result


class EventPublicProjector:
    """公开事件投影：显式类型映射/INTERNAL_ONLY、映射后过滤、内容读取、最终游标分页。"""

    def __init__(self, page_size: int = 100, *, registry: EventRegistry | None = None,
                 type_mapping: Mapping[str, PublicEventHandler | _InternalOnlyMarker] | None = None,
                 internal_only: Sequence[str] = (),
                 filter_hook: PublicEventFilter | None = None,
                 content_reader: ContentReader | Callable[[ContentRef], Any] | None = None,
                 public_event_contracts: Sequence[PublicEventContract] | Mapping[str, PublicEventContract] | None = None,
                 ) -> None:
        if type(page_size) is not int or isinstance(page_size, bool) or page_size < 1:
            raise ValueError("page_size 必须是正整数")
        self.page_size = page_size
        self.registry = registry or build_default_event_registry()
        known_types = set(self.registry.types())
        merged: dict[str, PublicEventHandler | _InternalOnlyMarker] = {
            name: handler for name, handler in DEFAULT_PUBLIC_EVENT_MAPPINGS.items() if name in known_types
        }
        if type_mapping is not None:
            if not isinstance(type_mapping, Mapping):
                raise ProjectionError("type_mapping 必须是映射")
            for name, handler in type_mapping.items():
                if type(name) is not str or name not in known_types:
                    raise ProjectionError(f"映射了未注册的规范事件类型: {name!r}")
                if handler is not INTERNAL_ONLY and not callable(handler):
                    raise ProjectionError(f"事件类型 {name!r} 的映射器不可调用")
                merged[name] = handler
        internal: set[str] = set()
        if isinstance(internal_only, (str, bytes, bytearray)):
            raise ProjectionError("internal_only 必须是事件类型序列")
        for name in internal_only:
            if type(name) is not str or name not in known_types:
                raise ProjectionError(f"内部事件类型未注册: {name!r}")
            internal.add(name)
        handlers: dict[str, PublicEventHandler] = {}
        for name, handler in merged.items():
            if handler is INTERNAL_ONLY:
                internal.add(name)
            else:
                handlers[name] = handler
        overlap = set(internal) & set(handlers)
        if overlap:
            raise ProjectionError(f"事件类型同时声明映射与 INTERNAL_ONLY: {sorted(overlap)}")
        missing = sorted(known_types - set(handlers) - internal)
        if missing:
            raise ProjectionError(f"规范事件类型缺少公开映射或 INTERNAL_ONLY 声明: {missing}")
        self._handlers = handlers
        self._internal_only = frozenset(internal)
        if filter_hook is not None and not callable(filter_hook):
            raise ProjectionError("filter_hook 必须可调用")
        self.filter_hook = filter_hook
        self.content_reader = content_reader
        if public_event_contracts is None:
            if self.registry.enforces_public_event_contracts:
                self._public_contracts = self.registry.public_event_contracts()
                self._contracts_enforced = True
            else:
                self._public_contracts = {}
                self._contracts_enforced = False
        else:
            self._public_contracts = _normalize_public_contracts(public_event_contracts)
            self._contracts_enforced = True
        self._codec = OpaqueCursorCodec(kind="public_event")

    def _context(self, view: TaskView, event: CommittedEvent, *, allow_async: bool,
                  content_reader: Any = None) -> PublicProjectionContext:
        reader = self.content_reader if content_reader is None else content_reader
        return PublicProjectionContext(view=view, event=event, registry=self.registry,
                                       content_reader=reader, allow_async=allow_async)

    def _as_draft(self, value: PublicEvent | PublicEventDraft) -> PublicEventDraft:
        if isinstance(value, PublicEventDraft):
            return value
        if isinstance(value, PublicEvent):
            return PublicEventDraft(
                type=value.type, event_id=value.event_id, payload=value.payload,
                payload_ref=value.payload_ref, parent_event_id=value.parent_event_id,
                message=value.message, level=value.level, agent=value.agent, time=value.time,
                source_event_id=value.source_event_id, source_seq=value.source_seq,
            )
        raise ProjectionError("映射器输出项必须是 PublicEventDraft 或 PublicEvent")

    def _finalize_draft(self, draft: PublicEventDraft, event: CommittedEvent) -> PublicEvent:
        if not isinstance(draft, PublicEventDraft):
            raise ProjectionError("映射器草稿类型非法")
        event_type = draft.type
        if type(event_type) is not str or not event_type:
            raise ProjectionError("公开事件项缺少 type")
        payload: Mapping[str, JsonValue] | None
        if draft.payload is None:
            payload = None
        else:
            normalized_payload = normalize_json(dict(draft.payload), path="public.payload")
            if not isinstance(normalized_payload, dict):
                raise ProjectionError("公开事件 payload 必须是 JSON 对象")
            payload = normalized_payload
        payload_ref = _parse_public_ref(draft.payload_ref, field="public.payload_ref")
        if self._contracts_enforced:
            contract = self._public_contracts.get(event_type)
            if contract is None:
                raise ProjectionError(f"公开事件类型未登记契约: {event_type!r}")
            if contract.validator is not None and payload is not None:
                violations = contract.validator(payload)
                if violations:
                    raise ProjectionError(
                        f"公开事件 {event_type} payload 不符合契约: {', '.join(violations)}")
        event_id = draft.event_id or event.event_id
        time = draft.time or event.time
        source_event_id = draft.source_event_id or event.event_id
        source_seq = draft.source_seq if draft.source_seq else event.seq
        if type(event_id) is not str or not event_id:
            raise ProjectionError("公开事件 event_id 非法")
        if type(time) is not str or not time:
            raise ProjectionError("公开事件 time 非法")
        if type(source_event_id) is not str or not source_event_id:
            raise ProjectionError("公开事件 source_event_id 非法")
        if type(source_seq) is not int or source_seq < 1:
            raise ProjectionError("公开事件 source_seq 非法")
        if type(draft.message) is not str or type(draft.level) is not str or type(draft.agent) is not str:
            raise ProjectionError("公开事件 message/level/agent 必须是字符串")
        parent = draft.parent_event_id
        if parent is not None and (type(parent) is not str or not parent):
            raise ProjectionError("公开事件 parent_event_id 非法")
        return PublicEvent(
            cursor="", event_id=event_id, type=event_type, payload=payload,
            payload_ref=payload_ref, parent_event_id=parent,
            message=draft.message, level=draft.level or "info",
            agent=draft.agent or _default_agent(event), time=time,
            source_event_id=source_event_id, source_seq=source_seq,
        )

    async def _map_event(self, context: PublicProjectionContext) -> list[PublicEvent]:
        event = context.event
        if event.type in self._internal_only:
            return []
        handler = self._handlers.get(event.type)
        if handler is None:
            raise ProjectionError(
                f"事件类型未声明公开映射或 INTERNAL_ONLY: {event.type!r}")
        result = handler(context)
        if inspect.isawaitable(result):
            if not context.allow_async:
                raise ProjectionError("映射器是异步的，请使用 EventPublicProjector.project_async")
            result = await result
        if result is None:
            raise ProjectionError(
                f"映射器对 {event.type!r} 返回 None；请显式返回空序列/草稿或声明 INTERNAL_ONLY/过滤钩子")
        if isinstance(result, (PublicEventDraft, PublicEvent)):
            raw_items: list[Any] = [result]
        elif isinstance(result, Sequence) and not isinstance(result, (str, bytes, bytearray)):
            raw_items = list(result)
        else:
            raise ProjectionError("映射器必须返回 PublicEventDraft/PublicEvent 或序列")
        if not raw_items and event.type != "business.write":
            raise ProjectionError(
                f"映射器对 {event.type!r} 返回空序列；请声明 INTERNAL_ONLY 或使用 filter_hook 显式过滤")
        finalized: list[PublicEvent] = []
        for raw_item in raw_items:
            draft = self._as_draft(raw_item)
            if self.filter_hook is not None:
                keep = self.filter_hook(context, draft)
                if inspect.isawaitable(keep):
                    if not context.allow_async:
                        raise ProjectionError("过滤钩子是异步的，请使用 EventPublicProjector.project_async")
                    keep = await keep
                if type(keep) is not bool:
                    raise ProjectionError("过滤钩子必须返回 bool")
                if not keep:
                    continue
            finalized.append(self._finalize_draft(draft, event))
        return finalized

    def _assign_cursors(self, view: TaskView, items: list[PublicEvent]) -> list[PublicEvent]:
        result: list[PublicEvent] = []
        for order, item in enumerate(items):
            cursor = self._codec.encode({
                "task_id": view.task_id, "order": order, "event_id": item.event_id,
                "source_event_id": item.source_event_id, "source_seq": item.source_seq,
            })
            result.append(replace(item, cursor=cursor))
        return result

    async def project_async(self, view: TaskView, *, after_cursor: str | None,
                            content_reader: ContentReader | Callable[[ContentRef], Any] | None = None,
                            ) -> PublicEventPage:
        history = tuple(view.history)
        if [event.seq for event in history] != list(range(1, len(history) + 1)):
            raise ProjectionError("事件历史 seq 不连续")
        items: list[PublicEvent] = []
        for event in history:
            context = self._context(view, event, allow_async=True, content_reader=content_reader)
            items.extend(await self._map_event(context))
        items = self._assign_cursors(view, items)
        return self._paginate(view, items, after_cursor)

    def project(self, view: TaskView, *, after_cursor: str | None) -> PublicEventPage:
        history = tuple(view.history)
        if [event.seq for event in history] != list(range(1, len(history) + 1)):
            raise ProjectionError("事件历史 seq 不连续")
        items: list[PublicEvent] = []
        for event in history:
            context = self._context(view, event, allow_async=False)
            if event.type in self._internal_only:
                continue
            handler = self._handlers.get(event.type)
            if handler is None:
                raise ProjectionError(
                    f"事件类型未声明公开映射或 INTERNAL_ONLY: {event.type!r}")
            result = handler(context)
            if inspect.isawaitable(result):
                # 清理未等待协程避免告警，并显式要求使用异步入口
                close = getattr(result, "close", None)
                if callable(close):
                    close()
                raise ProjectionError("映射器是异步的，请使用 EventPublicProjector.project_async")
            if result is None:
                raise ProjectionError(
                    f"映射器对 {event.type!r} 返回 None；请显式返回空序列/草稿或声明 INTERNAL_ONLY/过滤钩子")
            if isinstance(result, (PublicEventDraft, PublicEvent)):
                raw_items = [result]
            elif isinstance(result, Sequence) and not isinstance(result, (str, bytes, bytearray)):
                raw_items = list(result)
            else:
                raise ProjectionError("映射器必须返回 PublicEventDraft/PublicEvent 或序列")
            if not raw_items and event.type != "business.write":
                raise ProjectionError(
                    f"映射器对 {event.type!r} 返回空序列；请声明 INTERNAL_ONLY 或使用 filter_hook 显式过滤")
            for raw_item in raw_items:
                draft = self._as_draft(raw_item)
                if self.filter_hook is not None:
                    keep = self.filter_hook(context, draft)
                    if inspect.isawaitable(keep):
                        close = getattr(keep, "close", None)
                        if callable(close):
                            close()
                        raise ProjectionError("过滤钩子是异步的，请使用 EventPublicProjector.project_async")
                    if type(keep) is not bool:
                        raise ProjectionError("过滤钩子必须返回 bool")
                    if not keep:
                        continue
                items.append(self._finalize_draft(draft, event))
        items = self._assign_cursors(view, items)
        return self._paginate(view, items, after_cursor)

    def _paginate(self, view: TaskView, items: list[PublicEvent], after_cursor: str | None) -> PublicEventPage:
        start = 0
        if after_cursor is not None:
            payload = self._codec.decode(after_cursor)
            if payload.get("task_id") != view.task_id:
                raise UnknownCursorError("公开事件游标不属于当前任务")
            found: int | None = None
            for index, item in enumerate(items):
                if item.cursor == after_cursor:
                    found = index
                    break
            if found is None:
                raise UnknownCursorError(f"公开事件游标不在当前任务最终公开项中: {after_cursor!r}")
            start = found + 1
        page = items[start:start + self.page_size]
        has_more = start + len(page) < len(items)
        next_cursor = page[-1].cursor if page else after_cursor
        return PublicEventPage(items=tuple(page), next_cursor=next_cursor, has_more=has_more)


__all__ = [
    "DEFAULT_PUBLIC_EVENT_MAPPINGS", "EventPublicProjector", "INTERNAL_ONLY",
    "PublicEventDraft", "PublicEventFilter", "PublicEventHandler", "PublicProjectionContext",
    "default_business_write_mapper", "default_canonical_public_mapper",
]
