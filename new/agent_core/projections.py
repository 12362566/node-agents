"""只读投影：从规范事件日志重建模型消息（含压缩 overlay）与公开事件游标分页。"""
from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any

from .contracts import (
    CommittedEvent, ContentRef, ProjectedMessage, PublicEvent, PublicEventPage, TaskView,
    content_ref_from_dict, digest_bytes, digest_json, is_content_ref_shape,
)
from .errors import ProjectionError, UnknownCursorError
from .events import EventRegistry, build_default_event_registry
from .public_projection import EventPublicProjector

SystemProvider = Callable[[TaskView, str, int], str | bytes | None]


@dataclass(frozen=True)
class CompressionOverlay:
    """一次已校验压缩覆盖的描述：保留覆盖/保留消息与摘要原文引用，绝不改写原始消息。"""

    compression_id: str
    event_id: str
    source_seq: int
    method: str
    summary_ref: ContentRef
    summary_digest: str
    covered_message_ids: tuple[str, ...]
    covered_digests: tuple[str, ...]
    covered_seq_from: int
    covered_seq_to: int
    preserved_message_ids: tuple[str, ...]
    tokens_before: int
    tokens_after: int
    policy_decision_id: str | None
    message: ProjectedMessage


@dataclass(frozen=True)
class MessageProjection:
    """消息投影结果：已校验原始消息（原文保留）、有效消息（应用 overlay）与压缩 overlay 列表。"""

    raw_messages: tuple[ProjectedMessage, ...]
    messages: tuple[ProjectedMessage, ...]
    overlays: tuple[CompressionOverlay, ...]


def _parse_ref(value: object, *, field: str) -> ContentRef:
    if not is_content_ref_shape(value):
        raise ProjectionError(f"{field} 不是合法 ContentRef")
    return content_ref_from_dict(value, path=field)


def _event_payload_node(event: CommittedEvent) -> tuple[str | None, int | None]:
    payload_node = event.payload.get("node_id")
    payload_visit = event.payload.get("visit")
    node_id = payload_node if isinstance(payload_node, str) else event.node_id
    visit = payload_visit if isinstance(payload_visit, int) else event.visit
    if isinstance(payload_node, str) and event.node_id is not None and payload_node != event.node_id:
        raise ProjectionError("事件 envelope 与 payload 的 node_id 不一致")
    if isinstance(payload_visit, int) and event.visit is not None and payload_visit != event.visit:
        raise ProjectionError("事件 envelope 与 payload 的 visit 不一致")
    return node_id, visit


class EventMessageProjector:
    """模型消息唯一来源：message.* / model.responded / tool.result 与压缩 overlay。"""

    def __init__(self, registry: EventRegistry | None = None, *, system_prompt: str | bytes | None = None,
                 system_provider: SystemProvider | None = None) -> None:
        self.registry = registry or build_default_event_registry()
        self.system_prompt = system_prompt
        self.system_provider = system_provider

    def _system(self, view: TaskView, node_id: str, visit: int) -> tuple[ProjectedMessage | None, str | None]:
        data: str | bytes | None
        if self.system_provider is not None:
            data = self.system_provider(view, node_id, visit)
        else:
            data = self.system_prompt
        if data is None:
            return None, None
        if isinstance(data, str):
            raw = data.encode("utf-8")
            text: str | None = data
            encoding = "utf-8"
        elif isinstance(data, (bytes, bytearray)):
            raw = bytes(data)
            try:
                text = raw.decode("utf-8")
                encoding = "utf-8"
            except UnicodeDecodeError:
                text = None
                encoding = "bytes"
        else:
            raise ProjectionError("system_provider 返回了非字符串/字节内容")
        ref = ContentRef(digest=digest_bytes(raw), size=len(raw), encoding=encoding,  # type: ignore[arg-type]
                         media_type="text/plain; charset=utf-8" if encoding == "utf-8" else "application/octet-stream")
        message = ProjectedMessage(role="system", message_id="system", content_ref=ref, content=text,
                                   is_model_reply=False, runtime_reference=False, source_event_id=None, source_seq=None)
        return message, ref.digest

    def _build(self, view: TaskView, node_id: str, visit: int) -> tuple[list[ProjectedMessage], list[CommittedEvent]]:
        history = tuple(view.history)
        if [event.seq for event in history] != list(range(1, len(history) + 1)):
            raise ProjectionError("事件历史 seq 不连续")
        if [event.seq for event in view.events] != [event.seq for event in history if view.snapshot is not None and event.seq > view.snapshot.snapshot_seq or view.snapshot is None]:
            raise ProjectionError("TaskView.events 与快照/历史不一致")
        selected: list[CommittedEvent] = []
        for event in history:
            event_node, event_visit = _event_payload_node(event)
            if event_node == node_id and event_visit == visit:
                selected.append(event)
        messages: list[ProjectedMessage] = []
        seen_ids: set[str] = set()
        system_message, system_digest = self._system(view, node_id, visit)
        if system_message is not None:
            messages.append(system_message)
        compressions: list[CommittedEvent] = []
        request_purposes: dict[str, str] = {}
        for event in selected:
            if event.type != "model.requested":
                continue
            request_id_value = event.payload.get("request_id")
            if type(request_id_value) is not str or not request_id_value:
                raise ProjectionError("model.requested 缺少 request_id")
            if request_id_value in request_purposes:
                raise ProjectionError(f"model.requested 重复: {request_id_value}")
            purpose_value = event.payload.get("purpose")
            request_purposes[request_id_value] = (
                purpose_value if isinstance(purpose_value, str) and purpose_value else "node_round"
            )
        aux_call_ids: set[str] = set()
        for event in selected:
            if event.type == "tool.call":
                request_id_value = event.payload.get("request_id")
                call_id_value = event.payload.get("call_id")
                if (isinstance(request_id_value, str) and isinstance(call_id_value, str)
                        and request_id_value in request_purposes
                        and request_purposes[request_id_value] != "node_round"):
                    aux_call_ids.add(call_id_value)
            elif event.type == "model.responded":
                request_id_value = event.payload.get("request_id")
                raw_calls = event.payload.get("tool_calls")
                if (isinstance(request_id_value, str) and isinstance(raw_calls, list)
                        and request_id_value in request_purposes
                        and request_purposes[request_id_value] != "node_round"):
                    for raw_call in raw_calls:
                        if isinstance(raw_call, Mapping):
                            call_id_value = raw_call.get("call_id")
                            if isinstance(call_id_value, str) and call_id_value:
                                aux_call_ids.add(call_id_value)
        model_requests: dict[str, CommittedEvent] = {}
        responded: dict[str, CommittedEvent] = {}
        assistant_calls: dict[str, Mapping[str, Any]] = {}
        tool_calls_seen: dict[str, tuple[CommittedEvent, Mapping[str, Any]]] = {}
        result_seen: set[str] = set()

        def _unique_message_id(message_id: str) -> None:
            if not isinstance(message_id, str) or not message_id:
                raise ProjectionError("消息缺少 message_id")
            if message_id in seen_ids:
                raise ProjectionError(f"消息 message_id 重复: {message_id}")
            seen_ids.add(message_id)

        def _auxiliary_message(payload: Mapping[str, Any]) -> bool:
            purpose_value = payload.get("purpose")
            if purpose_value not in (None, "node_round"):
                return True
            request_id_value = payload.get("request_id")
            return (isinstance(request_id_value, str) and request_id_value in request_purposes
                    and request_purposes[request_id_value] != "node_round")

        for event in selected:
            payload = event.payload
            if event.type == "model.requested":
                request_id = payload.get("request_id")
                if type(request_id) is not str or not request_id:
                    raise ProjectionError("model.requested 缺少 request_id")
                if request_id in model_requests:
                    raise ProjectionError(f"model.requested 重复: {request_id}")
                model_requests[request_id] = event
                if (request_purposes.get(str(request_id), "node_round") == "node_round"
                        and system_digest is not None and payload.get("system_digest") != system_digest):
                    raise ProjectionError("system_digest 与重建的 system 消息不一致")
            elif event.type == "message.instruction":
                if _auxiliary_message(payload):
                    continue
                content_ref = _parse_ref(payload.get("content_ref"), field="content_ref")
                if payload.get("role") != "user":
                    raise ProjectionError("message.instruction 只能是 user")
                message_id = payload.get("message_id")
                _unique_message_id(str(message_id))
                messages.append(ProjectedMessage(role="user", message_id=str(message_id), content_ref=content_ref,
                                                 is_model_reply=False, runtime_reference=False, kind="instruction",
                                                 source_event_id=event.event_id, source_seq=event.seq))
            elif event.type == "message.reference":
                if _auxiliary_message(payload):
                    continue
                if payload.get("role") != "assistant" or payload.get("runtime_reference") is not True:
                    raise ProjectionError("message.reference 必须是 runtime_reference=true 的 assistant 参考")
                content_ref = _parse_ref(payload.get("content_ref"), field="content_ref")
                message_id = payload.get("message_id")
                _unique_message_id(str(message_id))
                messages.append(ProjectedMessage(role="assistant", message_id=str(message_id), content_ref=content_ref,
                                                 is_model_reply=False, runtime_reference=True,
                                                 kind=str(payload.get("kind")), source_event_id=event.event_id,
                                                 source_seq=event.seq))
            elif event.type == "model.responded":
                request_id = payload.get("request_id")
                if request_id not in model_requests:
                    raise ProjectionError(f"model.responded 没有对应 model.requested: {request_id}")
                if request_purposes.get(str(request_id), "node_round") != "node_round":
                    continue
                if payload.get("role") != "assistant" or payload.get("runtime_reference") is not False:
                    raise ProjectionError("model.responded 必须是真实 assistant 回复")
                if request_id in responded:
                    raise ProjectionError(f"model.responded 重复 request_id: {request_id}")
                responded[str(request_id)] = event
                message_id = str(payload.get("message_id"))
                _unique_message_id(message_id)
                content_ref = _parse_ref(payload.get("content_ref"), field="content_ref")
                tool_calls = payload.get("tool_calls")
                if not isinstance(tool_calls, list):
                    raise ProjectionError("model.responded.tool_calls 必须是列表")
                normalized_calls: list[Mapping[str, Any]] = []
                for item in tool_calls:
                    if not isinstance(item, Mapping):
                        raise ProjectionError("tool_calls 项必须是对象")
                    call_id = item.get("call_id")
                    if type(call_id) is not str or not call_id or call_id in assistant_calls:
                        raise ProjectionError(f"tool_call call_id 非法或重复: {call_id}")
                    _parse_ref(item.get("arguments_ref"), field="arguments_ref")
                    if type(item.get("name")) is not str or not item.get("name"):
                        raise ProjectionError("tool_call 缺少 name")
                    if type(item.get("arguments_digest")) is not str or not item.get("arguments_digest"):
                        raise ProjectionError("tool_call 缺少 arguments_digest")
                    assistant_calls[call_id] = item
                    normalized_calls.append(dict(item))
                messages.append(ProjectedMessage(role="assistant", message_id=message_id, content_ref=content_ref,
                                                 is_model_reply=True, runtime_reference=False,
                                                 kind="model_reply", tool_calls=tuple(normalized_calls),
                                                 source_event_id=event.event_id, source_seq=event.seq))
            elif event.type == "tool.call":
                call_id = payload.get("call_id")
                if isinstance(call_id, str) and call_id in aux_call_ids:
                    continue
                if type(call_id) is not str or not call_id or call_id in tool_calls_seen:
                    raise ProjectionError(f"tool.call call_id 非法或重复: {call_id}")
                tool_calls_seen[call_id] = (event, payload)
            elif event.type == "tool.result":
                call_id = payload.get("call_id")
                if isinstance(call_id, str) and call_id in aux_call_ids:
                    continue
                if type(call_id) is not str or not call_id:
                    raise ProjectionError("tool.result 缺少 call_id")
                if call_id in result_seen:
                    raise ProjectionError(f"tool.result 重复终态: {call_id}")
                result_seen.add(call_id)
                if call_id not in tool_calls_seen:
                    raise ProjectionError(f"tool.result 没有配对 tool.call: {call_id}")
                call_event, call_payload = tool_calls_seen[call_id]
                if call_id not in assistant_calls:
                    raise ProjectionError(f"tool.call 没有配对原生 tool_call: {call_id}")
                content_ref = _parse_ref(payload.get("model_message_ref"), field="model_message_ref")
                messages.append(ProjectedMessage(
                    role="tool", message_id=f"tool-result:{call_id}", content_ref=content_ref,
                    is_model_reply=False, runtime_reference=False, kind="tool_result",
                    tool_call_id=call_id, native_call_id=(str(call_payload.get("native_call_id")) if call_payload.get("native_call_id") is not None else None),
                    source_event_id=event.event_id, source_seq=event.seq, tool_state=str(payload.get("state")),
                    success=bool(payload.get("success")), error_code=str(payload.get("error_code") or ""),
                    error_message=str(payload.get("error_message") or ""),
                    receipt_id=str(payload.get("receipt_id") or ""),
                ))
            elif event.type == "context.compressed":
                compressions.append(event)
            else:
                continue
        for call_id, (call_event, call_payload) in tool_calls_seen.items():
            if call_id not in assistant_calls:
                raise ProjectionError(f"tool.call 没有配对原生 tool_call: {call_id}")
            match = assistant_calls[call_id]
            if match.get("name") != call_payload.get("tool_name"):
                raise ProjectionError(f"tool.call 与原生 tool_call 名称不一致: {call_id}")
            request_id = call_payload.get("request_id")
            if request_id not in responded:
                raise ProjectionError(f"tool.call 没有同事务 model.responded: {call_id}")
            if responded[str(request_id)].commit_id != call_event.commit_id:
                raise ProjectionError(f"tool.call 与 model.responded 不在同一提交: {call_id}")
            if call_payload.get("assistant_message_id") != responded[str(request_id)].payload.get("message_id"):
                raise ProjectionError(f"tool.call assistant_message_id 不一致: {call_id}")
        for call_id in assistant_calls:
            if call_id not in tool_calls_seen:
                raise ProjectionError(f"原生 tool_call 缺少 tool.call 事件: {call_id}")
        return messages, compressions

    def _apply_compressions_with_overlays(
        self, view: TaskView, messages: list[ProjectedMessage],
        compressions: list[CommittedEvent],
    ) -> tuple[list[ProjectedMessage], list[CompressionOverlay]]:
        current = list(messages)
        overlays: list[CompressionOverlay] = []
        for event in compressions:
            payload = event.payload
            covered_ids = payload.get("covered_message_ids")
            preserved_ids = payload.get("preserved_message_ids")
            digests = payload.get("covered_digests")
            if (not isinstance(covered_ids, list) or not covered_ids
                    or not isinstance(preserved_ids, list) or not isinstance(digests, list)):
                raise ProjectionError("context.compressed 字段类型非法")
            if any(type(item) is not str or not item for item in covered_ids):
                raise ProjectionError("context.compressed covered_message_ids 非法")
            if len(set(covered_ids)) != len(covered_ids):
                raise ProjectionError("context.compressed covered_message_ids 重复")
            if any(type(item) is not str or not item for item in preserved_ids):
                raise ProjectionError("context.compressed preserved_message_ids 非法")
            if len(set(preserved_ids)) != len(preserved_ids):
                raise ProjectionError("context.compressed preserved_message_ids 重复")
            if any(type(item) is not str or not item for item in digests):
                raise ProjectionError("context.compressed covered_digests 非法")
            if set(covered_ids) & set(preserved_ids):
                raise ProjectionError("context.compressed 覆盖了被保留的消息")
            if len(digests) != len(covered_ids):
                raise ProjectionError("context.compressed covered_digests 数量不符")
            compression_id = payload.get("compression_id")
            if type(compression_id) is not str or not compression_id:
                raise ProjectionError("context.compressed compression_id 非法")
            method = payload.get("method")
            if type(method) is not str or not method:
                raise ProjectionError("context.compressed method 非法")
            tokens_before = payload.get("tokens_before")
            tokens_after = payload.get("tokens_after")
            if (type(tokens_before) is not int or tokens_before < 0
                    or type(tokens_after) is not int or tokens_after < 0):
                raise ProjectionError("context.compressed tokens 非法")
            policy_decision_id = payload.get("policy_decision_id")
            if policy_decision_id is not None and type(policy_decision_id) is not str:
                raise ProjectionError("context.compressed policy_decision_id 非法")
            summary_ref = _parse_ref(payload.get("summary_ref"), field="summary_ref")
            if payload.get("summary_digest") != summary_ref.digest:
                raise ProjectionError("context.compressed summary_digest 与 summary_ref 不一致")
            seq_range = payload.get("covered_seq_range")
            if (not isinstance(seq_range, Mapping) or type(seq_range.get("from")) is not int
                    or type(seq_range.get("to")) is not int or seq_range["from"] > seq_range["to"]):
                raise ProjectionError("context.compressed covered_seq_range 非法")
            by_id = {message.message_id: message for message in current}
            positions: list[int] = []
            for message_id, expected_digest in zip(covered_ids, digests):
                message = by_id.get(message_id)
                if message is None:
                    raise ProjectionError(f"context.compressed 覆盖了不存在的消息: {message_id}")
                if message.role == "system":
                    raise ProjectionError("context.compressed 不得覆盖 system 消息")
                if message.content_ref is None or message.content_ref.digest != expected_digest:
                    raise ProjectionError(f"context.compressed 覆盖摘要不符: {message_id}")
                if message.source_seq is None:
                    raise ProjectionError(f"context.compressed 覆盖消息缺少来源序号: {message_id}")
                if not (seq_range["from"] <= message.source_seq <= seq_range["to"]):
                    raise ProjectionError(f"context.compressed 覆盖序号越界: {message_id}")
                positions.append(current.index(message))
            if len(positions) != len(covered_ids):
                raise ProjectionError("context.compressed 覆盖消息定位失败")
            for message_id in preserved_ids:
                if message_id not in by_id:
                    raise ProjectionError(f"context.compressed 保留消息不存在: {message_id}")
            insertion = min(positions)
            covered_set = set(covered_ids)
            summary_message = ProjectedMessage(
                role="assistant", message_id=f"compressed:{compression_id}",
                content_ref=summary_ref, is_model_reply=False, runtime_reference=True,
                kind="history_summary", source_event_id=event.event_id, source_seq=event.seq,
                compression_overlay=True,
            )
            remaining: list[ProjectedMessage] = []
            inserted = False
            for index, message in enumerate(current):
                if index == insertion:
                    remaining.append(summary_message)
                    inserted = True
                if message.message_id in covered_set:
                    continue
                remaining.append(message)
            if not inserted:
                remaining.append(summary_message)
            current = remaining
            overlays.append(CompressionOverlay(
                compression_id=compression_id, event_id=event.event_id, source_seq=event.seq,
                method=method, summary_ref=summary_ref, summary_digest=str(payload.get("summary_digest")),
                covered_message_ids=tuple(covered_ids), covered_digests=tuple(digests),
                covered_seq_from=seq_range["from"], covered_seq_to=seq_range["to"],
                preserved_message_ids=tuple(preserved_ids),
                tokens_before=tokens_before, tokens_after=tokens_after,
                policy_decision_id=policy_decision_id, message=summary_message,
            ))
        return current, overlays

    def _apply_compressions(self, view: TaskView, messages: list[ProjectedMessage],
                            compressions: list[CommittedEvent]) -> list[ProjectedMessage]:
        effective, _overlays = self._apply_compressions_with_overlays(view, messages, compressions)
        return effective

    def project(self, view: TaskView, *, node_id: str, visit: int) -> list[ProjectedMessage]:
        messages, compressions = self._build(view, node_id, visit)
        return self._apply_compressions(view, messages, compressions)

    def project_raw(self, view: TaskView, *, node_id: str, visit: int) -> list[ProjectedMessage]:
        messages, _ = self._build(view, node_id, visit)
        return messages

    def project_with_overlays(self, view: TaskView, *, node_id: str, visit: int) -> MessageProjection:
        """一次构建并返回原始消息+压缩 overlay+有效消息；原始消息原文引用保持不变。"""
        messages, compressions = self._build(view, node_id, visit)
        raw_messages = tuple(messages)
        effective, overlays = self._apply_compressions_with_overlays(view, list(messages), compressions)
        return MessageProjection(
            raw_messages=raw_messages, messages=tuple(effective), overlays=tuple(overlays),
        )


__all__ = [
    "CompressionOverlay", "EventMessageProjector", "EventPublicProjector", "MessageProjection",
]
