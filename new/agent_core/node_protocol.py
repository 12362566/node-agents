"""操作员节点消息与停止协议辅助：事件化消息、顺序/幂等与同一节点对话投影。"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from .contracts import CommittedEvent, ContentRef, EventDraft, JsonValue, ProjectedMessage, TaskView, content_ref_to_dict
from .projections import EventMessageProjector


@dataclass(frozen=True)
class NodeMessageRecord:
    task_id: str
    node_id: str
    branch_id: str
    visit: int
    stage: str
    message_id: str
    event_id: str
    seq: int
    content_ref: ContentRef
    request_id: str | None = None
    sequence: int = 0
    replayed: bool = False
    source: str = "operator"


def operator_message_event_id(*, node_id: str, visit: int, message_id: str,
                              request_key: str | None = None) -> str:
    if request_key:
        return f"ev:operator.message:{request_key}"
    return f"ev:message.instruction:{node_id}:{visit}:{message_id}"


def operator_message_sequence(view: TaskView, *, node_id: str, visit: int) -> int:
    count = 0
    for event in view.history:
        if event.type != "message.instruction":
            continue
        payload = event.payload
        event_node = payload.get("node_id") if isinstance(payload.get("node_id"), str) else event.node_id
        event_visit = payload.get("visit") if isinstance(payload.get("visit"), int) else event.visit
        if event_node == node_id and event_visit == visit and payload.get("source") == "operator":
            count += 1
    return count + 1


def find_message_event(view: TaskView, *, message_id: str | None = None,
                       event_id: str | None = None, request_id: str | None = None) -> CommittedEvent | None:
    if event_id:
        for event in view.history:
            if event.event_id == event_id:
                return event
    if message_id:
        for event in reversed(view.history):
            if event.type == "message.instruction" and event.payload.get("message_id") == message_id:
                return event
    if request_id:
        for event in reversed(view.history):
            if (event.type == "message.instruction"
                    and event.payload.get("request_id") == request_id
                    and event.payload.get("source") == "operator"):
                return event
    return None


def build_operator_message_draft(
    *, node_id: str, branch_id: str, visit: int, node_role: str, node_stage: str,
    owner_scope: str, target_url: str | None, content_ref: ContentRef,
    message_id: str, request_id: str | None, sequence: int,
    actor: dict[str, JsonValue], event_id: str | None = None,
    control_request_id: str | None = None,
) -> EventDraft:
    payload: dict[str, JsonValue] = {
        "message_id": message_id, "node_id": node_id, "branch_id": branch_id, "visit": visit,
        "role": "user", "content_ref": content_ref_to_dict(content_ref), "source": "operator",
        "source_event_id": None, "request_id": request_id or control_request_id or message_id,
        "stage": node_stage, "sequence": sequence,
    }
    if control_request_id:
        payload["control_request_id"] = control_request_id
    return EventDraft(
        event_id=event_id or operator_message_event_id(
            node_id=node_id, visit=visit, message_id=message_id,
        ),
        type="message.instruction", payload=payload, actor=dict(actor),
        branch_id=branch_id, node_id=node_id, visit=visit, role=node_role, stage=node_stage,
        owner_scope=owner_scope, target_url=target_url,
    )


def build_node_stopped_draft(
    *, node_id: str, branch_id: str, visit: int, node_type: str, node_role: str,
    node_stage: str, owner_scope: str, target_url: str | None, decision_id: str,
    request_id: str, actor: dict[str, JsonValue],
) -> EventDraft:
    """精确 node visit 停止的规范终态事件：outcome=stopped，绝不伪造 completed。"""
    return EventDraft(
        event_id=f"ev:node.stopped:{node_id}:{visit}:{request_id}",
        type="node.finished",
        payload={
            "node_id": node_id, "branch_id": branch_id, "visit": visit,
            "node_type": node_type, "outcome": "stopped",
            "result_ref": None, "result_digest": None, "completion_ref": None,
            "decision_id": decision_id, "open_items": [], "obligation_ids": [],
            "control_request_id": request_id, "reason_code": "node_stopped",
        },
        actor=dict(actor), branch_id=branch_id, node_id=node_id, visit=visit,
        role=node_role, stage=node_stage, owner_scope=owner_scope, target_url=target_url,
    )


def project_node_conversation(view: TaskView, *, node_id: str, visit: int,
                              system_prompt: str | None = None) -> tuple[ProjectedMessage, ...]:
    """按规范事件顺序投影精确节点 visit 的同一对话（系统/用户/助手/工具）。"""
    projector = EventMessageProjector(system_prompt=system_prompt)
    return tuple(projector.project(view, node_id=node_id, visit=visit))


__all__ = [
    "NodeMessageRecord", "build_node_stopped_draft", "build_operator_message_draft",
    "find_message_event", "operator_message_event_id", "operator_message_sequence",
    "project_node_conversation",
]
