"""节点可见的单层关系视图。所有引用在产生视图时解析，属性访问无 I/O。"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from container.agent.client import NodeRef


@dataclass(frozen=True, slots=True)
class NodeView(NodeRef):
    parent: NodeRef | None
    sources: tuple[NodeRef, ...]

    @property
    def ref(self) -> NodeRef:
        return NodeRef(self.id, self.name, self.role, self.status)

    def for_board(self) -> dict[str, Any]:
        return {**self.to_dict(), "node_id": str(self.id),
                "parent": str(self.parent.id) if self.parent else None,
                "sources": [str(s.id) for s in self.sources],
                "parent_ref": self.parent.to_dict() if self.parent else None,
                "source_refs": [s.to_dict() for s in self.sources]}

    @classmethod
    def from_board(cls, data: dict[str, Any]) -> NodeView:
        ref = NodeRef.from_dict(data)
        return cls(ref.id, ref.name, ref.role, ref.status,
                   NodeRef.from_dict(data["parent_ref"]) if data["parent_ref"] else None,
                   tuple(NodeRef.from_dict(s) for s in data["source_refs"]))


@dataclass(frozen=True, slots=True)
class BoardMessage:
    seq: int
    sender: NodeRef
    text: str | None
    reply_to: int | None
    kind: str | None
    reason: str | None
    parent: NodeRef | None
    sources: tuple[NodeRef, ...]

    @classmethod
    def from_board(cls, data: dict[str, Any]) -> BoardMessage:
        return cls(data["seq"], NodeRef.from_dict(data["sender"]), data.get("text"), data.get("reply_to"),
                   data.get("kind"), data.get("reason"),
                   NodeRef.from_dict(data["parent_ref"]) if data.get("parent_ref") else None,
                   tuple(NodeRef.from_dict(s) for s in data.get("source_refs", ())))


@dataclass(frozen=True, slots=True)
class BoardPage:
    viewer: NodeRef
    nodes: tuple[NodeView, ...]
    messages: tuple[BoardMessage, ...]

    @classmethod
    def from_board(cls, data: dict[str, Any]) -> BoardPage:
        return cls(NodeRef.from_dict(data["viewer"]), tuple(NodeView.from_board(n) for n in data["nodes"]),
                   tuple(BoardMessage.from_board(m) for m in data["messages"]))


@dataclass(frozen=True, slots=True)
class TreeEvent:
    seq: int
    kind: str
    sender: NodeRef | None
    data: object

    def to_dict(self) -> dict[str, object]:
        return {"seq": self.seq, "kind": self.kind, "data": self.data,
                "sender_id": str(self.sender.id) if self.sender else None,
                "sender": self.sender.to_dict() if self.sender else None}
