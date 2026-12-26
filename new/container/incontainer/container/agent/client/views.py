"""节点和消息的公开值类型：宿主和脚本共用，仅读标准库，无远程句柄。"""
from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from uuid import UUID


def _string(value: object) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError("引用字段必须是非空字符串")
    return value


@dataclass(frozen=True, slots=True)
class NodeRef:
    """一份有界的节点摘要，不携带输入、私有上下文或执行权限。"""

    id: UUID
    name: str
    role: str | None
    status: str

    def to_dict(self) -> dict[str, str | None]:
        return {"id": str(self.id), "name": self.name, "role": self.role, "status": self.status}

    @classmethod
    def from_dict(cls, data: object) -> NodeRef:
        if not isinstance(data, Mapping):
            raise ValueError("无效的节点引用")
        role = data.get("role")
        return cls(UUID(_string(data.get("id"))), _string(data.get("name")),
                   None if role is None else _string(role), _string(data.get("status")))


@dataclass(frozen=True, slots=True)
class TopicMessage:
    sender: NodeRef
    topic: str
    message: str

    def to_dict(self) -> dict[str, object]:
        return {"sender": self.sender.to_dict(), "sender_id": str(self.sender.id),
                "topic": self.topic, "message": self.message}

    @classmethod
    def from_dict(cls, data: object) -> TopicMessage:
        if not isinstance(data, Mapping):
            raise ValueError("无效的主题消息")
        sender = NodeRef.from_dict(data.get("sender"))
        if data.get("sender_id", str(sender.id)) != str(sender.id):
            raise ValueError("主题消息的发送者与标识不一致")
        return cls(sender, _string(data.get("topic")), _string(data.get("message")))
