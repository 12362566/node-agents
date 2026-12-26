"""一次性投递地址及其收件箱事件。"""
from dataclasses import dataclass
from uuid import UUID

from agent.arrange.tree.state import QUIET
from container.agent.client import NodeRef


TRIGGER_KINDS = {"message": "trigger.message", "wake": "trigger.wake"}
# 在扩展侧登记静默事件，保持参与旧存档整文件校验的内置根定义不变。
QUIET.add(TRIGGER_KINDS["message"])


@dataclass(frozen=True, slots=True)
class TreeTrigger:
    """一次性外部投递地址，不是参与子树结算的业务记录。"""

    trigger_id: UUID
    creator: NodeRef
    target: NodeRef
    mode: str

    @property
    def id(self) -> UUID:
        return self.trigger_id

    @property
    def creator_id(self) -> UUID:
        return self.creator.id

    @property
    def target_id(self) -> UUID:
        return self.target.id

    def to_dict(self) -> dict[str, object]:
        return {"id": str(self.id), "mode": self.mode,
                "creator": self.creator.to_dict(), "target": self.target.to_dict()}
