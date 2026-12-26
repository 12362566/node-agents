"""节点的状态：编排为任务里的每个节点记录它处于什么状态"""
import enum
import uuid
from typing import TYPE_CHECKING, Any

from agent.arrange.views import NodeView
from container.agent.client import NodeRef

if TYPE_CHECKING:
    from agent.nodes.nodes import Node


class NodeState(enum.Enum):
    """一个节点在运行过程中的状态。

    状态之间的变化：

        等待运行 → 运行中 → 已结束
                      ↕
                    暂停
                      ↓
                  已终止

    已结束和已终止是最终状态，不会再改变。
    """

    #: 已经被决定要运行，但还没有开始。
    PENDING = "pending"
    #: 正在运行。
    RUNNING = "running"
    #: 停下来，等待被唤醒。
    PAUSED = "paused"
    #: 跑满了本轮授权的轮次，等待编排决定续租还是拆分。
    LIMITED = "limited"
    #: 运行完成，结果可用。
    FINISHED = "finished"
    #: 运行中被终止，没有产生完整的结果。
    ABORTED = "aborted"
    #: 当前工作被拆成子任务；父节点不再运行。
    FORKED = "forked"


#: 还没有到最终状态的状态。
ACTIVE_STATES: frozenset[NodeState] = frozenset({NodeState.PENDING, NodeState.RUNNING, NodeState.PAUSED, NodeState.LIMITED})
#: 最终状态。
FINAL_STATES: frozenset[NodeState] = frozenset({NodeState.FINISHED, NodeState.ABORTED, NodeState.FORKED})

_ALLOWED_TRANSITIONS: dict[NodeState, frozenset[NodeState]] = {
    NodeState.PENDING: frozenset({NodeState.RUNNING, NodeState.ABORTED}),
    NodeState.RUNNING: frozenset({NodeState.LIMITED, NodeState.PAUSED, NodeState.FINISHED, NodeState.ABORTED}),
    NodeState.PAUSED: frozenset({NodeState.RUNNING, NodeState.ABORTED}),
    NodeState.LIMITED: frozenset({NodeState.RUNNING, NodeState.FORKED, NodeState.ABORTED}),
    NodeState.FINISHED: frozenset(),
    NodeState.ABORTED: frozenset(),
    NodeState.FORKED: frozenset(),
}

class NodeRecord:
    """编排为一个节点保存的记录。"""

    def __init__(self, node_id: uuid.UUID, node_cls: type, inputs: Any = None):
        #: 节点的标识。
        self.node_id = node_id
        #: 节点的类。它决定了这个节点怎样运行。
        self.node_cls = node_cls
        #: 给这个节点的输入，由模型在做出选择时给出。
        self.inputs = inputs
        #: 这个节点当前的状态。
        self.state = NodeState.PENDING
        #: 这个节点产生的结果。节点结束后才有内容。
        self.result: Any = None
        self.completion_summary: dict[str, Any] | None = None
        # 业务已返回，尚未发布；恢复时从交接继续，不重放业务。
        self.pending_outcome: str | None = None
        # 外部等待与普通暂停分离；仅 received 携带 value（允许 None）。
        self.external: dict[str, Any] | None = None
        self.waiting_topic = False
        #: 这个节点被终止的原因。节点被终止后才有内容。
        self.abort_reason: str = ""
        #: 节点代码来源的标识与 hash，用于恢复前核验。
        self.source_path: str = ""
        self.source_hash: str = ""
        #: 执行游标与已完成/结果未知的调用记录，不保存活资源。
        self.resume_state: dict[str, Any] = {}
        #: 到轮次上限时，节点交出的结构化处理建议。
        self.limit_proposal: Any = None
        #: 普通新建的发起节点，不参与拆分、汇总调度。
        self.create_parent: uuid.UUID | None = None
        #: 拆分产生的子节点及汇总节点指向原父节点。
        self.fork_parent: uuid.UUID | None = None
        self.split_review = False
        #: 汇总的有序来源；普通节点为空。
        self.join_sources: tuple[uuid.UUID, ...] = ()
        #: fork 汇总节点的附加输入。
        self.join_inputs: Any = None
        self._records: dict[uuid.UUID, NodeRecord] = {}
        self._nodes: dict[uuid.UUID, Node] = {}

    def bind_directory(self, records: dict[uuid.UUID, "NodeRecord"], nodes: dict[uuid.UUID, "Node"]) -> None:
        """只绑定本任务的运行时索引；存档只保存边的标识，重建时重新绑定。"""
        self._records, self._nodes = records, nodes

    @property
    def id(self) -> uuid.UUID:
        return self.node_id

    @property
    def name(self) -> str:
        return self.node_cls.__name__

    @property
    def status(self) -> str:
        return self.state.value

    @property
    def role(self) -> str | None:
        node = self._nodes.get(self.node_id)
        return node.role.name if node and node.role else None

    @property
    def ref(self) -> NodeRef:
        return self.as_ref(self.role)

    def as_ref(self, role: str | None) -> NodeRef:
        return NodeRef(self.id, self.name, role, self.status)

    @property
    def parent(self) -> NodeRef | None:
        key = self.parent_node_id
        return self._records[key].ref if key is not None else None

    @property
    def sources(self) -> tuple[NodeRef, ...]:
        return tuple(self._records[key].ref for key in self.join_sources)

    def view(self) -> NodeView:
        ref = self.ref
        return NodeView(ref.id, ref.name, ref.role, ref.status, self.parent, self.sources)

    @property
    def parent_node_id(self) -> uuid.UUID | None:
        """直接派生来源；合并的多条输入边另见 join_sources。"""
        return self.fork_parent or self.create_parent

    @property
    def waiting_external(self) -> bool:
        return self.external is not None and self.external["phase"] == "waiting"

    @property
    def resumable(self) -> bool:
        return (self.state is NodeState.PAUSED and not self.waiting_external
                and not self.waiting_topic and not self.split_review)

    @property
    def active(self) -> bool:
        """这个节点是否还没有到最终状态。"""
        return self.state in ACTIVE_STATES

    @property
    def finished(self) -> bool:
        """这个节点是否已经正常结束。"""
        return self.state is NodeState.FINISHED

    def can_transition(self, new_state: NodeState) -> bool:
        """判断这个节点能否从当前状态变到 new_state。"""
        if self.state is NodeState.PAUSED and self.split_review:
            return new_state in (NodeState.FORKED, NodeState.ABORTED)
        return new_state in _ALLOWED_TRANSITIONS[self.state]

    def transition(self, new_state: NodeState) -> None:
        """把这个节点变到 new_state。不能这样变化时报错。"""
        if not self.can_transition(new_state):
            raise ValueError(f"节点不能从 {self.state.value} 变到 {new_state.value}")
        self.state = new_state
        self.split_review = False
        if new_state is not NodeState.PAUSED:
            self.waiting_topic = False

    def for_model(self) -> dict[str, Any]:
        """编排只读交接信息，不展开输入、结果或未发布的业务数据。"""
        item: dict[str, Any] = {
            "node_id": str(self.node_id), "name": self.node_cls.__name__, "status": self.state.value,
            "completion_summary": self.completion_summary if self.pending_outcome is None else None,
        }
        if self.abort_reason:
            item["abort_reason"] = self.abort_reason[:300]
        if self.waiting_topic:
            item["waiting_topic"] = True
        if self.state is NodeState.LIMITED and isinstance(self.limit_proposal, dict):
            for key in ("rounds_used", "max_rounds"):
                item[key] = self.limit_proposal.get(key)
        return item

    def snapshot(self) -> dict[str, Any]:
        """面向下游节点的完整交付，与编排状态分开。"""
        return {
            "node_id": str(self.node_id),
            "parent_node_id": str(self.parent_node_id) if self.parent_node_id else None,
            "node": self.node_cls.__name__,
            "state": self.state.value,
            "inputs": self.inputs,
            "result": self.result,
            "completion_summary": self.completion_summary,
            "abort_reason": self.abort_reason,
            "limit_proposal": self.limit_proposal,
            "source_path": self.source_path,
            "source_hash": self.source_hash,
        }
