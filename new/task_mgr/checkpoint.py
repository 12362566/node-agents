"""任务检查点与节点文件 hash 验证接口，不实现 pickle 或进程恢复。"""
from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import datetime
from typing import TYPE_CHECKING
from uuid import UUID

from agent.arrange.auto_node.node_state import NodeState
from agent.context.compression.state import compression_envelope
from task_mgr.status import TaskStatus

if TYPE_CHECKING:
    from agent.nodes.registry import NodeRegistry


type CheckpointValue = (
    bool | int | float | str | bytes | None
    | list[CheckpointValue] | tuple[CheckpointValue, ...] | dict[str, CheckpointValue]
)


def _require_type(value: object, expected: type, *, path: str) -> None:
    if type(value) is not expected:
        raise ValueError(f"{path}: 必须是 {expected.__name__}")


def _validate_checkpoint_value(value: object, *, path: str) -> None:
    """检查数据形状；只遍历确切的内建容器，不调用用户对象协议。"""
    scalar_types = (bool, int, float, str, bytes)
    # 位置为 None 表示离开容器；区分路径上的容器和已验证的共享子数据。
    pending: list[tuple[object, str | None]] = [(value, path)]
    active: set[int] = set()
    verified: set[int] = set()
    while pending:
        current, location = pending.pop()
        identity = id(current)
        if location is None:
            active.remove(identity)
            verified.add(identity)
            continue
        if identity in verified:
            continue
        if current is None or any(type(current) is scalar for scalar in scalar_types):
            continue
        if identity in active:
            raise ValueError(f"{location}: 检查点数据不能包含循环引用")

        active.add(identity)
        pending.append((current, None))
        if type(current) is dict:
            for index, (key, child) in enumerate(current.items()):
                if type(key) is not str:
                    raise ValueError(f"{location}.keys[{index}]: 字典键必须是字符串")
                pending.append((child, f"{location}.values[{index}]"))
        elif type(current) is list or type(current) is tuple:
            pending.extend((child, f"{location}[{index}]") for index, child in enumerate(current))
        else:
            raise ValueError(f"{location}: 不是支持的检查点数据类型")


@dataclass(frozen=True)
class NodeCheckpoint:
    """单个节点的保存形态，不引用运行时 Node 或节点类。

    node_name 是节点注册名；已记录但尚未实例化的节点可没有 runtime_data。
    runtime_data 内的主题收件箱也只接受纯数据；订阅、组名与节点声明由节点恢复时核对。
    """

    node_id: UUID
    node_name: str
    state: NodeState
    inputs: CheckpointValue = None
    result: CheckpointValue = None
    abort_reason: str = ""
    runtime_data: dict[str, CheckpointValue] | None = None
    completion_summary: dict[str, CheckpointValue] | None = None

    def __post_init__(self) -> None:
        _require_type(self.node_id, UUID, path="node_id")
        _require_type(self.node_name, str, path="node_name")
        _require_type(self.state, NodeState, path="state")
        _require_type(self.abort_reason, str, path="abort_reason")
        _validate_checkpoint_value(self.inputs, path="inputs")
        _validate_checkpoint_value(self.result, path="result")
        if self.runtime_data is not None and type(self.runtime_data) is not dict:
            raise ValueError("runtime_data: 必须是字典或 None")
        _validate_checkpoint_value(self.runtime_data, path="runtime_data")
        if self.runtime_data is not None and "compression" in self.runtime_data:
            messages = self.runtime_data.get("conversation")
            if not isinstance(messages, list):
                raise ValueError("runtime_data.conversation: 压缩块需要对应的对话列表")
            compression_envelope(self.runtime_data["compression"], len(messages))
        if self.completion_summary is not None and type(self.completion_summary) is not dict:
            raise ValueError("completion_summary: 必须是字典或 None")
        _validate_checkpoint_value(self.completion_summary, path="completion_summary")


def skill_node_ids(nodes: Iterable[NodeCheckpoint]) -> tuple[str, ...]:
    """索引确有技能状态的节点；未实例化或未配置技能的节点无需登记。"""
    return tuple(sorted(str(n.node_id) for n in nodes if n.runtime_data and "skills" in n.runtime_data))


@dataclass(frozen=True)
class TaskCheckpoint:
    """只保留可保存的数据；插件由挂载模块按声明重新挂载。

    每个节点只保存一条记录，合并其编排元数据与可选运行数据。
    arrange_state 只校验数据形状；面板、待审序号、分叉关系和主题等待由编排重建时核对。
    node_hashes 按节点注册名索引；核验来源后才能重建节点与活资源。
    skill_controls 包含技能开关、选用序号和技能节点索引，不含文件、监听器或主机路径。
    """

    task_id: UUID
    status: TaskStatus
    saved_at: datetime
    nodes: tuple[NodeCheckpoint, ...] = ()
    node_hashes: dict[str, str] = field(default_factory=dict)
    arrange_state: dict[str, CheckpointValue] = field(default_factory=dict)
    skill_controls: dict[str, CheckpointValue] = field(default_factory=dict)

    def __post_init__(self) -> None:
        _require_type(self.task_id, UUID, path="task_id")
        _require_type(self.status, TaskStatus, path="status")
        _require_type(self.saved_at, datetime, path="saved_at")
        _require_type(self.nodes, tuple, path="nodes")
        for index, node in enumerate(self.nodes):
            _require_type(node, NodeCheckpoint, path=f"nodes[{index}]")
        _require_type(self.node_hashes, dict, path="node_hashes")
        for index, (name, digest) in enumerate(self.node_hashes.items()):
            _require_type(name, str, path=f"node_hashes.keys[{index}]")
            _require_type(digest, str, path=f"node_hashes.values[{index}]")
        _require_type(self.arrange_state, dict, path="arrange_state")
        _validate_checkpoint_value(self.arrange_state, path="arrange_state")
        _require_type(self.skill_controls, dict, path="skill_controls")
        _validate_checkpoint_value(self.skill_controls, path="skill_controls")

    def verify_skill_nodes(self) -> None:
        """任务与节点互相印证，不能把丢失一侧的损坏档当成旧档。"""
        if (type(self.skill_controls) is not dict
                or self.skill_controls.get("nodes", ()) != skill_node_ids(self.nodes)):
            raise ValueError("skill_controls: 节点索引与 skills 状态不匹配")


class NodeHashMismatchError(ValueError):
    """节点实现与保存时不一致，拒绝恢复。"""


class CheckpointVerifier:
    """读取节点注册表中的来源，核对保存的节点实现。"""

    def __init__(self, registry: NodeRegistry):
        self.registry = registry

    def verify(self, checkpoint: TaskCheckpoint) -> None:
        """按注册名核对来源；缺失声明或 hash 不匹配时拒绝恢复。"""
        for name, digest in checkpoint.node_hashes.items():
            try:
                definition = self.registry.definition(name)
            except KeyError:
                raise NodeHashMismatchError(f"节点 {name!r} 没有登记") from None
            if definition.source_hash != digest:
                raise NodeHashMismatchError(f"节点 {name!r} 的代码已改变: {definition.source_path}")
        for entry in checkpoint.nodes:
            if entry.node_name not in checkpoint.node_hashes:
                raise NodeHashMismatchError(f"节点 {entry.node_name!r} 缺少代码 hash")
