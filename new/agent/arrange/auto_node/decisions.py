"""模型的选择：模型通过 next_node 工具做出的选择

- 新建节点：启动一个指定类型的新节点。
- 唤醒：让之前暂停的一个节点继续运行。
- 合并：把两个节点的结果合并到一个新的节点里。
- 续租：给达到轮次上限的节点追加轮次。
- 拆分：把已到限或提前分叉待审的节点拆成多个子节点，并创建一个汇总节点。

模型可以一次做出多个选择，库会同时执行它们。
"""
from __future__ import annotations

import enum
import uuid
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, cast

if TYPE_CHECKING:
    from agent.nodes.registry import NodeRegistry


class DecisionKind(enum.Enum):
    """选择的种类。"""

    #: 新建节点：启动一个指定类型的新节点。
    CREATE = "create_node"
    #: 唤醒：让之前暂停的一个节点继续运行。
    WAKE = "wake"
    #: 合并：把两个节点的结果合并到一个新的节点里。
    JOIN = "join"
    #: 续租：给达到轮次上限的节点追加轮次。
    RENEW = "renew"
    #: 拆分：把已到限或提前分叉待审的节点拆成多个子节点，并创建一个汇总节点。
    SPLIT = "split"


@dataclass(frozen=True)
class ChildSpec:
    """拆分子任务时，一个子节点的类型与输入。"""

    node_cls: type
    inputs: Any = None


class DecisionError(ValueError):
    """模型给出的选择不合法。

    例如要唤醒的节点不存在，或者要合并的节点还没有结束。
    """


@dataclass(frozen=True)
class Decision:
    """模型做出的一个选择。"""

    #: 选择的种类。
    kind: DecisionKind
    #: 给新节点或被唤醒节点的输入，由模型给出。
    inputs: Any = None
    #: 新建节点或合并时：新节点的类。
    node_cls: type | None = None
    #: 唤醒时：要唤醒的节点。
    target: uuid.UUID | None = None
    #: 合并时：两个来源节点。
    sources: tuple[uuid.UUID, uuid.UUID] = field(default_factory=tuple[uuid.UUID, uuid.UUID])
    #: 续租时：追加的模型轮次。
    rounds: int = 0
    #: 新建时为发起节点；拆分时为被拆分的父节点。
    parent: uuid.UUID | None = None
    #: 拆分时：子节点类型与输入。
    children: tuple[ChildSpec, ...] = ()
    #: 拆分时：汇总节点类型。
    join_cls: type | None = None

    def validate(self) -> None:
        """检查这个选择的内容是否完整，不完整时抛出 DecisionError。

        新建节点必须有节点的类。唤醒必须指定要唤醒的节点。
        合并必须有节点的类和两个来源节点。
        """
        if not isinstance(self.kind, DecisionKind):
            raise DecisionError("选择的种类不合法")
        if self.kind is DecisionKind.CREATE:
            if not isinstance(self.node_cls, type):
                raise DecisionError("新建节点必须指定节点类")
            if self.parent is not None and not isinstance(self.parent, uuid.UUID):
                raise DecisionError("发起节点必须是 UUID")
        elif self.kind is DecisionKind.WAKE:
            if self.target is None:
                raise DecisionError("唤醒必须指定目标节点")
            if not isinstance(self.target, uuid.UUID):
                raise DecisionError("目标节点必须是 UUID")
        elif self.kind is DecisionKind.RENEW:
            if not isinstance(self.target, uuid.UUID):
                raise DecisionError("续租必须指定目标节点")
            if type(self.rounds) is not int or self.rounds <= 0:
                raise DecisionError("续租轮次必须是正整数")
        elif self.kind is DecisionKind.SPLIT:
            if not isinstance(self.parent, uuid.UUID):
                raise DecisionError("拆分必须指定父节点")
            if len(self.children) < 2:
                raise DecisionError("拆分至少需要两个子节点")
            if any(not isinstance(child, ChildSpec) or not isinstance(child.node_cls, type) for child in self.children):
                raise DecisionError("拆分子节点格式不合法")
            if not isinstance(self.join_cls, type):
                raise DecisionError("拆分必须指定汇总节点类")
        else:
            if not isinstance(self.node_cls, type):
                raise DecisionError("合并必须指定节点类")
            if len(self.sources) != 2 or any(not isinstance(source, uuid.UUID) for source in self.sources):
                raise DecisionError("合并必须指定两个来源节点")
    @staticmethod
    def from_tool_arguments(arguments: dict[str, Any], registry: NodeRegistry | None = None) -> list[Decision]:
        """把模型调用 next_node 工具时给出的参数整理成几个选择。

        模型可以一次给出多个选择，所以返回一个列表。
        registry 存在时，把 node 字符串按节点注册名解析为节点类。
        参数不合法时抛出 DecisionError。
        """
        items = arguments.get("decisions")
        if not isinstance(items, list) or not items:
            raise DecisionError("decisions 必须是非空列表")
        parsed: list[Decision] = []
        for index, item in enumerate(items):
            if not isinstance(item, dict):
                raise DecisionError(f"decisions[{index}] 必须是映射")
            raw_kind = item.get("kind")
            try:
                kind = DecisionKind(raw_kind)
            except ValueError:
                raise DecisionError(f"decisions[{index}].kind 不合法") from None
            node_cls: type | None = None
            node_name = item.get("node")
            if node_name is not None:
                if not isinstance(node_name, str):
                    raise DecisionError(f"decisions[{index}].node 必须是注册名字符串")
                if registry is None:
                    raise DecisionError("解析 node 需要节点注册表")
                try:
                    node_cls = registry.get(node_name)
                except KeyError:
                    raise DecisionError(f"节点 {node_name!r} 没有登记") from None
            target = _parse_uuid(item.get("target"), f"decisions[{index}].target")
            parent = _parse_uuid(item.get("parent"), f"decisions[{index}].parent")
            sources = _parse_sources(item.get("sources"), f"decisions[{index}].sources")
            children = _parse_children(item.get("children"), registry, f"decisions[{index}].children")
            join_cls: type | None = None
            join_name = item.get("join")
            if join_name is not None:
                if not isinstance(join_name, str):
                    raise DecisionError(f"decisions[{index}].join 必须是注册名字符串")
                if registry is None:
                    raise DecisionError("解析 join 需要节点注册表")
                try:
                    join_cls = registry.get(join_name)
                except KeyError:
                    raise DecisionError(f"节点 {join_name!r} 没有登记") from None
            rounds = item.get("rounds", 0)
            if type(rounds) is not int:
                raise DecisionError(f"decisions[{index}].rounds 必须是整数")
            decision = Decision(
                kind=kind,
                inputs=item.get("inputs"),
                node_cls=node_cls,
                target=target,
                sources=sources,
                rounds=rounds,
                parent=parent,
                children=children,
                join_cls=join_cls,
            )
            decision.validate()
            parsed.append(decision)
        return parsed


def _parse_uuid(value: object, field: str) -> uuid.UUID | None:
    if value is None:
        return None
    if isinstance(value, uuid.UUID):
        return value
    if isinstance(value, str):
        try:
            return uuid.UUID(value)
        except ValueError:
            raise DecisionError(f"{field} 必须是 UUID") from None
    raise DecisionError(f"{field} 必须是 UUID")


def _parse_children(value: object, registry: 'NodeRegistry | None', field: str) -> tuple[ChildSpec, ...]:
    if value is None:
        return ()
    if not isinstance(value, (list, tuple)) or len(value) < 2:
        raise DecisionError(f"{field} 至少需要两个子节点")
    if registry is None:
        raise DecisionError("解析 children 需要节点注册表")
    children: list[ChildSpec] = []
    for index, item in enumerate(value):
        if not isinstance(item, dict):
            raise DecisionError(f"{field}[{index}] 必须是映射")
        node_name = item.get("node")
        if not isinstance(node_name, str):
            raise DecisionError(f"{field}[{index}].node 必须是注册名字符串")
        try:
            node_cls = registry.get(node_name)
        except KeyError:
            raise DecisionError(f"节点 {node_name!r} 没有登记") from None
        children.append(ChildSpec(node_cls, item.get("inputs")))
    return tuple(children)


def _parse_sources(value: object, field: str) -> tuple[uuid.UUID, uuid.UUID]:
    if value is None:
        return cast("tuple[uuid.UUID, uuid.UUID]", ())
    if not isinstance(value, (list, tuple)) or len(value) != 2:
        raise DecisionError(f"{field} 必须是两个 UUID")
    first = _parse_uuid(value[0], f"{field}[0]")
    second = _parse_uuid(value[1], f"{field}[1]")
    if first is None or second is None:
        raise DecisionError(f"{field} 必须是两个 UUID")
    return first, second
