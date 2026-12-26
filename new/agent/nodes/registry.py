"""节点注册表与来源元数据；不加载代码、不计算 hash。"""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

from agent.nodes.contract import require_contract

if TYPE_CHECKING:
    from agent.nodes.nodes import Node


@dataclass(frozen=True)
class NodeDefinition:
    """节点名、实现类、来源与保存时核对的 hash。"""

    name: str
    node_cls: type[Node]
    source_path: Path
    source_hash: str


class NodeRegistry:
    """定义可被编排选择的节点集合，同名不静默覆盖。"""

    def __init__(self) -> None:
        self._nodes: dict[str, NodeDefinition] = {}

    def register(self, definition: NodeDefinition) -> None:
        """登记节点与来源信息，重名时报错。"""
        if not isinstance(definition, NodeDefinition):
            raise TypeError("节点定义必须是 NodeDefinition")
        require_contract(definition.node_cls)
        if definition.name in self._nodes:
            raise ValueError(f"节点 {definition.name!r} 已经登记过")
        self._nodes[definition.name] = definition

    def get(self, name: str) -> type[Node]:
        """按名称取节点类；模型字符串不直接当成任意导入路径执行。"""
        try:
            return self._nodes[name].node_cls
        except KeyError:
            raise KeyError(f"没有登记名为 {name!r} 的节点") from None

    def definition(self, name: str) -> NodeDefinition:
        """取得实现来源及 hash。"""
        try:
            return self._nodes[name]
        except KeyError:
            raise KeyError(f"没有登记名为 {name!r} 的节点") from None

    def names(self) -> list[str]:
        """所有已登记的节点名，按名称排序。"""
        return sorted(self._nodes)

    def contracts(self) -> dict[str, dict[str, object]]:
        """只给编排器必要的职责和路由信息，不发送完整节点提示词。"""
        result: dict[str, dict[str, object]] = {}
        for name in self.names():
            contract = require_contract(self.get(name))
            result[name] = {"objective": contract.objective, "inputs": contract.inputs,
                            "output": contract.output, "completion": contract.completion,
                            "allowed_tools": contract.allowed_tools}
        return result

    def descriptions(self) -> dict[str, str]:
        """供调用方查看原始提示词；编排使用 contracts()。"""
        return {name: getattr(self._nodes[name].node_cls, "prompt", "") or "" for name in sorted(self._nodes)}
