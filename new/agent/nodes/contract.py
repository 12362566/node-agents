"""节点类声明的单一交付范围。运行时不从提示词猜测权限。"""
from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class NodeContract:
    """inputs 是允许接收的字段；空元组表示不收输入或不准用工具。"""

    objective: str
    inputs: tuple[str, ...]
    output: str
    allowed_tools: tuple[str, ...]
    completion: str
    required_tools: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        for field in ("objective", "output", "completion"):
            text = getattr(self, field)
            if not isinstance(text, str) or not text.strip():
                raise ValueError(f"contract.{field} 必须是非空字符串")
        for field in ("inputs", "allowed_tools", "required_tools"):
            names = getattr(self, field)
            if (not isinstance(names, tuple) or any(not isinstance(s, str) or not s.strip() for s in names)
                    or len(set(names)) != len(names)):
                raise ValueError(f"contract.{field} 必须是无重复的非空名称元组")
        if not set(self.required_tools).issubset(self.allowed_tools):
            raise ValueError("contract.required_tools 必须在 allowed_tools 内")

    def project_initial(self, objective: Any) -> Any:
        """仅显式接收 input 的首节点可接收原始文本，字典按字段投影。"""
        if isinstance(objective, Mapping):
            return {k: objective[k] for k in self.inputs if k in objective} or None
        return objective if "input" in self.inputs else None

    def check_inputs(self, inputs: Any) -> None:
        if inputs is None:
            return
        keys = set(inputs) if isinstance(inputs, Mapping) else {"input"}
        if not keys.issubset(self.inputs):
            raise ValueError(f"输入超出节点声明，只接受 {self.inputs}")

    def instruction(self) -> str:
        receipt = f"必须获得成功回执：{', '.join(self.required_tools)}。" if self.required_tools else ""
        return (f"本节点仅负责：{self.objective}。交付：{self.output}。完成条件：{self.completion}。"
                f"{receipt}完成后直接返回交付物，不代做后续节点的工作。")


def require_contract(node_cls: type) -> NodeContract:
    contract = getattr(node_cls, "contract", None)
    if not isinstance(contract, NodeContract):
        raise ValueError(f"节点 {node_cls.__name__} 必须声明 contract: NodeContract")
    return contract
