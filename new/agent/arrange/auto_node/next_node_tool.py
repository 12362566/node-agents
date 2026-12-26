"""next_node 工具：模型用它决定下一步运行哪个节点

一个节点运行结束后，库询问模型下一步。模型调用这个工具做出选择。
模型可以一次给出多个选择，库会同时执行它们。模型不调用这个工具，表示不再启动新的节点。
"""
from __future__ import annotations

from typing import TYPE_CHECKING, Any

from agent.arrange.auto_node.decisions import Decision, DecisionError

if TYPE_CHECKING:
    from agent.nodes.registry import NodeRegistry


class NextNodeTool:
    """编排专用的工具，模型用它做出选择。"""

    #: 工具的名称。模型通过它调用这个工具。
    NAME = "next_node"

    def __init__(self, registry: NodeRegistry | None = None):
        self.registry = registry
        #: 最近一次成功解析出的选择，供编排读取。
        self.decisions: list[Decision] = []
    def spec(self) -> dict[str, Any]:
        """这个工具的说明，交给模型用。包括名称、用途和参数格式。

        参数格式对应 Decision 的内容。模型可以一次给出多个选择，所以参数是一个列表，
        列表里每一项是一个选择：

        - kind：选择的种类，是 create_node、wake、join、renew、split 之一。
        - node：新建节点或合并时，新节点的类型。
        - inputs：给新节点或被唤醒节点的输入。
        - target：唤醒或续租时，要处理的节点。
        - sources：合并时的两个来源节点。
        - rounds：续租时追加的轮次。
        - parent：新建时可指定本轮发起节点；拆分时指定达到上限或提前分叉待审的父节点。
        - children：拆分时的子节点列表，每项含 node 与 inputs。
        - join：拆分后负责汇总的节点类型。
        """
        item = {
            "type": "object",
            "properties": {
                "kind": {
                    "type": "string",
                    "enum": ["create_node", "wake", "join", "renew", "split"],
                },
                "node": {"type": "string", "description": "节点注册名"},
                "inputs": {"type": "object", "description": "给节点的输入"},
                "target": {"type": "string", "description": "要唤醒或续租的节点标识"},
                "sources": {
                    "type": "array",
                    "items": {"type": "string"},
                    "minItems": 2,
                    "maxItems": 2,
                },
                "rounds": {"type": "integer", "minimum": 1, "description": "续租追加的轮次"},
                "parent": {
                    "type": "string",
                    "description": ("create_node：从本轮 changed 指定发起节点的完整 ID。仅一个时自动记录，"
                                    "多个时按项指定，无法确定则省略。split：填写 limited 或 split_review 为真的父节点 ID。"),
                },
                "children": {
                    "type": "array",
                    "minItems": 2,
                    "items": {
                        "type": "object",
                        "properties": {
                            "node": {"type": "string"},
                            "inputs": {"type": "object"},
                        },
                        "required": ["node"],
                    },
                },
                "join": {"type": "string", "description": "拆分后的汇总节点注册名"},
            },
            "required": ["kind"],
        }
        return {
            "type": "function",
            "function": {
                "name": self.NAME,
                "description": "决定启动、唤醒、合并、续租或拆分。未采纳的提前分叉待审节点按原进度继续。",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "decisions": {
                            "type": "array",
                            "items": item,
                            "minItems": 1,
                        },
                    },
                    "required": ["decisions"],
                },
            },
        }
    async def __call__(self, **arguments: Any) -> dict[str, Any]:
        """接收模型给出的选择，整理后交给编排，返回给模型的说明。

        模型给出的参数不合法时，不抛出异常，而是在返回的内容里说明原因，
        让模型可以重新选择。
        """
        decisions = self._parse(arguments)
        if not decisions:
            return {"accepted": False, "message": "选择不合法，请重新给出 decisions 列表"}
        self.decisions = decisions
        return {"accepted": True, "message": f"已接受 {len(decisions)} 个选择"}
    def _parse(self, arguments: dict[str, Any]) -> list[Decision]:
        """把模型给出的参数整理成几个选择。参数不合法时返回空列表。"""
        try:
            return Decision.from_tool_arguments(arguments, self.registry)
        except (DecisionError, KeyError, TypeError, ValueError):
            return []
