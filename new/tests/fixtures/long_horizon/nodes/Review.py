"""长任务夹具节点：审查：独立复跑隐藏验收后给出结论。"""
from __future__ import annotations

from agent.nodes.nodes import Node, NodeContract


class Review(Node):
    """审查：独立复跑隐藏验收后给出结论。"""

    contract = NodeContract(
        "独立审查最终版本", ("verify",), "审查结论",
        ("review_hidden_acceptance",), "独立复核后批准或驳回", required_tools=("review_hidden_acceptance",),
    )

    prompt = "[mini-scheduler:REVIEW] 独立复跑隐藏验收并给出审查结论。"
