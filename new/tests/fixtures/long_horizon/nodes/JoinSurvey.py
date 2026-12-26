"""长任务夹具节点：合并：把两份调查的结果合并成计划。"""
from __future__ import annotations

from agent.nodes.nodes import Node, NodeContract


class JoinSurvey(Node):
    """合并：把两份调查的结果合并成计划。"""

    contract = NodeContract("合并两份调查", ("sources", "inputs"), "后续计划", (), "仅用上游结果形成计划")

    prompt = "[mini-scheduler:JOIN_SURVEY] 合并两份调查，形成实现、验证、修复与审查计划。"
