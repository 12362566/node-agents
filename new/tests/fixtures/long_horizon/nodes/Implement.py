"""长任务夹具节点：实现：写入一版实现。"""
from __future__ import annotations

from agent.nodes.nodes import Node, NodeContract


class Implement(Node):
    """实现：写入一版实现。"""

    contract = NodeContract(
        "按计划实现调度器", ("plan",), "实现文件",
        ("read_file", "write_file"), "写入实现后交付，不执行验收", required_tools=("write_file",),
    )

    prompt = "[mini-scheduler:IMPLEMENT] 按计划实现 src/mini_scheduler.py；不运行隐藏验收。"
