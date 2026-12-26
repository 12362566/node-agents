"""长任务夹具节点：修复：按失败清单改回确定性行为。"""
from __future__ import annotations

from agent.nodes.nodes import Node, NodeContract


class Repair(Node):
    """修复：按失败清单改回确定性行为。"""

    contract = NodeContract(
        "修复已知失败项", ("failures",), "修复后的实现文件",
        ("read_file", "write_file"), "写入修复后交付，不执行验收", required_tools=("write_file",),
    )

    prompt = "[mini-scheduler:REPAIR] 读取当前实现与失败清单，修复 src/mini_scheduler.py。"
