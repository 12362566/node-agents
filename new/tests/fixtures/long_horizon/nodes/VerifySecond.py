"""长任务夹具节点：第二轮验证：确认修复后全部通过。"""
from __future__ import annotations

from agent.nodes.nodes import Node, NodeContract


class VerifySecond(Node):
    """第二轮验证：确认修复后全部通过。"""

    contract = NodeContract(
        "复验修复后的实现", ("attempt",), "复验报告",
        ("run_visible_tests", "run_hidden_acceptance"), "报告两类测试的结论与失败项", required_tools=("run_visible_tests", "run_hidden_acceptance"),
    )

    prompt = "[mini-scheduler:VERIFY_SECOND] 再次运行可见测试与隐藏验收，报告第二轮结果。"
