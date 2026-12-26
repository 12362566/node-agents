"""长任务夹具节点：第一轮验证：可见测试与隐藏验收。"""
from __future__ import annotations

from agent.nodes.nodes import Node, NodeContract


class VerifyFirst(Node):
    """第一轮验证：可见测试与隐藏验收。"""

    contract = NodeContract(
        "验证首次实现", ("attempt",), "首轮验收报告",
        ("run_visible_tests", "run_hidden_acceptance"), "报告两类测试的结论与失败项", required_tools=("run_visible_tests", "run_hidden_acceptance"),
    )

    prompt = "[mini-scheduler:VERIFY_FIRST] 运行可见测试与隐藏验收，报告第一轮结果。"
