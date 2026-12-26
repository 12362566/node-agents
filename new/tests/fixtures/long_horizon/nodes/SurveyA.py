"""长任务夹具节点：并行调查 A：只读契约与可见测试。"""
from __future__ import annotations

from agent.nodes.nodes import Node, NodeContract


class SurveyA(Node):
    """并行调查 A：只读契约与可见测试。"""

    contract = NodeContract("调查契约与可见测试", ("seed",), "接口约束及测试摘要", ("read_file",), "读取规范和可见测试并交付")

    prompt = "[mini-scheduler:SURVEY_A] 阅读 SPEC.md 与 tests/test_visible.py，报告契约与可见验收。"
