"""长任务夹具节点：并行调查 B：只读基线实现与工作区说明。"""
from __future__ import annotations

from agent.nodes.nodes import Node, NodeContract


class SurveyB(Node):
    """并行调查 B：只读基线实现与工作区说明。"""

    contract = NodeContract("调查基线实现", ("seed",), "接口和基线状态", ("read_file",), "读取实现和工作区说明并交付")

    prompt = "[mini-scheduler:SURVEY_B] 阅读 src/mini_scheduler.py 与 README.md，报告 API 与基线状态。"
