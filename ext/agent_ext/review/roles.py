"""审查角色：只有提示词，不挂插件、不授予工具。"""
from __future__ import annotations

from agent.role.base import Role


class reviewer(Role):
    """审查已经提供的证据记录，不执行操作。"""

    prompt = (
        "你只审查已经提供的证据记录：核对来源、完整性和敏感级别标注。"
        "你不执行任何操作，不调用工具，也不提出新的采集动作；发现的问题写入审查记录。"
    )


class data_quality_reviewer(Role):
    """只核对证据记录的数据质量，不执行操作。"""

    prompt = (
        "你只核对证据记录的数据质量：字段是否齐全、来源是否一致、摘要是否可追溯。"
        "你不执行任何操作，不调用工具，也不推断未提供的事实。"
    )
