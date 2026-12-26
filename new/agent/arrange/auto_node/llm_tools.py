"""询问模型时交给它的工具

编排询问模型下一步时，交给模型两个工具：next_node，以及执行节点时要用的工具。
"""
from collections.abc import Sequence
from typing import Any


def orchestration_tools(next_node_spec: dict[str, Any],
                        extra: Sequence[dict[str, Any]] = ()) -> list[dict[str, Any]]:
    """整理出询问模型下一步时要交给它的工具。

    next_node_spec 是 next_node 工具的说明。
    extra 是这次询问额外要交给模型的工具说明。
    返回的列表可以直接交给模型客户端。
    """
    return [next_node_spec, *extra]
