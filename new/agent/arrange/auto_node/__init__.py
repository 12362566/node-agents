"""auto_node 包：编排的主体

- AutoNode：编排的主体，负责推进一个任务，见 main.py
- NodeState、NodeRecord：节点的状态和编排为节点保存的记录，见 node_state.py
- Decision、DecisionKind：模型做出的选择，见 decisions.py
- NextNodeTool：模型用来做出选择的工具，见 next_node_tool.py
- orchestration_tools：询问模型时要交给它的工具，见 llm_tools.py
"""
import importlib
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from agent.arrange.auto_node.decisions import Decision, DecisionError, DecisionKind
    from agent.arrange.auto_node.llm_tools import orchestration_tools
    from agent.arrange.auto_node.main import AutoNode
    from agent.arrange.auto_node.next_node_tool import NextNodeTool
    from agent.arrange.auto_node.node_state import ACTIVE_STATES, FINAL_STATES, NodeRecord, NodeState
__all__ = [
    "ACTIVE_STATES",
    "AutoNode",
    "Decision",
    "DecisionError",
    "DecisionKind",
    "FINAL_STATES",
    "NextNodeTool",
    "NodeRecord",
    "NodeState",
    "orchestration_tools",
]

_LAZY: dict[str, tuple[str, str]] = {
    "AutoNode": ("agent.arrange.auto_node.main", "AutoNode"),
    "Decision": ("agent.arrange.auto_node.decisions", "Decision"),
    "DecisionError": ("agent.arrange.auto_node.decisions", "DecisionError"),
    "DecisionKind": ("agent.arrange.auto_node.decisions", "DecisionKind"),
    "NextNodeTool": ("agent.arrange.auto_node.next_node_tool", "NextNodeTool"),
    "ACTIVE_STATES": ("agent.arrange.auto_node.node_state", "ACTIVE_STATES"),
    "FINAL_STATES": ("agent.arrange.auto_node.node_state", "FINAL_STATES"),
    "NodeRecord": ("agent.arrange.auto_node.node_state", "NodeRecord"),
    "NodeState": ("agent.arrange.auto_node.node_state", "NodeState"),
    "orchestration_tools": ("agent.arrange.auto_node.llm_tools", "orchestration_tools"),
}


def __getattr__(name: str) -> Any:
    target = _LAZY.get(name)
    if target is None:
        raise AttributeError(name)
    module = importlib.import_module(target[0])
    value = getattr(module, target[1])
    globals()[name] = value
    return value
