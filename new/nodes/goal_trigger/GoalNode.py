from collections.abc import Mapping
from typing import Any

from agent.nodes.nodes import Node, NodeContract, NodeOutcome, NodeResult


class GoalNode(Node):
    external_kind: str = "goal"
    prompt = "记录本节点的目标或里程碑，检查时只依据显式布尔值。"
    contract = NodeContract(
        objective="用 mode 指定 set 记录目标、milestone 记录里程碑或 check 检查目标",
        inputs=("mode", "goal", "achieved"),
        output="用途 mode 和非空目标说明 goal，检查通过时还包含 achieved=True",
        allowed_tools=(),
        completion="记录即完成；check 必须提供布尔值 achieved，为假时等待外部更新",
    )

    async def run(self, inputs: Any = None) -> NodeResult:
        self.contract.check_inputs(inputs)
        if not isinstance(inputs, Mapping):
            raise ValueError("必须提供 mode 和 goal")
        mode, goal = inputs.get("mode"), inputs.get("goal")
        if mode not in ("set", "milestone", "check"):
            raise ValueError("mode 必须是 set、milestone 或 check")
        if not isinstance(goal, str) or not goal.strip():
            raise ValueError("goal 必须是非空字符串")
        content: dict[str, Any] = {"mode": mode, "goal": goal}
        if mode == "check":
            achieved = inputs.get("achieved")
            if not isinstance(achieved, bool):
                raise ValueError("检查目标时必须提供布尔值 achieved")
            if not achieved:
                return self.check_result(NodeResult(NodeOutcome.PAUSED, reason=self.external_kind))
            content["achieved"] = True
        return self.check_result(NodeResult(NodeOutcome.FINISHED, content))
