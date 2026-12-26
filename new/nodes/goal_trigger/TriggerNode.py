from typing import Any

from agent.nodes.nodes import Node, NodeContract, NodeOutcome, NodeResult


class TriggerNode(Node):
    external_kind: str = "trigger"
    prompt = "等待外部触发，不从创建输入取得信号。"
    contract = NodeContract(
        objective="等待调用方触发本节点",
        inputs=(),
        output="外部信号载荷 payload",
        allowed_tools=(),
        completion="收到本节点的外部信号后交付一次",
    )

    async def run(self, inputs: Any = None) -> NodeResult:
        self.contract.check_inputs(inputs)
        return self.check_result(NodeResult(NodeOutcome.PAUSED, reason=self.external_kind))
