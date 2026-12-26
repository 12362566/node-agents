"""按登记表求值：只返回问题记录，不发布事件、不产生意见。"""
from __future__ import annotations

from agent.arrange.gate_conditions import GateRegistry
from agent.arrange.gates import GateNotice, GateSource


def evaluate(registry: GateRegistry, source: GateSource) -> tuple[GateNotice, ...]:
    """只把登记表中关心该来源且判断成立的条件整理成问题记录。

    结果元组不包含 Verdict，也不触发暂停或终止；调用方自行决定如何使用这些结论。
    """
    notices: list[GateNotice] = []
    for condition in registry.matching(source):
        if condition.check(source):
            notices.append(
                GateNotice(
                    condition=type(condition).__name__,
                    reason=condition.reason(source),
                    source=source,
                    prompt=condition.prompt(source),
                    hint_mode=condition.hint_mode,
                ),
            )
    return tuple(notices)
