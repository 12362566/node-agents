"""门控登记与协调接口；本阶段不接入事件或拦截工具。"""
from __future__ import annotations

from dataclasses import dataclass

from agent.arrange.gates import GateCondition, GateNotice, GateSource
from events.bus import EventBus
from events.contracts import EventTypes
from events.envelope import Event, Verdict, merge_verdicts


@dataclass(frozen=True)
class GateEvaluation:
    notices: tuple[GateNotice, ...] = ()
    verdict: Verdict = Verdict.CONTINUE


class GateRegistry:
    def __init__(self) -> None:
        self._conditions: dict[str, GateCondition] = {}

    def register(self, condition: GateCondition) -> GateCondition:
        """登记类的实例，重名条件不覆盖。"""
        if not isinstance(condition, GateCondition):
            raise TypeError("门控条件必须是 GateCondition 实例")
        name = type(condition).__name__
        if name in self._conditions:
            raise ValueError(f"门控条件 {name!r} 已经登记过")
        self._conditions[name] = condition
        return condition

    def matching(self, source: GateSource) -> list[GateCondition]:
        """只选择 watch 声明关心该依据的条件。"""
        return [
            condition
            for condition in self._conditions.values()
            if any(watch.kind is source.kind and watch.name == source.name for watch in condition.watch())
        ]

    def names(self) -> list[str]:
        """已登记的条件名，按名称排序。"""
        return sorted(self._conditions)


class GateManager:
    """触发后发 EventTypes.GATE_TRIGGERED，只按等待型订阅返回的 Verdict 请求控制。"""

    def __init__(self, registry: GateRegistry, bus: EventBus):
        self.registry = registry
        self.bus = bus

    def evaluate(self, source: GateSource) -> GateEvaluation:
        """生成问题、提示与事件，不保存判定业务数据；无人等待时默认继续。"""
        notices: list[GateNotice] = []
        verdicts: list[Verdict] = []
        for condition in self.registry.matching(source):
            if not condition.check(source):
                continue
            notice = GateNotice(
                condition=type(condition).__name__,
                reason=condition.reason(source),
                source=source,
                prompt=condition.prompt(source),
                hint_mode=condition.hint_mode,
            )
            notices.append(notice)
            verdicts.append(
                self.bus.publish(
                    Event(
                        EventTypes.GATE_TRIGGERED,
                        {
                            "task_id": source.task_id,
                            "node_id": source.node_id,
                            "condition": notice.condition,
                            "reason": notice.reason,
                            "source": source,
                        },
                        task_id=source.task_id,
                        node_id=source.node_id,
                    ),
                ),
            )
        return GateEvaluation(notices=tuple(notices), verdict=merge_verdicts(verdicts))
