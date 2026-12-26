"""扩展事件：证据记录与审查记录的类型和数据字段。

这两个类型由扩展自己声明，并通过 register_contracts 显式登记到调用方的
EventContracts；核心不内置它们，也不因导入本模块而登记。
"""
from __future__ import annotations

from events import EventContract, EventContracts, EventType

#: 一条证据记录已经登记时发出的事件。
EVIDENCE_RECORDED = EventType("evidence.recorded")
#: 一条证据记录已经审查时发出的事件。
EVIDENCE_REVIEWED = EventType("evidence.reviewed")

#: 扩展的事件契约。record 与 review 都是已经整理好的数据映射。
EXTENSION_CONTRACTS: tuple[EventContract, ...] = (
    EventContract(EVIDENCE_RECORDED, ("task_id", "evidence_id", "record", "digest_status")),
    EventContract(EVIDENCE_REVIEWED, ("task_id", "evidence_id", "review")),
)


def register_contracts(contracts: EventContracts) -> None:
    """把扩展事件登记到给定的契约表。

    重复登记沿用核心 EventContracts 的报错，不做静默去重。
    """
    for contract in EXTENSION_CONTRACTS:
        contracts.register(contract)
