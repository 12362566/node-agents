"""扩展的显式注册入口：不扫描目录，也不在导入时登记。"""
from __future__ import annotations

from agent.arrange.gate_conditions import GateRegistry
from agent.role.registry import RoleRegistry
from events import EventContracts
from agent_ext.events import register_contracts as _register_contracts
from agent_ext.gates.data_gates import (
    DigestMismatch,
    PersonalDataUnmarked,
    ProvenanceMissing,
    ReviewFindingsMissing,
)
from agent_ext.review.roles import data_quality_reviewer, reviewer


def register_contracts(contracts: EventContracts) -> None:
    """把扩展事件登记到调用方的契约表。"""
    _register_contracts(contracts)


def register_roles(registry: RoleRegistry) -> list[str]:
    """登记两个审查角色，返回登记后的角色名。"""
    for role_cls in (reviewer, data_quality_reviewer):
        registry.register(role_cls)
    return registry.names()


def register_gates(registry: GateRegistry) -> list[str]:
    """登记四个数据门控条件，返回登记后的条件名。"""
    for condition in (ProvenanceMissing(), PersonalDataUnmarked(), DigestMismatch(), ReviewFindingsMissing()):
        registry.register(condition)
    return registry.names()
