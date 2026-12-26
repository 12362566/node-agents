"""角色注册表：登记、取出、列出、取消登记与插件检查，全部为离线行为。"""
from __future__ import annotations

import pytest

from agent.role.base import Role
from agent.role.registry import RoleRegistry


class RegisteredPlugin:
    """假想的已登记插件类。"""


class UnregisteredPlugin:
    """假想的未登记插件类。"""


class reviewer(Role):
    """只有提示词的审查角色。"""

    prompt = "审查已经提供的数据"


class audit(Role):
    """第二个角色，用于检查列出顺序。"""

    prompt = "核对记录是否齐全"


class plugin_user(Role):
    """引用未登记插件的角色。"""

    plugins = (UnregisteredPlugin,)


def test_role_registry_registers_lists_and_unregisters() -> None:
    registry = RoleRegistry(lambda plugin_cls: plugin_cls is RegisteredPlugin)
    assert registry.register(reviewer) is reviewer
    assert registry.register(audit) is audit
    assert registry.get("reviewer") is reviewer
    assert registry.get("audit") is audit
    assert registry.names() == ["audit", "reviewer"]
    assert "reviewer" in registry and "audit" in registry
    registry.unregister("reviewer")
    assert registry.names() == ["audit"]
    assert "reviewer" not in registry
    registry.unregister("missing")
    assert registry.names() == ["audit"]


def test_role_registry_checks_referenced_plugins() -> None:
    registry = RoleRegistry(lambda plugin_cls: plugin_cls is RegisteredPlugin)
    with pytest.raises(ValueError) as error:
        registry.register(plugin_user)
    message = str(error.value)
    assert "plugin_user" in message and "UnregisteredPlugin" in message
    assert registry.names() == []


def test_role_registry_rejects_duplicate_and_non_role() -> None:
    registry = RoleRegistry(lambda plugin_cls: True)
    registry.register(reviewer)
    with pytest.raises(ValueError) as error:
        registry.register(reviewer)
    assert "reviewer" in str(error.value)
    with pytest.raises(TypeError):
        registry.register(object)


def test_role_registry_reports_missing_name() -> None:
    registry = RoleRegistry(lambda plugin_cls: True)
    with pytest.raises(KeyError) as error:
        registry.get("missing")
    assert "missing" in str(error.value)
