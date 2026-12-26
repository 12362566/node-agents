"""运行配置；只有显式调用 Config.load 才读取文件或环境变量。"""
from __future__ import annotations

import os
import re
import tomllib
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from decimal import Decimal
from math import isfinite
from pathlib import Path
from typing import Any, Literal

from container.types import ContainerConfig


@dataclass(frozen=True)
class LLMConfig:
    """OpenAI 兼容模型设置；max_tokens 表示上下文容量，不是输出限额。"""

    name: str = ""
    base_url: str = ""
    api_key: str = field(default="", repr=False)
    timeout: float = 60.0
    max_tokens: int | None = None
    #: 是否让模型一轮内发出多条工具调用；None 表示不下发，交给服务端默认。
    parallel_tool_calls: bool | None = None
    #: 同一客户端最多同时执行的模型请求数，独立于运行中的节点数。
    max_concurrent: int = 2


@dataclass(frozen=True)
class CompressionConfig:
    """每次请求前检查，默认达到上下文容量的 80% 时先摘要再裁剪。"""

    trigger: str | int = "80%"
    count_mode: Literal["estimate", "exact"] = "estimate"


@dataclass(frozen=True)
class ArrangeConfig:
    """限制同时运行数量，不对等待队列设置业务数量上限。"""

    max_concurrent: int = 4


@dataclass(frozen=True)
class Config:
    """配置容器；构造本身不加载任何外部设置。"""

    llm: LLMConfig = field(default_factory=LLMConfig)
    container: ContainerConfig = field(default_factory=lambda: ContainerConfig(user_name=""))
    compression: CompressionConfig = field(default_factory=CompressionConfig)
    arrange: ArrangeConfig = field(default_factory=ArrangeConfig)

    @classmethod
    def load(
        cls, *, path: str | Path | None = None,
        parameters: Mapping[str, Any] | None = None,
        environ: Mapping[str, str] | None = None,
    ) -> Config:
        """逐项合并显式参数、AGENT_ 环境变量、TOML 和默认值，前者优先。

        environ=None 表示运行时读取系统环境；path=None 表示不读取配置文件。
        parameters 与 TOML 采用相同的节和字段，例如 {"llm": {"timeout": 60}}。
        """
        file_values: dict[str, Any] = {}
        if path is not None:
            with Path(path).open("rb") as stream:
                file_values = tomllib.load(stream)
        explicit_values = {} if parameters is None else parameters
        _check_sections(file_values, "TOML")
        _check_sections(explicit_values, "parameters")
        env = os.environ if environ is None else environ

        values: dict[str, dict[str, Any]] = {}
        labels: dict[str, str] = {}
        for section, rules in _SCHEMA.items():
            explicit = explicit_values.get(section, {})
            resolved = values[section] = dict(file_values.get(section, {}))
            for name, rule in rules.items():
                env_key = f"AGENT_{section}_{name}".upper()
                if name in explicit:
                    resolved[name] = explicit[name]
                elif env_key in env:
                    try:
                        resolved[name] = rule.decode_env(env[env_key])
                    except ValueError:
                        raise ValueError(f"{section}.{name} ({env_key}): {rule.expected}") from None
                    labels[f"{section}.{name}"] = env_key

        config = cls(
            llm=LLMConfig(**values["llm"]),
            container=ContainerConfig(user_name="", **values["container"]),
            compression=CompressionConfig(**values["compression"]),
            arrange=ArrangeConfig(**values["arrange"]),
        )
        config._validate(labels)
        return config

    def validate(self) -> None:
        """检查必填项与数值范围；模型容量未知时不假定任意容量。"""
        self._validate({})

    def _validate(self, labels: Mapping[str, str]) -> None:
        for section, rules in _SCHEMA.items():
            settings = getattr(self, section)
            for name, rule in rules.items():
                if not rule.valid(getattr(settings, name)):
                    key = f"{section}.{name}"
                    label = f"{key} ({labels[key]})" if key in labels else key
                    raise ValueError(f"{label}: {rule.expected}")


@dataclass(frozen=True)
class _Rule:
    valid: Callable[[Any], bool]
    expected: str
    decode_env: Callable[[str], Any] = str


def _env_int(text: str) -> int:
    if not re.fullmatch(r"[+-]?[0-9]+", text.strip()):
        raise ValueError
    return int(text)


def _env_bool(text: str) -> bool:
    match text.strip().lower():
        case "true" | "1":
            return True
        case "false" | "0":
            return False
        case _:
            raise ValueError


def _env_trigger(text: str) -> str | int:
    text = text.strip()
    return text if text.endswith("%") else _env_int(text)


def _positive_int(value: Any) -> bool:
    return type(value) is int and value > 0


def _positive_number(value: Any) -> bool:
    return _positive_int(value) or (isinstance(value, float) and isfinite(value) and value > 0)


def _valid_trigger(value: Any) -> bool:
    if isinstance(value, str):
        return bool(re.fullmatch(r"[0-9]+(?:.[0-9]+)?%", value)) and 0 < Decimal(value[:-1]) <= 100
    return _positive_int(value)


_TEXT = _Rule(lambda value: isinstance(value, str), "必须是字符串")
_REQUIRED_TEXT = _Rule(lambda value: isinstance(value, str) and bool(value.strip()), "必须是非空字符串")
_POSITIVE_INT = _Rule(_positive_int, "必须是正整数", _env_int)
_SCHEMA = {
    "llm": {
        "name": _REQUIRED_TEXT,
        "base_url": _REQUIRED_TEXT,
        "api_key": _TEXT,
        "max_concurrent": _POSITIVE_INT,
        "timeout": _Rule(_positive_number, "必须是大于 0 的有限秒数", float),
        "max_tokens": _Rule(lambda value: value is None or _positive_int(value), "必须是正整数或 None", _env_int),
        "parallel_tool_calls": _Rule(
            lambda value: value is None or isinstance(value, bool), "必须是布尔值或 None", _env_bool
        ),
    },
    "container": {
        "rootfs_archive": _TEXT,
        "require_system_user": _Rule(lambda value: isinstance(value, bool), "必须是布尔值", _env_bool),
        "network": _Rule(lambda value: isinstance(value, bool), "必须是布尔值", _env_bool),
        "max_processes": _POSITIVE_INT,
    },
    "compression": {
        "trigger": _Rule(_valid_trigger, "必须是正整数或 (0, 100] 范围内的百分数字符串", _env_trigger),
        "count_mode": _Rule(lambda value: value in ("estimate", "exact"), "必须是 estimate 或 exact"),
    },
    "arrange": {"max_concurrent": _POSITIVE_INT},
}


def _check_sections(data: Mapping[str, Any], source: str) -> None:
    if not isinstance(data, Mapping):
        raise ValueError(f"{source}: 必须是按配置节分组的映射")
    for section, values in data.items():
        if section not in _SCHEMA:
            raise ValueError(f"{source}: 未知配置节 {section}")
        if not isinstance(values, Mapping):
            raise ValueError(f"{source}: {section} 必须是映射或 TOML 表")
        for name in values:
            if name not in _SCHEMA[section]:
                raise ValueError(f"{source}: 未知配置项 {section}.{name}")
