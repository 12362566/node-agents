"""扩展内部的字段检查：只报告字段键，不回显字段值。"""
from __future__ import annotations

from datetime import datetime
from uuid import UUID


def require_uuid(value: object, field: str) -> None:
    if not isinstance(value, UUID):
        raise TypeError(f"{field} 必须是 UUID")


def require_text(value: object, field: str, maximum: int, *, allow_empty: bool = False) -> None:
    if not isinstance(value, str):
        raise TypeError(f"{field} 必须是字符串")
    if any(ord(char) < 32 or ord(char) == 127 for char in value):
        raise ValueError(f"{field} 不能包含控制字符")
    if len(value) > maximum:
        raise ValueError(f"{field} 不能超过 {maximum} 个字符")
    if not allow_empty and not value.strip():
        raise ValueError(f"{field} 必须是 1 到 {maximum} 个字符")


def require_aware_time(value: object, field: str) -> None:
    if not isinstance(value, datetime):
        raise TypeError(f"{field} 必须是 datetime")
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{field} 必须带时区")
