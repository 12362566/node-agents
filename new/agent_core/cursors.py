"""通用不透明游标编解码：base64url(JSON) + 版本/种类绑定；损坏/错版/错任务均显式失败。"""
from __future__ import annotations

import base64
import json
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from .contracts import JsonValue, normalize_json
from .errors import UnknownCursorError


@dataclass(frozen=True)
class OpaqueCursorCodec:
    """不透明游标 helper：只表达调用方给定的只读位置，不携带授权或业务状态。"""

    version: int = 1
    kind: str = ""
    max_length: int = 4096

    def __post_init__(self) -> None:
        if type(self.version) is not int or isinstance(self.version, bool) or self.version < 1:
            raise ValueError("游标版本必须是 >=1 的整数")
        if type(self.kind) is not str:
            raise ValueError("游标 kind 必须是字符串")
        if type(self.max_length) is not int or isinstance(self.max_length, bool) or self.max_length < 16:
            raise ValueError("游标最大长度必须是 >=16 的整数")

    def encode(self, payload: Mapping[str, JsonValue]) -> str:
        if not isinstance(payload, Mapping):
            raise TypeError("游标 payload 必须是映射")
        normalized = normalize_json(dict(payload), path="cursor")
        if not isinstance(normalized, dict):
            raise ValueError("游标 payload 必须是 JSON 对象")
        envelope: dict[str, Any] = {"v": self.version, "p": normalized}
        if self.kind:
            envelope["k"] = self.kind
        raw = json.dumps(envelope, ensure_ascii=True, separators=(",", ":"), sort_keys=True).encode("utf-8")
        cursor = base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")
        if len(cursor) > self.max_length:
            raise ValueError("不透明游标超过最大长度")
        return cursor

    def decode(self, cursor: str) -> dict[str, JsonValue]:
        if type(cursor) is not str or not cursor or len(cursor) > self.max_length:
            raise UnknownCursorError("未知或不透明游标损坏")
        try:
            padded = cursor + "=" * (-len(cursor) % 4)
            raw = base64.urlsafe_b64decode(padded.encode("ascii"))
            data = json.loads(raw.decode("utf-8"))
            if not isinstance(data, dict) or data.get("v") != self.version:
                raise ValueError("版本或结构不符")
            if self.kind and data.get("k") != self.kind:
                raise ValueError("游标种类不符")
            payload = data.get("p")
            if not isinstance(payload, Mapping):
                raise ValueError("缺少 payload")
            normalized = normalize_json(dict(payload), path="cursor")
            if not isinstance(normalized, dict):
                raise ValueError("payload 必须是对象")
            return normalized
        except UnknownCursorError:
            raise
        except Exception:
            raise UnknownCursorError("未知或不透明游标损坏") from None


def encode_opaque_cursor(payload: Mapping[str, JsonValue], *, version: int = 1, kind: str = "") -> str:
    return OpaqueCursorCodec(version=version, kind=kind).encode(payload)


def decode_opaque_cursor(cursor: str, *, version: int = 1, kind: str = "") -> dict[str, JsonValue]:
    return OpaqueCursorCodec(version=version, kind=kind).decode(cursor)


__all__ = [
    "OpaqueCursorCodec", "decode_opaque_cursor", "encode_opaque_cursor",
]
