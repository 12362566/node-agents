"""输入计量。位置按累计权重投影，不把输出用量或调用次数叠加进请求。"""
from __future__ import annotations

import hashlib
import json
from collections.abc import Callable, Sequence
from dataclasses import dataclass, replace
from typing import Literal

from agent.context.types import ContextParts, Message
from llm.reply import Usage


def _render_parts(context: ContextParts) -> list[str]:
    parts = [
        context.node_prompt,
        context.role_prompt,
        context.skill_instructions,
        context.mount_prompt,
        context.mount_docs,
    ]
    if context.tools:
        parts.append(json.dumps(list(context.tools), ensure_ascii=False, sort_keys=True, default=str))
    for message in context.conversation:
        content = message.get("content")
        if isinstance(content, str) and content:
            parts.append(content)
        calls = message.get("tool_calls")
        if calls:
            parts.append(json.dumps(calls, ensure_ascii=False, sort_keys=True, default=str))
    return parts


def _json(value: object) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, default=str)


@dataclass(frozen=True)
class Segment:
    section: str
    message_range: tuple[int, int] | None
    token_range: tuple[int, int]
    messages: tuple[Message, ...]


@dataclass(frozen=True)
class Layout:
    total_tokens: int
    blocks: tuple[Segment, ...]


class TokenCounter:
    """精确模式与估算模式共用布局，旧 count 接口保留正文计量口径。"""

    def __init__(self, mode: Literal["estimate", "exact"] = "estimate", *,
                 tokenizer: Callable[[str], int] | None = None):
        self.mode = mode
        self.tokenizer = tokenizer
        self.last_usage: Usage | None = None
        self._observed_fingerprint: bytes | None = None

    def _fingerprint(self, context: ContextParts, local: Sequence[Message], model: str) -> bytes:
        key = (model, self.mode, id(self.tokenizer), context.messages(), context.tools, local)
        return hashlib.sha256(_json(key).encode()).digest()

    def _observed(self, context: ContextParts, local: Sequence[Message], model: str) -> int | None:
        usage = self.last_usage
        if usage and type(usage.prompt_tokens) is int and usage.prompt_tokens > 0:
            if self._observed_fingerprint == self._fingerprint(context, local, model):
                return usage.prompt_tokens
        return None

    def observe(self, context: ContextParts, usage: Usage, local: Sequence[Message] = (), *, model: str = "") -> None:
        self.last_usage = usage
        self._observed_fingerprint = self._fingerprint(context, local, model)

    def _weight(self, text: str) -> int:
        if self.mode == "estimate":
            return len(text)
        if self.tokenizer is None:
            raise ValueError("精确计量需要分词器")
        weight = self.tokenizer(text)
        if type(weight) is not int or weight < 0:
            raise ValueError("分词器必须返回非负整数")
        return weight

    def count(self, context: ContextParts) -> int:
        return self._observed(context, (), "") or sum(self._weight(t) for t in _render_parts(context))

    def message_cost(self, message: Message) -> int:
        return self._weight(_json(message))

    def layout(self, parts: ContextParts, local: Sequence[Message] = (), *, model: str = "",
               calibrate: bool = True) -> Layout:
        spans: list[Segment] = []
        weight = 0

        def add(name: str, size: int, start: int | None, *messages: Message) -> None:
            nonlocal weight
            indices = (start, start + 1) if start is not None else None
            spans.append(Segment(name, indices, (weight, weight + size), messages))
            weight += size

        offset = 0
        for name in ("node_prompt", "role_prompt", "skill_instructions", "tools", "mount_prompt", "mount_docs"):
            value = getattr(parts, name)
            if not value:
                continue
            if name == "tools":
                add(name, self._weight(_json(value)), None)
                continue
            message = {"role": "system", "content": value}
            size = self._weight("\n\n" + value) if offset else self.message_cost(message)
            if name == "skill_instructions" and parts.skill_spans:
                pieces: list[tuple[str, str, int]] = []
                cursor = total_units = 0
                for key, start, end in parts.skill_spans:
                    if start != cursor or not start < end <= len(value):
                        raise ValueError("技能分段区间不连续")
                    piece = value[start:end]
                    total_units += self._weight(piece)
                    pieces.append((key, piece, total_units))
                    cursor = end
                if cursor != len(value):
                    raise ValueError("技能分段未覆盖全部正文")
                # 原段只计一次封装和分隔符；累计比例切分避免舍入丢失。
                used = 0
                for key, piece, units in pieces:
                    boundary = size * units // total_units if total_units else size
                    add(key, boundary - used, 0, {"role": "system", "content": piece})
                    used = boundary
            else:
                add(name, size, 0, message)
            offset = 1
        for name, items in (("conversation", parts.conversation), ("local", local)):
            for msg in items:
                add(name, self.message_cost(msg), offset, msg)
                offset += 1
        total = (self._observed(parts, local, model) if calibrate and weight else None) or weight
        if total != weight:
            spans = [replace(s, token_range=(s.token_range[0] * total // weight,
                                            s.token_range[1] * total // weight)) for s in spans]
        return Layout(total, tuple(spans))
