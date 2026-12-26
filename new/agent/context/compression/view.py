"""一次请求的只读投影、工具组边界及按块触发判定。"""
from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from decimal import Decimal
from types import MappingProxyType
from typing import Any

from agent.context.types import Message
from .counter import Layout
from .policy import (
    BlockState, BlockThreshold, CompressionProtection, CompressionSnapshot, CompressionTrigger,
    ContextBlock, ContextThreshold, Phase, RoundFinished,
)


def _readonly(value: Any) -> Any:
    if isinstance(value, dict):
        return MappingProxyType({key: _readonly(item) for key, item in value.items()})
    if isinstance(value, (list, tuple)):
        return tuple(_readonly(item) for item in value)
    return value


def group_calls(message: Message) -> dict[str, str]:
    calls = message.get("tool_calls")
    if message.get("role") != "assistant" or not isinstance(calls, list) or not calls:
        raise ValueError("工具组缺少调用消息")
    names: dict[str, str] = {}
    for call in calls:
        try:
            key, name = call["id"], call["function"]["name"]
        except (KeyError, TypeError) as exc:
            raise ValueError("工具组调用格式无效") from exc
        if not isinstance(key, str) or not key or key in names or not isinstance(name, str) or not name:
            raise ValueError("工具组调用 ID 或名称无效")
        names[key] = name
    return names


def incomplete_groups(messages: Sequence[Message], blocks: Sequence[BlockState]) -> dict[str, str]:
    """逐组消费调用 ID，同名 ID 可在下一组重新使用。返回末尾尚未完成的调用。"""
    waiting: dict[str, str] = {}
    seen: set[str] = set()
    head: BlockState | None = None
    for msg, state in zip(messages, blocks, strict=True):
        group = state.group_id
        if waiting:
            call_id = msg.get("tool_call_id")
            if (head is None or group != head.group_id or state.round_end != head.round_end
                    or state.source != "tool" or msg.get("role") != "tool" or not isinstance(call_id, str)
                    or call_id not in waiting or waiting.pop(call_id) != state.tool_name):
                raise ValueError("工具组结果与调用不匹配")
        elif group is not None:
            if group in seen or state.source != "assistant":
                raise ValueError("工具组标识无效")
            waiting = group_calls(msg)
            seen.add(group)
            head = state
        elif state.source != "legacy" and (msg.get("tool_calls") or msg.get("role") == "tool"):
            raise ValueError("工具消息缺少组标识")
    return waiting


@dataclass(frozen=True)
class Projection:
    total: int
    fixed: int
    history: tuple[ContextBlock, ...]
    blocks: tuple[ContextBlock, ...]

    @property
    def protected(self) -> int:
        return sum(b.current_tokens for b in self.history if b.protected)


def project(snapshot: CompressionSnapshot, layout: Layout) -> Projection:
    total = layout.total_tokens
    tail = int((1 - Decimal(str(snapshot.policy.protect_tail_ratio))) * total)
    pending = incomplete_groups(snapshot.parts.conversation, snapshot.blocks)
    unclosed = snapshot.blocks[-1].group_id if pending else None
    history: list[ContextBlock] = []
    blocks: list[ContextBlock] = []
    fixed = 0
    for index, span in enumerate(layout.blocks):
        start, end = span.token_range
        size = end - start
        if span.section == "conversation":
            state = snapshot.blocks[len(history)]
        else:
            state = BlockState(source=span.section, original_tokens=size, pins=("fixed",))
            fixed += size
        age = None if state.round_end is None else snapshot.model_round - state.round_end
        hard = list(state.pins)
        if age is None or state.source == "legacy":
            hard.append("unknown_round")
        if unclosed and state.group_id == unclosed:
            hard.append("incomplete_group")
        protection = CompressionProtection(
            tuple(hard), age is not None and age < snapshot.policy.protect_recent_rounds,
            size > 0 and end > tail, state.compressed_by, state.last_attempt_round == snapshot.model_round,
        )
        block = ContextBlock(**vars(state), section=span.section, block_index=index,
                             message_range=span.message_range, token_range=span.token_range,
                             messages=tuple(_readonly(m) for m in span.messages), current_tokens=size,
                             position_ratio=start / total if total else 0, rounds_ago=age, protection=protection)
        if span.section == "conversation":
            history.append(block)
        blocks.append(block)
    return Projection(total, fixed, tuple(history), tuple(blocks))


def reasons(triggers: Sequence[CompressionTrigger], phase: Phase, total: int, limit: int | None,
            block: ContextBlock) -> tuple[str, ...]:
    hits: list[str] = []
    for trigger in triggers:
        if isinstance(trigger, ContextThreshold) and total >= trigger.resolve(limit):
            hits.append("context")
        elif isinstance(trigger, BlockThreshold) and block.current_tokens >= trigger.value:
            hits.append("block")
        elif isinstance(trigger, RoundFinished) and phase == "post_round":
            hits.append("round_finished")
    return tuple(dict.fromkeys(hits))
