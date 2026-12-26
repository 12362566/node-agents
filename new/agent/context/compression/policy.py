"""策略、触发条件及压缩插件的只读合同。"""
from __future__ import annotations

import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from decimal import Decimal
from math import ceil
from typing import TYPE_CHECKING, Any, Literal
from uuid import UUID, uuid4

from agent.context.types import ContextParts, Message

if TYPE_CHECKING:
    from agent.plugin.types import Plugin

Phase = Literal["pre_send", "post_round"]
Targets = tuple[tuple[str, int], ...]
Reserve = Callable[[int, Targets, int], bool]


def _natural(value: int, field_name: str, minimum: int = 0) -> None:
    if type(value) is not int or value < minimum:
        raise ValueError(f"{field_name} 必须是不小于 {minimum} 的整数")


@dataclass(frozen=True)
class ContextThreshold:
    value: str | int

    def __post_init__(self) -> None:
        if isinstance(self.value, str):
            if not re.fullmatch(r"[0-9]+(?:[.][0-9]+)?%", self.value) or not 0 < Decimal(self.value[:-1]) <= 100:
                raise ValueError("ContextThreshold 百分比必须在 (0, 100%] 内")
        else:
            _natural(self.value, "ContextThreshold", 1)

    def resolve(self, limit: int | None) -> int:
        if isinstance(self.value, int):
            return self.value
        if limit is None or limit <= 0:
            raise ValueError("按百分比压缩时上下文容量必须为正数")
        return ceil(Decimal(self.value[:-1]) * limit / 100)


@dataclass(frozen=True)
class BlockThreshold:
    value: int

    def __post_init__(self) -> None:
        _natural(self.value, "BlockThreshold", 1)


@dataclass(frozen=True)
class RoundFinished:
    """仅在整轮回复与所有工具结果落库后触发。"""


@dataclass(frozen=True)
class NoCompression:
    """关闭节点层，不关闭插件或发送前的上限校验。"""


@dataclass(frozen=True)
class SummaryCompression:
    """对连续且合格的历史生成摘要。"""


@dataclass(frozen=True)
class SlidingWindowCompression:
    keep_rounds: int

    def __post_init__(self) -> None:
        _natural(self.keep_rounds, "keep_rounds")


CompressionTrigger = ContextThreshold | BlockThreshold | RoundFinished
CompressionStrategy = SummaryCompression | SlidingWindowCompression | NoCompression


def triggers_for(values: Sequence[CompressionTrigger]) -> tuple[CompressionTrigger, ...]:
    if not isinstance(values, (list, tuple)) or not all(isinstance(v, CompressionTrigger) for v in values):
        raise ValueError("triggers 必须为有效的压缩触发器序列")
    return tuple(values)


@dataclass(frozen=True)
class CompressionPolicy:
    strategy: CompressionStrategy
    triggers: Sequence[CompressionTrigger]
    protect_recent_rounds: int = 3
    protect_tail_ratio: float = 0.20
    allow_recent_plugins: Sequence[type[Plugin]] = ()

    def __post_init__(self) -> None:
        if not isinstance(self.strategy, CompressionStrategy):
            raise ValueError("无效的 compression.strategy")
        _natural(self.protect_recent_rounds, "protect_recent_rounds")
        if type(self.protect_tail_ratio) not in (int, float) or not 0 <= self.protect_tail_ratio <= 1:
            raise ValueError("protect_tail_ratio 必须在 [0, 1] 内")
        if self.allow_recent_plugins:
            from agent.plugin.types import Plugin
            if not all(isinstance(cls, type) and issubclass(cls, Plugin) for cls in self.allow_recent_plugins):
                raise ValueError("allow_recent_plugins 必须是插件类序列")
        object.__setattr__(self, "triggers", triggers_for(self.triggers))
        object.__setattr__(self, "allow_recent_plugins", tuple(self.allow_recent_plugins))


@dataclass(frozen=True)
class Owner:
    kind: Literal["node", "plugin"]
    key: str
    version: str


@dataclass(frozen=True, kw_only=True)
class BlockState:
    source: str
    original_tokens: int
    id: str = field(default_factory=lambda: uuid4().hex)
    version: int = 1
    group_id: str | None = None
    tool_name: str | None = None
    round_start: int | None = None
    round_end: int | None = None
    compressed_by: Owner | None = None
    last_compressed_round: int | None = None
    last_attempt_round: int | None = None
    pins: tuple[str, ...] = ()


@dataclass(frozen=True)
class CompressionProtection:
    hard_reasons: tuple[str, ...]
    recent_by_round: bool
    recent_by_position: bool
    owner: Owner | None
    attempted_this_round: bool


@dataclass(frozen=True)
class ContextBlock(BlockState):
    section: str
    messages: tuple[Mapping[str, Any], ...]
    block_index: int
    message_range: tuple[int, int] | None
    token_range: tuple[int, int]
    current_tokens: int
    position_ratio: float
    rounds_ago: int | None
    protection: CompressionProtection

    @property
    def protected(self) -> bool:
        p = self.protection
        return bool(p.hard_reasons or p.recent_by_round or p.recent_by_position
                    or p.owner or p.attempted_this_round)


@dataclass(frozen=True)
class CompressionSnapshot:
    task_id: UUID
    node_id: UUID
    revision: int
    model_round: int
    parts: ContextParts
    local: tuple[Message, ...]
    blocks: tuple[BlockState, ...]
    policy: CompressionPolicy
    context_limit: int | None
    summary: str = ""
    post_round_through: int = 0


@dataclass(frozen=True)
class CompressionRequest:
    task_id: UUID
    node_id: UUID
    phase: Phase
    model_round: int
    revision: int
    reasons: tuple[tuple[str, ...], ...]
    blocks: tuple[ContextBlock, ...]
    total_tokens: int
    context_limit: int | None

    @property
    def targets(self) -> Targets:
        return tuple((b.id, b.version) for b in self.blocks)


@dataclass(frozen=True)
class CompressionEdit:
    targets: Targets
    kind: Literal["replace", "summarize", "trim"]
    text: str | None = None


@dataclass(frozen=True)
class EditRecord:
    targets: Targets
    owner: Owner
    reasons: tuple[tuple[str, ...], ...]
    action: str
    conversation_range: tuple[int, int]
    tokens_before: int
    tokens_after: int
    code: str
