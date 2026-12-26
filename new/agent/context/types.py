"""上下文分段和压缩事件的数据结构，不执行拼接或压缩。"""
from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from agent.context.compression.policy import BlockState, EditRecord, Phase
from uuid import UUID

Message = dict[str, Any]


@dataclass(frozen=True)
class ContextParts:
    """顺序固定为节点、角色（含技能）、工具、挂载、对话。

    tools 是模型协议中的工具定义，不把 JSON Schema 误当作普通对话。
    """

    node_prompt: str = ""
    role_prompt: str = ""
    skill_instructions: str = ""
    tools: tuple[dict[str, Any], ...] = ()
    mount_prompt: str = ""
    mount_docs: str = ""
    conversation: tuple[Message, ...] = ()
    # 在 skill_instructions 内连续覆盖的字符区间；不另存正文。
    skill_spans: tuple[tuple[str, int, int], ...] = ()

    def messages(self) -> list[Message]:
        """按分段顺序生成消息；工具定义另交给 LLMClient 的 tools 参数。"""
        sections = [
            self.node_prompt,
            self.role_prompt,
            self.skill_instructions,
            self.mount_prompt,
            self.mount_docs,
        ]
        separator = chr(10) * 2
        fixed = separator.join(section for section in sections if section)
        messages: list[Message] = []
        if fixed:
            messages.append({"role": "system", "content": fixed})
        messages.extend(dict(message) for message in self.conversation)
        return messages

@dataclass(frozen=True)
class CompressionNotice:
    """固定压缩回调收到的数据，事件绑定负责限定任务和节点。

    区间使用压缩前对话的半开索引 [start, end)；开始时未知的结果保留为 None。
    """

    task_id: UUID
    node_id: UUID
    tokens_before: int
    tokens_after: int | None = None
    summarized_range: tuple[int, int] | None = None
    trimmed_range: tuple[int, int] | None = None
    phase: Phase = "pre_send"
    model_round: int = 0
    status: str | None = None
    edits: tuple[EditRecord, ...] = ()


@dataclass(frozen=True)
class CompressionResult:
    """新的对话、摘要与压缩统计；原消息不由数据对象自动改写。"""

    messages: tuple[Message, ...]
    summary: str
    notice: CompressionNotice
    base_revision: int = 0
    block_states: tuple[BlockState, ...] = ()
    edits: tuple[EditRecord, ...] = ()
    status: str = "unchanged"
    post_round_through: int = 0
