"""压缩接口：请求前计量，达到阈值后先摘要再裁剪。"""
from __future__ import annotations

import json
from collections.abc import Sequence
from dataclasses import dataclass, replace
from agent.context.compression.counter import TokenCounter as TokenCounter, _render_parts
from agent.context.compression.policy import ContextThreshold
from uuid import UUID

from events.contracts import EventTypes
from events.envelope import Event
from agent.context.summary.summarizer import Summarizer
from agent.context.types import CompressionNotice, CompressionResult, ContextParts, Message
from config import CompressionConfig
from events.bus import EventBus
from events.envelope import Verdict
from llm.pool import pool_for
from llm.reply import Usage


def _threshold(trigger: str | int, context_limit: int) -> int:
    return ContextThreshold(trigger).resolve(context_limit)


def _message_size(message: Message) -> int:
    content = message.get("content")
    text = content if isinstance(content, str) else ""
    calls = message.get("tool_calls")
    suffix = json.dumps(calls, ensure_ascii=False, sort_keys=True, default=str) if calls else ""
    return len(text) + len(suffix)


def _drop_orphan_tool_results(messages: list[Message]) -> list[Message]:
    call_ids: set[str] = set()
    for message in messages:
        calls = message.get("tool_calls")
        if not isinstance(calls, list):
            continue
        for call in calls:
            if isinstance(call, dict) and isinstance(call.get("id"), str):
                call_ids.add(call["id"])
    kept: list[Message] = []
    for message in messages:
        if message.get("role") == "tool" and message.get("tool_call_id") not in call_ids:
            continue
        kept.append(message)
    return kept





@dataclass(frozen=True)
class _CompressionPlan:
    context: ContextParts
    notice: CompressionNotice
    keep: tuple[Message, ...]
    budget: int
    context_limit: int


class Compressor:
    def __init__(self, summarizer: Summarizer, counter: TokenCounter, policy: CompressionConfig | None = None, bus: EventBus | None = None):
        self.summarizer = summarizer
        self.counter = counter
        self.policy = policy if policy is not None else CompressionConfig()
        self.bus = bus

    def needs_compression(self, context: ContextParts, *, context_limit: int) -> bool:
        """默认按容量 80% 检查，允许配置显式 token 阈值。"""
        return self.counter.count(context) >= _threshold(self.policy.trigger, context_limit)

    def compress(self, context: ContextParts, *, context_limit: int, task_id: UUID, node_id: UUID) -> CompressionResult:
        """先发开始事件，摘要再裁剪，最后发结束事件。

        只改对话区，保留固定四段与最近的完整工具回合；不得留下悬空工具结果。
        固定内容已超容量时应报告，不能靠无限裁剪宣称请求可用。
        """
        plan = self._prepare(context, context_limit, task_id, node_id)
        if isinstance(plan, CompressionResult):
            return plan
        return self._finish(plan, self._summarize(plan))

    async def compress_async(self, context: ContextParts, *, context_limit: int, task_id: UUID,
                             node_id: UUID) -> CompressionResult:
        """计量、事件与裁剪留在任务循环；仅确实需要摘要时才占用模型额度。"""
        plan = self._prepare(context, context_limit, task_id, node_id)
        if isinstance(plan, CompressionResult):
            return plan
        summary = await pool_for(self.summarizer.llm).run(self._summarize, plan)
        return self._finish(plan, summary)

    def _prepare(self, context: ContextParts, context_limit: int, task_id: UUID,
                 node_id: UUID) -> CompressionResult | _CompressionPlan:
        if context_limit <= 0:
            raise ValueError("上下文容量必须为正数")
        tokens_before = self.counter.count(context)
        threshold = _threshold(self.policy.trigger, context_limit)
        if tokens_before < threshold and tokens_before < context_limit:
            notice = CompressionNotice(
                task_id, node_id, tokens_before, tokens_after=tokens_before,
            )
            return CompressionResult(context.conversation, "", notice)
        target = max(1, min(threshold, context_limit) - 1)
        fixed_parts = ContextParts(
            node_prompt=context.node_prompt,
            role_prompt=context.role_prompt,
            skill_instructions=context.skill_instructions,
            skill_spans=context.skill_spans,
            tools=context.tools,
            mount_prompt=context.mount_prompt,
            mount_docs=context.mount_docs,
        )
        fixed_tokens = self.counter.count(fixed_parts)
        if fixed_tokens >= target:
            raise ValueError("固定说明已超过可压缩范围")
        recent_budget = max(1, (target - fixed_tokens) // 2)
        keep = self.trim(context.conversation, token_budget=recent_budget)
        older_count = len(context.conversation) - len(keep)
        summarized_range = (0, older_count) if older_count else None
        notice = CompressionNotice(
            task_id, node_id, tokens_before, summarized_range=summarized_range,
        )
        self.notify(notice, before=True)
        plan = _CompressionPlan(context, notice, keep, max(1, target - fixed_tokens), context_limit)
        return plan if older_count else self._finish(plan, "")

    def _summarize(self, plan: _CompressionPlan) -> str | None:
        notice = plan.notice
        older = plan.context.conversation[:len(plan.context.conversation) - len(plan.keep)]
        try:
            return self.summarizer.summarize(older, task_id=notice.task_id, node_id=notice.node_id)
        except Exception as error:
            if notice.tokens_before >= plan.context_limit:
                raise ValueError(f"压缩失败且原请求超出上下文容量: {error}") from error
            return None

    def _finish(self, plan: _CompressionPlan, summary: str | None) -> CompressionResult:
        if summary is None:
            notice = replace(plan.notice, tokens_after=plan.notice.tokens_before, summarized_range=None)
            return CompressionResult(plan.context.conversation, "", notice)
        conversation = plan.context.conversation
        if plan.notice.summarized_range:
            conversation = ({"role": "system", "content": "先前对话摘要：" + summary}, *plan.keep)
        trimmed = self.trim(conversation, token_budget=plan.budget)
        trimmed_range = None
        if len(trimmed) < len(conversation):
            trimmed_range = (0, len(conversation) - len(trimmed))
            conversation = trimmed
        tokens_after = self.counter.count(replace(plan.context, conversation=conversation))
        if tokens_after >= plan.context_limit:
            raise ValueError("压缩后仍超出上下文容量")
        notice = replace(plan.notice, tokens_after=tokens_after, trimmed_range=trimmed_range)
        self.notify(notice, before=False)
        return CompressionResult(conversation, summary, notice)

    def trim(self, messages: Sequence[Message], *, token_budget: int) -> tuple[Message, ...]:
        """按完整对话/工具回合裁剪，未完成或结果未知的调用不得自动重放。"""
        if token_budget <= 0:
            raise ValueError("裁剪预算必须为正数")
        kept: list[Message] = []
        used = 0
        for message in reversed(messages):
            size = self._message_cost(message)
            if kept and used + size > token_budget:
                break
            kept.append(message)
            used += size
        return tuple(_drop_orphan_tool_results(list(reversed(kept))))
    def _message_cost(self, message: Message) -> int:
        if self.counter.mode == "exact" and self.counter.tokenizer is not None:
            return sum(
                self.counter.tokenizer(part)
                for part in _render_parts(ContextParts(conversation=(message,)))
            )
        return _message_size(message)

    def notify(self, notice: CompressionNotice, *, before: bool) -> Verdict:
        """由订阅时的 wait 决定是否等待；仅发送对应任务、节点的通知。"""
        if not before and notice.tokens_after is None:
            raise ValueError("压缩结束通知必须包含压缩后的长度")
        if self.bus is None:
            return Verdict.CONTINUE
        data: dict[str, object] = {
            "task_id": notice.task_id,
            "node_id": notice.node_id,
            "tokens_before": notice.tokens_before,
            "summarized_range": notice.summarized_range,
            "notice": notice,
        }
        if not before:
            data["tokens_after"] = notice.tokens_after
            data["trimmed_range"] = notice.trimmed_range
        event_type = EventTypes.CONTEXT_COMPRESS_STARTED if before else EventTypes.CONTEXT_COMPRESS_FINISHED
        return self.bus.publish(
            Event(event_type, data, task_id=notice.task_id, node_id=notice.node_id),
        )
