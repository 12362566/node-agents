"""节点安全点：短锁取快照和提交，锁外等待模型、插件及事件。"""
from __future__ import annotations

import asyncio
import logging
from copy import deepcopy
from dataclasses import replace
from typing import TYPE_CHECKING, Any
from uuid import UUID

from agent.context.summary.summarizer import Summarizer
from agent.context.types import CompressionNotice, CompressionResult, ContextParts, Message
from llm.pool import pool_for
from .compressor import Compressor
from .counter import TokenCounter
from .manager import CompressionManager, ContextCapacityError
from .policy import (
    CompressionPolicy, CompressionSnapshot, ContextThreshold, Phase, SummaryCompression, Targets,
)
from .state import BlockLedger, legacy

if TYPE_CHECKING:
    from agent.nodes.nodes import Node
    from agent.plugin.types import Plugin


class Interrupted(RuntimeError):
    """节点已请求暂停或终止，不能继续发送。"""


def _plain_message(message: Message) -> bool:
    return (isinstance(message, dict) and message.get("role") in ("system", "user", "assistant")
            and isinstance(message.get("content"), str) and "tool_calls" not in message and "tool_call_id" not in message)


async def _legacy_input(adapter: Any, snap: CompressionSnapshot, manager: CompressionManager) -> CompressionSnapshot:
    """仅在首次接收无账本的纯文本历史时兼容旧适配器，不允许它接管协议或已跟踪的块。"""
    manager.check_fixed(snap, manager.project(snap))
    args = dict(context_limit=snap.context_limit, task_id=snap.task_id, node_id=snap.node_id)
    parts = deepcopy(snap.parts)
    run = getattr(adapter, "compress_async", None)
    result = await run(parts, **args) if run is not None else adapter.compress(parts, **args)
    messages = tuple(deepcopy(result.messages))
    if not isinstance(result.summary, str) or not all(map(_plain_message, messages)):
        raise ValueError("旧压缩适配器必须返回纯文本消息和摘要")
    return replace(snap, parts=replace(snap.parts, conversation=messages), summary=result.summary,
                   blocks=tuple(legacy(m, manager.counter) for m in messages))


class NodeCompression:
    def __init__(self, node: Node):
        self.node = node
        self.ledger = BlockLedger()
        self._serial = asyncio.Lock()
        self._fallback = TokenCounter()
        self._warned = False

    @property
    def counter(self) -> TokenCounter:
        if isinstance(self.node.counter, TokenCounter):
            return self.node.counter
        if isinstance(self.node.compressor, Compressor):
            return self.node.compressor.counter
        return self._fallback

    @property
    def model(self) -> str:
        return getattr(getattr(self.node.llm, "model", None), "name", "")

    def append(self, message: Message, source: str, *, name: str = "", pins: tuple[str, ...] = ()) -> None:
        self.ledger.append(self.node, self.counter, message, source, name=name, pins=pins)

    def plugins(self) -> tuple[Plugin, ...]:
        node = self.node
        if node.mount is None:
            return ()
        return node.mount.compression_plugins(node._mounted_plugins or ())

    def policy(self) -> CompressionPolicy:
        n = self.node
        policy = n.compression
        if self.counter.mode == "exact" and self.counter.tokenizer is None:
            raise ValueError(f"{type(n).__name__}: exact 计量模式需要提供 tokenizer")
        if policy is None:
            value = n.compressor.policy.trigger if isinstance(n.compressor, Compressor) else "80%"
            trigger = ContextThreshold(value)
            inherited = (trigger,)
            if n.context_limit is None and isinstance(value, str):
                inherited = ()
                if not self._warned and isinstance(n.compressor, Compressor):
                    logging.getLogger(__name__).warning("节点 %s 上限未知，停用继承的百分比阈值", n.node_id)
                    self._warned = True
            policy = CompressionPolicy(SummaryCompression(), inherited)
        if not isinstance(policy, CompressionPolicy):
            raise ValueError(f"{type(n).__name__}.compression 应是 CompressionPolicy 或 None")
        declarations = [(type(n).__name__, policy.triggers)]
        declarations.extend((p.name, getattr(p, "compression_triggers")) for p in self.plugins())
        for name, values in declarations:
            for item in values:
                if isinstance(item, ContextThreshold):
                    try:
                        item.resolve(n.context_limit)
                    except ValueError as exc:
                        raise ValueError(f"{name}.compression_triggers: {exc}") from exc
        return policy

    def _snapshot(self, local: tuple[Message, ...]) -> CompressionSnapshot:
        n = self.node
        self.ledger.sync(n, self.counter)
        view = n.tool_view or n.resolve_tools()
        n.tool_view = view
        parts = n.build_context(tool_view=view, skill_registry=n.skill_registry)
        return CompressionSnapshot(n.task.task_id if n.task else UUID(int=0), n.node_id, self.ledger.revision,
                                   n.cursor.model_round, deepcopy(parts), deepcopy(local), tuple(self.ledger.blocks),
                                   self.policy(), n.context_limit, n.summary, self.ledger.post_round_through)

    def _check_running(self) -> None:
        if self.node._abort_requested or self.node._pause_requested:
            raise Interrupted("节点暂停或终止，压缩提案不再有效")

    async def post_round(self) -> None:
        n = self.node
        if n.cursor.pending_tool_calls or self.ledger.post_round_through >= n.cursor.model_round:
            return
        local = (n.arrangement_preview(),) if n.arrangement_preview else ()
        await self.evaluate("post_round", local)

    async def evaluate(self, phase: Phase, local: tuple[Message, ...]) -> ContextParts:
        async with self._serial:
            for _ in range(2):
                result = await self._evaluate_once(phase, local)
                if result is not None:
                    return result
                if phase == "pre_send" and self.node._skills.role_changed():
                    await self.node._skills.prepare()
        raise RuntimeError("压缩快照连续冲突，已停止发送")

    async def _evaluate_once(self, phase: Phase, local: tuple[Message, ...]) -> ContextParts | None:
        n = self.node
        with n.checkpoint_lock:
            self._check_running()
            if n.cursor.pending_tool_calls:
                raise RuntimeError("仍有待执行工具，不能压缩或发送")
            untracked = bool(n.context) and not self.ledger.blocks and not n.cursor.model_round
            snap = self._snapshot(local)
            role, plugins, view, llm = n.role, self.plugins(), n.tool_view, n.llm
            if llm is None:
                raise RuntimeError("节点没有注入模型客户端")
            counter, model = self.counter, self.model
            task, cursor, ledger, compressor = n.task, n.cursor, self.ledger, n.compressor
            use_legacy = (untracked and phase == "pre_send" and compressor is not None
                          and not isinstance(compressor, Compressor) and n.compression is None and not plugins
                          and task is not None and snap.context_limit is not None
                          and all(map(_plain_message, snap.parts.conversation)))
            config = getattr(getattr(task, "agent", None), "config", None)
            timeout = config.llm.timeout if config is not None else getattr(llm, "timeout", 60.0)
            adapter = n.compressor if isinstance(n.compressor, Compressor) else Compressor(
                Summarizer(llm), counter, bus=n.bus,
            )
        if view is not None:
            n._bind_compression_handlers(view)

        def valid(revision: int, messages: tuple[Message, ...], summary: str) -> bool:
            self._check_running()
            return (self.ledger is ledger and ledger.revision == revision and n.node_id == snap.node_id
                    and n.task is task and (task is None or task.task_id == snap.task_id)
                    and n.cursor is cursor and cursor.model_round == snap.model_round and not cursor.pending_tool_calls
                    and n.role is role and n.tool_view is view and n.llm is llm and self.plugins() == plugins
                    and n.compressor is compressor and counter is self.counter and model == self.model
                    and n.context_limit == snap.context_limit and self.policy() == snap.policy
                    and n.summary == summary and tuple(n.context) == messages)

        def unchanged() -> bool:
            return valid(snap.revision, snap.parts.conversation, snap.summary)

        def reserve(revision: int, targets: Targets, r: int) -> bool:
            with n.checkpoint_lock:
                return unchanged() and ledger.reserve(revision, targets, r)

        def fits(messages: tuple[Message, ...]) -> bool:
            if snap.context_limit is None:
                return True
            prompt = Summarizer.prompt(messages)
            return sum(map(counter.message_cost, prompt)) < snap.context_limit

        async def summarize(messages: tuple[Message, ...]) -> str:
            return await pool_for(adapter.summarizer.llm).run(
                adapter.summarizer.summarize, messages, task_id=snap.task_id, node_id=snap.node_id,
            )

        started: CompressionNotice | None = None

        def start(notice: CompressionNotice) -> None:
            nonlocal started
            started = notice
            adapter.notify(notice, before=True)

        manager = CompressionManager(counter, plugins=plugins, summarize=summarize, fits=fits, started=start,
                                     timeout=timeout, model=model)
        committed = False
        proposal: CompressionResult | None = None
        try:
            incoming = snap
            if use_legacy:
                incoming = await _legacy_input(compressor, snap, manager)
                with n.checkpoint_lock:
                    if not unchanged():
                        return None
            proposal = await manager.evaluate(incoming, phase=phase, reserve=reserve)
            with n.checkpoint_lock:
                if proposal.status == "discarded" or not unchanged():
                    return None
                if use_legacy or any(e.code == "applied" for e in proposal.edits):
                    n.context = deepcopy(list(proposal.messages))
                    n.summary = proposal.summary
                    self.ledger.revision += 1
                self.ledger.blocks = list(proposal.block_states)
                self.ledger.post_round_through = proposal.post_round_through
                committed = True
                revision = self.ledger.revision
        finally:
            if started is not None:
                if committed and proposal is not None:
                    notice = proposal.notice
                else:
                    edits = tuple(replace(e, code="discarded") for e in proposal.edits) if proposal else ()
                    actual = replace(snap.parts, conversation=tuple(n.context))
                    total = counter.layout(actual, local, model=self.model).total_tokens
                    notice = replace(started, status="discarded", tokens_after=total, edits=edits)
                adapter.notify(notice, before=False)
        assert proposal is not None
        parts = replace(snap.parts, conversation=proposal.messages)
        with n.checkpoint_lock:
            if not valid(revision, proposal.messages, proposal.summary):
                return None
        if proposal.status == "over_limit":
            actual_view = manager.project(replace(snap, parts=parts, blocks=proposal.block_states))
            raise ContextCapacityError(snap, actual_view, proposal.edits)
        return parts
