"""独占分配与工作副本。这里只提出编辑，节点负责原子提交和结束通知。"""
from __future__ import annotations

import asyncio
import hashlib
import inspect
from collections.abc import Awaitable, Callable, Sequence
from copy import deepcopy
from dataclasses import dataclass, replace
from pathlib import Path
from typing import TYPE_CHECKING
from uuid import uuid4
from weakref import WeakKeyDictionary

from agent.context.types import CompressionNotice, CompressionResult, Message
from .counter import TokenCounter
from .policy import (
    BlockState, CompressionEdit, CompressionRequest, CompressionSnapshot, ContextBlock, ContextThreshold,
    EditRecord, NoCompression, Owner, Phase, Reserve, SlidingWindowCompression, SummaryCompression,
)
from .view import Projection, project, reasons

if TYPE_CHECKING:
    from agent.plugin.types import Plugin

PREFIX = "先前对话摘要："
Summary = Callable[[tuple[Message, ...]], Awaitable[str]]


_owners: WeakKeyDictionary[type[Plugin], Owner] = WeakKeyDictionary()


def plugin_owner(cls: type[Plugin]) -> Owner:
    """首次登记时固定实现，包含各继承层所在模块的辅助函数。"""
    if cls in _owners:
        return _owners[cls]
    digest = hashlib.sha256()
    seen: set[str] = set()
    try:
        for base in cls.__mro__[:-1]:
            path = inspect.getsourcefile(base)
            if not path:
                raise OSError("无法确定实现来源")
            digest.update(f"{base.__module__}:{base.__qualname__}\0".encode())
            if path not in seen:
                digest.update(hashlib.sha256(Path(path).read_bytes()).digest())
                seen.add(path)
        version = digest.hexdigest()
    except (OSError, TypeError):
        # 无法核实源码时，只允许本进程中的同一类继续处理。
        version = "local-" + uuid4().hex
    return _owners.setdefault(cls, Owner("plugin", cls.__name__, version))


class ContextCapacityError(ValueError):
    def __init__(self, snapshot: CompressionSnapshot, view: Projection, edits: tuple[EditRecord, ...]):
        self.task_id, self.node_id = snapshot.task_id, snapshot.node_id
        self.tokens, self.limit = view.total, snapshot.context_limit
        self.fixed, self.protected = view.fixed, view.protected
        self.skills = {b.section: b.current_tokens for b in view.blocks
                       if b.section == "skill_catalog" or b.section.startswith("skill:")}
        detail = f" skills={self.skills}" if self.skills else ""
        self.failures = tuple(e.code for e in edits if e.code != "applied")
        super().__init__(f"上下文容量不足 task={self.task_id} node={self.node_id} input={self.tokens} "
                         f"limit={self.limit} fixed={self.fixed} protected={self.protected} failures={self.failures}{detail}")


class _Conflict(Exception):
    """目标在执行前已变更。"""


@dataclass(frozen=True)
class _Job:
    owner: Owner
    request: CompressionRequest
    plugin: Plugin | None = None
    match_failed: bool = False


def _eligible(block: ContextBlock, owner: Owner, *, recent: bool, own: bool) -> bool:
    p = block.protection
    if p.hard_reasons or p.attempted_this_round:
        return False
    if p.owner is not None and (p.owner != owner or not own):
        return False
    return recent or not (p.recent_by_round or p.recent_by_position)


def _range(edits: Sequence[EditRecord], action: str) -> tuple[int, int] | None:
    spans = sorted(e.conversation_range for e in edits if e.action == action and e.code == "applied")
    if not spans or any(left[1] != right[0] for left, right in zip(spans, spans[1:])):
        return None
    return spans[0][0], spans[-1][1]


class CompressionManager:
    def __init__(self, counter: TokenCounter, *, plugins: Sequence[Plugin] = (),
                 summarize: Summary | None = None, fits: Callable[[tuple[Message, ...]], bool] | None = None,
                 started: Callable[[CompressionNotice], None] | None = None,
                 timeout: float | None = None, model: str = ""):
        self.counter = counter
        self.plugins = sorted((p for p in plugins if getattr(p, "compression_triggers", ())),
                              key=lambda p: -p.compression_priority)
        self.summarize, self.fits, self.started = summarize, fits, started
        self.timeout, self.model = timeout, model

    def project(self, snapshot: CompressionSnapshot) -> Projection:
        return project(snapshot, self.counter.layout(snapshot.parts, snapshot.local, model=self.model))

    @staticmethod
    def check_fixed(snapshot: CompressionSnapshot, view: Projection) -> None:
        if snapshot.context_limit is not None and view.fixed >= snapshot.context_limit:
            raise ContextCapacityError(snapshot, view, ())

    async def evaluate(self, snapshot: CompressionSnapshot, *, phase: Phase, reserve: Reserve) -> CompressionResult:
        if len(snapshot.blocks) != len({b.id for b in snapshot.blocks}):
            raise ValueError("重复的压缩块 ID")
        return await _Batch(self, snapshot, phase, reserve).run()


class _Batch:
    def __init__(self, manager: CompressionManager, snapshot: CompressionSnapshot, phase: Phase, reserve: Reserve):
        self.manager, self.snap, self.reserve = manager, snapshot, reserve
        self.phase: Phase = phase
        self.initial = manager.project(snapshot)
        self.indices = {state.id: i for i, state in enumerate(snapshot.blocks)}
        self.records: list[EditRecord] = []
        self.notice = CompressionNotice(snapshot.task_id, snapshot.node_id, self.initial.total,
                                        phase=phase, model_round=snapshot.model_round)
        self.node_owner = Owner("node", str(snapshot.node_id), type(snapshot.policy.strategy).__name__ + ":1")

    def request(self, view: Projection, blocks: tuple[ContextBlock, ...], plugin: Plugin | None) -> CompressionRequest:
        s = self.snap
        triggers = getattr(plugin, "compression_triggers") if plugin else s.policy.triggers
        hits = tuple(reasons(triggers, self.phase, view.total, s.context_limit, b) for b in blocks)
        return CompressionRequest(s.task_id, s.node_id, self.phase, s.model_round, s.revision,
                                  hits, blocks, view.total, s.context_limit)

    def assign(self) -> list[_Job]:
        """全部插件看同一个未编辑布局；只对连续普通文本合并分配。"""
        jobs: list[_Job] = []
        for b in self.initial.history:
            if b.group_id and b.source != "tool":
                continue
            for plugin in self.manager.plugins:
                owner = plugin_owner(type(plugin))
                if not _eligible(b, owner, recent=type(plugin) in self.snap.policy.allow_recent_plugins,
                                 own=plugin.allow_recompress_own):
                    continue
                req = self.request(self.initial, (b,), plugin)
                if not req.reasons[0]:
                    continue
                try:
                    match = getattr(plugin, "match_compression")(b)
                    if match is False:
                        continue
                    failed = match is not True
                except Exception:
                    failed = True
                # 匹配异常已消耗本轮机会，不能等到前面的异步任务返回才记账。
                if failed and not self.reserve(req.revision, req.targets, req.model_round):
                    raise _Conflict
                if jobs and not b.group_id and not failed:
                    prev = jobs[-1]
                    last = prev.request.blocks[-1]
                    if (prev.plugin is plugin and not prev.match_failed and not last.group_id
                            and last.block_index + 1 == b.block_index):
                        jobs[-1] = replace(prev, request=replace(prev.request, blocks=prev.request.blocks + (b,),
                                                                reasons=prev.request.reasons + req.reasons))
                        break
                jobs.append(_Job(owner, req, plugin, failed))
                break
        return [job for p in self.manager.plugins for job in jobs if job.plugin is p]

    def _target(self, job: _Job) -> tuple[int, int]:
        targets = job.request.targets
        i = next(i for i, s in enumerate(self.snap.blocks) if s.id == targets[0][0])
        j = i + len(targets)
        if tuple((s.id, s.version) for s in self.snap.blocks[i:j]) != targets:
            raise _Conflict
        return i, j

    async def _propose(self, job: _Job, messages: tuple[Message, ...], trim: bool) -> tuple[CompressionEdit | None, str]:
        if job.match_failed:
            return None, "match_error"
        if trim:
            return CompressionEdit(job.request.targets, "trim"), ""
        try:
            if job.plugin is not None:
                async with asyncio.timeout(self.manager.timeout) as deadline:
                    proposal = await getattr(job.plugin, "compress")(job.request)
                if deadline.expired():
                    return None, "timeout"
                return proposal, "declined" if proposal is None else ""
            if not self.manager.summarize:
                return None, "missing_summarizer"
            if self.manager.fits and not self.manager.fits(messages):
                return None, "summary_over_limit"
            text = await self.manager.summarize(deepcopy(messages))
            return CompressionEdit(job.request.targets, "summarize", text), ""
        except TimeoutError:
            return None, "timeout"
        except Exception:
            return None, "handler_error"

    def _validate(self, job: _Job, edit: CompressionEdit, messages: tuple[Message, ...],
                  states: tuple[BlockState, ...]) -> tuple[tuple[Message, ...], tuple[BlockState, ...]]:
        if (type(edit.targets) is not tuple or type(edit.kind) is not str
                or any(type(pair) is not tuple or len(pair) != 2 or type(pair[0]) is not str
                       or type(pair[1]) is not int for pair in edit.targets)
                or edit.targets != job.request.targets):
            raise ValueError
        if edit.kind == "trim" and job.plugin is None and edit.text is None:
            return (), ()
        if type(edit.text) is not str or not edit.text.strip():
            raise ValueError
        r = self.snap.model_round
        if edit.kind == "replace" and job.plugin and len(states) == 1:
            state = replace(states[0], version=states[0].version + 1, compressed_by=job.owner,
                            last_attempt_round=r, last_compressed_round=r)
            return ({**messages[0], "content": edit.text},), (state,)
        if edit.kind != "summarize" or (job.plugin and any(s.group_id for s in states)):
            raise ValueError
        state = BlockState(source="summary", original_tokens=sum(s.original_tokens for s in states),
                           round_start=min(s.round_start for s in states if s.round_start is not None),
                           round_end=max(s.round_end for s in states if s.round_end is not None),
                           compressed_by=job.owner, last_compressed_round=r, last_attempt_round=r)
        return ({"role": "assistant", "content": PREFIX + edit.text.strip()},), (state,)

    async def execute(self, job: _Job, *, trim: bool = False) -> bool:
        s, req = self.snap, job.request
        i, j = self._target(job)
        if not self.records and self.manager.started:
            self.manager.started(self.notice)
        if not job.match_failed and not self.reserve(s.revision, req.targets, s.model_round):
            raise _Conflict
        messages = s.parts.conversation[i:j]
        states = tuple(replace(b, last_attempt_round=s.model_round) for b in s.blocks[i:j])
        edit, code = await self._propose(job, messages, trim)
        cost = self.manager.counter.message_cost
        before = after = sum(map(cost, messages))
        action = "trim" if trim else "summarize" if job.plugin is None else "compress"
        if not code:
            try:
                if type(edit) is not CompressionEdit:
                    raise ValueError
                proposed, rows = self._validate(job, edit, messages, states)
                size = sum(map(cost, proposed))
                if size >= before:
                    raise ValueError
                messages, states, after, action, code = proposed, rows, size, edit.kind, "applied"
            except (TypeError, ValueError):
                code = "invalid_edit"
        parts = replace(s.parts, conversation=s.parts.conversation[:i] + messages + s.parts.conversation[j:])
        self.snap = replace(s, parts=parts, blocks=s.blocks[:i] + states + s.blocks[j:])
        span = (self.indices[req.blocks[0].id], self.indices[req.blocks[-1].id] + 1)
        self.records.append(EditRecord(req.targets, job.owner, req.reasons, action, span, before, after, code))
        return code == "applied"

    def _total_hit(self, view: Projection) -> bool:
        return any(isinstance(t, ContextThreshold) and view.total >= t.resolve(self.snap.context_limit)
                   for t in self.snap.policy.triggers)

    def _next_job(self, view: Projection, trim: bool) -> _Job | None:
        """摘要按完整工具组取连续段；删除的单位则必须是完整轮次。"""
        s = self.snap
        strategy = s.policy.strategy
        window = strategy.keep_rounds if isinstance(strategy, SlidingWindowCompression) else 0
        history = view.history
        current: list[ContextBlock] = []
        i = 0
        while i < len(history):
            j = i + 1
            first = history[i]
            if trim:
                while j < len(history) and history[j].round_end == first.round_end:
                    j += 1
            elif first.group_id:
                while j < len(history) and history[j].group_id == first.group_id:
                    j += 1
            unit = history[i:j]
            valid = all(_eligible(b, self.node_owner, recent=False, own=not trim)
                        and b.rounds_ago is not None and b.rounds_ago >= window
                        and reasons(s.policy.triggers, self.phase, view.total, s.context_limit, b)
                        for b in unit)
            if valid and trim:
                # 合并摘要可能跨多轮；同轮还有被保护片段时不能删剩余部分。
                r = first.round_end
                if r is not None and not any(b.round_start is not None and b.round_end is not None
                                             and b.round_start <= r <= b.round_end
                                             for b in history[:i] + history[j:]):
                    return _Job(self.node_owner, self.request(view, unit, None))
            elif not trim:
                overflow = valid and current and self.manager.fits and not self.manager.fits(
                    s.parts.conversation[i - len(current):j]
                )
                if not valid or overflow:
                    if any(b.compressed_by is None for b in current):
                        break
                    current.clear()
                if valid:
                    current.extend(unit)
            i = j
        if any(b.compressed_by is None for b in current):
            return _Job(self.node_owner, self.request(view, tuple(current), None))
        return None

    async def run(self) -> CompressionResult:
        base = self.snap
        limit = base.context_limit
        if self.phase == "pre_send":
            self.manager.check_fixed(base, self.initial)
        stale = False
        try:
            if self.phase != "post_round" or base.model_round > base.post_round_through:
                for job in self.assign():
                    await self.execute(job)
                strategy = base.policy.strategy
                if not isinstance(strategy, NoCompression):
                    view = self.manager.project(self.snap)
                    trim = isinstance(strategy, SlidingWindowCompression)
                    while (job := self._next_job(view, trim)) is not None:
                        applied = await self.execute(job, trim=trim)
                        view = self.manager.project(self.snap)
                        if isinstance(strategy, SummaryCompression):
                            trim = applied and self._total_hit(view)
        except _Conflict:
            stale = True
            self.snap = base
            self.records = [replace(e, code="discarded") for e in self.records]
        s = self.snap
        final = self.manager.project(s)
        changes = [e for e in self.records if e.code == "applied"]
        status = "unchanged"
        if stale:
            status = "discarded"
        elif self.phase == "pre_send" and limit is not None and final.total >= limit:
            status = "over_limit"
        elif changes:
            status = "partial" if len(changes) < len(self.records) or (
                not isinstance(s.policy.strategy, NoCompression) and self._total_hit(final)
            ) else "applied"
        edits = tuple(self.records)
        notice = replace(self.notice, tokens_after=final.total, status=status, edits=edits,
                         summarized_range=_range(edits, "summarize"), trimmed_range=_range(edits, "trim"))
        summary = s.summary
        if any(e.owner == self.node_owner and e.action == "summarize" for e in changes):
            summary = "\n".join(m["content"].removeprefix(PREFIX)
                                for m, row in zip(s.parts.conversation, s.blocks)
                                if row.source == "summary" and row.compressed_by == self.node_owner)
        through = s.model_round if self.phase == "post_round" and not stale else s.post_round_through
        return CompressionResult(s.parts.conversation, summary, notice, s.revision, s.blocks, edits, status, through)
