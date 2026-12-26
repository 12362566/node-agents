"""插件上下文来源真实端口：ContextSourceProvider 贡献 -> 校验 -> message.reference 草稿/投影。"""
from __future__ import annotations

import inspect
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Protocol

from .contracts import (
    ContentRef, EventDraft, JsonValue, NodeRef, ProjectedMessage, TaskView, content_ref_to_dict, normalize_json,
)
from .errors import PluginContractError
from .events import MESSAGE_REFERENCE_KINDS
from .projections import EventMessageProjector
from .task_store import TaskStore


@dataclass(frozen=True)
class ContextSourceRequest:
    """插件上下文来源请求：只读视图 + 当前投影消息 + 用途；provider 自行做来源授权。"""

    task_id: str
    node_ref: NodeRef
    view: TaskView
    projected_messages: tuple[ProjectedMessage, ...]
    purpose: str = "node_round"
    policy_decision_id: str = ""
    facts: Mapping[str, JsonValue] = field(default_factory=dict)


@dataclass(frozen=True)
class ContextSourceContribution:
    """插件提供的一条运行时参考（role=assistant, runtime_reference=true），不授予工具/权限。"""

    message_id: str
    kind: str
    content_ref: ContentRef
    source_refs: tuple[str, ...] = ()
    policy_decision_id: str = ""
    extra: Mapping[str, JsonValue] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if type(self.message_id) is not str or not self.message_id:
            raise PluginContractError("ContextSourceContribution.message_id 不能为空")
        if type(self.kind) is not str or not self.kind:
            raise PluginContractError("ContextSourceContribution.kind 不能为空")
        if not isinstance(self.content_ref, ContentRef):
            raise PluginContractError("ContextSourceContribution.content_ref 必须是 ContentRef")
        if not isinstance(self.source_refs, tuple) or any(type(item) is not str or not item for item in self.source_refs):
            raise PluginContractError("ContextSourceContribution.source_refs 必须是非空字符串元组")
        if type(self.policy_decision_id) is not str:
            raise PluginContractError("ContextSourceContribution.policy_decision_id 必须是字符串")
        if not isinstance(self.extra, Mapping):
            raise PluginContractError("ContextSourceContribution.extra 必须是映射")


class ContextSourceContributor(Protocol):
    async def provide(self, request: ContextSourceRequest) -> Sequence[ContextSourceContribution]: ...


Contributor = ContextSourceContributor | Callable[[ContextSourceRequest], Awaitable[Sequence[ContextSourceContribution]]]


def _normalize_contributions(value: Any) -> tuple[ContextSourceContribution, ...]:
    if isinstance(value, (str, bytes, bytearray)) or not isinstance(value, Sequence):
        raise PluginContractError("ContextSourceProvider 必须返回 ContextSourceContribution 序列")
    result: list[ContextSourceContribution] = []
    for item in value:
        if not isinstance(item, ContextSourceContribution):
            raise PluginContractError("上下文来源项必须是 ContextSourceContribution")
        result.append(item)
    return tuple(result)


class ContextSourceProvider:
    """真实可消费的插件上下文入口；可子类覆盖 provide，或注入 contributors/provider 回调。"""

    def __init__(self, name: str = "", *, contributors: Sequence[Contributor] = (),
                 provider: Callable[[ContextSourceRequest], Awaitable[Sequence[ContextSourceContribution]]] | None = None) -> None:
        if type(name) is not str:
            raise TypeError("ContextSourceProvider.name 必须是字符串")
        if provider is not None and not callable(provider):
            raise TypeError("ContextSourceProvider.provider 必须可调用")
        self.name = name
        self._contributors = tuple(contributors)
        self._provider = provider

    async def provide(self, request: ContextSourceRequest) -> tuple[ContextSourceContribution, ...]:
        if not isinstance(request, ContextSourceRequest):
            raise PluginContractError("ContextSourceProvider.provide 需要 ContextSourceRequest")
        if self._provider is not None:
            raw = self._provider(request)
            if inspect.isawaitable(raw):
                raw = await raw
            return _normalize_contributions(raw)
        items: list[ContextSourceContribution] = []
        for contributor in self._contributors:
            method = getattr(contributor, "provide", None)
            if callable(method):
                raw = method(request)
                if inspect.isawaitable(raw):
                    raw = await raw
            elif callable(contributor):
                raw = contributor(request)
                if inspect.isawaitable(raw):
                    raw = await raw
            else:
                raise PluginContractError("ContextSourceProvider contributor 必须提供 provide 或可调用")
            items.extend(_normalize_contributions(raw))
        return tuple(items)


@dataclass(frozen=True)
class ContextEnrichment:
    messages: tuple[ProjectedMessage, ...]
    new_messages: tuple[EventDraft, ...]
    contributions: tuple[ContextSourceContribution, ...]


class ContextSourceConsumer:
    """框架消费 ContextSourceProvider：校验内容引用/kind/decision，生成原子提交用草稿与当轮投影消息。"""

    def __init__(self, store: TaskStore, *, provider: ContextSourceProvider | None = None,
                 projector: EventMessageProjector | None = None,
                 actor: Mapping[str, JsonValue] | None = None) -> None:
        self.store = store
        self.provider = provider
        self.projector = projector or EventMessageProjector()
        self.actor: dict[str, JsonValue] = dict(actor) if actor is not None else {"kind": "runtime", "id": "context-source"}

    async def collect(self, request: ContextSourceRequest, *,
                      provider: ContextSourceProvider | None = None) -> ContextEnrichment:
        if not isinstance(request, ContextSourceRequest):
            raise PluginContractError("ContextSourceConsumer.collect 需要 ContextSourceRequest")
        current_provider = provider if provider is not None else self.provider
        base_messages = tuple(request.projected_messages)
        if current_provider is None:
            return ContextEnrichment(messages=base_messages, new_messages=(), contributions=())
        method = getattr(current_provider, "provide", None)
        if callable(method):
            raw = method(request)
            if inspect.isawaitable(raw):
                raw = await raw
            contributions = _normalize_contributions(raw)
        elif callable(current_provider):
            raw = current_provider(request)
            if inspect.isawaitable(raw):
                raw = await raw
            contributions = _normalize_contributions(raw)
        else:
            raise PluginContractError("上下文来源必须是 ContextSourceProvider 或可调用")
        node_ref = request.node_ref
        if type(node_ref.branch_id) is not str or not node_ref.branch_id:
            raise PluginContractError("上下文来源需要非空 node_ref.branch_id")
        seen_ids = {message.message_id for message in base_messages}
        new_projected: list[ProjectedMessage] = []
        drafts: list[EventDraft] = []
        for contribution in contributions:
            if contribution.kind not in MESSAGE_REFERENCE_KINDS:
                raise PluginContractError(f"未知 message.reference kind: {contribution.kind!r}")
            if contribution.message_id in seen_ids:
                raise PluginContractError(f"上下文来源 message_id 冲突: {contribution.message_id}")
            seen_ids.add(contribution.message_id)
            decision_id = contribution.policy_decision_id or request.policy_decision_id
            if type(decision_id) is not str or not decision_id:
                raise PluginContractError("上下文来源贡献需要非空 policy_decision_id（授权来源决定）")
            try:
                await self.store.get_content(contribution.content_ref)
            except Exception as exc:
                raise PluginContractError(f"上下文来源内容不可读: {exc}") from None
            event_id = (f"ev:context-source:{node_ref.node_id}:{node_ref.visit}:{request.purpose}:"
                        f"{contribution.message_id}")
            payload: dict[str, JsonValue] = {
                "message_id": contribution.message_id, "node_id": node_ref.node_id,
                "branch_id": node_ref.branch_id, "visit": node_ref.visit, "role": "assistant",
                "runtime_reference": True, "kind": contribution.kind,
                "content_ref": content_ref_to_dict(contribution.content_ref),
                "source_refs": list(contribution.source_refs), "policy_decision_id": decision_id,
                "purpose": request.purpose,
            }
            for key, value in contribution.extra.items():
                if key not in payload:
                    payload[key] = normalize_json(value)
            draft = EventDraft(
                event_id=event_id, type="message.reference", payload=payload,
                branch_id=node_ref.branch_id, node_id=node_ref.node_id, visit=node_ref.visit,
                role=node_ref.role, stage=node_ref.stage, owner_scope=node_ref.owner_scope,
                target_url=node_ref.target_url, actor=self.actor,
            )
            drafts.append(draft)
            new_projected.append(ProjectedMessage(
                role="assistant", message_id=contribution.message_id,
                content_ref=contribution.content_ref, is_model_reply=False, runtime_reference=True,
                kind=contribution.kind, source_event_id=event_id, source_seq=None,
            ))
        return ContextEnrichment(
            messages=base_messages + tuple(new_projected),
            new_messages=tuple(drafts),
            contributions=contributions,
        )


__all__ = [
    "ContextEnrichment", "ContextSourceConsumer", "ContextSourceContribution",
    "ContextSourceContributor", "ContextSourceProvider", "ContextSourceRequest",
]
