"""硬性策略端口：7 个宿主钩子、fail-closed 引擎与义务/请求数据契约。"""
from __future__ import annotations

import asyncio
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any, Literal, Protocol

from .contracts import ContentRef, JsonValue, NodeRef, TaskView


class Decision(StrEnum):
    ALLOW = "allow"
    DENY = "deny"


@dataclass(frozen=True)
class ObligationRequest:
    """钩子 allow（或拒绝纠正路径）声明的强制义务；由框架校验并强制排入同一任务。"""

    kind: str
    dedup_key: str
    node_type: str
    role: str
    stage: str
    owner_scope: str
    target_url: str | None = None
    subject: Mapping[str, JsonValue] = field(default_factory=dict)
    inputs_ref: ContentRef | None = None
    source_refs: tuple[str, ...] = ()
    proof_kind: str = ""
    required_before: Literal["node_complete", "branch_complete", "task_complete"] = "task_complete"


@dataclass(frozen=True)
class ObligationProofBinding:
    """节点结果提交的精确义务证明绑定：只按义务 id/kind/规范 subject 与证明 ContentRef 匹配。"""

    obligation_id: str
    kind: str
    subject: Mapping[str, JsonValue]
    proof_ref: ContentRef


ObligationProof = ObligationProofBinding


@dataclass(frozen=True)
class PolicyResult:
    decision: Decision
    reason_code: str = ""
    message: str = ""
    obligations: tuple[ObligationRequest, ...] = ()
    facts: Mapping[str, JsonValue] = field(default_factory=dict)


@dataclass(frozen=True)
class DispatchRequest:
    task_id: str
    branch_id: str | None
    kind: str
    node_type: str
    role: str
    stage: str
    owner_scope: str
    target_url: str | None = None
    subject: Mapping[str, JsonValue] = field(default_factory=dict)
    inputs_ref: ContentRef | None = None
    source_refs: tuple[str, ...] = ()
    parent_branch_id: str | None = None
    operation_id: str = ""
    claim_generation: int | None = None


@dataclass(frozen=True)
class NextNodeRequest:
    task_id: str
    orchestrator_node_id: str
    branch_id: str | None
    decisions: tuple[Mapping[str, JsonValue], ...] = ()
    decisions_digest: str = ""
    claim_generation: int | None = None


@dataclass(frozen=True)
class ControlRequest:
    task_id: str
    request_id: str
    kind: str
    scope: str
    scope_refs: tuple[str, ...] = ()
    stage: str | None = None
    payload_ref: ContentRef | None = None
    actor: Mapping[str, JsonValue] = field(default_factory=dict)
    expected_version: int | None = None
    claim_generation: int | None = None
    visit: int | None = None
    branch_id: str | None = None
    target_url: str | None = None
    message_id: str | None = None
    content_ref: ContentRef | None = None


@dataclass(frozen=True)
class ContextRequest:
    task_id: str
    node_id: str
    branch_id: str | None
    visit: int
    role: str = ""
    stage: str = ""
    owner_scope: str = ""
    target_url: str | None = None
    claim_generation: int | None = None
    system_digest: str = ""
    message_ids: tuple[str, ...] = ()
    tool_schema_digest: str = ""
    context_digest: str = ""
    frame_ref: ContentRef | None = None
    node_ref: NodeRef | None = None
    view: TaskView | None = None
    purpose: str = "node_round"
    request_id: str = ""
    facts: Mapping[str, JsonValue] = field(default_factory=dict)


@dataclass(frozen=True)
class ToolEffectRequest:
    task_id: str
    target_url: str | None
    node_id: str
    visit: int
    claim_generation: int
    call_id: str
    tool_name: str
    purpose: str
    raw_arguments_ref: ContentRef
    final_arguments_ref: ContentRef
    final_arguments_digest: str
    effect_identity: Mapping[str, JsonValue]
    effect_identity_digest: str
    reused_receipt_ref: str | None = None
    source_grants_ref: ContentRef | None = None
    execution_context: Mapping[str, JsonValue] = field(default_factory=dict)


@dataclass(frozen=True)
class NodeResultRequest:
    task_id: str
    branch_id: str | None
    node_id: str
    visit: int
    node_type: str
    role: str
    stage: str
    owner_scope: str
    outcome: str
    target_url: str | None = None
    result_ref: ContentRef | None = None
    result_digest: str | None = None
    completion_ref: ContentRef | None = None
    open_items: tuple[str, ...] = ()
    proof_refs: tuple[str, ...] = ()
    obligation_proofs: tuple[ObligationProofBinding, ...] = ()
    subject: Mapping[str, JsonValue] = field(default_factory=dict)
    facts: Mapping[str, JsonValue] = field(default_factory=dict)
    claim_generation: int | None = None


@dataclass(frozen=True)
class CompletionRequest:
    task_id: str
    scope: Literal["node", "branch", "task"]
    scope_id: str
    desired_outcome: str
    node_id: str | None = None
    visit: int | None = None
    open_obligation_ids: tuple[str, ...] = ()
    proof_refs: tuple[str, ...] = ()
    horizon_ref: str | None = None
    claim_generation: int | None = None
    facts: Mapping[str, JsonValue] = field(default_factory=dict)


@dataclass(frozen=True)
class AllowedNodeSpec:
    roles: tuple[str, ...] = ()
    stages: tuple[str, ...] = ()
    owner_scopes: tuple[str, ...] = ("target", "task")


class NodeCatalog(Protocol):
    def allows_obligation(self, *, node_type: str, role: str, stage: str, owner_scope: str,
                          target_url: str | None) -> bool: ...


class StaticNodeCatalog:
    """测试/插件可注册的静态节点类型目录；义务节点类型必须在其中。"""

    def __init__(self, specs: Mapping[str, AllowedNodeSpec] | None = None) -> None:
        self._specs = dict(specs or {})

    def register(self, node_type: str, spec: AllowedNodeSpec) -> None:
        self._specs[node_type] = spec

    def allows_obligation(self, *, node_type: str, role: str, stage: str, owner_scope: str,
                          target_url: str | None) -> bool:
        spec = self._specs.get(node_type)
        if spec is None:
            return False
        if spec.roles and role not in spec.roles:
            return False
        if spec.stages and stage not in spec.stages:
            return False
        if owner_scope not in spec.owner_scopes:
            return False
        if owner_scope == "target" and (type(target_url) is not str or not target_url):
            return False
        if owner_scope == "task" and target_url is not None:
            return False
        return True


class HostPolicy(Protocol):
    async def dispatch(self, req: DispatchRequest) -> PolicyResult: ...
    async def next_node(self, req: NextNodeRequest) -> PolicyResult: ...
    async def control(self, req: ControlRequest) -> PolicyResult: ...
    async def context(self, req: ContextRequest) -> PolicyResult: ...
    async def tool_final_args(self, req: ToolEffectRequest) -> PolicyResult: ...
    async def node_result(self, req: NodeResultRequest) -> PolicyResult: ...
    async def completion(self, req: CompletionRequest) -> PolicyResult: ...


_SECRET_PATTERNS = (
    re.compile(r"sk-[A-Za-z0-9_\-]{8,}"),
    re.compile(r"(?i)(api[_-]?key|authorization|password|secret)\s*[:=]\s*\S+"),
)


def sanitize_error_message(message: str, *, limit: int = 500) -> str:
    cleaned = message
    for pattern in _SECRET_PATTERNS:
        cleaned = pattern.sub("***", cleaned)
    return cleaned[:limit]


HOOK_METHODS: dict[str, str] = {
    "dispatch": "dispatch",
    "next_node": "next_node",
    "control": "control",
    "context": "context",
    "tool_final_args": "tool_final_args",
    "node_result": "node_result",
    "completion": "completion",
}


def _deny(reason_code: str, message: str = "") -> PolicyResult:
    return PolicyResult(decision=Decision.DENY, reason_code=reason_code, message=sanitize_error_message(message))


class PolicyEngine:
    """硬性策略执行器：异常/超时/非法结果/非法义务一律 fail-closed 返回 DENY。"""

    def __init__(self, policy: HostPolicy, *, catalog: NodeCatalog | None = None, timeout: float = 5.0,
                 policy_version: str = "agent-core/hard-policy-v1") -> None:
        self.policy = policy
        self.catalog = catalog
        self.timeout = timeout
        self.policy_version = policy_version

    def _validate_obligation(self, obligation: ObligationRequest) -> tuple[str, ...]:
        violations: list[str] = []
        for name in ("kind", "dedup_key", "node_type", "role", "stage", "owner_scope", "proof_kind"):
            value = getattr(obligation, name)
            if type(value) is not str or not value:
                violations.append(name)
        if obligation.required_before not in ("node_complete", "branch_complete", "task_complete"):
            violations.append("required_before")
        if obligation.owner_scope not in ("target", "task"):
            violations.append("owner_scope")
        if obligation.owner_scope == "target" and (type(obligation.target_url) is not str or not obligation.target_url):
            violations.append("target_url")
        if obligation.owner_scope == "task" and obligation.target_url is not None:
            violations.append("target_url")
        if not isinstance(obligation.subject, Mapping):
            violations.append("subject")
        if obligation.inputs_ref is not None and not isinstance(obligation.inputs_ref, ContentRef):
            violations.append("inputs_ref")
        if not isinstance(obligation.source_refs, tuple) or any(type(item) is not str or not item for item in obligation.source_refs):
            violations.append("source_refs")
        if self.catalog is None or not self.catalog.allows_obligation(
            node_type=obligation.node_type, role=obligation.role, stage=obligation.stage,
            owner_scope=obligation.owner_scope, target_url=obligation.target_url,
        ):
            violations.append("node_type")
        return tuple(violations)

    async def invoke(self, hook: str, request: Any) -> PolicyResult:
        method_name = HOOK_METHODS.get(hook)
        if method_name is None:
            return _deny("invalid_hook", f"未知硬策略钩子: {hook}")
        method = getattr(self.policy, method_name, None)
        if not callable(method):
            return _deny("policy_missing_hook", f"宿主策略缺少钩子: {hook}")
        try:
            result = await asyncio.wait_for(method(request), timeout=self.timeout)
        except (TimeoutError, asyncio.TimeoutError):
            return _deny("policy_timeout", f"硬策略钩子 {hook} 超时")
        except Exception as exc:
            return _deny("policy_error", f"{type(exc).__name__}: {exc}")
        if not isinstance(result, PolicyResult):
            return _deny("invalid_policy_result", f"钩子 {hook} 返回非 PolicyResult")
        if not isinstance(result.decision, Decision):
            return _deny("invalid_decision", f"钩子 {hook} 返回非法 decision")
        raw_obligations = result.obligations
        if not isinstance(raw_obligations, (tuple, list)):
            return _deny("invalid_obligation", "obligations 必须是序列")
        validated: list[ObligationRequest] = []
        for obligation in raw_obligations:
            if not isinstance(obligation, ObligationRequest):
                return _deny("invalid_obligation", "obligations 项必须是 ObligationRequest")
            violations = self._validate_obligation(obligation)
            if violations:
                return _deny("invalid_obligation", f"义务非法: {', '.join(violations)}")
            validated.append(obligation)
        if result.decision is Decision.DENY:
            return PolicyResult(decision=Decision.DENY, reason_code=result.reason_code or "denied",
                                message=sanitize_error_message(result.message),
                                obligations=tuple(validated), facts=dict(result.facts))
        return PolicyResult(decision=Decision.ALLOW, reason_code=result.reason_code or "allowed",
                            message=sanitize_error_message(result.message), obligations=tuple(validated),
                            facts=dict(result.facts))


__all__ = [
    "AllowedNodeSpec", "CompletionRequest", "ContextRequest", "ControlRequest", "Decision",
    "DispatchRequest", "HOOK_METHODS", "HostPolicy", "NextNodeRequest", "NodeCatalog",
    "NodeResultRequest", "ObligationProof", "ObligationProofBinding", "ObligationRequest",
    "PolicyEngine", "PolicyResult", "StaticNodeCatalog",
    "ToolEffectRequest", "sanitize_error_message",
]
