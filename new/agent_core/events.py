"""规范事件契约注册表、v1 内置事件与提交后通知（普通订阅不参与裁决）。"""
from __future__ import annotations

import inspect
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from .contracts import (
    CommittedEvent, EventDraft, is_content_ref_shape, normalize_json, require_digest,
)
from .errors import EventValidationError, SecretLeakError

_ACTOR_KINDS = frozenset({"runtime", "model", "operator", "plugin", "container", "recovery"})
_STAGES = frozenset({"recon", "fingerprint", "middleware", "fuzzing", "exploitation", "chain_review",
                     "cleanup", "verification", "business_logic", "authentication", "join", "finalization"})
_SECRET_KEYS = frozenset({"api_key", "apikey", "authorization", "password", "secret", "credential",
                           "access_token", "refresh_token", "client_secret", "private_key"})
_NODE_TYPES = frozenset({
    "task.created", "task.started", "task.state_changed", "task.finished",
    "control.requested", "control.applied",
    "branch.spawned", "branch.waiting", "branch.finished", "branch.delivery_selected",
    "node.created", "node.started", "node.paused", "node.limited", "node.forked", "node.finished",
    "orchestration.selected", "orchestration.rejected", "join.committed",
    "obligation.declared", "obligation.scheduled", "obligation.satisfied",
    "message.instruction", "message.reference",
    "model.requested", "model.responded", "model.failed",
    "context.compressed",
    "tool.call", "tool.finalized", "policy.decision", "tool.admitted", "tool.transport_started",
    "tool.transport_sealed", "tool.result",
    "business.write", "plugin.mounted", "plugin.unmounted", "plugin.call.admitted",
    "plugin.call.result", "container.started", "container.stopped",
})

MODEL_PURPOSES: frozenset[str] = frozenset({
    "node_round", "orchestration", "control", "review", "admission", "summary", "title",
    "compression", "assistant",
})
MESSAGE_INSTRUCTION_SOURCES: frozenset[str] = frozenset({
    "task_input", "operator", "control", "runtime_instruction", "error_correction",
})
MESSAGE_REFERENCE_KINDS: frozenset[str] = frozenset({
    "input_scope", "primary_history", "join_secondary", "review_facts", "admission_material",
    "auth_pending", "history_summary", "compression_note", "recovery_context",
    "orchestration_facts", "control_context", "summary_input", "compression_input",
    "skill_catalog", "skill_instructions", "plugin_context",
})

PayloadValidator = Callable[[Mapping[str, Any]], tuple[str, ...]]


@dataclass(frozen=True)
class EventContract:
    """一种规范事件契约：名称、必填字段、可空字段、版本与可选载荷校验器。"""

    name: str
    required_fields: tuple[str, ...] = ()
    nullable_fields: tuple[str, ...] = ()
    version: int = 1
    validator: PayloadValidator | None = None

    def __post_init__(self) -> None:
        if type(self.name) is not str or not self.name:
            raise ValueError("EventContract.name 不能为空")
        if self.version < 1:
            raise ValueError("EventContract.version 必须是 >=1 的整数")
        unknown_nullable = set(self.nullable_fields) - set(self.required_fields)
        if unknown_nullable:
            raise ValueError(f"nullable_fields 必须是 required_fields 的子集: {sorted(unknown_nullable)}")


@dataclass(frozen=True)
class PublicEventContract:
    """公开投影事件类型契约：用作 business.write.projections.event_type 提交校验与读取投影校验。"""

    name: str
    validator: PayloadValidator | None = None

    def __post_init__(self) -> None:
        if type(self.name) is not str or not self.name:
            raise ValueError("PublicEventContract.name 不能为空")
        if self.validator is not None and not callable(self.validator):
            raise ValueError("PublicEventContract.validator 必须可调用")


def _is_str(value: object, *, nonempty: bool = True) -> bool:
    return type(value) is str and (not nonempty or bool(value))


def _is_int(value: object, *, minimum: int | None = None) -> bool:
    if type(value) is not int:
        return False
    return minimum is None or value >= minimum


def _is_list(value: object) -> bool:
    return isinstance(value, list)


def _is_mapping(value: object) -> bool:
    return isinstance(value, Mapping)


def _is_ref(value: object) -> bool:
    return is_content_ref_shape(value) or (isinstance(value, Mapping) and is_content_ref_shape(value))


def _is_str_list(value: object, *, nonempty: bool = False) -> bool:
    if not isinstance(value, list) or any(type(item) is not str or not item for item in value):
        return False
    return bool(value) if nonempty else True


def _scan_secrets(value: object, path: str, violations: list[str]) -> None:
    if isinstance(value, Mapping):
        for key, child in value.items():
            lower = str(key).lower()
            if lower in _SECRET_KEYS or "api_key" in lower or lower.endswith("_secret") or lower.endswith("_password"):
                violations.append(f"{path}.{key}: 疑似框架密钥字段不得进入事件/绑定")
                continue
            _scan_secrets(child, f"{path}.{key}", violations)
    elif isinstance(value, list):
        for index, child in enumerate(value):
            _scan_secrets(child, f"{path}[{index}]", violations)


def _check(payload: Mapping[str, Any], rule: Callable[[Mapping[str, Any]], bool], name: str, violations: list[str]) -> None:
    if not rule(payload):
        violations.append(f"payload.{name}")


def _v_task_created(payload: Mapping[str, Any]) -> tuple[str, ...]:
    violations: list[str] = []
    _check(payload, lambda p: _is_ref(p.get("input_ref")), "input_ref", violations)
    _check(payload, lambda p: _is_str(p.get("input_digest")), "input_digest", violations)
    _check(payload, lambda p: _is_str(p.get("initial_stage")) and p.get("initial_stage") in _STAGES, "initial_stage", violations)
    _check(payload, lambda p: _is_str_list(p.get("target_urls")), "target_urls", violations)
    _check(payload, lambda p: _is_mapping(p.get("contract_manifest")), "contract_manifest", violations)
    _check(payload, lambda p: _is_list(p.get("plugin_refs")), "plugin_refs", violations)
    _check(payload, lambda p: _is_str(p.get("host_plugin_version")), "host_plugin_version", violations)
    return tuple(violations)


def _v_task_started(payload: Mapping[str, Any]) -> tuple[str, ...]:
    violations: list[str] = []
    _check(payload, lambda p: _is_int(p.get("claim_generation"), minimum=1), "claim_generation", violations)
    _check(payload, lambda p: _is_str(p.get("started_by")), "started_by", violations)
    return tuple(violations)


def _v_task_state_changed(payload: Mapping[str, Any]) -> tuple[str, ...]:
    violations: list[str] = []
    _check(payload, lambda p: _is_str(p.get("status")), "status", violations)
    _check(payload, lambda p: _is_str(p.get("previous_status")), "previous_status", violations)
    _check(payload, lambda p: _is_str_list(p.get("reasons")), "reasons", violations)
    _check(payload, lambda p: _is_str(p.get("decision_id")), "decision_id", violations)
    _check(payload, lambda p: type(p.get("terminal")) is bool, "terminal", violations)
    return tuple(violations)


def _v_task_finished(payload: Mapping[str, Any]) -> tuple[str, ...]:
    violations: list[str] = []
    _check(payload, lambda p: type(p.get("terminal")) is bool and p.get("terminal") is True, "terminal", violations)
    _check(payload, lambda p: _is_str(p.get("horizon_ref")), "horizon_ref", violations)
    _check(payload, lambda p: _is_list(p.get("deliveries")), "deliveries", violations)
    return tuple(violations)


def _v_control_requested(payload: Mapping[str, Any]) -> tuple[str, ...]:
    violations: list[str] = []
    kinds = ("pause", "resume", "stop", "continue", "deepen", "wake", "close_target", "operator_message")
    scopes = ("task", "branch", "node", "subtree", "target")
    _check(payload, lambda p: p.get("kind") in kinds, "kind", violations)
    _check(payload, lambda p: p.get("scope") in scopes, "scope", violations)
    _check(payload, lambda p: _is_str_list(p.get("scope_refs")), "scope_refs", violations)
    stage = payload.get("stage")
    if payload.get("kind") in ("continue", "wake", "deepen"):
        if type(stage) is not str or stage not in _STAGES:
            violations.append("payload.stage")
    elif stage is not None and (type(stage) is not str or stage not in _STAGES):
        violations.append("payload.stage")
    if payload.get("payload_ref") is not None and not _is_ref(payload.get("payload_ref")):
        violations.append("payload.payload_ref")
    if not _is_mapping(payload.get("actor")) or not payload.get("actor"):
        violations.append("payload.actor")
    expected = payload.get("expected_version")
    if expected is not None and not _is_int(expected, minimum=0):
        violations.append("payload.expected_version")
    if payload.get("resume_policy") is not None and not _is_str(payload.get("resume_policy")):
        violations.append("payload.resume_policy")
    visit = payload.get("visit")
    if visit is not None and not _is_int(visit, minimum=1):
        violations.append("payload.visit")
    for name in ("branch_id", "target_url", "message_id"):
        value = payload.get(name)
        if value is not None and not _is_str(value):
            violations.append(f"payload.{name}")
    if payload.get("content_ref") is not None and not _is_ref(payload.get("content_ref")):
        violations.append("payload.content_ref")
    return tuple(violations)


def _v_control_applied(payload: Mapping[str, Any]) -> tuple[str, ...]:
    violations: list[str] = []
    _check(payload, lambda p: p.get("result") in ("applied", "rejected", "noop"), "result", violations)
    _check(payload, lambda p: _is_str(p.get("reason_code")), "reason_code", violations)
    _check(payload, lambda p: _is_str_list(p.get("result_refs")), "result_refs", violations)
    return tuple(violations)


def _v_branch_spawned(payload: Mapping[str, Any]) -> tuple[str, ...]:
    violations: list[str] = []
    _check(payload, lambda p: p.get("kind") in ("target", "review", "cleanup", "finalization"), "kind", violations)
    _check(payload, lambda p: _is_mapping(p.get("subject")), "subject", violations)
    _check(payload, lambda p: _is_ref(p.get("inputs_ref")), "inputs_ref", violations)
    _check(payload, lambda p: _is_str_list(p.get("source_refs")), "source_refs", violations)
    _check(payload, lambda p: _is_str(p.get("reason")), "reason", violations)
    return tuple(violations)


def _v_branch_waiting(payload: Mapping[str, Any]) -> tuple[str, ...]:
    violations: list[str] = []
    _check(payload, lambda p: p.get("until") in ("children", "event", "external"), "until", violations)
    _check(payload, lambda p: _is_str_list(p.get("waiting_on")), "waiting_on", violations)
    _check(payload, lambda p: _is_str(p.get("reason")), "reason", violations)
    return tuple(violations)


def _v_branch_finished(payload: Mapping[str, Any]) -> tuple[str, ...]:
    violations: list[str] = []
    _check(payload, lambda p: p.get("outcome") in ("completed", "blocked", "failed", "stopped"), "outcome", violations)
    if payload.get("result_ref") is not None and not _is_ref(payload.get("result_ref")):
        violations.append("payload.result_ref")
    if payload.get("delivery_ref") is not None and not _is_ref(payload.get("delivery_ref")):
        violations.append("payload.delivery_ref")
    _check(payload, lambda p: _is_str_list(p.get("obligations_satisfied")), "obligations_satisfied", violations)
    return tuple(violations)


def _v_delivery_selected(payload: Mapping[str, Any]) -> tuple[str, ...]:
    violations: list[str] = []
    _check(payload, lambda p: _is_str_list(p.get("source_branch_ids"), nonempty=True), "source_branch_ids", violations)
    _check(payload, lambda p: _is_str_list(p.get("source_node_ids")), "source_node_ids", violations)
    _check(payload, lambda p: _is_ref(p.get("delivery_ref")), "delivery_ref", violations)
    _check(payload, lambda p: _is_str(p.get("result_digest")), "result_digest", violations)
    return tuple(violations)


def _v_node_created(payload: Mapping[str, Any]) -> tuple[str, ...]:
    violations: list[str] = []
    _check(payload, lambda p: _is_ref(p.get("inputs_ref")), "inputs_ref", violations)
    _check(payload, lambda p: _is_mapping(p.get("subject")), "subject", violations)
    _check(payload, lambda p: _is_str_list(p.get("source_refs")), "source_refs", violations)
    _check(payload, lambda p: _is_str(p.get("operation")), "operation", violations)
    if payload.get("target_url") is not None and not _is_str(payload.get("target_url")):
        violations.append("payload.target_url")
    return tuple(violations)


def _v_node_started(payload: Mapping[str, Any]) -> tuple[str, ...]:
    violations: list[str] = []
    _check(payload, lambda p: _is_int(p.get("visit"), minimum=1), "visit", violations)
    _check(payload, lambda p: _is_ref(p.get("inputs_ref")), "inputs_ref", violations)
    _check(payload, lambda p: _is_mapping(p.get("subject")), "subject", violations)
    _check(payload, lambda p: _is_str_list(p.get("source_refs")), "source_refs", violations)
    return tuple(violations)


def _v_node_paused(payload: Mapping[str, Any]) -> tuple[str, ...]:
    violations: list[str] = []
    _check(payload, lambda p: _is_int(p.get("visit"), minimum=1), "visit", violations)
    _check(payload, lambda p: _is_str(p.get("reason_code")), "reason_code", violations)
    _check(payload, lambda p: p.get("resume_policy") in ("control_required", "external_wait", "operator_only"), "resume_policy", violations)
    if payload.get("resume_ref") is not None and not _is_str(payload.get("resume_ref")):
        violations.append("payload.resume_ref")
    return tuple(violations)


def _v_node_limited(payload: Mapping[str, Any]) -> tuple[str, ...]:
    violations: list[str] = []
    _check(payload, lambda p: _is_int(p.get("visit"), minimum=1), "visit", violations)
    _check(payload, lambda p: _is_str(p.get("reason_code")), "reason_code", violations)
    _check(payload, lambda p: _is_int(p.get("used"), minimum=0), "used", violations)
    _check(payload, lambda p: _is_int(p.get("limit"), minimum=0), "limit", violations)
    _check(payload, lambda p: _is_list(p.get("open_items")), "open_items", violations)
    return tuple(violations)


def _v_node_forked(payload: Mapping[str, Any]) -> tuple[str, ...]:
    violations: list[str] = []
    _check(payload, lambda p: _is_int(p.get("visit"), minimum=1), "visit", violations)
    _check(payload, lambda p: p.get("kind") in ("branch", "split", "continuation", "subagent", "join"), "kind", violations)
    children = payload.get("child_node_ids")
    if not _is_str_list(children):
        violations.append("payload.child_node_ids")
    elif payload.get("kind") in ("branch", "split", "continuation", "subagent") and not children:
        violations.append("payload.child_node_ids")
    return tuple(violations)


def _v_node_finished(payload: Mapping[str, Any]) -> tuple[str, ...]:
    violations: list[str] = []
    _check(payload, lambda p: _is_int(p.get("visit"), minimum=1), "visit", violations)
    _check(payload, lambda p: p.get("outcome") in ("completed", "aborted", "limited", "stopped", "no_model_completed"), "outcome", violations)
    if payload.get("result_ref") is not None and not _is_ref(payload.get("result_ref")):
        violations.append("payload.result_ref")
    if payload.get("completion_ref") is not None and not _is_ref(payload.get("completion_ref")):
        violations.append("payload.completion_ref")
    if payload.get("result_digest") is not None and not _is_str(payload.get("result_digest")):
        violations.append("payload.result_digest")
    _check(payload, lambda p: _is_str_list(p.get("open_items")), "open_items", violations)
    _check(payload, lambda p: _is_str_list(p.get("obligation_ids")), "obligation_ids", violations)
    return tuple(violations)


def _v_orchestration_selected(payload: Mapping[str, Any]) -> tuple[str, ...]:
    violations: list[str] = []
    _check(payload, lambda p: _is_ref(p.get("decisions_ref")), "decisions_ref", violations)
    _check(payload, lambda p: _is_int(p.get("accepted_count"), minimum=0), "accepted_count", violations)
    _check(payload, lambda p: _is_int(p.get("rejected_count"), minimum=0), "rejected_count", violations)
    _check(payload, lambda p: _is_str(p.get("policy_decision_id")), "policy_decision_id", violations)
    return tuple(violations)


def _v_orchestration_rejected(payload: Mapping[str, Any]) -> tuple[str, ...]:
    violations: list[str] = []
    _check(payload, lambda p: _is_int(p.get("decision_index"), minimum=0), "decision_index", violations)
    _check(payload, lambda p: _is_str(p.get("kind")), "kind", violations)
    _check(payload, lambda p: _is_str(p.get("reason_code")), "reason_code", violations)
    _check(payload, lambda p: _is_str(p.get("message")), "message", violations)
    if payload.get("bad_decision_ref") is not None and not _is_ref(payload.get("bad_decision_ref")):
        violations.append("payload.bad_decision_ref")
    return tuple(violations)


def _v_join_committed(payload: Mapping[str, Any]) -> tuple[str, ...]:
    violations: list[str] = []
    _check(payload, lambda p: _is_int(p.get("visit"), minimum=1), "visit", violations)
    _check(payload, lambda p: _is_str_list(p.get("source_node_ids"), nonempty=True), "source_node_ids", violations)
    _check(payload, lambda p: _is_list(p.get("required_fact_refs")), "required_fact_refs", violations)
    _check(payload, lambda p: _is_str_list(p.get("delivered_fact_digests")), "delivered_fact_digests", violations)
    _check(payload, lambda p: _is_str(p.get("input_digest")), "input_digest", violations)
    _check(payload, lambda p: _is_int(p.get("round_count"), minimum=2), "round_count", violations)
    return tuple(violations)


def _v_obligation_declared(payload: Mapping[str, Any]) -> tuple[str, ...]:
    violations: list[str] = []
    _check(payload, lambda p: _is_mapping(p.get("subject")), "subject", violations)
    _check(payload, lambda p: _is_str_list(p.get("source_refs")), "source_refs", violations)
    _check(payload, lambda p: p.get("required_before") in ("node_complete", "branch_complete", "task_complete"),
           "required_before", violations)
    if payload.get("inputs_ref") is not None and not _is_ref(payload.get("inputs_ref")):
        violations.append("payload.inputs_ref")
    if payload.get("target_url") is not None and not _is_str(payload.get("target_url")):
        violations.append("payload.target_url")
    return tuple(violations)


def _v_obligation_satisfied(payload: Mapping[str, Any]) -> tuple[str, ...]:
    violations: list[str] = []
    _check(payload, lambda p: _is_ref(p.get("proof_ref")), "proof_ref", violations)
    _check(payload, lambda p: _is_str(p.get("proof_digest")), "proof_digest", violations)
    _check(payload, lambda p: _is_str(p.get("satisfied_at")), "satisfied_at", violations)
    return tuple(violations)


def _v_message_instruction(payload: Mapping[str, Any]) -> tuple[str, ...]:
    violations: list[str] = []
    _check(payload, lambda p: p.get("role") == "user", "role", violations)
    _check(payload, lambda p: _is_ref(p.get("content_ref")), "content_ref", violations)
    _check(payload, lambda p: p.get("source") in MESSAGE_INSTRUCTION_SOURCES, "source", violations)
    _check(payload, lambda p: _is_int(p.get("visit"), minimum=1), "visit", violations)
    if payload.get("source_event_id") is not None and not _is_str(payload.get("source_event_id")):
        violations.append("payload.source_event_id")
    if payload.get("request_id") is not None and not _is_str(payload.get("request_id")):
        violations.append("payload.request_id")
    if payload.get("purpose") is not None and payload.get("purpose") not in MODEL_PURPOSES:
        violations.append("payload.purpose")
    return tuple(violations)


def _v_message_reference(payload: Mapping[str, Any]) -> tuple[str, ...]:
    violations: list[str] = []
    _check(payload, lambda p: p.get("role") == "assistant", "role", violations)
    _check(payload, lambda p: p.get("runtime_reference") is True, "runtime_reference", violations)
    _check(payload, lambda p: p.get("kind") in MESSAGE_REFERENCE_KINDS, "kind", violations)
    _check(payload, lambda p: _is_ref(p.get("content_ref")), "content_ref", violations)
    _check(payload, lambda p: _is_str_list(p.get("source_refs")), "source_refs", violations)
    _check(payload, lambda p: _is_str(p.get("policy_decision_id")), "policy_decision_id", violations)
    _check(payload, lambda p: _is_int(p.get("visit"), minimum=1), "visit", violations)
    if payload.get("purpose") is not None and payload.get("purpose") not in MODEL_PURPOSES:
        violations.append("payload.purpose")
    return tuple(violations)


def _v_model_requested(payload: Mapping[str, Any]) -> tuple[str, ...]:
    violations: list[str] = []
    _check(payload, lambda p: p.get("purpose") in MODEL_PURPOSES, "purpose", violations)
    has_ids = "message_ids" in payload and _is_list(payload.get("message_ids"))
    seq_range = payload.get("seq_range")
    valid_range = (isinstance(seq_range, Mapping) and "from" in seq_range and "to" in seq_range
                   and _is_int(seq_range.get("from"), minimum=0) and _is_int(seq_range.get("to"), minimum=0))
    if not (has_ids or valid_range):
        violations.append("payload.message_ids")
    for name in ("system_digest", "tool_schema_digest", "bind_digest"):
        _check(payload, lambda p, key=name: _is_str(p.get(key)), name, violations)
    if not _is_mapping(payload.get("binding")):
        violations.append("payload.binding")
    else:
        _scan_secrets(payload.get("binding"), "payload.binding", violations)
    for name in ("estimated_input_tokens", "max_output_tokens"):
        value = payload.get(name)
        if value is not None and not _is_int(value, minimum=0):
            violations.append(f"payload.{name}")
    _check(payload, lambda p: _is_int(p.get("visit"), minimum=1), "visit", violations)
    return tuple(violations)


def _v_model_responded(payload: Mapping[str, Any]) -> tuple[str, ...]:
    violations: list[str] = []
    _check(payload, lambda p: p.get("role") == "assistant", "role", violations)
    _check(payload, lambda p: p.get("runtime_reference") is False, "runtime_reference", violations)
    _check(payload, lambda p: _is_ref(p.get("content_ref")), "content_ref", violations)
    calls = payload.get("tool_calls")
    if not isinstance(calls, list):
        violations.append("payload.tool_calls")
    else:
        for index, item in enumerate(calls):
            if not isinstance(item, Mapping):
                violations.append(f"payload.tool_calls[{index}]")
                continue
            if not _is_str(item.get("call_id")) or not _is_str(item.get("name")) or not _is_ref(item.get("arguments_ref")) or not _is_str(item.get("arguments_digest")):
                violations.append(f"payload.tool_calls[{index}]")
            native = item.get("native_call_id")
            if native is not None and not _is_str(native):
                violations.append(f"payload.tool_calls[{index}].native_call_id")
    usage = payload.get("usage")
    if not isinstance(usage, Mapping) or not all(key in usage for key in ("prompt_tokens", "completion_tokens", "total_tokens", "model")):
        violations.append("payload.usage")
    else:
        for key in ("prompt_tokens", "completion_tokens", "total_tokens"):
            value = usage.get(key)
            if value is not None and not _is_int(value, minimum=0):
                violations.append(f"payload.usage.{key}")
        if not _is_str(usage.get("model")):
            violations.append("payload.usage.model")
    _check(payload, lambda p: _is_str(p.get("finish_reason")), "finish_reason", violations)
    if payload.get("provider_response_id") is not None and not _is_str(payload.get("provider_response_id")):
        violations.append("payload.provider_response_id")
    _check(payload, lambda p: _is_int(p.get("visit"), minimum=1) if "visit" in payload else True, "visit", violations)
    return tuple(violations)


def _v_model_failed(payload: Mapping[str, Any]) -> tuple[str, ...]:
    violations: list[str] = []
    _check(payload, lambda p: _is_str(p.get("error_class")), "error_class", violations)
    _check(payload, lambda p: type(p.get("retryable")) is bool, "retryable", violations)
    _check(payload, lambda p: _is_int(p.get("attempt"), minimum=1), "attempt", violations)
    _check(payload, lambda p: type(p.get("terminal")) is bool, "terminal", violations)
    has_ref = payload.get("error_ref") is not None and _is_ref(payload.get("error_ref"))
    has_msg = payload.get("error_message") is not None and _is_str(payload.get("error_message"))
    if not (has_ref or has_msg):
        violations.append("payload.error_message")
    return tuple(violations)


def _v_context_compressed(payload: Mapping[str, Any]) -> tuple[str, ...]:
    violations: list[str] = []
    _check(payload, lambda p: _is_str_list(p.get("covered_message_ids"), nonempty=True), "covered_message_ids", violations)
    covered = payload.get("covered_seq_range")
    if not isinstance(covered, Mapping) or not _is_int(covered.get("from"), minimum=1) or not _is_int(covered.get("to"), minimum=1):
        violations.append("payload.covered_seq_range")
    _check(payload, lambda p: _is_str_list(p.get("covered_digests")), "covered_digests", violations)
    _check(payload, lambda p: _is_ref(p.get("summary_ref")), "summary_ref", violations)
    _check(payload, lambda p: _is_str(p.get("summary_digest")), "summary_digest", violations)
    _check(payload, lambda p: p.get("method") in ("summary", "trim", "overlay"), "method", violations)
    _check(payload, lambda p: _is_str_list(p.get("preserved_message_ids")), "preserved_message_ids", violations)
    for name in ("tokens_before", "tokens_after"):
        _check(payload, lambda p, key=name: _is_int(p.get(key), minimum=0), name, violations)
    _check(payload, lambda p: _is_int(p.get("visit"), minimum=1), "visit", violations)
    if payload.get("policy_decision_id") is not None and not _is_str(payload.get("policy_decision_id")):
        violations.append("payload.policy_decision_id")
    return tuple(violations)


def _v_tool_call(payload: Mapping[str, Any]) -> tuple[str, ...]:
    violations: list[str] = []
    for name in ("call_id", "node_id", "visit"):
        if name == "visit":
            _check(payload, lambda p: _is_int(p.get("visit"), minimum=1), name, violations)
        else:
            _check(payload, lambda p, key=name: _is_str(p.get(key)), name, violations)
    for name in ("turn_id", "request_id", "assistant_message_id", "tool_name"):
        _check(payload, lambda p, key=name: _is_str(p.get(key)), name, violations)
    _check(payload, lambda p: _is_ref(p.get("raw_arguments_ref")), "raw_arguments_ref", violations)
    _check(payload, lambda p: _is_str(p.get("raw_arguments_digest")), "raw_arguments_digest", violations)
    if payload.get("native_call_id") is not None and not _is_str(payload.get("native_call_id")):
        violations.append("payload.native_call_id")
    return tuple(violations)


def _v_tool_finalized(payload: Mapping[str, Any]) -> tuple[str, ...]:
    violations: list[str] = []
    _check(payload, lambda p: _is_ref(p.get("final_arguments_ref")), "final_arguments_ref", violations)
    for name in ("final_arguments_digest", "bound_defaults_digest", "effect_identity_digest", "purpose"):
        _check(payload, lambda p, key=name: _is_str(p.get(key)), name, violations)
    _check(payload, lambda p: _is_mapping(p.get("effect_identity")), "effect_identity", violations)
    if payload.get("normalization_ref") is not None and not _is_ref(payload.get("normalization_ref")):
        violations.append("payload.normalization_ref")
    return tuple(violations)


def _v_plugin_call_admitted(payload: Mapping[str, Any]) -> tuple[str, ...]:
    violations: list[str] = []
    for name in ("call_id", "task_id", "node_id", "branch_id", "plugin", "plugin_version",
                 "method", "arguments_digest", "policy_decision_id", "admission_id",
                 "capability_id", "outer_call_id"):
        _check(payload, lambda p, key=name: _is_str(p.get(key)), name, violations)
    _check(payload, lambda p: _is_int(p.get("visit"), minimum=0), "visit", violations)
    _check(payload, lambda p: _is_int(p.get("claim_generation"), minimum=1), "claim_generation", violations)
    return tuple(violations)


def _v_plugin_call_result(payload: Mapping[str, Any]) -> tuple[str, ...]:
    violations: list[str] = []
    for name in ("call_id", "task_id", "node_id", "branch_id", "plugin", "plugin_version",
                 "method", "receipt_id", "state", "capability_id"):
        _check(payload, lambda p, key=name: _is_str(p.get(key)), name, violations)
    _check(payload, lambda p: _is_int(p.get("visit"), minimum=0), "visit", violations)
    _check(payload, lambda p: p.get("claim_generation") is None or _is_int(p.get("claim_generation"), minimum=1),
           "claim_generation", violations)
    _check(payload, lambda p: p.get("state") in ("completed", "failed", "denied", "unknown", "stopped"),
           "state", violations)
    _check(payload, lambda p: type(p.get("success")) is bool, "success", violations)
    if payload.get("result_ref") is not None:
        _check(payload, lambda p: _is_ref(p.get("result_ref")), "result_ref", violations)
    if payload.get("result_digest") is not None:
        _check(payload, lambda p: _is_str(p.get("result_digest")), "result_digest", violations)
    for name in ("error_code", "error_message"):
        value = payload.get(name)
        if value is not None and type(value) is not str:
            violations.append(f"payload.{name}")
    duration = payload.get("duration_ms")
    if duration is not None and (isinstance(duration, bool) or not isinstance(duration, (int, float)) or duration < 0):
        violations.append("payload.duration_ms")
    return tuple(violations)


def _v_policy_decision(payload: Mapping[str, Any]) -> tuple[str, ...]:
    violations: list[str] = []
    hooks = ("dispatch", "next_node", "control", "context", "tool_final_args", "node_result", "completion", "plugin_call")
    _check(payload, lambda p: p.get("hook") in hooks, "hook", violations)
    _check(payload, lambda p: p.get("decision") in ("allow", "deny"), "decision", violations)
    _check(payload, lambda p: type(p.get("reason_code")) is str, "reason_code", violations)
    msg = payload.get("message")
    if msg is not None and type(msg) is not str:
        violations.append("payload.message")
    for name in ("decision_id", "subject_ref", "input_digest", "policy_version"):
        _check(payload, lambda p, key=name: _is_str(p.get(key)), name, violations)
    _check(payload, lambda p: _is_str_list(p.get("obligation_ids")), "obligation_ids", violations)
    gen = payload.get("claim_generation")
    if gen is not None and not _is_int(gen, minimum=1):
        violations.append("payload.claim_generation")
    if payload.get("hook") == "tool_final_args":
        for name in ("final_arguments_digest", "effect_identity_digest"):
            _check(payload, lambda p, key=name: _is_str(p.get(key)), name, violations)
    return tuple(violations)


def _v_tool_admitted(payload: Mapping[str, Any]) -> tuple[str, ...]:
    violations: list[str] = []
    for name in ("call_id", "admission_id", "effect_identity_digest", "final_arguments_digest", "purpose", "policy_decision_id"):
        _check(payload, lambda p, key=name: _is_str(p.get(key)), name, violations)
    _check(payload, lambda p: _is_int(p.get("claim_generation"), minimum=1), "claim_generation", violations)
    if payload.get("reused_receipt_id") is not None and not _is_str(payload.get("reused_receipt_id")):
        violations.append("payload.reused_receipt_id")
    return tuple(violations)


def _v_tool_transport_started(payload: Mapping[str, Any]) -> tuple[str, ...]:
    violations: list[str] = []
    for name in ("call_id", "admission_id", "effect_identity_digest"):
        _check(payload, lambda p, key=name: _is_str(p.get(key)), name, violations)
    _check(payload, lambda p: p.get("transport_kind") in ("container_exec", "container_capture", "container_pty", "other"),
           "transport_kind", violations)
    _check(payload, lambda p: _is_int(p.get("claim_generation"), minimum=1), "claim_generation", violations)
    if payload.get("exec_handle_ref") is not None and not _is_str(payload.get("exec_handle_ref")):
        violations.append("payload.exec_handle_ref")
    return tuple(violations)


def _v_tool_transport_sealed(payload: Mapping[str, Any]) -> tuple[str, ...]:
    violations: list[str] = []
    for name in ("call_id", "admission_id"):
        _check(payload, lambda p, key=name: _is_str(p.get(key)), name, violations)
    _check(payload, lambda p: _is_ref(p.get("transport_result_ref")), "transport_result_ref", violations)
    _check(payload, lambda p: _is_str(p.get("transport_result_digest")), "transport_result_digest", violations)
    duration = payload.get("duration_ms")
    if duration is not None and (type(duration) not in (int, float) or duration < 0):
        violations.append("payload.duration_ms")
    return tuple(violations)


def _v_tool_result(payload: Mapping[str, Any]) -> tuple[str, ...]:
    violations: list[str] = []
    for name in ("call_id", "tool_name", "receipt_id", "effect_identity_digest", "error_code", "error_message", "receipt_digest"):
        _check(payload, lambda p, key=name: _is_str(p.get(key), nonempty=(key != "error_code" and key != "error_message")), name, violations)
    if payload.get("state") not in ("native_succeeded", "native_failed", "effect_unknown", "pre_transport_rejected"):
        violations.append("payload.state")
    if payload.get("terminal") is not True:
        violations.append("payload.terminal")
    if type(payload.get("success")) is not bool:
        violations.append("payload.success")
    _check(payload, lambda p: _is_ref(p.get("model_message_ref")), "model_message_ref", violations)
    if payload.get("admission_id") is not None and not _is_str(payload.get("admission_id")):
        violations.append("payload.admission_id")
    if payload.get("artifact_ref") is not None and not _is_ref(payload.get("artifact_ref")):
        violations.append("payload.artifact_ref")
    if payload.get("exec_handle_ref") is not None and not _is_str(payload.get("exec_handle_ref")):
        violations.append("payload.exec_handle_ref")
    if payload.get("failure_provenance") not in ("before_admission", "before_transport", "after_transport", "unknown"):
        violations.append("payload.failure_provenance")
    duration = payload.get("duration_ms")
    if duration is not None and (type(duration) not in (int, float) or duration < 0):
        violations.append("payload.duration_ms")
    return tuple(violations)


def _v_business_write(payload: Mapping[str, Any]) -> tuple[str, ...]:
    violations: list[str] = []
    for name in ("mutation_id", "operation_id", "plugin", "plugin_version", "kind", "mutation_digest"):
        _check(payload, lambda p, key=name: _is_str(p.get(key)), name, violations)
    _check(payload, lambda p: _is_list(p.get("aggregate_refs")), "aggregate_refs", violations)
    _check(payload, lambda p: _is_str_list(p.get("receipt_refs")), "receipt_refs", violations)
    refs = payload.get("data_refs")
    if not isinstance(refs, list) or any(not _is_ref(item) for item in refs):
        violations.append("payload.data_refs")
    projections = payload.get("projections")
    if not isinstance(projections, list):
        violations.append("payload.projections")
    else:
        for index, item in enumerate(projections):
            if not isinstance(item, Mapping):
                violations.append(f"payload.projections[{index}]")
                continue
            if (not _is_str(item.get("event_type")) or not _is_ref(item.get("payload_ref"))
                    or not _is_str(item.get("level")) or not isinstance(item.get("message"), str)
                    or not _is_str(item.get("agent"))):
                violations.append(f"payload.projections[{index}]")
            parent = item.get("parent_event_id")
            if parent is not None and not _is_str(parent):
                violations.append(f"payload.projections[{index}].parent_event_id")
    return tuple(violations)


def _v_container_stopped(payload: Mapping[str, Any]) -> tuple[str, ...]:
    violations: list[str] = []
    _check(payload, lambda p: type(p.get("cleanup_ok")) is bool, "cleanup_ok", violations)
    return tuple(violations)


def _event(name: str, required: tuple[str, ...], nullable: tuple[str, ...] = (), validator: PayloadValidator | None = None) -> EventContract:
    return EventContract(name=name, required_fields=required, nullable_fields=nullable, validator=validator)


BUILTIN_EVENT_CONTRACTS: tuple[EventContract, ...] = (
    _event("task.created", ("task_id", "input_ref", "input_digest", "initial_stage", "target_urls",
                          "contract_manifest", "plugin_refs", "host_plugin_version"), validator=_v_task_created),
    _event("task.started", ("claim_generation", "started_by"), validator=_v_task_started),
    _event("task.state_changed", ("status", "previous_status", "reasons", "decision_id", "terminal"), validator=_v_task_state_changed),
    _event("task.finished", ("status", "reasons", "decision_id", "horizon_ref", "deliveries", "terminal"), validator=_v_task_finished),
    _event("control.requested", ("request_id", "kind", "scope", "scope_refs", "stage", "payload_ref", "actor",
                               "expected_version", "resume_policy"),
           nullable=("stage", "payload_ref", "expected_version", "resume_policy"), validator=_v_control_requested),
    _event("control.applied", ("request_id", "result", "reason_code", "decision_id", "result_refs"), validator=_v_control_applied),
    _event("branch.spawned", ("branch_id", "parent_branch_id", "kind", "node_id", "role", "stage", "owner_scope",
                             "target_url", "subject", "node_type", "inputs_ref", "source_refs", "decision_id", "reason"),
           nullable=("parent_branch_id", "target_url"), validator=_v_branch_spawned),
    _event("branch.waiting", ("branch_id", "node_id", "until", "waiting_on", "reason"), validator=_v_branch_waiting),
    _event("branch.finished", ("branch_id", "node_id", "outcome", "result_ref", "delivery_ref", "decision_id",
                              "obligations_satisfied"), nullable=("result_ref", "delivery_ref"), validator=_v_branch_finished),
    _event("branch.delivery_selected", ("branch_id", "source_branch_ids", "source_node_ids", "delivery_ref",
                                      "result_digest", "decision_id"), validator=_v_delivery_selected),
    _event("node.created", ("node_id", "branch_id", "parent_node_id", "node_type", "role", "stage", "owner_scope",
                           "target_url", "subject", "inputs_ref", "source_refs", "decision_id", "operation"),
           nullable=("parent_node_id", "target_url"), validator=_v_node_created),
    _event("node.started", ("node_id", "branch_id", "visit", "node_type", "role", "stage", "owner_scope",
                           "subject", "inputs_ref", "source_refs"), validator=_v_node_started),
    _event("node.paused", ("node_id", "branch_id", "visit", "reason_code", "resume_policy", "resume_ref"),
           nullable=("resume_ref",), validator=_v_node_paused),
    _event("node.limited", ("node_id", "branch_id", "visit", "reason_code", "used", "limit", "open_items"),
           validator=_v_node_limited),
    _event("node.forked", ("node_id", "branch_id", "visit", "kind", "child_node_ids", "decision_id"),
           validator=_v_node_forked),
    _event("node.finished", ("node_id", "branch_id", "visit", "node_type", "outcome", "result_ref", "result_digest",
                             "completion_ref", "decision_id", "open_items", "obligation_ids"),
           nullable=("result_ref", "result_digest", "completion_ref"), validator=_v_node_finished),
    _event("orchestration.selected", ("orchestrator_node_id", "branch_id", "decisions_ref", "accepted_count",
                                     "rejected_count", "policy_decision_id"), validator=_v_orchestration_selected),
    _event("orchestration.rejected", ("orchestrator_node_id", "branch_id", "decision_index", "kind", "reason_code",
                                     "message", "bad_decision_ref"),
           nullable=("bad_decision_ref",), validator=_v_orchestration_rejected),
    _event("join.committed", ("node_id", "branch_id", "visit", "source_node_ids", "required_fact_refs",
                              "delivered_fact_digests", "input_digest", "round_count", "decision_id"),
           validator=_v_join_committed),
    _event("obligation.declared", ("obligation_id", "kind", "dedup_key", "node_type", "role", "stage", "owner_scope",
                                  "target_url", "subject", "inputs_ref", "source_refs", "proof_kind", "required_before",
                                  "decision_id"), nullable=("target_url", "inputs_ref"), validator=_v_obligation_declared),
    _event("obligation.scheduled", ("obligation_id", "node_id", "branch_id", "decision_id")),
    _event("obligation.satisfied", ("obligation_id", "node_id", "proof_ref", "proof_digest", "decision_id", "satisfied_at"),
           validator=_v_obligation_satisfied),
    _event("message.instruction", ("message_id", "node_id", "branch_id", "visit", "role", "content_ref", "source",
                                  "source_event_id", "request_id"), nullable=("source_event_id", "request_id"),
           validator=_v_message_instruction),
    _event("message.reference", ("message_id", "node_id", "branch_id", "visit", "role", "runtime_reference", "kind",
                                "content_ref", "source_refs", "policy_decision_id"), validator=_v_message_reference),
    _event("model.requested", ("request_id", "node_id", "branch_id", "visit", "purpose", "system_digest",
                              "tool_schema_digest", "binding", "bind_digest", "estimated_input_tokens",
                              "max_output_tokens"), nullable=("estimated_input_tokens", "max_output_tokens"),
           validator=_v_model_requested),
    _event("model.responded", ("request_id", "message_id", "role", "runtime_reference", "content_ref", "tool_calls",
                              "finish_reason", "usage", "provider_response_id"), nullable=("provider_response_id",),
           validator=_v_model_responded),
    _event("model.failed", ("request_id", "error_class", "retryable", "attempt", "terminal", "error_ref", "error_message"),
           nullable=("error_ref", "error_message"), validator=_v_model_failed),
    _event("context.compressed", ("compression_id", "node_id", "branch_id", "visit", "covered_message_ids",
                                "covered_seq_range", "covered_digests", "summary_ref", "summary_digest", "method",
                                "preserved_message_ids", "tokens_before", "tokens_after", "policy_decision_id"),
           nullable=("policy_decision_id",), validator=_v_context_compressed),
    _event("tool.call", ("call_id", "native_call_id", "node_id", "branch_id", "visit", "turn_id", "request_id",
                         "assistant_message_id", "tool_name", "raw_arguments_ref", "raw_arguments_digest"),
           nullable=("native_call_id",), validator=_v_tool_call),
    _event("tool.finalized", ("call_id", "final_arguments_ref", "final_arguments_digest", "normalization_ref",
                             "bound_defaults_digest", "effect_identity", "effect_identity_digest", "purpose"),
           nullable=("normalization_ref",), validator=_v_tool_finalized),
    _event("policy.decision", ("decision_id", "hook", "decision", "reason_code", "message", "subject_ref",
                              "input_digest", "policy_version", "obligation_ids", "claim_generation"),
           nullable=("message", "claim_generation", "reason_code"), validator=_v_policy_decision),
    _event("tool.admitted", ("call_id", "admission_id", "effect_identity_digest", "final_arguments_digest", "purpose",
                            "policy_decision_id", "claim_generation", "reused_receipt_id"),
           nullable=("reused_receipt_id",), validator=_v_tool_admitted),
    _event("tool.transport_started", ("call_id", "admission_id", "effect_identity_digest", "transport_kind",
                                     "claim_generation", "exec_handle_ref"), nullable=("exec_handle_ref",),
           validator=_v_tool_transport_started),
    _event("tool.transport_sealed", ("call_id", "admission_id", "transport_result_ref", "transport_result_digest",
                                    "duration_ms"), nullable=("duration_ms",), validator=_v_tool_transport_sealed),
    _event("tool.result", ("call_id", "tool_name", "receipt_id", "admission_id", "effect_identity_digest", "state",
                          "terminal", "success", "model_message_ref", "artifact_ref", "exec_handle_ref", "error_code",
                          "error_message", "failure_provenance", "duration_ms", "receipt_digest"),
           nullable=("admission_id", "artifact_ref", "exec_handle_ref", "duration_ms", "error_code", "error_message"),
           validator=_v_tool_result),
    _event("business.write", ("mutation_id", "operation_id", "plugin", "plugin_version", "kind", "aggregate_refs",
                             "receipt_refs", "data_refs", "projections", "mutation_digest"),
           validator=_v_business_write),
    _event("plugin.mounted", ("plugin", "version", "content_hash", "task_id")),
    _event("plugin.unmounted", ("plugin", "version", "reason")),
    _event("plugin.call.admitted", ("call_id", "task_id", "node_id", "branch_id", "visit",
                                   "claim_generation", "plugin", "plugin_version", "method",
                                   "arguments_digest", "policy_decision_id", "admission_id",
                                   "capability_id", "outer_call_id"), validator=_v_plugin_call_admitted),
    _event("plugin.call.result", ("call_id", "task_id", "node_id", "branch_id", "visit",
                                  "claim_generation", "plugin", "plugin_version", "method",
                                  "receipt_id", "state", "success", "result_ref", "result_digest",
                                  "error_code", "error_message", "duration_ms", "capability_id"),
           nullable=("claim_generation", "result_ref", "result_digest", "error_code", "error_message",
                     "duration_ms"), validator=_v_plugin_call_result),
    _event("container.started", ("container_id", "rootfs_digest", "runtime_policy_digest")),
    _event("container.stopped", ("container_id", "reason", "cleanup_ok"), validator=_v_container_stopped),
)


def build_default_event_registry(*,
                                public_event_contracts: Sequence[PublicEventContract] | Mapping[str, PublicEventContract] | None = None) -> "EventRegistry":
    return EventRegistry(BUILTIN_EVENT_CONTRACTS, public_event_contracts=public_event_contracts)


class EventRegistry:
    """事件契约注册表：未知类型/缺失字段/非法信封在提交前拒绝。"""

    def __init__(self, contracts: Sequence[EventContract] = BUILTIN_EVENT_CONTRACTS, *,
                 public_event_contracts: Sequence[PublicEventContract] | Mapping[str, PublicEventContract] | None = None) -> None:
        self._contracts: dict[str, EventContract] = {}
        for contract in contracts:
            self.register(contract)
        self._public_event_contracts: dict[str, PublicEventContract] = {}
        self._public_event_contracts_enforced = public_event_contracts is not None
        if public_event_contracts is not None:
            if isinstance(public_event_contracts, Mapping):
                items = list(public_event_contracts.values())
                for key, item in public_event_contracts.items():
                    if not isinstance(item, PublicEventContract) or item.name != key:
                        raise EventValidationError("public_event_contracts 映射键必须与契约 name 一致")
            else:
                items = list(public_event_contracts)
            for contract in items:
                self.register_public_event_contract(contract)

    def register(self, contract: EventContract) -> None:
        if not isinstance(contract, EventContract):
            raise EventValidationError("register 需要 EventContract")
        if contract.name in self._contracts:
            raise EventValidationError(f"事件类型 {contract.name!r} 已登记")
        self._contracts[contract.name] = contract

    def get(self, name: str) -> EventContract:
        try:
            return self._contracts[name]
        except KeyError:
            raise EventValidationError(f"未登记的事件类型: {name!r}") from None

    def types(self) -> tuple[str, ...]:
        return tuple(self._contracts)

    def register_public_event_contract(self, contract: PublicEventContract) -> None:
        if not isinstance(contract, PublicEventContract):
            raise EventValidationError("register_public_event_contract 需要 PublicEventContract")
        if contract.name in self._public_event_contracts:
            raise EventValidationError(f"公开事件契约 {contract.name!r} 已登记")
        self._public_event_contracts[contract.name] = contract

    def public_event_contract(self, name: str) -> PublicEventContract:
        try:
            return self._public_event_contracts[name]
        except KeyError:
            raise EventValidationError(f"未登记的公开事件契约: {name!r}") from None

    def public_event_contracts(self) -> dict[str, PublicEventContract]:
        return dict(self._public_event_contracts)

    def public_event_types(self) -> tuple[str, ...]:
        return tuple(self._public_event_contracts)

    @property
    def enforces_public_event_contracts(self) -> bool:
        return self._public_event_contracts_enforced

    def validate(self, draft: EventDraft) -> tuple[str, ...]:
        violations: list[str] = []
        if type(draft.event_id) is not str or not draft.event_id:
            violations.append("event_id")
        contract = self._contracts.get(draft.type)
        if contract is None:
            violations.append("type")
            return tuple(dict.fromkeys(violations))
        if not isinstance(draft.payload, Mapping):
            violations.append("payload")
            return tuple(dict.fromkeys(violations))
        try:
            payload = normalize_json(draft.payload, path="payload")
        except ValueError as exc:
            violations.append("payload")
            return tuple(dict.fromkeys(violations))
        assert isinstance(payload, dict)
        for field_name in contract.required_fields:
            if field_name not in payload:
                violations.append(f"payload.{field_name}")
                continue
            value = payload[field_name]
            if field_name in contract.nullable_fields:
                continue
            if value is None or (type(value) is str and value == ""):
                violations.append(f"payload.{field_name}")
        content_ref_fields = {
            "input_ref", "inputs_ref", "content_ref", "raw_arguments_ref", "final_arguments_ref",
            "normalization_ref", "model_message_ref", "artifact_ref", "transport_result_ref",
            "summary_ref", "proof_ref", "decisions_ref", "bad_decision_ref", "delivery_ref",
            "result_ref", "completion_ref", "payload_ref",
        }
        for key, value in payload.items():
            if key in content_ref_fields and value is not None:
                if not is_content_ref_shape(value):
                    violations.append(f"payload.{key}")
            if key.endswith("_digest") and value is not None:
                if type(value) is not str or not value:
                    violations.append(f"payload.{key}")
        _scan_secrets(payload, "payload", violations)
        if contract.validator is not None:
            violations.extend(contract.validator(payload))
        if draft.type == "business.write" and self._public_event_contracts_enforced:
            projections = payload.get("projections")
            if isinstance(projections, list):
                for index, item in enumerate(projections):
                    if not isinstance(item, Mapping):
                        continue
                    event_type = item.get("event_type")
                    if type(event_type) is not str or event_type not in self._public_event_contracts:
                        violations.append(f"payload.projections[{index}].event_type")
        actor = draft.actor
        if not isinstance(actor, Mapping):
            violations.append("actor")
        else:
            kind = actor.get("kind")
            ident = actor.get("id")
            if kind not in _ACTOR_KINDS:
                violations.append("actor.kind")
            if type(ident) is not str or not ident:
                violations.append("actor.id")
            node_actor = actor.get("node_id")
            if node_actor is not None and type(node_actor) is not str:
                violations.append("actor.node_id")
        if draft.visit is not None and (type(draft.visit) is not int or draft.visit < 1):
            violations.append("visit")
        if not isinstance(draft.refs, tuple):
            violations.append("refs")
        node_level = draft.type.startswith(("node.", "message.", "model.", "context.", "tool.", "join."))
        if node_level:
            for name in ("node_id", "visit", "role", "stage", "owner_scope"):
                if getattr(draft, name) in (None, ""):
                    violations.append(name)
            node_visit = payload.get("visit")
            if node_visit is not None and draft.visit is not None and node_visit != draft.visit:
                violations.append("payload.visit")
            node_id_payload = payload.get("node_id")
            if node_id_payload is not None and draft.node_id is not None and node_id_payload != draft.node_id:
                violations.append("payload.node_id")
        if draft.owner_scope == "target":
            if type(draft.target_url) is not str or not draft.target_url:
                violations.append("target_url")
        elif draft.owner_scope == "task":
            if draft.target_url is not None:
                violations.append("target_url")
        elif draft.owner_scope is not None and draft.owner_scope not in ("target", "task"):
            violations.append("owner_scope")
        if draft.type.startswith(("task.", "control.", "plugin.", "container.")):
            if draft.target_url is not None:
                violations.append("target_url")
        return tuple(dict.fromkeys(violations))


class NotificationBus:
    """提交后普通通知总线：订阅返回值/异常/等待型均不参与授权或提交。"""

    def __init__(self) -> None:
        self._subscriptions: list[tuple[int, int, Callable[[CommittedEvent], Any], tuple[str, ...] | None, bool]] = []
        self.errors: list[tuple[Callable[[CommittedEvent], Any], BaseException]] = []
        self._order = 0

    def subscribe(self, handler: Callable[[CommittedEvent], Any], event_type: str | Sequence[str] | None = None,
                  priority: int = 0, wait: bool = False) -> Callable[[CommittedEvent], Any]:
        if not callable(handler):
            raise TypeError("通知处理函数必须可调用")
        if type(priority) is not int or type(priority) is bool:
            raise TypeError("优先级必须是整数")
        if type(wait) is not bool:
            raise TypeError("wait 必须是布尔值")
        names: tuple[str, ...] | None
        if event_type is None:
            names = None
        elif isinstance(event_type, str):
            names = (event_type,)
        elif isinstance(event_type, Sequence) and not isinstance(event_type, (str, bytes, bytearray)):
            if any(type(item) is not str or not item for item in event_type):
                raise TypeError("订阅类型必须是字符串或字符串序列")
            names = tuple(event_type)
        else:
            raise TypeError("订阅类型必须是字符串或字符串序列")
        self._subscriptions.append((priority, self._order, handler, names, wait))
        self._order += 1
        return handler

    async def notify(self, events: Sequence[CommittedEvent]) -> None:
        """只在提交后调用；依次触发匹配通知，结果一律忽略、异常只记录。"""
        for event in events:
            matched = [entry for entry in self._subscriptions
                       if entry[3] is None or event.type in entry[3]]
            matched.sort(key=lambda item: (-item[0], item[1]))
            for _, _, handler, _, _ in matched:
                try:
                    result = handler(event)
                    if inspect.isawaitable(result):
                        await result
                    # 返回值（包括伪造的 allow/deny/Verdict）明确忽略
                except Exception as exc:  # 通知失败不影响已提交事实
                    self.errors.append((handler, exc))


__all__ = [
    "BUILTIN_EVENT_CONTRACTS", "EventContract", "EventRegistry", "NotificationBus",
    "PublicEventContract",
    "build_default_event_registry",
]
