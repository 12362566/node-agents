"""agent_core 数据契约：内容引用、事件信封、快照、视图与会话结果。"""
from __future__ import annotations

import hashlib
import json
import math
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Literal, Protocol

from .errors import ContentIntegrityError, SnapshotValidationError

type JsonValue = None | bool | int | float | str | list[JsonValue] | dict[str, JsonValue]

_DIGEST_RE = re.compile(r"^sha256:[0-9a-f]{64}$")


def utc_now_iso() -> str:
    """UTC ISO-8601 时间字符串（Z 后缀）。"""
    return datetime.now(UTC).isoformat().replace("+00:00", "Z")


def normalize_json(value: object, *, path: str = "value", _active: set[int] | None = None) -> JsonValue:
    """校验并复制纯 JSON 数据；拒绝活对象、非有限浮点、非字符串键与循环引用。"""
    if _active is None:
        _active = set()
    if value is None or type(value) is bool or type(value) is str:
        return value  # type: ignore[return-value]
    if type(value) is int:
        return value  # type: ignore[return-value]
    if type(value) is float:
        if not math.isfinite(value):
            raise ValueError(f"{path}: 浮点值必须是有限数")
        return value  # type: ignore[return-value]
    if isinstance(value, (list, tuple)):
        ident = id(value)
        if ident in _active:
            raise ValueError(f"{path}: JSON 数据不能包含循环引用")
        _active.add(ident)
        try:
            items = [normalize_json(child, path=f"{path}[{index}]", _active=_active) for index, child in enumerate(value)]
            return items
        finally:
            _active.discard(ident)
    if isinstance(value, Mapping):
        ident = id(value)
        if ident in _active:
            raise ValueError(f"{path}: JSON 数据不能包含循环引用")
        _active.add(ident)
        try:
            result: dict[str, JsonValue] = {}
            for index, (key, child) in enumerate(value.items()):
                if type(key) is not str:
                    raise ValueError(f"{path}.keys[{index}]: 字典键必须是字符串")
                result[key] = normalize_json(child, path=f"{path}[{key!r}]", _active=_active)
            return result
        finally:
            _active.discard(ident)
    raise ValueError(f"{path}: 不是支持的 JSON 数据类型（{type(value).__name__}）")


def ensure_json(value: object) -> JsonValue:
    return normalize_json(value)


def canonical_json_bytes(value: object) -> bytes:
    normalized = normalize_json(value)
    return json.dumps(normalized, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def digest_bytes(data: bytes) -> str:
    return "sha256:" + sha256_hex(data)


def digest_json(value: object) -> str:
    return digest_bytes(canonical_json_bytes(value))


def require_digest(value: object, *, path: str = "digest") -> str:
    if type(value) is not str or _DIGEST_RE.match(value) is None:
        raise ValueError(f"{path}: 必须是 sha256:<64hex>")
    return value


@dataclass(frozen=True)
class ContentRef:
    """不可变内容寻址原文引用；原文不内联在事件/快照中。"""

    digest: str
    size: int
    encoding: Literal["utf-8", "bytes"]
    media_type: str

    def __post_init__(self) -> None:
        if type(self.digest) is not str or _DIGEST_RE.match(self.digest) is None:
            raise ValueError("ContentRef.digest 必须是 sha256:<64hex>")
        if type(self.size) is not int or self.size < 0:
            raise ValueError("ContentRef.size 必须是非负整数")
        if self.encoding not in ("utf-8", "bytes"):
            raise ValueError("ContentRef.encoding 只能是 utf-8 或 bytes")
        if type(self.media_type) is not str or not self.media_type:
            raise ValueError("ContentRef.media_type 不能为空")

    def as_dict(self) -> dict[str, JsonValue]:
        return {"digest": self.digest, "size": self.size, "encoding": self.encoding, "media_type": self.media_type}


def content_ref_to_dict(ref: ContentRef) -> dict[str, JsonValue]:
    return ref.as_dict()


def content_ref_from_dict(value: object, *, path: str = "content_ref") -> ContentRef:
    if isinstance(value, ContentRef):
        return value
    if not isinstance(value, Mapping):
        raise ValueError(f"{path}: 必须是 ContentRef 形状的映射")
    keys = set(value.keys())
    if keys != {"digest", "size", "encoding", "media_type"}:
        raise ValueError(f"{path}: ContentRef 字段必须恰好是 digest/size/encoding/media_type")
    try:
        return ContentRef(digest=value["digest"], size=value["size"], encoding=value["encoding"], media_type=value["media_type"])  # type: ignore[arg-type]
    except ValueError as exc:
        raise ValueError(f"{path}: {exc}") from None


def is_content_ref_shape(value: object) -> bool:
    try:
        content_ref_from_dict(value)
    except ValueError:
        return False
    return True


@dataclass(frozen=True)
class ClaimLease:
    """任务领取租约；只持久化令牌摘要，不保存明文令牌。"""

    task_id: str
    owner: str
    generation: int
    token_digest: str
    expires_at: str

    def __post_init__(self) -> None:
        if type(self.task_id) is not str or not self.task_id:
            raise ValueError("ClaimLease.task_id 不能为空")
        if type(self.owner) is not str or not self.owner:
            raise ValueError("ClaimLease.owner 不能为空")
        if type(self.generation) is not int or self.generation < 1:
            raise ValueError("ClaimLease.generation 必须是 >=1 的整数")
        if type(self.token_digest) is not str or not self.token_digest:
            raise ValueError("ClaimLease.token_digest 不能为空")
        if type(self.expires_at) is not str or not self.expires_at:
            raise ValueError("ClaimLease.expires_at 不能为空")

    @property
    def token(self) -> str | None:
        """仅新签发/续期的租约在内存中暴露明文令牌；观察租约不暴露。"""
        return None


@dataclass(frozen=True)
class IssuedClaimLease(ClaimLease):
    """acquire/renew 返回的租约，内存中携带明文令牌用于 WriteFence。"""

    _token: str = field(repr=False, compare=False)

    def __post_init__(self) -> None:
        super().__post_init__()
        if type(self._token) is not str or not self._token:
            raise ValueError("IssuedClaimLease 令牌不能为空")

    @property
    def token(self) -> str:  # type: ignore[override]
        return self._token


@dataclass(frozen=True)
class WriteFence:
    """写栅栏：claim 按代次/令牌 fencing；control 按 expected_version CAS；create 仅建任务。"""

    kind: Literal["claim", "control", "create"]
    task_id: str
    generation: int | None = None
    claim_token: str | None = None
    expected_version: int | None = None

    def __post_init__(self) -> None:
        if self.kind not in ("claim", "control", "create"):
            raise ValueError("WriteFence.kind 只能是 claim/control/create")
        if type(self.task_id) is not str or not self.task_id:
            raise ValueError("WriteFence.task_id 不能为空")
        if self.kind == "claim":
            if type(self.generation) is not int or self.generation < 1:
                raise ValueError("claim fence 需要 generation >= 1")
            if type(self.claim_token) is not str or not self.claim_token:
                raise ValueError("claim fence 需要 claim_token")
        else:
            if self.generation is not None or self.claim_token is not None:
                raise ValueError("control/create fence 不得携带 claim generation/token")
        if self.expected_version is not None and (type(self.expected_version) is not int or self.expected_version < 0):
            raise ValueError("expected_version 必须是非负整数")


@dataclass(frozen=True)
class EventDraft:
    """待追加规范事件；seq/commit_id/time/claim_generation 由 TaskStore 提交时分配。"""

    event_id: str
    type: str
    payload: Mapping[str, JsonValue]
    branch_id: str | None = None
    node_id: str | None = None
    visit: int | None = None
    role: str | None = None
    stage: str | None = None
    owner_scope: str | None = None
    target_url: str | None = None
    actor: Mapping[str, JsonValue] = field(default_factory=dict)
    refs: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if type(self.event_id) is not str or not self.event_id:
            raise ValueError("EventDraft.event_id 不能为空")
        if type(self.type) is not str or not self.type:
            raise ValueError("EventDraft.type 不能为空")
        if not isinstance(self.payload, Mapping):
            raise ValueError("EventDraft.payload 必须是映射")
        if self.visit is not None and (type(self.visit) is not int or self.visit < 1):
            raise ValueError("EventDraft.visit 必须是 >=1 的整数或 None")
        if not isinstance(self.actor, Mapping):
            raise ValueError("EventDraft.actor 必须是映射")
        if not isinstance(self.refs, tuple) or any(type(item) is not str or not item for item in self.refs):
            raise ValueError("EventDraft.refs 必须是非空字符串元组")


@dataclass(frozen=True)
class CommittedEvent:
    """已提交规范事件；提交后不可变。"""

    seq: int
    event_id: str
    task_id: str
    commit_id: str
    type: str
    time: str
    payload: Mapping[str, JsonValue]
    branch_id: str | None
    node_id: str | None
    visit: int | None
    role: str | None
    stage: str | None
    owner_scope: str | None
    target_url: str | None
    actor: Mapping[str, JsonValue]
    refs: tuple[str, ...]
    claim_generation: int | None

    def __post_init__(self) -> None:
        if type(self.seq) is not int or self.seq < 1:
            raise ValueError("CommittedEvent.seq 必须是 >=1 的整数")
        if self.type not in ("task.created",):
            pass


def make_snapshot(*, task_id: str, snapshot_seq: int, version: int, status: str, state: Mapping[str, JsonValue],
                  saved_at: str | None = None) -> "TaskSnapshot":
    """构造带规范指纹的 TaskSnapshot；state 只能是游标/引用，不含对话正文。"""
    try:
        normalized = normalize_json(state, path="snapshot.state")
    except ValueError as exc:
        raise SnapshotValidationError(str(exc)) from None
    if not isinstance(normalized, dict):
        raise SnapshotValidationError("snapshot.state 必须是 JSON 对象")
    fingerprint = snapshot_fingerprint(task_id=task_id, snapshot_seq=snapshot_seq, version=version, status=status, state=normalized)
    return TaskSnapshot(task_id=task_id, snapshot_seq=snapshot_seq, version=version, status=status, state=normalized,
                       fingerprint=fingerprint, saved_at=saved_at or utc_now_iso())


def snapshot_fingerprint(*, task_id: str, snapshot_seq: int, version: int, status: str, state: Mapping[str, JsonValue]) -> str:
    return digest_json({"task_id": task_id, "snapshot_seq": snapshot_seq, "version": version,
                        "status": status, "state": dict(state)})


_FORBIDDEN_STATE_KEYS = frozenset({
    "messages", "message", "message_list", "conversation", "conversations", "chat_history",
    "dialogue", "transcript", "message_archive", "model_messages", "tool_messages",
    "raw_arguments", "final_arguments", "raw_result", "raw_content", "raw_text",
    "tool_content", "tool_result_content", "message_body", "summary_text", "content_text",
    "prompt_text", "system_prompt", "assistant_text", "model_output", "history_messages",
})
_FORBIDDEN_TEXT_KEYS = frozenset({"content", "text", "body", "summary", "prompt"})
_MESSAGE_ROLES = frozenset({"system", "user", "assistant", "tool"})


def validate_snapshot_state(state: object) -> None:
    """强制快照边界：只允许 JSON 状态/游标/引用，拒绝消息、对话正文与工具原文。"""
    try:
        normalized = normalize_json(state, path="snapshot.state")
    except ValueError as exc:
        raise SnapshotValidationError(str(exc)) from None
    if not isinstance(normalized, dict):
        raise SnapshotValidationError("snapshot.state 必须是 JSON 对象")
    stack: list[tuple[object, str]] = [(normalized, "snapshot.state")]
    while stack:
        current, path = stack.pop()
        if isinstance(current, dict):
            if "role" in current and current.get("role") in _MESSAGE_ROLES and any(
                key in current for key in ("content", "text", "body", "message", "content_ref", "parts")):
                raise SnapshotValidationError(f"{path}: 快照禁止保存消息/对话副本")
            for key, child in current.items():
                lower = key.lower()
                if lower in _FORBIDDEN_STATE_KEYS:
                    raise SnapshotValidationError(f"{path}.{key}: 快照禁止保存消息/对话/工具原文")
                if lower in _FORBIDDEN_TEXT_KEYS and isinstance(child, (str, list)):
                    if lower == "content" and isinstance(child, dict):
                        pass
                    else:
                        raise SnapshotValidationError(f"{path}.{key}: 快照只允许 ContentRef/摘要引用，不保存正文")
                if lower.endswith("_ref") and child is not None and not is_content_ref_shape(child):
                    raise SnapshotValidationError(f"{path}.{key}: 引用字段必须是 ContentRef 形状")
                stack.append((child, f"{path}.{key}"))
        elif isinstance(current, list):
            for index, child in enumerate(current):
                stack.append((child, f"{path}[{index}]"))


@dataclass(frozen=True)
class TaskSnapshot:
    """任务状态快照：只保存游标/状态/引用；不保存对话或消息副本。"""

    task_id: str
    snapshot_seq: int
    version: int
    status: str
    state: Mapping[str, JsonValue]
    fingerprint: str
    saved_at: str

    def __post_init__(self) -> None:
        if type(self.task_id) is not str or not self.task_id:
            raise SnapshotValidationError("TaskSnapshot.task_id 不能为空")
        if type(self.snapshot_seq) is not int or self.snapshot_seq < 0:
            raise SnapshotValidationError("TaskSnapshot.snapshot_seq 必须是非负整数")
        if type(self.version) is not int or self.version < 1:
            raise SnapshotValidationError("TaskSnapshot.version 必须是 >=1 的整数")
        if type(self.status) is not str or not self.status:
            raise SnapshotValidationError("TaskSnapshot.status 不能为空")
        if not isinstance(self.state, Mapping):
            raise SnapshotValidationError("TaskSnapshot.state 必须是映射")
        validate_snapshot_state(self.state)
        expected = snapshot_fingerprint(task_id=self.task_id, snapshot_seq=self.snapshot_seq, version=self.version,
                                        status=self.status, state=self.state)
        if self.fingerprint != expected:
            raise SnapshotValidationError("TaskSnapshot.fingerprint 与规范字段不一致")
        if type(self.saved_at) is not str or not self.saved_at:
            raise SnapshotValidationError("TaskSnapshot.saved_at 不能为空")


class ContentReader(Protocol):
    async def get_content(self, ref: ContentRef) -> bytes: ...


@dataclass(frozen=True)
class TaskView:
    """任务只读视图：最新快照 + 其后连续事件 + 全量历史 + 当前 claim + 内容读取端口。"""

    task_id: str
    snapshot: TaskSnapshot | None
    events: tuple[CommittedEvent, ...]
    history: tuple[CommittedEvent, ...]
    claim: ClaimLease | None
    content: ContentReader
    version: int
    last_seq: int


@dataclass(frozen=True)
class ProjectedMessage:
    """从规范事件日志投影出的模型消息；system 由冻结声明/输入重建，不存副本。"""

    role: Literal["system", "user", "assistant", "tool"]
    message_id: str
    content_ref: ContentRef | None
    content: str | None = None
    is_model_reply: bool = False
    runtime_reference: bool = False
    kind: str | None = None
    tool_call_id: str | None = None
    native_call_id: str | None = None
    tool_calls: tuple[Mapping[str, JsonValue], ...] = ()
    source_event_id: str | None = None
    source_seq: int | None = None
    tool_state: str | None = None
    success: bool | None = None
    error_code: str = ""
    error_message: str = ""
    receipt_id: str | None = None
    compression_overlay: bool = False


@dataclass(frozen=True)
class PublicEvent:
    """公开事件投影项，游标为任务内不透明全序。"""

    cursor: str
    event_id: str
    type: str
    payload: Mapping[str, JsonValue] | None
    payload_ref: ContentRef | None
    parent_event_id: str | None
    message: str
    level: str
    agent: str
    time: str
    source_event_id: str
    source_seq: int


@dataclass(frozen=True)
class PublicEventPage:
    items: tuple[PublicEvent, ...]
    next_cursor: str | None
    has_more: bool


@dataclass(frozen=True)
class NodeRef:
    task_id: str
    node_id: str
    branch_id: str | None
    visit: int
    node_type: str
    role: str
    stage: str
    owner_scope: str
    target_url: str | None = None
    subject: Mapping[str, JsonValue] = field(default_factory=dict)
    inputs_ref: ContentRef | None = None
    source_refs: tuple[str, ...] = ()
    allowed_tools: tuple[str, ...] | None = None
    max_model_rounds: int | None = None


NodeContext = NodeRef


@dataclass(frozen=True)
class NodeOutcome:
    task_id: str
    node_id: str
    visit: int
    status: str
    reason_code: str = ""
    result_ref: ContentRef | None = None
    result_digest: str | None = None
    completion_ref: ContentRef | None = None
    open_items: tuple[str, ...] = ()
    obligation_ids: tuple[str, ...] = ()
    satisfied_obligation_ids: tuple[str, ...] = ()
    decision_id: str | None = None
    model_rounds: int = 0


@dataclass(frozen=True)
class NodeFrontierReport:
    """可恢复节点前沿（paused/limited）：重启不得重复尝试该节点当前 visit。"""

    node_id: str
    branch_id: str
    visit: int
    kind: str
    reason_code: str
    status: str = ""
    resume_policy: str = ""
    decision_id: str = ""
    frontier: str = ""


@dataclass(frozen=True)
class RecoveryReport:
    task_id: str
    snapshot_seq: int
    last_seq: int
    effect_unknown_calls: tuple[str, ...] = ()
    pending_unadmitted_calls: tuple[str, ...] = ()
    admitted_not_started_calls: tuple[str, ...] = ()
    completed_calls: tuple[str, ...] = ()
    open_obligation_ids: tuple[str, ...] = ()
    replayed_calls: tuple[str, ...] = ()
    recovered_event_seqs: tuple[int, ...] = ()
    node_frontiers: tuple[NodeFrontierReport, ...] = ()

    @property
    def paused_nodes(self) -> tuple[str, ...]:
        return tuple(item.node_id for item in self.node_frontiers if item.kind == "paused")

    @property
    def limited_nodes(self) -> tuple[str, ...]:
        return tuple(item.node_id for item in self.node_frontiers if item.kind == "limited")

