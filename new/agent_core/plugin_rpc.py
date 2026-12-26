"""按调用作用域隔离的宿主插件 RPC：Plugin/Mount/TaskServer/ClientProxy 与能力令牌。"""
from __future__ import annotations

import asyncio
import contextvars
import hmac
import inspect
import json
import os
import platform
import secrets
import shutil
import socket
import stat
import struct
import tempfile
import threading
import time
import uuid
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any, Protocol

from .component_state import component_call
from .container.types import CallScope, ClientChannel
from .contracts import (
    ContentRef, EventDraft, JsonValue, TaskView, WriteFence, canonical_json_bytes,
    content_ref_to_dict, digest_json, normalize_json,
)
from .errors import StaleClaimError
from .policy import Decision, PolicyResult, sanitize_error_message

_CURRENT_CALL_SCOPE: contextvars.ContextVar[Any] = contextvars.ContextVar("agent_core_call_scope", default=None)
_CURRENT_SCOPE_CHECKER: contextvars.ContextVar[Any] = contextvars.ContextVar("agent_core_scope_checker", default=None)
_CURRENT_TASK_STORE: contextvars.ContextVar[Any] = contextvars.ContextVar("agent_core_plugin_task_store", default=None)
_CURRENT_WRITE_FENCE: contextvars.ContextVar[Any] = contextvars.ContextVar("agent_core_plugin_write_fence", default=None)
_CURRENT_CLAIM_GENERATION: contextvars.ContextVar[Any] = contextvars.ContextVar("agent_core_plugin_claim_generation", default=None)


def current_call_scope() -> CallScope | None:
    """返回当前插件方法执行中经服务端校验的 CallScope；方法外为 None。"""
    return _CURRENT_CALL_SCOPE.get()


def current_task_store() -> Any | None:
    """返回当前插件方法执行中的 TaskStore（方法外为 None）。"""
    return _CURRENT_TASK_STORE.get()


def current_write_fence() -> WriteFence | None:
    """返回当前插件方法执行所绑定的 claim WriteFence（方法外为 None）。"""
    return _CURRENT_WRITE_FENCE.get()


def current_claim_generation() -> int | None:
    """返回当前插件方法执行绑定的 claim generation（方法外为 None）。"""
    return _CURRENT_CLAIM_GENERATION.get()


def read_peer_credentials(connection: socket.socket) -> tuple[int, int, int]:
    """从已连接 Unix 套接字读取真实 peer 凭据（Linux SO_PEERCRED）。"""
    try:
        raw = connection.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12)
        pid, uid, gid = struct.unpack("3i", raw)
        return int(pid), int(uid), int(gid)
    except (AttributeError, OSError, struct.error) as exc:
        raise PermissionError(f"无法读取连接方凭据：{exc}") from None


_LIFECYCLE = {"before_compress", "after_compress", "state_type", "export_state", "restore_state", "state_restore_policy"}


class Plugin:
    """插件基类：类名即插件名；公开方法由容器客户端按名调用。"""

    prompt: str | None = None
    docs: str | None = None
    version: str = "1"

    def __init_subclass__(cls, **kwargs: Any) -> None:
        super().__init_subclass__(**kwargs)
        exposed: list[str] = []
        for name in dir(cls):
            if name.startswith("_") or name in _LIFECYCLE:
                continue
            member = getattr(cls, name, None)
            if callable(member) and not isinstance(member, property):
                exposed.append(name)
        setattr(cls, "__agent_core_plugin_methods__", tuple(sorted(set(exposed))))

    @property
    def name(self) -> str:
        return type(self).__name__

    def before_compress(self, notice: Any) -> None:
        """固定压缩前回调（仅覆盖时使用；不作为插件数据 RPC 公开）。"""
        return None

    def after_compress(self, notice: Any) -> None:
        """固定压缩后回调（仅覆盖时使用；不作为插件数据 RPC 公开）。"""
        return None


class PluginRegistry:
    """登记可挂载插件类，按类名索引。"""

    def __init__(self) -> None:
        self._plugins: dict[str, type] = {}

    def register(self, plugin_cls: type) -> type:
        name = plugin_cls.__name__
        if name in self._plugins:
            raise ValueError(f"插件 {name!r} 已经登记过")
        self._plugins[name] = plugin_cls
        return plugin_cls

    def unregister(self, name: str) -> None:
        self._plugins.pop(name, None)

    def get(self, name: str) -> type:
        try:
            return self._plugins[name]
        except KeyError:
            raise KeyError(f"没有登记名为 {name!r} 的插件") from None

    def names(self) -> list[str]:
        return sorted(self._plugins)

    def is_registered(self, plugin_cls: type) -> bool:
        return self._plugins.get(plugin_cls.__name__) is plugin_cls

    def __contains__(self, name: str) -> bool:
        return name in self._plugins


def resolve_plugins(node_plugins: Iterable[type] | None, role_plugins: Iterable[type] | None) -> list[type]:
    merged: list[type] = []
    for group in (node_plugins, role_plugins):
        for plugin_cls in group or ():
            if plugin_cls not in merged:
                merged.append(plugin_cls)
    return merged


def diff_plugins(current: Iterable[type], target: Iterable[type]) -> tuple[list[type], list[type]]:
    current_list = list(current)
    target_list = list(target)
    return ([p for p in target_list if p not in current_list],
            [p for p in current_list if p not in target_list])


def missing_plugins(declared: Iterable[type], registered: Iterable[type]) -> list[type]:
    registered_list = list(registered)
    return [plugin_cls for plugin_cls in declared if plugin_cls not in registered_list]


@dataclass(frozen=True)
class _ScopeIdentity:
    """无容器句柄时的冻结 CallScope 身份视图（测试/独立宿主集成）。"""

    task_id: str
    call_id: str
    node_id: str
    branch_id: str
    visit: int


class CallerCheck:
    """旧任务常驻进程凭据检查（保留给 root 旧路径；新产品使用 ScopeCallerCheck）。"""

    def __init__(self, allowed_pids: set[int] | None = None, allowed_uid: int | None = None):
        self.allowed_pids = set(allowed_pids or ())
        self.allowed_uid = allowed_uid

    def allow_pid(self, pid: int) -> None:
        self.allowed_pids.add(int(pid))

    def is_allowed(self, pid: int, uid: int) -> bool:
        if self.allowed_pids and pid not in self.allowed_pids:
            return False
        if self.allowed_uid is not None and uid != self.allowed_uid:
            return False
        return True

    def check(self) -> tuple[int, int, int]:
        raise PermissionError("旧进程凭据检查不适用于按调用容器；请使用 ScopeCallerCheck")


class ScopeCallerCheck(CallerCheck):
    """按 CallScope 冻结值签发一次性能力令牌，并以 peer credentials 核验连接。"""

    def __init__(self, scope: CallScope | None = None, *, task_id: str | None = None,
                 call_id: str | None = None, node_id: str | None = None,
                 branch_id: str | None = None, visit: int | None = None,
                 claim_generation: int | None = None,
                 fence: WriteFence | None = None, expected_uid: int | None = None,
                 capability: str | None = None):
        if scope is None:
            if (task_id is None or call_id is None or node_id is None
                    or branch_id is None or visit is None):
                raise TypeError("ScopeCallerCheck 需要 CallScope 或 task_id/call_id/node_id/branch_id/visit")
            scope = _ScopeIdentity(task_id=task_id, call_id=call_id, node_id=node_id,
                                   branch_id=branch_id, visit=visit)
        if not isinstance(scope, CallScope) and not isinstance(scope, _ScopeIdentity):
            # 允许鸭子类型的冻结作用域对象，但字段必须完整且不可变。
            for _name in ("task_id", "call_id", "node_id", "branch_id", "visit"):
                if not hasattr(scope, _name):
                    raise TypeError(f"ScopeCallerCheck 需要冻结 CallScope，缺少字段 {_name}")
        if type(scope.task_id) is not str or not scope.task_id:
            raise ValueError("CallScope.task_id 必须是非空字符串")
        if type(scope.call_id) is not str or not scope.call_id:
            raise ValueError("CallScope.call_id 必须是非空字符串")
        if type(scope.node_id) is not str or not scope.node_id:
            raise ValueError("CallScope.node_id 必须是非空字符串")
        if type(scope.branch_id) is not str:
            raise ValueError("CallScope.branch_id 必须是字符串")
        if type(scope.visit) is not int or scope.visit < 0:
            raise ValueError("CallScope.visit 必须是非负整数")
        if claim_generation is not None and (type(claim_generation) is not int or claim_generation < 1):
            raise ValueError("claim_generation 必须是正整数")
        if fence is not None and not isinstance(fence, WriteFence):
            raise TypeError("fence 必须是 WriteFence")
        super().__init__(set(), expected_uid)
        self.scope = scope
        self.claim_generation = claim_generation if claim_generation is not None else (
            fence.generation if fence is not None else None)
        self.fence = fence
        self.expected_uid = os.geteuid() if expected_uid is None else int(expected_uid)
        self.allowed_uid = self.expected_uid
        self._token = capability if capability is not None else secrets.token_urlsafe(32)
        self.capability_id = "cap:" + secrets.token_hex(12)
        self._active = True
        self._lock = threading.Lock()
        self._sequence = 0

    @property
    def token(self) -> str:
        return self._token

    @property
    def active(self) -> bool:
        with self._lock:
            return self._active

    def next_sequence(self) -> int:
        with self._lock:
            if not self._active:
                raise PermissionError("调用作用域能力已失效")
            self._sequence += 1
            return self._sequence

    def revoke(self, reason: str = "revoked") -> None:
        with self._lock:
            self._active = False
            self._revoked_reason = reason

    def ensure_active(self) -> None:
        with self._lock:
            if not self._active:
                raise PermissionError("调用作用域能力已失效")

    def check_peer(self, credentials: tuple[int, int, int]) -> tuple[int, int, int]:
        try:
            pid, uid, gid = int(credentials[0]), int(credentials[1]), int(credentials[2])
        except Exception:
            self.revoke("peer_invalid")
            raise PermissionError("连接方凭据无效") from None
        if pid <= 0 or uid != self.expected_uid:
            self.revoke("peer_uid_mismatch")
            raise PermissionError("调用方不属于本执行作用域")
        return pid, uid, gid

    def verify(self, token: Any, credentials: tuple[int, int, int] | None = None) -> CallScope:
        with self._lock:
            if not self._active:
                raise PermissionError("调用作用域能力已失效")
            if not isinstance(token, str) or not hmac.compare_digest(token.encode("utf-8"), self._token.encode("utf-8")):
                self._active = False
                self._revoked_reason = "capability_mismatch"
                raise PermissionError("调用作用域能力校验失败")
        if credentials is not None:
            self.check_peer(credentials)
        return self.scope

    def binding(self) -> dict[str, Any]:
        return {
            "task_id": self.scope.task_id, "call_id": self.scope.call_id,
            "node_id": self.scope.node_id, "branch_id": self.scope.branch_id,
            "visit": self.scope.visit, "claim_generation": self.claim_generation,
            "capability_id": self.capability_id,
        }


@dataclass(frozen=True)
class PluginCallRequest:
    """传给宿主策略的单个插件调用请求（不得由客户端自报身份）。"""

    task_id: str
    branch_id: str
    node_id: str
    visit: int
    call_id: str
    outer_call_id: str
    claim_generation: int | None
    plugin: str
    plugin_version: str
    method: str
    arguments_digest: str
    capability_id: str
    purpose: str = "plugin_call"


@dataclass(frozen=True)
class _PluginCallPolicyResult:
    decision: Decision
    reason_code: str
    message: str
    policy_version: str


def _plugin_methods(plugin_type: type) -> tuple[str, ...]:
    names: list[str] = []
    for name, member in inspect.getmembers(plugin_type, inspect.isfunction):
        if name.startswith("_") or name in _LIFECYCLE:
            continue
        if getattr(member, "__agent_core_plugin__", False):
            continue
        names.append(name)
    return tuple(sorted(names))


def _json_result(value: Any) -> str:
    try:
        return json.dumps(value, ensure_ascii=False, allow_nan=False)
    except (TypeError, ValueError) as exc:
        raise TypeError(f"插件返回值必须可 JSON 序列化：{exc}") from None


class TaskServer:
    """每任务插件服务端：按名登记插件，包装作用域校验并记录 TaskStore 收据。"""

    def __init__(self, task_id: str, caller_check: Any | None = None, socket_dir: str | Path | None = None, *,
                 store: Any | None = None, policy: Any | None = None,
                 authorizer: Callable[[PluginCallRequest], Any] | None = None,
                 actor: Mapping[str, Any] | None = None, policy_timeout: float = 5.0,
                 socket_root: str | Path | None = None):
        if not isinstance(task_id, str) or not task_id:
            raise ValueError("TaskServer 需要非空 task_id")
        self.task_id = task_id
        self.caller_check = caller_check
        self.store = store
        self.policy = policy
        self.authorizer = authorizer
        self.actor: dict[str, Any] = dict(actor or {"kind": "plugin", "id": "task-server"})
        self.policy_timeout = float(policy_timeout)
        self.socket_dir = Path(socket_dir) if socket_dir is not None else None
        self.socket_root = Path(socket_root) if socket_root is not None else None
        self._plugins: dict[str, Any] = {}
        self._plugin_meta: dict[str, dict[str, Any]] = {}
        self._proxies: set[ClientProxy] = set()
        self._lock = threading.RLock()
        self._closed = False
        self._started = False
        self._loop: asyncio.AbstractEventLoop | None = None
        self._bg_loop: asyncio.AbstractEventLoop | None = None
        self._bg_thread: threading.Thread | None = None

    @property
    def closed(self) -> bool:
        return self._closed

    def start(self) -> None:
        if self._closed:
            raise RuntimeError("TaskServer 已关闭")
        if self._started:
            return
        try:
            self._loop = asyncio.get_running_loop()
        except RuntimeError:
            loop = asyncio.new_event_loop()
            thread = threading.Thread(target=loop.run_forever, daemon=True, name=f"agent-core-plugin-{self.task_id[:8]}")
            thread.start()
            self._bg_loop = loop
            self._bg_thread = thread
            self._loop = loop
        self._started = True

    def _ensure_loop(self) -> asyncio.AbstractEventLoop:
        if not self._started:
            self.start()
        assert self._loop is not None
        return self._loop

    def run_coro(self, coro: Any, *, timeout: float | None = None) -> Any:
        loop = self._ensure_loop()
        future = asyncio.run_coroutine_threadsafe(coro, loop)
        wait = None if timeout is None else max(1.0, float(timeout) + 5.0)
        try:
            return future.result(timeout=wait)
        except Exception:
            future.cancel()
            raise

    def register(self, plugin: Any, name: str | None = None) -> None:
        plugin_name = name or type(plugin).__name__
        if not isinstance(plugin_name, str) or not plugin_name:
            raise ValueError("插件名必须是非空字符串")
        with self._lock:
            if plugin_name in self._plugins:
                raise ValueError(f"插件 {plugin_name!r} 已经登记")
            if hasattr(plugin, "state_type") and any(
                meta["instance"] is plugin for meta in self._plugin_meta.values()
            ):
                raise ValueError(f"有状态插件 {plugin_name!r} 不能以多个名称登记同一实例")
            self._plugins[plugin_name] = self._guarded(plugin, plugin_name)
            self._plugin_meta[plugin_name] = {
                "instance": plugin,
                "plugin": plugin_name, "version": str(getattr(plugin, "version", "1")),
                "content_hash": digest_json({"plugin": plugin_name, "version": str(getattr(plugin, "version", "1"))}),
            }

    def unregister(self, name: str) -> None:
        with self._lock:
            self._plugins.pop(name, None)
            self._plugin_meta.pop(name, None)

    def registered(self) -> list[str]:
        with self._lock:
            return sorted(self._plugins)

    def get(self, name: str) -> Any:
        with self._lock:
            if name not in self._plugins:
                raise KeyError(f"插件 {name!r} 未在本任务登记")
            return self._plugins[name]

    def _guarded(self, plugin: Any, plugin_name: str) -> Any:
        methods = _plugin_methods(type(plugin))
        namespace: dict[str, Any] = {}
        server = self
        for attr in methods:
            method = getattr(plugin, attr)
            if not callable(method):
                continue

            if inspect.iscoroutinefunction(method):
                def guarded_async(*args: Any, _method: Callable[..., Any] = method, **kwargs: Any) -> Any:
                    checker = _CURRENT_SCOPE_CHECKER.get()
                    if checker is None:
                        raise PermissionError("插件调用缺少作用域能力校验")
                    checker.ensure_active()
                    if checker.scope.task_id != server.task_id:
                        raise PermissionError("插件调用任务作用域不匹配")
                    async def _run() -> Any:
                        tokens = (
                            _CURRENT_CALL_SCOPE.set(checker.scope),
                            _CURRENT_TASK_STORE.set(server.store),
                            _CURRENT_WRITE_FENCE.set(checker.fence),
                            _CURRENT_CLAIM_GENERATION.set(checker.claim_generation),
                        )
                        try:
                            return await _method(*args, **kwargs)
                        finally:
                            _CURRENT_CLAIM_GENERATION.reset(tokens[3])
                            _CURRENT_WRITE_FENCE.reset(tokens[2])
                            _CURRENT_TASK_STORE.reset(tokens[1])
                            _CURRENT_CALL_SCOPE.reset(tokens[0])
                    return _run()
                setattr(guarded_async, "__name__", attr)
                namespace[attr] = staticmethod(guarded_async)
            else:
                def guarded(*args: Any, _method: Callable[..., Any] = method, **kwargs: Any) -> Any:
                    checker = _CURRENT_SCOPE_CHECKER.get()
                    if checker is None:
                        raise PermissionError("插件调用缺少作用域能力校验")
                    checker.ensure_active()
                    if checker.scope.task_id != server.task_id:
                        raise PermissionError("插件调用任务作用域不匹配")
                    tokens = (
                        _CURRENT_CALL_SCOPE.set(checker.scope),
                        _CURRENT_TASK_STORE.set(server.store),
                        _CURRENT_WRITE_FENCE.set(checker.fence),
                        _CURRENT_CLAIM_GENERATION.set(checker.claim_generation),
                    )
                    try:
                        return _method(*args, **kwargs)
                    finally:
                        _CURRENT_CLAIM_GENERATION.reset(tokens[3])
                        _CURRENT_WRITE_FENCE.reset(tokens[2])
                        _CURRENT_TASK_STORE.reset(tokens[1])
                        _CURRENT_CALL_SCOPE.reset(tokens[0])
                setattr(guarded, "__name__", attr)
                namespace[attr] = staticmethod(guarded)
        return type(f"Guarded{type(plugin).__name__}", (), namespace)()

    async def _authorize(self, req: PluginCallRequest) -> _PluginCallPolicyResult:
        default_version = "agent-core/plugin-policy-v1"
        try:
            if self.authorizer is not None:
                raw = self.authorizer(req)
                if inspect.isawaitable(raw):
                    raw = await asyncio.wait_for(raw, timeout=self.policy_timeout)
            elif self.policy is not None:
                method = getattr(self.policy, "plugin_call", None)
                if not callable(method):
                    return _PluginCallPolicyResult(Decision.DENY, "policy_missing_hook",
                                                   "宿主策略缺少 plugin_call 钩子", default_version)
                raw = await asyncio.wait_for(method(req), timeout=self.policy_timeout)
            else:
                return _PluginCallPolicyResult(Decision.ALLOW, "capability_allowed", "", default_version)
        except (TimeoutError, asyncio.TimeoutError):
            return _PluginCallPolicyResult(Decision.DENY, "policy_timeout", "插件调用策略超时", default_version)
        except Exception as exc:
            return _PluginCallPolicyResult(Decision.DENY, "policy_error",
                                           sanitize_error_message(f"{type(exc).__name__}: {exc}"), default_version)
        if isinstance(raw, PolicyResult):
            return _PluginCallPolicyResult(
                raw.decision, raw.reason_code or ("allowed" if raw.decision is Decision.ALLOW else "denied"),
                raw.message, default_version,
            )
        if isinstance(raw, Decision):
            return _PluginCallPolicyResult(raw, "allowed" if raw is Decision.ALLOW else "denied", "", default_version)
        if type(raw) is bool:
            return _PluginCallPolicyResult(Decision.ALLOW if raw else Decision.DENY,
                                           "allowed" if raw else "denied", "", default_version)
        return _PluginCallPolicyResult(Decision.DENY, "invalid_policy_result",
                                       "插件调用策略返回非法结果", default_version)

    async def _invoke(self, plugin: str, method: str, args: Sequence[Any], kwargs: Mapping[str, Any],
                      checker: ScopeCallerCheck, *, timeout: float | None = None) -> Any:
        if self._closed:
            raise RuntimeError("TaskServer 已关闭")
        if not isinstance(checker, ScopeCallerCheck):
            raise PermissionError("插件调用需要 ScopeCallerCheck 作用域能力")
        checker.ensure_active()
        scope = checker.scope
        if scope.task_id != self.task_id:
            raise PermissionError("插件调用任务作用域不匹配")
        if plugin not in self._plugins:
            raise KeyError(f"插件 {plugin!r} 未在本任务登记")
        if method.startswith("_") or method in _LIFECYCLE:
            raise AttributeError(f"插件 {plugin!r} 没有公开方法 {method!r}")
        guarded = self._plugins[plugin]
        if not hasattr(guarded, method):
            raise AttributeError(f"插件 {plugin!r} 没有公开方法 {method!r}")
        normalized_args = normalize_json(list(args))
        normalized_kwargs = normalize_json(dict(kwargs))
        if not isinstance(normalized_args, list) or not isinstance(normalized_kwargs, dict):
            raise ValueError("插件调用参数必须是 JSON 值")
        arguments_digest = digest_json({"plugin": plugin, "method": method,
                                        "args": normalized_args, "kwargs": normalized_kwargs})
        meta = dict(self._plugin_meta.get(plugin) or {})
        sequence = checker.next_sequence()
        cap_suffix = checker.capability_id.split(":", 1)[-1][:8]
        plugin_call_id = f"{scope.call_id}:plugin:{cap_suffix}:{sequence}"
        admission_id = "padm:" + digest_json({
            "task_id": self.task_id, "call_id": plugin_call_id, "plugin": plugin,
            "method": method, "arguments_digest": arguments_digest,
            "claim_generation": checker.claim_generation,
        }).split(":", 1)[-1][:24]
        request = PluginCallRequest(
            task_id=scope.task_id, branch_id=scope.branch_id, node_id=scope.node_id,
            visit=scope.visit, call_id=plugin_call_id, outer_call_id=scope.call_id,
            claim_generation=checker.claim_generation, plugin=plugin,
            plugin_version=str(meta.get("version", "1")), method=method,
            arguments_digest=arguments_digest, capability_id=checker.capability_id,
        )
        policy_result: _PluginCallPolicyResult | None = None
        if self.store is not None:
            if checker.fence is None:
                raise PermissionError("插件调用缺少当前任务 claim 栅栏")
            fence = checker.fence
            if fence.kind != "claim" or fence.task_id != self.task_id:
                raise PermissionError("插件调用栅栏不属于本任务 claim")
            view = await self.store.load(self.task_id)
            terminal = any(event.type == "task.finished" for event in view.history)
            if terminal:
                raise PermissionError("任务已终态，拒绝插件调用")
            node_terminal = any(
                event.type == "node.finished"
                and event.payload.get("node_id") == scope.node_id
                and event.payload.get("visit") == scope.visit
                for event in view.history
            )
            if node_terminal:
                raise PermissionError("节点/visit 已终态，拒绝插件调用")
            claim = getattr(view, "claim", None)
            if claim is None:
                raise PermissionError("任务没有活跃 claim，拒绝插件调用")
            generation = checker.claim_generation if checker.claim_generation is not None else fence.generation
            if checker.claim_generation is None:
                checker.claim_generation = generation
                request = replace(request, claim_generation=generation)
            claim_generation_value = getattr(claim, "generation", None)
            if claim_generation_value is not None and int(claim_generation_value) != int(generation):
                raise PermissionError("任务领取代次已变化，拒绝插件调用")
            tx = await self.store.begin(self.task_id, fence)
            try:
                policy_result = await self._authorize(request)
                decision_id = "dec:" + uuid.uuid4().hex
                decision_payload: dict[str, JsonValue] = {
                    "decision_id": decision_id, "hook": "plugin_call",
                    "decision": policy_result.decision.value,
                    "reason_code": policy_result.reason_code or "denied",
                    "message": policy_result.message or None,
                    "subject_ref": plugin_call_id, "input_digest": arguments_digest,
                    "policy_version": policy_result.policy_version,
                    "obligation_ids": [], "claim_generation": generation,
                    "plugin": plugin, "method": method, "capability_id": checker.capability_id,
                }
                decision_event = EventDraft(
                    event_id=f"ev:policy.decision:{plugin_call_id}", type="policy.decision",
                    payload=decision_payload, actor=dict(self.actor),
                    branch_id=scope.branch_id, target_url=getattr(scope, "target_url", None),
                    refs=(plugin_call_id,),
                )
                if policy_result.decision is Decision.ALLOW:
                    admitted_payload: dict[str, JsonValue] = {
                        "call_id": plugin_call_id, "task_id": self.task_id,
                        "node_id": scope.node_id, "branch_id": scope.branch_id,
                        "visit": scope.visit, "claim_generation": generation,
                        "plugin": plugin, "plugin_version": request.plugin_version,
                        "method": method, "arguments_digest": arguments_digest,
                        "policy_decision_id": decision_id, "admission_id": admission_id,
                        "capability_id": checker.capability_id, "outer_call_id": scope.call_id,
                    }
                    admitted_event = EventDraft(
                        event_id=f"ev:plugin.call.admitted:{plugin_call_id}", type="plugin.call.admitted",
                        payload=admitted_payload, actor=dict(self.actor),
                        branch_id=scope.branch_id, target_url=getattr(scope, "target_url", None),
                    )
                    await tx.append([decision_event, admitted_event])
                else:
                    denied_payload: dict[str, JsonValue] = {
                        "call_id": plugin_call_id, "task_id": self.task_id,
                        "node_id": scope.node_id, "branch_id": scope.branch_id,
                        "visit": scope.visit, "claim_generation": generation,
                        "plugin": plugin, "plugin_version": request.plugin_version,
                        "method": method, "receipt_id": f"receipt:{plugin_call_id}",
                        "state": "denied", "success": False, "result_ref": None,
                        "result_digest": None, "error_code": policy_result.reason_code or "denied",
                        "error_message": policy_result.message or policy_result.reason_code or "denied",
                        "duration_ms": None, "capability_id": checker.capability_id,
                    }
                    denied_event = EventDraft(
                        event_id=f"ev:plugin.call.result:{plugin_call_id}", type="plugin.call.result",
                        payload=denied_payload, actor=dict(self.actor),
                        branch_id=scope.branch_id, target_url=getattr(scope, "target_url", None),
                    )
                    await tx.append([decision_event, denied_event])
                await tx.commit()
            except BaseException:
                rollback = getattr(tx, "rollback", None)
                if callable(rollback):
                    await rollback()
                raise
            if policy_result.decision is not Decision.ALLOW:
                message = policy_result.message or policy_result.reason_code or "plugin_denied"
                raise PermissionError(message)
        else:
            policy_result = await self._authorize(request)
            if policy_result.decision is not Decision.ALLOW:
                raise PermissionError(policy_result.message or policy_result.reason_code or "plugin_denied")
        started = time.monotonic()
        checker_token = _CURRENT_SCOPE_CHECKER.set(checker)
        try:
            async with component_call(self.store, checker.fence, "plugin", plugin, meta["instance"]):
                method_obj = getattr(guarded, method)
                raw_result = method_obj(*normalized_args, **normalized_kwargs)
                if inspect.isawaitable(raw_result):
                    raw_result = await raw_result
                _json_result(raw_result)
            result_value = raw_result
            caught: Exception | None = None
        except Exception as exc:
            result_value = None
            caught = exc
        finally:
            _CURRENT_SCOPE_CHECKER.reset(checker_token)
        duration_ms = (time.monotonic() - started) * 1000.0
        if self.store is not None:
            fence = checker.fence
            assert fence is not None
            result_payload: dict[str, JsonValue] = {
                "call_id": plugin_call_id, "task_id": self.task_id,
                "node_id": scope.node_id, "branch_id": scope.branch_id,
                "visit": scope.visit, "claim_generation": request.claim_generation,
                "plugin": plugin, "plugin_version": request.plugin_version,
                "method": method, "receipt_id": f"receipt:{plugin_call_id}",
                "capability_id": checker.capability_id,
                "duration_ms": round(duration_ms, 3),
            }
            if caught is None:
                result_json = _json_result(result_value)
                result_bytes = result_json.encode("utf-8")
                result_ref = await self.store.put_content(
                    result_bytes, encoding="utf-8", media_type="application/json",
                )
                result_payload.update({
                    "state": "completed", "success": True,
                    "result_ref": content_ref_to_dict(result_ref),
                    "result_digest": result_ref.digest,
                    "error_code": None, "error_message": None,
                })
            else:
                result_payload.update({
                    "state": "failed", "success": False,
                    "result_ref": None, "result_digest": None,
                    "error_code": type(caught).__name__,
                    "error_message": sanitize_error_message(str(caught), limit=1000),
                })
            try:
                tx_result = await self.store.begin(self.task_id, fence)
                try:
                    await tx_result.append([EventDraft(
                        event_id=f"ev:plugin.call.result:{plugin_call_id}",
                        type="plugin.call.result", payload=result_payload,
                        actor=dict(self.actor), branch_id=scope.branch_id,
                        target_url=getattr(scope, "target_url", None),
                    )])
                    await tx_result.commit()
                except BaseException:
                    rollback = getattr(tx_result, "rollback", None)
                    if callable(rollback):
                        await rollback()
                    raise
            except StaleClaimError:
                raise PermissionError("插件调用结果提交时任务领取代次已变化") from None
        if caught is not None:
            raise caught
        return result_value

    async def invoke(self, plugin: str, method: str, /, args: Sequence[Any] = (),
                     kwargs: Mapping[str, Any] | None = None, *, checker: ScopeCallerCheck,
                     timeout: float | None = None) -> Any:
        return await self._invoke(plugin, method, args, kwargs or {}, checker, timeout=timeout)

    async def dispatch(self, plugin: str, method: str, /, args: Sequence[Any] = (),
                       kwargs: Mapping[str, Any] | None = None, *, checker: ScopeCallerCheck,
                       timeout: float | None = None) -> Any:
        return await self.invoke(plugin, method, args, kwargs, checker=checker, timeout=timeout)

    async def open_channel(self, scope: CallScope | None = None, *, claim_generation: int | None = None,
                           fence: WriteFence | None = None, expected_uid: int | None = None,
                           socket_root: str | Path | None = None) -> "ClientProxy":
        if scope is None:
            if not isinstance(self.caller_check, ScopeCallerCheck):
                raise ValueError("缺少 CallScope：请传入 scope 或构造带 ScopeCallerCheck 的 TaskServer")
            scope = self.caller_check.scope
            if claim_generation is None:
                claim_generation = self.caller_check.claim_generation
            if fence is None:
                fence = self.caller_check.fence
        self.start()
        proxy = ClientProxy(self, scope, claim_generation=claim_generation, fence=fence,
                            expected_uid=expected_uid, socket_root=socket_root)
        proxy.start()
        with self._lock:
            self._proxies.add(proxy)
        return proxy

    def _forget_proxy(self, proxy: "ClientProxy") -> None:
        with self._lock:
            self._proxies.discard(proxy)

    def revoke_all(self) -> None:
        """撤销并关闭本任务全部活动按调用通道（失租/释放时调用；不卸载插件登记）。"""
        with self._lock:
            proxies = list(self._proxies)
            self._proxies.clear()
        for proxy in proxies:
            try:
                proxy.close()
            except Exception:
                pass

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._started = False
        with self._lock:
            proxies = list(self._proxies)
            self._proxies.clear()
        for proxy in proxies:
            try:
                proxy.close()
            except Exception:
                pass
        with self._lock:
            self._plugins.clear()
            self._plugin_meta.clear()
        if self._bg_loop is not None:
            self._bg_loop.call_soon_threadsafe(self._bg_loop.stop)
            if self._bg_thread is not None:
                self._bg_thread.join(timeout=2.0)
            self._bg_loop.close()
            self._bg_loop = None
            self._bg_thread = None
        self._loop = None

    async def aclose(self) -> None:
        self.close()


class ClientProxy:
    """一次调用的宿主侧代理 socket：校验 peer+capability 后转发到 TaskServer。"""

    def __init__(self, server: TaskServer, scope: CallScope, *, claim_generation: int | None = None,
                 fence: WriteFence | None = None, expected_uid: int | None = None,
                 socket_root: str | Path | None = None):
        if not isinstance(server, TaskServer):
            raise TypeError("ClientProxy 需要 TaskServer")
        self.server = server
        self.scope = scope
        self.caller_check = ScopeCallerCheck(
            scope, claim_generation=claim_generation, fence=fence, expected_uid=expected_uid,
        )
        root = Path(socket_root) if socket_root is not None else Path(tempfile.gettempdir())
        try:
            if not root.exists():
                root.mkdir(parents=True, mode=0o700, exist_ok=True)
            self.directory = Path(tempfile.mkdtemp(prefix="ac-rpc-", dir=str(root)))
            os.chmod(self.directory, 0o700)
        except OSError as exc:
            raise PermissionError(f"无法创建私有插件 socket 目录：{exc}") from None
        stat_info = os.lstat(self.directory)
        if stat.S_IMODE(stat_info.st_mode) & 0o077 or stat_info.st_uid != os.geteuid():
            shutil.rmtree(self.directory, ignore_errors=True)
            raise PermissionError("插件 socket 目录必须 0700 且属于运行用户")
        self.socket_path = self.directory / "client.sock"
        self.container_channel = ClientChannel(source_dir=self.directory, socket_name="client.sock")
        self._server_socket: socket.socket | None = None
        self._accept_thread: threading.Thread | None = None
        self._connections: set[socket.socket] = set()
        self._closed = False
        self._closing = False
        self._lock = threading.RLock()

    @property
    def source_dir(self) -> Path:
        return self.directory

    @property
    def container_socket(self) -> str:
        return self.container_channel.container_socket

    @property
    def container_dir(self) -> str:
        return self.container_channel.container_dir

    @property
    def token(self) -> str:
        return self.caller_check.token

    @property
    def capability(self) -> str:
        return self.caller_check.token

    @property
    def capability_id(self) -> str:
        return self.caller_check.capability_id

    def start(self) -> None:
        with self._lock:
            if self._closed:
                raise RuntimeError("ClientProxy 已关闭")
            if self._server_socket is not None:
                return
            listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            try:
                listener.bind(str(self.socket_path))
                os.chmod(self.socket_path, 0o600)
                listener.listen(64)
                listener.settimeout(0.2)
            except OSError as exc:
                listener.close()
                shutil.rmtree(self.directory, ignore_errors=True)
                raise RuntimeError(f"无法创建插件代理 socket：{exc}") from None
            self._server_socket = listener
            self._accept_thread = threading.Thread(
                target=self._accept_loop, daemon=True, name=f"agent-core-proxy-{self.scope.call_id[-12:]}",
            )
            self._accept_thread.start()

    def _accept_loop(self) -> None:
        while True:
            with self._lock:
                if self._closed or self._server_socket is None:
                    return
                listener = self._server_socket
            try:
                connection, _ = listener.accept()
            except socket.timeout:
                continue
            except OSError:
                return
            with self._lock:
                if self._closed:
                    connection.close()
                    return
                self._connections.add(connection)
            threading.Thread(target=self._handle_connection, args=(connection,), daemon=True).start()

    @staticmethod
    def _recv_line(connection: socket.socket, limit: int = 4_000_000) -> bytes:
        chunks: list[bytes] = []
        total = 0
        while True:
            chunk = connection.recv(65536)
            if not chunk:
                break
            chunks.append(chunk)
            total += len(chunk)
            if total > limit:
                raise ValueError("插件调用请求超过大小上限")
            if b"\n" in chunk:
                break
        return b"".join(chunks)

    @staticmethod
    def _send_response(connection: socket.socket, payload: dict[str, Any]) -> None:
        try:
            encoded = json.dumps(payload, ensure_ascii=False, allow_nan=False).encode("utf-8")
            connection.sendall(encoded + b"\n")
        except Exception:
            pass

    def _handle_connection(self, connection: socket.socket) -> None:
        validated = False
        try:
            try:
                peer = read_peer_credentials(connection)
                self.caller_check.check_peer(peer)
            except PermissionError as exc:
                self.caller_check.revoke("peer_rejected")
                self._send_response(connection, {"ok": False, "error_type": "PermissionError", "error": str(exc)})
                return
            try:
                raw = self._recv_line(connection)
                if not raw.strip():
                    raise ValueError("空请求帧")
                request = json.loads(raw.decode("utf-8").strip())
                if not isinstance(request, dict):
                    raise ValueError("请求必须是 JSON 对象")
                capability = request.get("capability", request.get("token",
                                                                   request.get("AGENT_CALL_CAPABILITY")))
                self.caller_check.verify(capability, peer)
                scope = self.caller_check.scope
                for key, expected in (
                    ("task_id", scope.task_id), ("node_id", scope.node_id),
                    ("branch_id", scope.branch_id), ("visit", scope.visit), ("call_id", scope.call_id),
                    ("claim_generation", self.caller_check.claim_generation),
                ):
                    if key in request and request[key] != expected:
                        raise PermissionError("客户端自报作用域与能力令牌不一致")
                plugin = request.get("plugin")
                method = request.get("method")
                args = request.get("args", [])
                kwargs = request.get("kwargs", {})
                timeout = request.get("timeout")
                if not isinstance(plugin, str) or not plugin or not isinstance(method, str) or not method:
                    raise ValueError("插件调用需要 plugin 与 method")
                if not isinstance(args, list) or not isinstance(kwargs, dict):
                    raise ValueError("插件调用 args 必须是列表、kwargs 必须是对象")
                if timeout is not None and (isinstance(timeout, bool) or not isinstance(timeout, (int, float))
                                            or timeout <= 0):
                    raise ValueError("插件调用 timeout 非法")
                validated = True
                result = self.server.run_coro(
                    self.server.invoke(plugin, method, args, kwargs, checker=self.caller_check, timeout=timeout),
                    timeout=float(timeout) if timeout is not None else None,
                )
                response = {"ok": True, "result": result}
                # 确保返回值是 JSON 可序列化的（server 已校验一次）。
                encoded = json.dumps(response, ensure_ascii=False, allow_nan=False)
                try:
                    connection.sendall(encoded.encode("utf-8") + b"\n")
                except OSError:
                    self.caller_check.revoke("connection_lost")
                return
            except PermissionError as exc:
                self.caller_check.revoke("capability_rejected")
                self._send_response(connection, {"ok": False, "error_type": "PermissionError", "error": str(exc)})
            except Exception as exc:
                if not validated or isinstance(exc, (ConnectionError, BrokenPipeError, OSError)):
                    self.caller_check.revoke("protocol_failed")
                self._send_response(connection, {
                    "ok": False, "error_type": type(exc).__name__,
                    "error": sanitize_error_message(str(exc), limit=1000),
                })
        finally:
            try:
                connection.close()
            except OSError:
                pass
            with self._lock:
                self._connections.discard(connection)

    def close(self) -> None:
        with self._lock:
            if self._closed or self._closing:
                return
            self._closing = True
        self.caller_check.revoke("channel_closed")
        listener = self._server_socket
        self._server_socket = None
        if listener is not None:
            try:
                listener.close()
            except OSError:
                pass
        accept_thread = self._accept_thread
        self._accept_thread = None
        if accept_thread is not None and accept_thread is not threading.current_thread():
            accept_thread.join(timeout=2.0)
        with self._lock:
            connections = list(self._connections)
            self._connections.clear()
        for connection in connections:
            try:
                connection.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                connection.close()
            except OSError:
                pass
        try:
            if self.socket_path.exists():
                self.socket_path.unlink()
        except OSError:
            pass
        shutil.rmtree(self.directory, ignore_errors=True)
        self.server._forget_proxy(self)
        with self._lock:
            self._closing = False
            self._closed = True

    async def aclose(self) -> None:
        self.close()


class Mount:
    """任务插件挂载簿记：按 node.plugins/role.plugins 补挂，任务结束统一卸载。"""

    def __init__(self, server: TaskServer, registry: PluginRegistry, *, bus: Any = None,
                 task_id: str | None = None, store: Any = None, fence: WriteFence | None = None):
        self.server = server
        self.registry = registry
        self.bus = bus
        self.task_id = task_id
        self.store = store
        self.fence = fence
        self.mounted: list[type] = []
        self.prompt: str = ""
        self._instances: dict[str, Any] = {}
        self._handlers: list[Any] = []
        self._node_handlers: dict[Any, list[Any]] = {}

    def apply(self, node: Any, role: Any = None) -> list[type]:
        declared = resolve_plugins(getattr(node, "plugins", None), getattr(role, "plugins", None))
        for plugin_cls in declared:
            if not self.registry.is_registered(plugin_cls):
                raise ValueError(f"插件 {plugin_cls.__name__!r} 没有登记")
            if plugin_cls in self.mounted:
                continue
            instance = plugin_cls()
            self.server.register(instance, plugin_cls.__name__)
            self.mounted.append(plugin_cls)
            self._instances[plugin_cls.__name__] = instance
        node_prompt = str(getattr(node, "prompt", "") or "")
        role_prompt = getattr(role, "prompt", None) if role is not None else None
        self.prompt = self.build_prompt(node_prompt, role_prompt)
        return list(self.mounted)

    def build_prompt(self, node_prompt: str, role_prompt: str | None) -> str:
        if role_prompt and node_prompt:
            return f"{node_prompt}\n\n{role_prompt}"
        return role_prompt or node_prompt

    def plugin_prompt(self) -> str:
        prompts = [str(getattr(plugin_cls, "prompt", "") or "") for plugin_cls in self.mounted]
        return "\n\n".join(prompt for prompt in prompts if prompt)

    def plugin_docs(self) -> str:
        blocks: list[str] = []
        for plugin_cls in self.mounted:
            docs = str(getattr(plugin_cls, "docs", "") or "")
            if docs:
                blocks.append(f"[{plugin_cls.__name__}]\n{docs}")
        return "\n\n".join(blocks)

    async def record_mounted_events(self, fence: WriteFence | None = None) -> None:
        if self.store is None or self.task_id is None:
            return
        active_fence = fence if fence is not None else self.fence
        if active_fence is None:
            return
        view = await self.store.load(self.task_id)
        existing = {
            str(event.payload.get("plugin")) for event in view.history
            if event.type == "plugin.mounted"
        }
        drafts: list[EventDraft] = []
        for plugin_cls in self.mounted:
            name = plugin_cls.__name__
            if name in existing:
                continue
            version = str(getattr(plugin_cls, "version", "1"))
            drafts.append(EventDraft(
                event_id=f"ev:plugin.mounted:{self.task_id}:{name}", type="plugin.mounted",
                payload={"plugin": name, "version": version,
                         "content_hash": digest_json({"plugin": name, "version": version}),
                         "task_id": self.task_id},
                actor={"kind": "plugin", "id": name},
            ))
        if not drafts:
            return
        tx = await self.store.begin(self.task_id, active_fence)
        try:
            await tx.append(drafts)
            await tx.commit()
        except BaseException:
            rollback = getattr(tx, "rollback", None)
            if callable(rollback):
                await rollback()
            raise

    def unmount_all(self) -> None:
        for plugin_cls in list(self.mounted):
            try:
                self.server.unregister(plugin_cls.__name__)
            except Exception:
                pass
        self.mounted = []
        self._instances = {}
        self._handlers = []
        self._node_handlers = {}
        self.prompt = ""

    async def unmount_all_async(self, fence: WriteFence | None = None, reason: str = "task_closed") -> None:
        mounted = list(self.mounted)
        self.unmount_all()
        if self.store is None or self.task_id is None:
            return
        active_fence = fence if fence is not None else self.fence
        if active_fence is None or not mounted:
            return
        drafts: list[EventDraft] = []
        for plugin_cls in mounted:
            name = plugin_cls.__name__
            version = str(getattr(plugin_cls, "version", "1"))
            drafts.append(EventDraft(
                event_id=f"ev:plugin.unmounted:{self.task_id}:{name}", type="plugin.unmounted",
                payload={"plugin": name, "version": version, "reason": reason},
                actor={"kind": "plugin", "id": name},
            ))
        try:
            tx = await self.store.begin(self.task_id, active_fence)
        except Exception:
            return
        try:
            await tx.append(drafts)
            await tx.commit()
        except BaseException:
            rollback = getattr(tx, "rollback", None)
            if callable(rollback):
                await rollback()
            raise


async def recover_plugin_calls(store: Any, task_id: str, fence: WriteFence) -> int:
    """恢复：为已准入但无终态结果的插件调用写入明确的未知失败收据，不重放调用。"""
    view = await store.load(task_id)
    admitted: dict[str, Mapping[str, Any]] = {}
    result_ids: set[str] = set()
    for event in view.history:
        if event.type == "plugin.call.admitted":
            call_id = str(event.payload.get("call_id") or "")
            if call_id:
                admitted[call_id] = event.payload
        elif event.type == "plugin.call.result":
            call_id = str(event.payload.get("call_id") or "")
            if call_id:
                result_ids.add(call_id)
    pending = [(call_id, payload) for call_id, payload in admitted.items() if call_id not in result_ids]
    if not pending:
        return 0
    drafts: list[EventDraft] = []
    for call_id, payload in pending:
        drafts.append(EventDraft(
            event_id=f"ev:plugin.call.result:{call_id}", type="plugin.call.result",
            payload={
                "call_id": call_id, "task_id": str(payload.get("task_id") or task_id),
                "node_id": str(payload.get("node_id") or ""),
                "branch_id": str(payload.get("branch_id") or ""),
                "visit": int(payload.get("visit") or 0),
                "claim_generation": payload.get("claim_generation"),
                "plugin": str(payload.get("plugin") or ""),
                "plugin_version": str(payload.get("plugin_version") or "1"),
                "method": str(payload.get("method") or ""),
                "receipt_id": f"receipt:{call_id}",
                "state": "failed", "success": False, "result_ref": None,
                "result_digest": None, "error_code": "plugin_call_outcome_unknown",
                "error_message": "进程恢复时插件调用已准入但无终态结果，不重放原调用",
                "duration_ms": None, "capability_id": str(payload.get("capability_id") or ""),
            },
            actor={"kind": "runtime", "id": "agent-core-recovery"},
        ))
    tx = await store.begin(task_id, fence)
    try:
        await tx.append(drafts)
        await tx.commit()
    except BaseException:
        rollback = getattr(tx, "rollback", None)
        if callable(rollback):
            await rollback()
        raise
    return len(pending)


# 宿主侧轻量客户端句柄（容器内兼容实现在 _incontainer 覆盖层；同一协议/API）。
class ClientProxyHandle:
    def __init__(self, socket_path: str | os.PathLike[str]):
        self.socket_path = os.fspath(socket_path)

    def call(self, plugin: str, method: str, /, *args: Any, **kwargs: Any) -> Any:
        """插件/方法分发参数仅位置；业务 kwargs（含 method/plugin/timeout）原样透传。"""
        payload = {
            "plugin": plugin, "method": method, "args": list(args), "kwargs": kwargs,
            "capability": os.environ.get("AGENT_CALL_CAPABILITY", ""),
        }
        connection = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        connection.settimeout(35.0)
        try:
            connection.connect(self.socket_path)
            connection.sendall((json.dumps(payload, ensure_ascii=False, default=str) + "\n").encode("utf-8"))
            raw = self._recv_line(connection)
        finally:
            connection.close()
        if not raw.strip():
            raise RuntimeError("客户端代理没有返回结果")
        response = json.loads(raw.decode("utf-8").strip())
        if not isinstance(response, dict):
            raise RuntimeError("客户端代理返回格式错误")
        if not response.get("ok"):
            error_type = str(response.get("error_type") or "RuntimeError")
            message = str(response.get("error") or "客户端代理出错")
            cls = {
                "PermissionError": PermissionError, "ValueError": ValueError, "TypeError": TypeError,
                "RuntimeError": RuntimeError, "KeyError": KeyError, "AttributeError": AttributeError,
                "TimeoutError": TimeoutError, "OSError": OSError,
            }.get(error_type, RuntimeError)
            try:
                raise cls(message)
            except TypeError:
                raise RuntimeError(message) from None
        return response.get("result")

    @staticmethod
    def _recv_line(connection: socket.socket, limit: int = 4_000_000) -> bytes:
        chunks: list[bytes] = []
        total = 0
        while True:
            chunk = connection.recv(65536)
            if not chunk:
                break
            chunks.append(chunk)
            total += len(chunk)
            if total > limit:
                raise RuntimeError("客户端代理响应超过上限")
            if b"\n" in chunk:
                break
        return b"".join(chunks)

    def plugin(self, name: str) -> Any:
        return _PluginHandle(self, name)


class _PluginHandle:
    def __init__(self, handle: ClientProxyHandle, name: str):
        self._handle = handle
        self._name = name

    def __getattr__(self, method: str) -> Any:
        def call(*args: Any, **kwargs: Any) -> Any:
            # timeout 也是业务方法可自然使用的形参名：客户端包装层不占用它，全部 kwargs 透传。
            return self._handle.call(self._name, method, *args, **kwargs)
        return call


def get_client() -> ClientProxyHandle:
    location = os.environ.get("AGENT_CLIENT_SOCKET")
    if not location:
        raise RuntimeError("客户端代理没有运行")
    return ClientProxyHandle(location)


__all__ = [
    "CallerCheck", "ClientProxy", "ClientProxyHandle", "Mount", "Plugin", "PluginCallRequest",
    "PluginRegistry", "ScopeCallerCheck", "TaskServer", "current_call_scope",
    "current_claim_generation", "current_task_store", "current_write_fence", "diff_plugins",
    "get_client", "missing_plugins", "read_peer_credentials", "recover_plugin_calls", "resolve_plugins",
]
