"""组件自定义状态：按当前声明转换数据，只在任务快照时写入内容存储。"""
from __future__ import annotations

import inspect
import json
import math
import warnings
import weakref
from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager
from dataclasses import MISSING, dataclass, fields, is_dataclass
from types import UnionType
from typing import Any, Literal, Union, get_args, get_origin, get_type_hints

from .contracts import (
    ContentRef, JsonValue, TaskView, WriteFence, canonical_json_bytes, content_ref_from_dict,
    content_ref_to_dict, digest_bytes,
)
from .errors import ComponentStateError, StaleClaimError

type Identity = tuple[str, str]


class LiveComponents(dict[Identity, Any]):
    """同一租约共享的活实例和执行边界；检查与占用之间不让出事件循环。"""

    def __init__(self) -> None:
        super().__init__()
        self.active: set[Identity] = set()
        self.saving = False
        self.failed: dict[int, Any] = {}


@dataclass(frozen=True)
class _Frozen:
    data: JsonValue


@dataclass
class _Binding:
    instance: weakref.ReferenceType[Any]
    initial: JsonValue
    owner: weakref.ReferenceType[LiveComponents] | None = None
    key: Identity | None = None
    busy: bool = False
    failed: bool = False


_bindings: dict[int, _Binding] = {}


def _reserve(component: Any, path: str, live: LiveComponents, identity: Identity) -> _Binding | None:
    # 按对象身份而非相等性跟踪；弱引用不延长组件或原租约的生命周期。
    uid = id(component)
    binding = _bindings.get(uid)
    if binding is None:
        try:
            ref = weakref.ref(component, lambda _: _bindings.pop(uid, None))
        except TypeError:
            raise ComponentStateError(f"{path}: 有状态组件须支持弱引用") from None
        if identity[0] == "plugin":
            # 首次读取前即绑定，不要求插件在首次业务前能导出状态。
            _bindings[uid] = _Binding(ref, None, weakref.ref(live), identity)
            return None
        binding = _bindings[uid] = _Binding(ref, _export(component, path))
    if identity[0] == "plugin" or (binding.key and binding.key[0] == "plugin"):
        if binding.key != identity or binding.owner is None or binding.owner() is not live:
            raise ComponentStateError(f"{path}: 插件实例已绑定其他任务、租约或名称，请使用新实例")
        return None
    if binding.failed:
        raise ComponentStateError(f"{path}: 初始状态不可还原，请更换实例")
    if binding.busy:
        raise ComponentStateError(f"{path}: 实例正在执行")
    owner = binding.owner() if binding.owner else None
    key = binding.key
    if owner is not None and key is not None and owner.get(key) is component:
        if owner.saving or key in owner.active:
            raise ComponentStateError(f"{path}: 原节点正在保存或执行")
        owner[key] = _Frozen(_export(component, ":".join(key)))
    binding.busy = True
    return binding


def state_index(snapshot_state: Mapping[str, JsonValue]) -> dict[Identity, ContentRef]:
    """校验整个索引；只在首次使用单个组件时读取其内容。"""
    if "component_states" not in snapshot_state:
        return {}
    raw = snapshot_state["component_states"]
    if (not isinstance(raw, dict) or set(raw) != {"version", "items"}
            or type(raw["version"]) is not int or raw["version"] != 1 or not isinstance(raw["items"], list)):
        raise ComponentStateError("组件状态索引版本或结构错误")
    result: dict[Identity, ContentRef] = {}
    for item in raw["items"]:
        if not isinstance(item, dict) or set(item) != {"kind", "key", "state_ref"}:
            raise ComponentStateError("组件状态索引条目错误")
        kind, key = item["kind"], item["key"]
        if not isinstance(kind, str) or not kind or not isinstance(key, str) or not key:
            raise ComponentStateError("组件状态标识错误")
        if (kind, key) in result:
            raise ComponentStateError("组件状态标识重复")
        try:
            result[kind, key] = content_ref_from_dict(item["state_ref"])
        except ValueError:
            raise ComponentStateError(f"{kind}:{key} 状态引用错误") from None
    return result


def _required_type(schema: Any) -> Any:
    args = get_args(schema)
    if get_origin(schema) in (UnionType, Union) and len(args) == 2 and type(None) in args:
        return next(arg for arg in args if arg is not type(None))
    return schema


def _check_schema(schema: Any, path: str, seen: set[type]) -> None:
    """独立校验声明，不能因为当前字段为空而放过不支持的类型。"""
    schema = _required_type(schema)
    if schema in (str, bool, int, float):
        return
    origin, args = get_origin(schema), get_args(schema)
    if origin is list and len(args) == 1:
        return _check_schema(args[0], path, seen)
    if origin is dict and len(args) == 2 and args[0] is str:
        return _check_schema(args[1], path, seen)
    if not isinstance(schema, type) or not is_dataclass(schema):
        raise ComponentStateError(f"{path}: 不支持的字段声明")
    if schema in seen:
        return
    seen.add(schema)
    try:
        hints = get_type_hints(schema)
    except Exception:
        raise ComponentStateError(f"{path}: 无法解析字段声明") from None
    for field in fields(schema):
        _check_schema(hints[field.name], path + "." + field.name, seen)


class _FieldError(ComponentStateError):
    """仅框架生成的字段路径可原样传递。"""


def _construct(schema: Any, data: dict[str, Any], path: str) -> Any:
    arguments = {f.name: data[f.name] for f in fields(schema) if f.init and f.name in data}
    try:
        state = schema(**arguments)
    except Exception:
        names = arguments.keys() or (f.name for f in fields(schema))
        paths = ", ".join(f"{path}.{name}" for name in names) or path
        raise _FieldError(f"{paths}: 无法按声明构造状态") from None
    for f in fields(schema):
        if not f.init and f.name in data:
            try:
                setattr(state, f.name, data[f.name])
            except Exception:
                raise _FieldError(f"{path}.{f.name}: 无法还原非构造字段") from None
    return state


def _convert(schema: Any, value: Any, path: str, *, reading: bool, active: set[int]) -> Any:
    """同一套字段规则用于导出与恢复，不从存档查找类。"""
    required = _required_type(schema)
    if required is not schema and value is None:
        return None
    schema = required
    origin, args = get_origin(schema), get_args(schema)
    if schema in (str, bool, int, float):
        if type(value) is not schema or (type(value) is float and not math.isfinite(value)):
            raise _FieldError(f"{path}: 需要 {schema.__name__} 且数值必须有限")
        return value
    if id(value) in active:
        raise _FieldError(f"{path}: 状态循环引用")
    active.add(id(value))

    def child(annotation: Any, item: Any, suffix: str) -> Any:
        return _convert(annotation, item, path + suffix, reading=reading, active=active)

    try:
        if origin is list and len(args) == 1 and type(value) is list:
            return [child(args[0], item, f"[{i}]") for i, item in enumerate(value)]
        if origin is dict and len(args) == 2 and args[0] is str and type(value) is dict:
            if any(type(k) is not str for k in value):
                raise _FieldError(f"{path}: 字典键必须为字符串")
            return {k: child(args[1], v, f"[{i}]") for i, (k, v) in enumerate(value.items())}
        if not (isinstance(schema, type) and is_dataclass(schema) and type(value) is (dict if reading else schema)):
            raise _FieldError(f"{path}: 不支持的状态声明或值类型不符")
        stored = value if isinstance(value, dict) else {}
        hints = get_type_hints(schema)
        data = {}
        for field in fields(schema):
            name = field.name
            if reading and name not in stored:
                if field.default is MISSING and field.default_factory is MISSING:
                    raise _FieldError(f"{path}.{name}: 缺少字段")
                continue
            data[name] = child(hints[name], stored[name] if reading else getattr(value, name), "." + name)
        if reading and len(data) != len(stored):
            raise _FieldError(f"{path}: 存在未声明字段")
        return _construct(schema, data, path) if reading else data
    finally:
        active.remove(id(value))


def _decode(schema: Any, data: JsonValue, path: str, *, saving: bool = False) -> Any:
    try:
        state = _convert(schema, data, path, reading=True, active=set())
        # 默认值和构造后实际字段同样必须合法，保存前还须确认可无损往返。
        checked = _convert(schema, state, path, reading=False, active=set())
        if saving:
            for name, value in checked.items():
                if not isinstance(data, dict) or data.get(name) != value:
                    raise _FieldError(f"{path}.{name}: 构造后状态发生变化")
        return state
    except _FieldError:
        raise
    except Exception:
        raise ComponentStateError(f"{path}: 状态转换失败") from None


def _sync_result(result: Any) -> Any:
    if inspect.iscoroutine(result):
        result.close()
    if inspect.isawaitable(result) or inspect.isgenerator(result) or inspect.isasyncgen(result):
        raise TypeError("状态回调必须同步完成")
    return result


def _apply_state(component: Any, state: Any) -> None:
    if _sync_result(component.restore_state(state)) is not None:
        raise TypeError("restore_state 必须返回 None")


def _export(component: Any, path: str) -> JsonValue:
    try:
        state = _sync_result(component.export_state())
    except Exception:
        raise ComponentStateError(f"{path}: 导出状态失败") from None
    try:
        schema = component.state_type
        data = _convert(schema, state, path, reading=False, active=set())
    except _FieldError:
        raise
    except Exception:
        raise ComponentStateError(f"{path}: 导出状态失败") from None
    _decode(schema, data, path, saving=True)
    return data


async def _check_claim(store: Any, fence: WriteFence) -> None:
    claim = await store.observe_claim(fence.task_id)
    if (claim is None or fence.kind != "claim" or claim.task_id != fence.task_id
            or claim.generation != fence.generation or not fence.claim_token
            or claim.token_digest != digest_bytes(fence.claim_token.encode("utf-8"))):
        raise StaleClaimError("组件调用需要当前任务的有效租约")

def _live(store: Any, fence: WriteFence) -> LiveComponents:
    # 不要求第三方存储修改 TaskStore 协议；缓存随存储实例回收。
    cache = vars(store).setdefault("_component_states", {})
    lease = (fence.task_id, fence.generation, digest_bytes((fence.claim_token or "").encode()))
    return cache.setdefault(lease, LiveComponents())


def has_component_state(store: Any, fence: WriteFence | None, view: TaskView) -> bool:
    if view.snapshot is not None and "component_states" in view.snapshot.state:
        return True
    if fence is None or not hasattr(store, "__dict__"):
        return False
    live = _live(store, fence)
    return bool(live or live.active)


async def _read_state(store: Any, ref: ContentRef, path: str) -> JsonValue:
    try:
        return json.loads((await store.get_content(ref)).decode("utf-8"))
    except StaleClaimError:
        raise
    except Exception:
        raise ComponentStateError(f"{path}: 读取状态失败") from None


async def _restore(store: Any, fence: WriteFence, live: LiveComponents, identity: Identity,
                   component: Any, policy: Literal["raise", "reset"], path: str,
                   binding: _Binding | None) -> None:
    previous = live.get(identity)
    if previous is component:
        return
    if id(component) in live.failed:
        raise ComponentStateError(f"{path}: 初始状态不可还原，请更换实例")
    ref = None
    data = None
    if isinstance(previous, _Frozen):
        data = previous.data
    elif previous is not None:
        data = _export(previous, path)
    else:
        view = await store.load(fence.task_id)
        await _check_claim(store, fence)
        if view.snapshot is not None:
            # 编排校验不属于可重置的单项内容；延迟导入以免与编排模块循环依赖。
            from .arrange.state import ArrangementState
            ArrangementState.from_view(view)
            ref = state_index(view.snapshot.state).get(identity)
        if ref is None:
            if binding is not None and binding.key is not None:
                _reset(component, binding.initial, live, path)
            return
    schema = component.state_type
    try:
        if ref is not None:
            try:
                data = await _read_state(store, ref, path)
            finally:
                # 即使读取失败，也不能让 reset 在已失效的租约下继续。
                await _check_claim(store, fence)
        state = _decode(schema, data, path)
    except ComponentStateError:
        if policy == "raise":
            raise
        if binding is not None and binding.key is not None:
            _reset(component, binding.initial, live, path)
    else:
        initial = binding.initial if binding else (_export(component, path) if policy == "reset" else None)
        try:
            _apply_state(component, state)
            return
        except Exception:
            if policy == "raise":
                # 回调可能已部分写入，禁止切换策略后把残留值当作初值。
                live.failed[id(component)] = component
                raise ComponentStateError(f"{path}: 恢复状态失败") from None
        _reset(component, initial, live, path)
    warnings.warn(f"{path}: 恢复状态失败，已使用初始状态", RuntimeWarning, stacklevel=3)


def _reset(component: Any, initial: JsonValue, live: LiveComponents, path: str) -> None:
    try:
        _apply_state(component, _decode(component.state_type, initial, path))
        if _export(component, path) != initial:
            raise ValueError
    except Exception:
        live.failed[id(component)] = component
        raise ComponentStateError(f"{path}: 无法还原初始状态") from None


@asynccontextmanager
async def component_call(store: Any, fence: WriteFence | None, kind: str, key: str,
                         component: Any, *, task_id: str | None = None) -> AsyncIterator[None]:
    names = ("state_type", "export_state", "restore_state")
    if not any(hasattr(component, name) for name in (*names, "state_restore_policy")):
        yield
        return
    path = f"{kind}:{key}"
    policy = getattr(component, "state_restore_policy", "raise")
    if type(policy) is not str or policy not in ("raise", "reset"):
        raise ComponentStateError(f"{path}: 未知 state_restore_policy")
    schema = getattr(component, "state_type", None)
    if not isinstance(schema, type) or not is_dataclass(schema):
        raise ComponentStateError(f"{path}: state_type 必须是数据类")
    _check_schema(schema, path, set())
    for name in names[1:]:
        method = getattr(component, name, None)
        if (not callable(method) or inspect.iscoroutinefunction(method)
                or inspect.isgeneratorfunction(method) or inspect.isasyncgenfunction(method)):
            raise ComponentStateError(f"{path}: 需要同步方法 {name}")
    if store is None or fence is None:
        raise ComponentStateError(f"{path}: 有状态组件需要任务存储和租约栅栏")
    if not hasattr(store, "__dict__"):
        raise ComponentStateError(f"{path}: 任务存储需要实例字典以缓存组件状态")
    if kind == "node":
        if type(task_id) is not str or task_id != fence.task_id:
            raise StaleClaimError("节点与租约不属于同一任务")
        if type(key) is not str or not key:
            raise ComponentStateError("节点状态需要非空字符串 node_id")
    await _check_claim(store, fence)
    live = _live(store, fence)
    identity = kind, key
    if live.saving or identity in live.active:
        raise ComponentStateError(f"{path}: 组件正在保存或执行")
    binding = _reserve(component, path, live, identity) if live.get(identity) is not component else None
    live.active.add(identity)
    try:
        await _restore(store, fence, live, identity, component, policy, path, binding)
        previous = live.get(identity)
        if kind == "plugin" and previous is not None and previous is not component:
            # 仅接替成功后注销旧实例的租约，不能再将其残留值当作初值。
            _bindings[id(previous)].owner = None
        live[identity] = component
        if binding is not None:
            binding.owner, binding.key = weakref.ref(live), identity
        yield
    finally:
        if binding is not None:
            binding.failed = id(component) in live.failed
            binding.busy = False
        live.active.remove(identity)


@asynccontextmanager
async def snapshot_components(store: Any, fence: WriteFence, view: TaskView) -> AsyncIterator[JsonValue]:
    if view.task_id != fence.task_id:
        raise StaleClaimError("快照与租约不属于同一任务")
    refs = state_index(view.snapshot.state) if view.snapshot else {}
    live = _live(store, fence) if hasattr(store, "__dict__") else LiveComponents()
    if live.active:
        active = ", ".join(":".join(item) for item in sorted(live.active))
        raise ComponentStateError(f"{active}: 组件正在执行，无法生成快照")
    if live.saving:
        raise ComponentStateError("组件正在保存，无法生成快照")
    live.saving = True
    try:
        if live:
            await _check_claim(store, fence)
        for (kind, key), component in list(live.items()):
            path = f"{kind}:{key}"
            data = component.data if isinstance(component, _Frozen) else _export(component, path)
            try:
                refs[kind, key] = await store.put_content(
                    canonical_json_bytes(data), encoding="utf-8", media_type="application/json",
                )
            except StaleClaimError:
                raise
            except Exception:
                raise ComponentStateError(f"{path}: 写入状态失败") from None
            finally:
                await _check_claim(store, fence)
        if not refs:
            yield None
            return
        yield {"version": 1, "items": [
            {"kind": kind, "key": key, "state_ref": content_ref_to_dict(ref)}
            for (kind, key), ref in sorted(refs.items())
        ]}
    finally:
        live.saving = False
