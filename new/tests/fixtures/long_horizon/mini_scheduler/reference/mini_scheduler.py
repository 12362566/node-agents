"""Deterministic dependency-aware task scheduler: reference solution.

This module implements the API described by the fixture SPEC.md. The workspace
copy in src/mini_scheduler.py starts as a stub; the long-horizon harness
compares candidate implementations against this reference at runtime.
"""
from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

DUPLICATE_ID = "DUPLICATE_ID"
UNKNOWN_DEP = "UNKNOWN_DEP"
NEGATIVE_VALUE = "NEGATIVE_VALUE"
CYCLE = "CYCLE"
DEADLOCK = "DEADLOCK"
INVALID_INPUT = "INVALID_INPUT"


class SchedulerError(Exception):
    """Stable, machine-readable scheduler failure."""

    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code


def _fail(code: str, message: str) -> SchedulerError:
    """Build one SchedulerError without raising it at the call site."""
    return SchedulerError(code, message)


def _is_int(value: object) -> bool:
    """Booleans are integers to isinstance; the contract wants real integers."""
    return type(value) is int


def _validate_task(index: int, task: object) -> dict[str, Any]:
    """Validate one task mapping and return a normalized copy."""
    if not isinstance(task, Mapping):
        raise _fail(INVALID_INPUT, f"tasks[{index}] 必须是映射")
    task_id = task.get("id")
    if not isinstance(task_id, str) or not task_id:
        raise _fail(INVALID_INPUT, f"tasks[{index}].id 必须是非空字符串")
    for key in ("priority", "duration", "deps", "resources"):
        if key not in task:
            raise _fail(INVALID_INPUT, f"tasks[{index}] 缺少 {key}")
    for key in ("priority", "duration"):
        value = task[key]
        if not _is_int(value):
            raise _fail(INVALID_INPUT, f"tasks[{index}].{key} 必须是整数")
        if value < 0:
            raise _fail(NEGATIVE_VALUE, f"tasks[{index}].{key} 不能为负数")
    deps = task["deps"]
    if not isinstance(deps, (list, tuple)) or any(not isinstance(dep, str) for dep in deps):
        raise _fail(INVALID_INPUT, f"tasks[{index}].deps 必须是任务标识列表")
    resources = task["resources"]
    if not isinstance(resources, Mapping):
        raise _fail(INVALID_INPUT, f"tasks[{index}].resources 必须是映射")
    for name, amount in resources.items():
        if not isinstance(name, str):
            raise _fail(INVALID_INPUT, f"tasks[{index}].resources 的资源名必须是字符串")
        if not _is_int(amount):
            raise _fail(INVALID_INPUT, f"tasks[{index}].resources[{name!r}] 必须是整数")
        if amount < 0:
            raise _fail(NEGATIVE_VALUE, f"tasks[{index}].resources[{name!r}] 不能为负数")
    return {
        "id": task_id,
        "priority": task["priority"],
        "duration": task["duration"],
        "deps": list(dict.fromkeys(deps)),
        "resources": dict(resources),
    }


def _validate_capacity(capacity: object) -> dict[str, int]:
    """Validate the capacity mapping and return a normalized copy."""
    if not isinstance(capacity, Mapping):
        raise _fail(INVALID_INPUT, "capacity 必须是资源名到数量的映射")
    normalized: dict[str, int] = {}
    for name, amount in capacity.items():
        if not isinstance(name, str):
            raise _fail(INVALID_INPUT, "capacity 的资源名必须是字符串")
        if not _is_int(amount):
            raise _fail(INVALID_INPUT, f"capacity[{name!r}] 必须是整数")
        if amount < 0:
            raise _fail(NEGATIVE_VALUE, f"capacity[{name!r}] 不能为负数")
        normalized[name] = amount
    return normalized


def _prepare(tasks: object) -> tuple[list[dict[str, Any]], list[str]]:
    """Validate tasks and dependencies, returning tasks and a topological order."""
    if not isinstance(tasks, (list, tuple)):
        raise _fail(INVALID_INPUT, "tasks 必须是任务列表")
    normalized: list[dict[str, Any]] = []
    seen: set[str] = set()
    for index, task in enumerate(tasks):
        item = _validate_task(index, task)
        if item["id"] in seen:
            raise _fail(DUPLICATE_ID, f"任务标识 {item['id']!r} 重复")
        seen.add(item["id"])
        normalized.append(item)
    for index, item in enumerate(normalized):
        for dep in item["deps"]:
            if dep not in seen:
                raise _fail(UNKNOWN_DEP, f"tasks[{index}] 依赖未知任务 {dep!r}")
    order = _topological_order(normalized)
    return normalized, order


def _topological_order(tasks: list[dict[str, Any]]) -> list[str]:
    """Kahn ordering; a cycle raises CYCLE."""
    ids = [task["id"] for task in tasks]
    children: dict[str, list[str]] = {task_id: [] for task_id in ids}
    indegree: dict[str, int] = {task["id"]: len(task["deps"]) for task in tasks}
    for task in tasks:
        for dep in task["deps"]:
            children[dep].append(task["id"])
    ready = sorted(task_id for task_id in ids if indegree[task_id] == 0)
    order: list[str] = []
    while ready:
        current = ready.pop(0)
        order.append(current)
        for child in children[current]:
            indegree[child] -= 1
            if indegree[child] == 0:
                ready.append(child)
        ready.sort()
    if len(order) != len(ids):
        raise _fail(CYCLE, "任务依赖存在环")
    return order


def _fits(resources: Mapping[str, int], used: Mapping[str, int], capacity: Mapping[str, int]) -> bool:
    """Whether a task fits next to the resources already reserved in a batch."""
    for name, amount in resources.items():
        if used.get(name, 0) + amount > capacity.get(name, 0):
            return False
    return True


def _schedule_remaining(remaining: dict[str, dict[str, Any]], done: Iterable[str],
                        capacity: Mapping[str, int]) -> list[list[str]]:
    """Greedy batches over the remaining tasks; done holds satisfied dependencies."""
    satisfied = set(done)
    batches: list[list[str]] = []
    while remaining:
        eligible = [
            task for task in remaining.values()
            if all(dep in satisfied for dep in task["deps"])
        ]
        eligible.sort(key=lambda task: (-task["priority"], task["id"]))
        batch: list[str] = []
        used: dict[str, int] = {}
        for task in eligible:
            if _fits(task["resources"], used, capacity):
                batch.append(task["id"])
                for name, amount in task["resources"].items():
                    used[name] = used.get(name, 0) + amount
        if not batch:
            raise _fail(DEADLOCK, "剩余任务无法运行")
        for task_id in batch:
            remaining.pop(task_id)
            satisfied.add(task_id)
        batches.append(batch)
    return batches


def validate_tasks(tasks: object) -> None:
    """Validate identifiers, values and dependencies; cycles raise CYCLE."""
    _prepare(tasks)


def schedule(tasks: object, capacity: object) -> list[list[str]]:
    """Return deterministic batches of runnable tasks."""
    normalized, _ = _prepare(tasks)
    limits = _validate_capacity(capacity)
    if not normalized:
        return []
    return _schedule_remaining({task["id"]: task for task in normalized}, (), limits)


def critical_path(tasks: object) -> tuple[list[str], int]:
    """Return the longest dependency chain and its total duration."""
    normalized, order = _prepare(tasks)
    if not normalized:
        return [], 0
    by_id = {task["id"]: task for task in normalized}
    best: dict[str, tuple[int, list[str]]] = {}

    def prefer(candidates: list[tuple[int, list[str]]]) -> tuple[int, list[str]]:
        """Longest total first; equal totals break to the lexicographically smallest path."""
        return min(candidates, key=lambda entry: (-entry[0], entry[1]))

    for task_id in order:
        task = by_id[task_id]
        foundation = prefer([best[dep] for dep in task["deps"]]) if task["deps"] else (0, [])
        best[task_id] = (foundation[0] + task["duration"], foundation[1] + [task_id])
    chosen = prefer(list(best.values()))
    return list(chosen[1]), chosen[0]


def _validate_ids(values: object, field: str) -> set[str]:
    """Validate an identifier collection passed to replan."""
    if not isinstance(values, (list, tuple, set, frozenset)):
        raise _fail(INVALID_INPUT, f"{field} 必须是任务标识列表")
    result: set[str] = set()
    for value in values:
        if not isinstance(value, str):
            raise _fail(INVALID_INPUT, f"{field} 的任务标识必须是字符串")
        result.add(value)
    return result


def replan(tasks: object, completed: object, failed: object, capacity: object) -> list[list[str]]:
    """Recompute batches after completed and failed tasks; blocked tasks are omitted."""
    normalized, _ = _prepare(tasks)
    limits = _validate_capacity(capacity)
    completed_ids = _validate_ids(completed, "completed")
    failed_ids = _validate_ids(failed, "failed")
    known = {task["id"] for task in normalized}
    if completed_ids & failed_ids:
        raise _fail(INVALID_INPUT, "同一个任务不能既完成又失败")
    unknown = (completed_ids | failed_ids) - known
    if unknown:
        unknown_text = ", ".join(sorted(unknown))
        raise _fail(INVALID_INPUT, f"未知任务: {unknown_text}")
    children: dict[str, list[str]] = {task_id: [] for task_id in known}
    for task in normalized:
        for dep in task["deps"]:
            children[dep].append(task["id"])
    blocked: set[str] = set()
    frontier = sorted(failed_ids)
    while frontier:
        current = frontier.pop()
        for child in children[current]:
            if child in blocked or child in failed_ids or child in completed_ids:
                continue
            blocked.add(child)
            frontier.append(child)
    remaining = {
        task["id"]: task
        for task in normalized
        if task["id"] not in completed_ids
        and task["id"] not in failed_ids
        and task["id"] not in blocked
    }
    if not remaining:
        return []
    return _schedule_remaining(remaining, completed_ids, limits)
