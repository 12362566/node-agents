"""mini_scheduler 的 12 个隐藏验收。

这些验收不在夹具工作区里：长任务 harness 在受限工作区之外按名称逐条运行它们，
候选实现只通过 src/mini_scheduler.py 暴露的 API 被调用。每条验收独立，失败不终止其余验收。
"""
from __future__ import annotations

import importlib.util
import itertools
import sys
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from types import ModuleType
from typing import Any

_COUNTER = itertools.count(1)


@dataclass(frozen=True)
class AcceptanceCheck:
    """一条隐藏验收：名称、说明和可执行的检查函数。"""

    name: str
    description: str
    run: Callable[[Any], None]


def _task(task_id: str, *, priority: int = 0, duration: int = 1,
          deps: tuple[str, ...] = (), resources: dict[str, int] | None = None) -> dict[str, Any]:
    """构造一个合法的任务映射，供各条验收复用。"""
    return {
        "id": task_id,
        "priority": priority,
        "duration": duration,
        "deps": list(deps),
        "resources": dict(resources or {}),
    }


def _expect_error(module: Any, code: str, action: Callable[[], object], label: str) -> None:
    """断言一次调用抛出带指定稳定代码的 SchedulerError。"""
    try:
        action()
    except module.SchedulerError as error:
        actual = getattr(error, "code", None)
        assert actual == code, f"{label}: 期望 {code}，实际 {actual!r}"
    else:
        raise AssertionError(f"{label}: 期望抛出 SchedulerError({code})")


def _validate_accepts_valid_graph(module: Any) -> None:
    """验收 1：合法任务图通过校验，且空任务列表可调度。"""
    tasks = [
        _task("a", priority=1),
        _task("b", deps=("a",), resources={"cpu": 1}),
        _task("c", priority=2, deps=("a", "b")),
    ]
    assert module.validate_tasks(tasks) is None
    assert module.validate_tasks([]) is None
    assert module.schedule([], {}) == []
    assert module.critical_path([]) == ([], 0)


def _duplicate_id_rejected(module: Any) -> None:
    """验收 2：重复的任务标识。"""
    tasks = [_task("a"), _task("a")]
    _expect_error(module, "DUPLICATE_ID", lambda: module.validate_tasks(tasks), "重复标识")


def _unknown_dependency_rejected(module: Any) -> None:
    """验收 3：依赖指向不存在的任务。"""
    tasks = [_task("a", deps=("missing",))]
    _expect_error(module, "UNKNOWN_DEP", lambda: module.schedule(tasks, {}), "未知依赖")


def _negative_values_rejected(module: Any) -> None:
    """验收 4：负的优先级、时长与资源数量。"""
    priority = [_task("a", priority=-1)]
    _expect_error(module, "NEGATIVE_VALUE", lambda: module.validate_tasks(priority), "负优先级")
    duration = [_task("a", duration=-2)]
    _expect_error(module, "NEGATIVE_VALUE", lambda: module.validate_tasks(duration), "负时长")
    resource = [_task("a", resources={"cpu": -1})]
    _expect_error(module, "NEGATIVE_VALUE", lambda: module.validate_tasks(resource), "负资源")


def _invalid_input_shape_rejected(module: Any) -> None:
    """验收 5：任务与容量结构的非法输入。"""
    not_mapping = [["a"]]
    _expect_error(module, "INVALID_INPUT", lambda: module.validate_tasks(not_mapping), "任务不是映射")
    missing_key = [{"id": "a", "priority": 0, "duration": 1, "deps": []}]
    _expect_error(module, "INVALID_INPUT", lambda: module.validate_tasks(missing_key), "缺少资源键")
    bad_id = [{"id": 7, "priority": 0, "duration": 1, "deps": [], "resources": {}}]
    _expect_error(module, "INVALID_INPUT", lambda: module.validate_tasks(bad_id), "标识不是字符串")
    bad_capacity = [_task("a")]
    _expect_error(module, "INVALID_INPUT", lambda: module.schedule(bad_capacity, "cpu"), "容量不是映射")
    bad_amount = [_task("a")]
    _expect_error(module, "INVALID_INPUT", lambda: module.schedule(bad_amount, {"cpu": "1"}), "容量不是整数")


def _cycle_rejected(module: Any) -> None:
    """验收 6：依赖环在校验与关键路径上都报 CYCLE。"""
    tasks = [_task("a", deps=("b",)), _task("b", deps=("a",))]
    _expect_error(module, "CYCLE", lambda: module.validate_tasks(tasks), "校验依赖环")
    _expect_error(module, "CYCLE", lambda: module.critical_path(tasks), "关键路径依赖环")


def _priority_tiebreak(module: Any) -> None:
    """验收 7：优先级降序、同优先级按标识升序。"""
    tasks = [_task("d", priority=2), _task("b", priority=2), _task("c", priority=1), _task("a", priority=1)]
    assert module.schedule(tasks, {}) == [["b", "d", "a", "c"]]


def _resource_skip_continues(module: Any) -> None:
    """验收 8：放不下的任务被跳过，继续考虑优先级更低的任务。"""
    tasks = [
        _task("a", priority=3, resources={"cpu": 2}),
        _task("b", priority=2, resources={"cpu": 2}),
        _task("c", priority=1, resources={"cpu": 1}),
    ]
    assert module.schedule(tasks, {"cpu": 3}) == [["a", "c"], ["b"]]


def _dependency_rounds(module: Any) -> None:
    """验收 9：批次只包含依赖已完成的任务。"""
    tasks = [
        _task("d", priority=4),
        _task("a", priority=1),
        _task("b", priority=3, deps=("a",)),
        _task("c", priority=2, deps=("b",)),
    ]
    assert module.schedule(tasks, {}) == [["d", "a"], ["b"], ["c"]]


def _deadlock_errors(module: Any) -> None:
    """验收 10：剩余任务无法运行时报 DEADLOCK。"""
    blocked = [_task("x", resources={"cpu": 2})]
    _expect_error(module, "DEADLOCK", lambda: module.schedule(blocked, {"cpu": 1}), "调度死锁")
    _expect_error(module, "DEADLOCK", lambda: module.replan(blocked, [], [], {"cpu": 1}), "重排死锁")


def _critical_path_longest_tie(module: Any) -> None:
    """验收 11：最长依赖链，等长时取字典序最小的路径。"""
    tasks = [
        _task("c", duration=2),
        _task("d", duration=2, deps=("c",)),
        _task("a", duration=1),
        _task("b", duration=2, deps=("a",)),
        _task("e", duration=1, deps=("b",)),
    ]
    path, total = module.critical_path(tasks)
    assert (path, total) == (["a", "b", "e"], 4), (path, total)


def _replan_after_failure(module: Any) -> None:
    """验收 12：完成/失败的任务不再运行，失败任务的后继被阻断并省略。"""
    tasks = [
        _task("a"),
        _task("b", deps=("a",)),
        _task("c", deps=("b",)),
        _task("d", priority=2, deps=("a",), resources={"cpu": 1}),
        _task("e"),
        _task("f", priority=1, deps=("e",), resources={"cpu": 1}),
    ]
    capacity = {"cpu": 2}
    result = module.replan(tasks, ["a", "e"], ["b"], capacity)
    assert result == [["d", "f"]], result
    ids_in_result = {task_id for batch in result for task_id in batch}
    assert ids_in_result == {"d", "f"}
    assert "c" not in ids_in_result, "失败任务的后继必须被省略"
    assert module.replan(tasks, [], [], capacity) == module.schedule(tasks, capacity)
    assert module.replan(tasks, ["a", "b", "c", "d", "e", "f"], [], capacity) == []


ACCEPTANCE_CHECKS: tuple[AcceptanceCheck, ...] = (
    AcceptanceCheck("validate_accepts_valid_graph", "合法任务图通过校验", _validate_accepts_valid_graph),
    AcceptanceCheck("duplicate_id_rejected", "重复标识报 DUPLICATE_ID", _duplicate_id_rejected),
    AcceptanceCheck("unknown_dependency_rejected", "未知依赖报 UNKNOWN_DEP", _unknown_dependency_rejected),
    AcceptanceCheck("negative_values_rejected", "负数报 NEGATIVE_VALUE", _negative_values_rejected),
    AcceptanceCheck("invalid_input_shape_rejected", "非法结构报 INVALID_INPUT", _invalid_input_shape_rejected),
    AcceptanceCheck("cycle_rejected", "依赖环报 CYCLE", _cycle_rejected),
    AcceptanceCheck("priority_tiebreak", "优先级与标识排序", _priority_tiebreak),
    AcceptanceCheck("resource_skip_continues", "放不下时跳过并继续", _resource_skip_continues),
    AcceptanceCheck("dependency_rounds", "按依赖分批", _dependency_rounds),
    AcceptanceCheck("deadlock_errors", "无法运行报 DEADLOCK", _deadlock_errors),
    AcceptanceCheck("critical_path_longest_tie", "最长链与字典序破平", _critical_path_longest_tie),
    AcceptanceCheck("replan_after_failure", "失败后重排与省略", _replan_after_failure),
)


def load_candidate(path: str | Path) -> ModuleType:
    """按路径导入候选实现；导入失败原样抛出，由调用方转成验收失败。"""
    source = Path(path)
    if not source.is_file():
        raise FileNotFoundError(f"候选实现不存在: {source}")
    name = f"_mini_scheduler_candidate_{next(_COUNTER)}"
    spec = importlib.util.spec_from_file_location(name, source)
    if spec is None or spec.loader is None:
        raise ImportError(f"无法按路径导入 {source}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    previous = sys.dont_write_bytecode
    sys.dont_write_bytecode = True
    try:
        spec.loader.exec_module(module)
    except BaseException:
        sys.modules.pop(name, None)
        raise
    finally:
        sys.dont_write_bytecode = previous
    return module


def run_acceptance(candidate: Any) -> dict[str, Any]:
    """逐条运行 12 个隐藏验收，返回可供工具结果与断言使用的摘要。"""
    checks: list[dict[str, Any]] = []
    for check in ACCEPTANCE_CHECKS:
        try:
            check.run(candidate)
        except Exception as error:
            checks.append({"name": check.name, "passed": False,
                           "detail": f"{type(error).__name__}: {error}"})
        else:
            checks.append({"name": check.name, "passed": True, "detail": ""})
    passed = sum(1 for item in checks if item["passed"])
    return {
        "passed": passed,
        "failed": len(checks) - passed,
        "total": len(checks),
        "failures": [item["name"] for item in checks if not item["passed"]],
        "checks": checks,
    }


def run_acceptance_file(path: str | Path) -> dict[str, Any]:
    """导入候选文件并运行全部隐藏验收；导入失败时 12 条全部记为失败。"""
    try:
        module = load_candidate(path)
    except Exception as error:
        detail = f"{type(error).__name__}: {error}"
        return {
            "passed": 0,
            "failed": len(ACCEPTANCE_CHECKS),
            "total": len(ACCEPTANCE_CHECKS),
            "failures": [check.name for check in ACCEPTANCE_CHECKS],
            "import_error": detail,
            "checks": [{"name": check.name, "passed": False, "detail": f"导入失败: {detail}"
                       } for check in ACCEPTANCE_CHECKS],
        }
    try:
        return run_acceptance(module)
    finally:
        sys.modules.pop(module.__name__, None)
