"""检查点只验证内存中的数据，不执行保存、加载或恢复。"""
import re
import sys
from collections.abc import Iterator
from datetime import UTC, datetime
from types import FrameType
from typing import Any
from uuid import uuid4

import pytest

from agent.arrange.auto_node.node_state import NodeState
from task_mgr.checkpoint import CheckpointValue, NodeCheckpoint, TaskCheckpoint
from task_mgr.status import TaskStatus


def test_checkpoint_accepts_nested_values_and_shared_children() -> None:
    shared: list[CheckpointValue] = [None, True, 1, 2.5, "text", b"bytes"]
    encoded: CheckpointValue = {"items": [shared, (shared,)]}
    node = NodeCheckpoint(uuid4(), "notes", NodeState.PAUSED, inputs=encoded, result=encoded)
    task = TaskCheckpoint(uuid4(), TaskStatus.PAUSED, datetime.now(UTC),
                          nodes=(node,), node_hashes={"notes": "example-digest"}, arrange_state={"progress": encoded})
    assert task.nodes[0].inputs == task.nodes[0].result == task.arrange_state["progress"]
    assert task.node_hashes == {"notes": "example-digest"}
    assert node.runtime_data is None and node.completion_summary is None


def test_skill_controls_default_empty_and_reject_live_values() -> None:
    checkpoint = TaskCheckpoint(uuid4(), TaskStatus.PAUSED, datetime.now(UTC))
    assert checkpoint.skill_controls == {}
    invalid: Any = {"disabled": [object()]}
    with pytest.raises(ValueError, match="skill_controls"):
        TaskCheckpoint(uuid4(), TaskStatus.PAUSED, datetime.now(UTC), skill_controls=invalid)


def test_checkpoint_accepts_deep_acyclic_values_without_python_recursion() -> None:
    result: CheckpointValue = None
    for _ in range(1500):
        result = [result]
    node = NodeCheckpoint(uuid4(), "notes", NodeState.PAUSED, result=result)
    assert node.result is result


def test_checkpoint_rejects_cycles_with_field_path() -> None:
    loop: list[CheckpointValue] = []
    loop.append({"back": loop})
    with pytest.raises(ValueError, match=re.escape("result[0].values[0]")):
        NodeCheckpoint(uuid4(), "notes", NodeState.PAUSED, result=loop)


def test_checkpoint_rejects_live_objects_without_formatting_them() -> None:
    class LiveResource:
        def __repr__(self) -> str:
            pytest.fail("不能格式化检查点里的未知对象")

    raw: Any = [LiveResource()]
    with pytest.raises(ValueError, match=re.escape("inputs[0]")):
        NodeCheckpoint(uuid4(), "notes", NodeState.PAUSED, inputs=raw)
    with pytest.raises(ValueError, match="completion_summary"):
        NodeCheckpoint(uuid4(), "notes", NodeState.FINISHED, completion_summary={"bad": raw})


def test_checkpoint_rejects_unsupported_nested_key_without_printing_it() -> None:
    raw: Any = {"outer": {31337: "secret"}}
    with pytest.raises(ValueError, match=r"arrange_state.+键") as error:
        TaskCheckpoint(uuid4(), TaskStatus.PAUSED, datetime.now(UTC), arrange_state=raw)
    assert "31337" not in str(error.value)
    assert "secret" not in str(error.value)


def test_checkpoint_does_not_iterate_container_subclasses() -> None:
    class HookList(list[int]):
        def __iter__(self) -> Iterator[int]:
            raise AssertionError("不能运行自定义容器的迭代代码")

    raw: Any = {"items": HookList([1])}
    with pytest.raises(ValueError, match=r"runtime_data"):
        NodeCheckpoint(uuid4(), "notes", NodeState.PAUSED, runtime_data=raw)


def test_checkpoint_requires_data_maps_for_runtime_and_arrangement() -> None:
    raw: Any = []
    with pytest.raises(ValueError, match=r"runtime_data"):
        NodeCheckpoint(uuid4(), "notes", NodeState.PAUSED, runtime_data=raw)
    with pytest.raises(ValueError, match="completion_summary"):
        NodeCheckpoint(uuid4(), "notes", NodeState.FINISHED, completion_summary=raw)
    with pytest.raises(ValueError, match=r"arrange_state"):
        TaskCheckpoint(uuid4(), TaskStatus.PAUSED, datetime.now(UTC), arrange_state=raw)


def test_checkpoint_does_not_invoke_custom_type_comparisons() -> None:
    class HookType(type):
        def __eq__(self, other: object) -> bool:
            raise AssertionError("不能运行自定义元类的比较方法")

    class UnknownValue(metaclass=HookType):
        pass

    raw: Any = UnknownValue()
    with pytest.raises(ValueError, match=r"result"):
        NodeCheckpoint(uuid4(), "notes", NodeState.PAUSED, result=raw)


@pytest.mark.parametrize("field", ["node_id", "node_name", "state", "abort_reason"])
def test_node_checkpoint_rejects_non_data_metadata(field: str) -> None:
    values: dict[str, Any] = dict(node_id=uuid4(), node_name="notes", state=NodeState.PAUSED, abort_reason="")
    values[field] = object()
    with pytest.raises(ValueError, match=f"^{field}:"):
        NodeCheckpoint(**values)


@pytest.mark.parametrize(("field", "raw", "path"), [
    ("task_id", object(), "task_id"),
    ("status", "paused", "status"),
    ("saved_at", "not-a-datetime", "saved_at"),
    ("nodes", [], "nodes"),
    ("nodes", (object(),), "nodes[0]"),
    ("node_hashes", [], "node_hashes"),
    ("node_hashes", {42: "digest"}, "node_hashes.keys[0]"),
    ("node_hashes", {"notes": ["not-a-digest"]}, "node_hashes.values[0]"),
])
def test_task_checkpoint_rejects_invalid_metadata(field: str, raw: object, path: str) -> None:
    values: dict[str, Any] = dict(task_id=uuid4(), status=TaskStatus.PAUSED, saved_at=datetime.now(UTC))
    values[field] = raw
    with pytest.raises(ValueError, match=re.escape(path) + ":"):
        TaskCheckpoint(**values)


def test_checkpoint_visits_shared_subtrees_without_rewalking_each_path() -> None:
    shared: CheckpointValue = ["note"]
    for _ in range(10):
        shared = [shared, shared]
    node_id = uuid4()
    steps = 0

    def count_validation_steps(frame: FrameType, event: str, arg: object) -> Any:
        nonlocal steps
        if frame.f_globals.get("__name__") != "task_mgr.checkpoint":
            return None
        if event == "line":
            steps += 1
            if steps > 2000:
                pytest.fail("检查点重复遍历共享数据")
        return count_validation_steps

    previous_trace = sys.gettrace()
    try:
        sys.settrace(count_validation_steps)
        node = NodeCheckpoint(node_id, "notes", NodeState.PAUSED, result=shared)
    finally:
        sys.settrace(previous_trace)
    assert node.result is shared


def test_node_checkpoint_rejects_live_topic_plugin() -> None:
    from agent.plugin.topics import TopicBus

    raw: Any = {"topic_mailbox": {"group": "审查", "topics": ["验证"], "inbox": [], "bus": TopicBus()}}
    with pytest.raises(ValueError, match="runtime_data"):
        NodeCheckpoint(uuid4(), "peer", NodeState.PAUSED, runtime_data=raw)


def test_board_checkpoint_rejects_live_tools() -> None:
    raw: Any = {"board": {"messages": [lambda: None]}}
    with pytest.raises(ValueError, match="arrange_state"):
        TaskCheckpoint(uuid4(), TaskStatus.PAUSED, datetime.now(UTC), arrange_state=raw)


@pytest.mark.parametrize("meta", [None, {"schema_version": 2}, {"schema_version": 1, "blocks": []}])
def test_node_checkpoint_rejects_broken_compression_envelope(meta: Any) -> None:
    runtime: dict[str, CheckpointValue] = {"conversation": [{"role": "user", "content": "u"}], "compression": meta}
    with pytest.raises(ValueError, match=r"runtime_data.compression"):
        NodeCheckpoint(uuid4(), "notes", NodeState.PAUSED, runtime_data=runtime)
