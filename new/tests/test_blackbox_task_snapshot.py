"""任务状态、节点记录、快照存取与恢复的离线行为。"""
from __future__ import annotations

import pickle
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

import pytest

from agent.arrange.auto_node.node_state import NodeRecord, NodeState
from fixtures.node_examples import TextNode
from agent.nodes.registry import NodeDefinition, NodeRegistry
from task_mgr.checkpoint import (
    CheckpointVerifier,
    NodeCheckpoint,
    NodeHashMismatchError,
    TaskCheckpoint,
)
from task_mgr.status import TaskStatus
from task_mgr.store import TaskStore
from task_mgr.task import Task


def _task_with_record() -> tuple[Task, NodeRecord, TextNode]:
    node = TextNode()
    record = NodeRecord(node.node_id, TextNode, inputs={"goal": "示例"})
    task = Task()
    task.nodes[node.node_id] = node
    task.records[node.node_id] = record
    return task, record, node


def test_node_record_state_machine_and_snapshot() -> None:
    node = TextNode()
    record = NodeRecord(node.node_id, TextNode, inputs={"goal": "示例"})
    assert record.active is True and record.finished is False
    assert record.can_transition(NodeState.RUNNING) is True
    assert record.can_transition(NodeState.PAUSED) is False
    record.transition(NodeState.RUNNING)
    record.transition(NodeState.PAUSED)
    record.transition(NodeState.RUNNING)
    record.transition(NodeState.FINISHED)
    assert record.active is False and record.finished is True
    with pytest.raises(ValueError):
        record.transition(NodeState.RUNNING)
    record.source_path = "nodes/example.py"
    record.source_hash = "digest-1"
    record.result = {"ok": True}
    snapshot = record.snapshot()
    assert snapshot["node_id"] == str(node.node_id)
    assert snapshot["node"] == "TextNode" and snapshot["state"] == "finished"
    assert snapshot["inputs"] == {"goal": "示例"} and snapshot["result"] == {"ok": True}


def test_task_state_machine() -> None:
    task = Task()
    assert task.status is TaskStatus.CREATED
    task.transition(TaskStatus.RUNNING)
    task.transition(TaskStatus.PAUSED)
    task.transition(TaskStatus.RUNNING)
    task.transition(TaskStatus.COMPLETED)
    with pytest.raises(ValueError):
        task.transition(TaskStatus.RUNNING)
    terminated = Task()
    terminated.transition(TaskStatus.TERMINATED)
    with pytest.raises(ValueError):
        terminated.transition(TaskStatus.PAUSED)


def test_task_checkpoint_collects_records_and_runtime_data() -> None:
    task, record, node = _task_with_record()
    task.transition(TaskStatus.RUNNING)
    record.transition(NodeState.RUNNING)
    record.source_path = "nodes/example.py"
    record.source_hash = "digest-1"
    node.context = [{"role": "user", "content": "继续"}]
    node.cursor.model_round = 3
    checkpoint = task.checkpoint()
    assert checkpoint.task_id == task.task_id and checkpoint.status is TaskStatus.RUNNING
    assert checkpoint.saved_at.tzinfo is not None
    assert len(checkpoint.nodes) == 1
    entry = checkpoint.nodes[0]
    assert entry.node_name == "TextNode" and entry.state is NodeState.RUNNING
    assert entry.inputs == {"goal": "示例"}
    assert entry.runtime_data is not None and entry.runtime_data["model_round"] == 3
    assert checkpoint.node_hashes == {"TextNode": "digest-1"}
    assert checkpoint.arrange_state == {}


def test_task_store_saves_atomically_and_loads_typed_checkpoint(tmp_path: Path) -> None:
    task, record, node = _task_with_record()
    task.transition(TaskStatus.RUNNING)
    record.transition(NodeState.RUNNING)
    record.source_hash = "digest-1"
    node.context = [{"role": "user", "content": "继续"}]
    store = TaskStore(tmp_path)
    saved_at = datetime(2026, 12, 14, 18, 30, 5, tzinfo=UTC)
    first = store.save(task, saved_at=saved_at)
    assert first.exists() and first.suffix == ".save"
    assert "task_2026-12-14 18：30：05_" in first.name
    loaded = store.load(first)
    assert isinstance(loaded, TaskCheckpoint)
    assert loaded.task_id == task.task_id and loaded.nodes[0].state is NodeState.RUNNING
    second = store.save(task, saved_at=saved_at)
    assert second != first and second.name.endswith("_1.save")
    assert store.load(second).task_id == task.task_id
    wrong = tmp_path / "wrong.save"
    wrong.write_bytes(pickle.dumps({"not": "a checkpoint"}))
    with pytest.raises(ValueError):
        store.load(wrong)


def test_checkpoint_verifier_checks_missing_and_mismatched_hashes() -> None:
    task, record, node = _task_with_record()
    task.transition(TaskStatus.RUNNING)
    record.source_hash = "digest-1"
    checkpoint = task.checkpoint()
    registry = NodeRegistry()
    registry.register(NodeDefinition("TextNode", TextNode, Path("nodes/example.py"), "digest-1"))
    CheckpointVerifier(registry).verify(checkpoint)
    wrong = replace(checkpoint, node_hashes={"TextNode": "digest-2"})
    with pytest.raises(NodeHashMismatchError, match="TextNode"):
        CheckpointVerifier(registry).verify(wrong)
    missing = replace(checkpoint, node_hashes={})
    with pytest.raises(NodeHashMismatchError, match="TextNode"):
        CheckpointVerifier(registry).verify(missing)
    unknown = replace(checkpoint, node_hashes={"Missing": "digest-1"})
    with pytest.raises(NodeHashMismatchError, match="Missing"):
        CheckpointVerifier(registry).verify(unknown)


def test_task_restore_pauses_running_nodes_and_requires_existing_nodes() -> None:
    task, record, node = _task_with_record()
    task.transition(TaskStatus.RUNNING)
    record.transition(NodeState.RUNNING)
    record.source_hash = "digest-1"
    node.context = [{"role": "user", "content": "继续"}]
    node.cursor.model_round = 2
    checkpoint = task.checkpoint()

    restored_node = TextNode()
    restored_node.node_id = node.node_id
    restored_record = NodeRecord(node.node_id, TextNode, inputs={"goal": "示例"})
    target = Task(task.task_id)
    target.nodes[node.node_id] = restored_node
    target.records[node.node_id] = restored_record
    target.restore(checkpoint)
    assert target.status is TaskStatus.PAUSED
    assert restored_record.state is NodeState.PAUSED
    assert restored_node.context == [{"role": "user", "content": "继续"}]
    assert restored_node.cursor.model_round == 2

    empty = Task()
    with pytest.raises(ValueError, match=str(node.node_id)):
        empty.restore(checkpoint)


def test_agent_save_requires_a_task_and_writes_a_file(tmp_path: Path) -> None:
    from agent.agent import Agent
    from config import Config
    from llm import LLMClient, Model
    from llm.tools.registry import ToolRegistry

    agent = Agent(
        llm=LLMClient(Model("example-model", "http://example.invalid/v1")),
        tools=ToolRegistry(),
        first_node=TextNode,
        save_dir=tmp_path,
        config=Config(),
    )
    with pytest.raises(RuntimeError, match="任务"):
        agent.save()
    agent.task = Task()
    path = agent.save()
    assert path.exists()
