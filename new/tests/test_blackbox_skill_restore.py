from __future__ import annotations

import asyncio
import os
import pickle
import subprocess
import sys
from contextlib import contextmanager
from copy import deepcopy
from pathlib import Path

import pytest

from agent.agent import Agent
from agent.nodes.nodes import Node, NodeContract, NodeOutcome
from agent.resources import AgentResources
from config import Config
from llm.reply import Reply, ToolCall
from llm.tools.registry import ToolRegistry
from task_mgr.store import TaskStore
from test_blackbox_skill_context import Chat, package, pick


class Worker(Node):
    contract = NodeContract("读取", ("input",), "结果", ("load_skill", "pause", "read"), "已读取")


def args(root, llm):
    return dict(first_node=Worker, save_dir=root, llm=llm, tools=ToolRegistry(), config=Config(),
                resources=AgentResources(system_skills_dir=root / "sys", user_skills_dir=root / "user"))


async def run_to_pause(agent, *, disable=None):
    async def pause():
        node.pause(immediate=True)
        return "ok"

    agent.tools.register(pause)
    agent.initialize()
    if disable:
        agent.skill_registry.disable(disable)
    # 不在事件循环内创建，避免 AutoNode 自动调度后又手工调用同一节点。
    entry = await asyncio.to_thread(agent.arrangement.start_node, Worker, "开始")
    node = agent.task.nodes[entry.node_id]
    assert (await node.run("开始")).outcome == NodeOutcome.PAUSED
    return node


async def paused(root):
    report = package(root / "sys")
    (report / "data").write_text("v1")
    package(root / "user", "charts", "CHARTS-TEXT")
    batch = Reply(tool_calls=(pick(), ToolCall("b", "pause"), ToolCall("c", "read")))
    agent = Agent(**args(root, Chat(batch)))

    node = await run_to_pause(agent)
    assert node.cursor.next_tool_index == 2
    saved = agent.save()
    old = agent.skill_registry.get("report")
    package(root / "sys", body="REPORT-V2")
    (report / "data").write_text("v2")
    return saved, old, node


async def test_resume_pinned_batch(tmp_path):
    saved, old, _ = await paused(tmp_path)
    state = TaskStore(tmp_path).load(saved).nodes[0].runtime_data
    assert old.digest in repr(state["skills"]) and str(tmp_path) not in repr(state["skills"])
    assert "REPORT-V1" not in repr(state) and "CHARTS-TEXT" not in repr(state)
    # 使用全新解释器和新注册表，不能依赖内存里的冻结视图。
    tests = Path(__file__).resolve().parent
    env = dict(os.environ, PYTHONPATH=os.pathsep.join((str(tests.parent), str(tests))))
    result = await asyncio.to_thread(
        subprocess.run, [sys.executable, "-c",
                         "import asyncio, sys; from pathlib import Path; "
                         "from test_blackbox_skill_restore import resume_batch; "
                         "asyncio.run(resume_batch(Path(sys.argv[1])))", str(saved)],
        env=env, capture_output=True, text=True, timeout=20,
    )
    assert result.returncode == 0, result.stderr


async def resume_batch(saved: Path) -> None:
    tmp_path = saved.parent
    chat = Chat(Reply(tool_calls=(ToolCall("d", "read"),)), Reply(content="完成"))
    opts = args(tmp_path, chat)
    seen, targets = [], []

    async def read():
        return "ok"

    opts["tools"].register(read)
    app = Agent.from_file(saved, **opts)
    assert not chat.calls
    node, = app.task.nodes.values()
    bind = app.task.container.bind_skills

    @contextmanager
    def observe(mounts):
        seen.append((mounts[0].source / "data").read_text())
        targets.append([m.target for m in mounts])
        with bind(mounts):
            yield

    app.task.container.bind_skills = observe
    assert (await node.run()).outcome == NodeOutcome.FINISHED
    assert seen == ["v1", "v2"]
    assert targets == [["/skills/report"], ["/skills/report", "/skills/charts"]]
    assert node.cursor.completed_tool_ids == ("pick", "b", "c", "d")
    assert "REPORT-V2" in chat.calls[0][0] and "CHARTS-TEXT" in chat.calls[0][0]
    assert "pinned_view" not in node.export_state()["skills"]


async def test_missing_version(tmp_path):
    saved, old, node = await paused(tmp_path)
    (old.path / "data").unlink()
    with pytest.raises(ValueError, match="report.*" + old.digest):
        Agent.from_file(saved, **args(tmp_path, Chat()))
    with pytest.raises(ValueError, match="report"):
        node.task.agent.save()


async def test_missing_catalog_rejects_unfinished_batch(tmp_path):
    saved, old, _ = await paused(tmp_path)
    state = TaskStore(tmp_path).load(saved).nodes[0].runtime_data
    ref = state["skills"]["pinned_view"]["catalog"]
    (old.path.parents[1] / (ref + ".json")).unlink()
    with pytest.raises(ValueError, match="目录清单.*" + ref):
        Agent.from_file(saved, **args(tmp_path, Chat()))


async def user_only_batch(root):
    package(root / "user", "charts")
    package(root / "user", "other")
    chat = Chat(Reply(tool_calls=(pick(),)), Reply(tool_calls=(ToolCall("b", "pause"), ToolCall("c", "read"))))
    opts = args(root, chat)
    opts["resources"] = AgentResources(user_skills_dir=root / "user")
    app = Agent(**opts)
    node = await run_to_pause(app, disable="other")
    assert node.cursor.model_round == 2 and node.cursor.pending_tool_calls[0].name == "read"
    snapshot = TaskStore(root).load(app.save())
    state = snapshot.nodes[0].runtime_data
    assert state["tool_receipts"]["load_skill"] == 1 and state["skills"]["picks"]
    opts.update(llm=Chat(Reply(content="不应调用")), tools=ToolRegistry())
    return snapshot, state, opts


@pytest.mark.parametrize("missing", ["skills", "skill_controls"])
async def test_user_only_incomplete_snapshot_rejected(tmp_path, missing):
    snapshot, state, opts = await user_only_batch(tmp_path)
    if missing == "skills":
        del state["skills"]
    else:
        assert "other" in snapshot.skill_controls["disabled"]
        snapshot.skill_controls.clear()
    with pytest.raises(ValueError, match=missing):
        TaskStore(tmp_path).save_checkpoint(snapshot)
    # 模拟已落盘的检查点丢字段，不经过保存时的校验。
    broken = tmp_path / "broken.save"
    broken.write_bytes(pickle.dumps(snapshot))
    with pytest.raises(ValueError, match=missing):
        Agent.from_file(broken, **opts)
    assert not opts["llm"].calls


async def test_legacy_pending_user_choice_requires_version(tmp_path):
    _, state, opts = await user_only_batch(tmp_path)
    del state["skills"]
    legacy = Worker()
    legacy.restore_state(state)
    app = Agent(**opts)
    app.initialize()
    legacy.skill_registry, legacy.llm = app.skill_registry, opts["llm"]
    with pytest.raises(ValueError, match="缺少原技能版本"):
        await legacy.run()
    assert not legacy.llm.calls


async def test_legacy_pending_cannot_guess_version(tmp_path):
    saved, _, original = await paused(tmp_path)
    state = TaskStore(tmp_path).load(saved).nodes[0].runtime_data
    del state["skills"]
    node = Worker()
    node.restore_state(state)
    node.skill_registry, node.llm = original.skill_registry, Chat()
    with pytest.raises(ValueError, match="缺少原技能版本"):
        await node.run()
    assert not node.llm.calls


async def test_choice_must_come_from_the_bound_catalog(tmp_path):
    saved, _, original = await paused(tmp_path)
    state = TaskStore(tmp_path).load(saved).nodes[0].runtime_data
    state["skills"]["picks"] = [("user", "other", 0)]
    node = Worker()
    node.restore_state(state)
    node.skill_registry, node.llm = original.skill_registry, Chat()
    with pytest.raises(ValueError, match="选用"):
        await node.run()
    assert not node.llm.calls


async def test_invalid_state_cannot_be_legacy(tmp_path):
    saved, _, _ = await paused(tmp_path)
    state = TaskStore(tmp_path).load(saved).nodes[0].runtime_data
    for change in (lambda d: d.update(schema_version=True), lambda d: d.update(picks=[("user", "../charts", 0)]),
                   lambda d: d.update(picks=[("user", "charts", 0), ("user", "other", 0)]),
                   lambda d: d["pinned_view"].update(round=4), lambda d: d.pop("pinned_view")):
        bad = deepcopy(state)
        change(bad["skills"])
        with pytest.raises(ValueError, match="skills"):
            Worker().restore_state(bad)


def test_skill_controls(tmp_path):
    package(tmp_path / "sys")
    package(tmp_path / "user", "charts")
    package(tmp_path / "user", "other")
    app = Agent(**args(tmp_path, Chat()))
    app.initialize()
    app.skill_registry.disable("charts")
    app.skill_registry.remove("other")
    saved = app.save()
    restored = Agent.from_file(saved, **args(tmp_path, Chat()))
    assert not restored.skill_registry.get("charts").enabled
    assert "other" not in restored.skill_registry.names()
    assert restored.skill_registry.epoch("charts") == 1
