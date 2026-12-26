"""调用中、提交后和挂起工具的压缩存档。"""
from copy import deepcopy

import pytest

from agent.agent import Agent
from agent.nodes.nodes import NodeOutcome
from config import CompressionConfig, Config
from fixtures.node_examples import TextNode, ToolNode
from llm.reply import Reply, ToolCall
from llm.tools.registry import ToolRegistry
from test_blackbox_node_compression import Logs, Script, batch, mounted


async def _saved():
    node, plugin = mounted(batch())
    node.max_rounds = 1
    assert (await node.run("开始")).outcome == NodeOutcome.LIMITED
    assert len(plugin.requests) == 1
    return node.export_state()


async def test_committed_state_preserves_round_and_owner_without_original_text():
    state = await _saved()
    side = state["compression"]
    row = side["blocks"][-1]
    assert side["schema_version"] == side["post_round_through"] == 1
    assert row["compressed_by"]["key"] == "Logs" and row["version"] == 2
    assert row["round_start"] == row["round_end"] == row["last_attempt_round"] == 1
    assert "zzzz" not in repr(side)
    node, plugin = mounted(Reply(content="完成"))
    node.restore_state(state)
    assert node.export_state()["compression"] == side
    node.extend_rounds(1)
    assert (await node.run()).outcome == NodeOutcome.FINISHED
    assert [r.model_round for r in plugin.requests] == [2]
    assert node.context[-2]["content"] == "z" * 150


async def test_interrupted_attempt_restores_original_and_no_retry_this_round():
    node, plugin = mounted(batch())
    node.max_rounds = 1
    snapshots = []
    plugin.hook = lambda: snapshots.append(node.export_state())
    await node.run("开始")
    saved, = snapshots
    assert saved["compression"]["post_round_through"] == 0
    assert saved["compression"]["blocks"][-1]["last_attempt_round"] == 1
    assert saved["conversation"][-1]["content"] == "z" * 600
    restored, handler = mounted()
    restored.restore_state(saved)
    assert (await restored.run()).outcome == NodeOutcome.LIMITED
    assert not handler.requests and restored.export_state()["compression"]["post_round_through"] == 1


async def test_same_named_changed_plugin_does_not_take_over():
    state = await _saved()
    class Different(Logs):
        allow_recompress_own = True
    Different.__name__ = "Logs"
    node, handler = mounted(Reply(content="完成"), handler=Different)
    node.restore_state(state)
    node.extend_rounds(1)
    await node.run()
    assert not handler.requests and node.context[-2]["content"] == "z" * 300


async def test_inflight_snapshot_closes_only_copy_and_never_replays_unknown():
    node, _ = mounted()
    calls = (ToolCall("a", "echo", {"value": "first"}), ToolCall("b", "echo", {"value": "next"}))
    node.cursor.model_round = 1
    node._append_assistant(Reply(tool_calls=calls))
    node.cursor.pending_tool_calls = calls
    node._inflight_tool_id = "a"
    state = node.export_state()
    assert len(node.context) == 1 and node.cursor.pending_tool_calls == calls
    row = state["compression"]["blocks"][-1]
    assert "unknown" in row["pins"] and row["group_id"] == state["compression"]["blocks"][0]["group_id"]
    restored, plugin = mounted(Reply(content="完成"))
    restored.restore_state(state)
    await restored.run()
    assert restored.cursor.unknown_tool_ids == ("a",) and restored.cursor.completed_tool_ids == ("b",)
    assert all(r.blocks[0].messages[0]["tool_call_id"] == "b" for r in plugin.requests)


async def test_no_compression_key_is_the_only_legacy_path():
    state = await _saved()
    state.pop("compression")
    node, plugin = mounted(Reply(content="完成"))
    node.restore_state(state)
    node.extend_rounds(1)
    await node.run()
    assert not plugin.requests
    assert all(b["source"] == "legacy" for b in node.export_state()["compression"]["blocks"][:-1])


async def test_invalid_new_metadata_refuses_restore_instead_of_erasing_ownership():
    saved = await _saved()
    for mutate in (
        lambda d: d.update(schema_version=2), lambda d: d.update(post_round_through=2),
        lambda d: d.update(revision=-1), lambda d: d["blocks"].pop(),
        lambda d: d["blocks"][-1].update(id=d["blocks"][0]["id"]),
        lambda d: d["blocks"][-1].update(version=False),
        lambda d: d["blocks"][-1].update(last_attempt_round=0),
        lambda d: d["blocks"][-1].update(compressed_by=None),
        lambda d: d["blocks"][-1].update(tool_name="other"),
        lambda d: d["blocks"][-1].update(source="assistant"),
        lambda d: d["blocks"][-1].update(round_end=9),
        lambda d: d["blocks"][-1].update(group_id="other"),
    ):
        bad = deepcopy(saved)
        mutate(bad["compression"])
        with pytest.raises(ValueError, match="compression"):
            ToolNode().restore_state(bad)
    for invalid in (None, {}, [], ""):
        with pytest.raises(ValueError, match="compression"):
            ToolNode().restore_state({**saved, "compression": invalid})


def test_agent_from_file_requires_exact_tokenizer(tmp_path):
    args = dict(llm=Script(), tools=ToolRegistry(), first_node=TextNode, save_dir=tmp_path)
    original = Agent(**args)
    original.initialize()
    saved = original.save()
    config = Config(compression=CompressionConfig(count_mode="exact"))
    with pytest.raises(ValueError, match="tokenizer"):
        Agent.from_file(saved, **args, config=config)
    restored = Agent.from_file(saved, **args, config=config, tokenizer=len)
    assert restored.counter.tokenizer is len


@pytest.mark.parametrize("change", ["arguments", "completed", "cursor"])
def test_pending_tool_calls_must_match_the_original_batch(change):
    node, _ = mounted()
    calls = (ToolCall("a", "echo", {"value": "first"}), ToolCall("b", "echo", {"value": "next"}))
    node.cursor.model_round = 1
    node._append_assistant(Reply(tool_calls=calls))
    node.cursor.pending_tool_calls = calls
    node._inflight_tool_id = "a"
    state = node.export_state()
    if change == "arguments":
        state["pending_tool_calls"][0]["arguments"]["value"] = "different"
    elif change == "completed":
        state["pending_tool_calls"].insert(0, {"id": "a", "name": "echo", "arguments": {"value": "first"}})
    else:
        state["next_tool_index"] = 0
    with pytest.raises(ValueError, match="pending_tool_calls|next_tool_index"):
        ToolNode().restore_state(state)


async def test_restore_during_plugin_execution_invalidates_identical_revision():
    node, plugin = mounted(batch())
    node.max_rounds = 1
    plugin.hook = lambda: node.restore_state(node.export_state())
    assert (await node.run("开始")).outcome == NodeOutcome.LIMITED
    assert len(plugin.requests) == 1
    assert node.context[-1]["content"] == "z" * 600
    assert node.export_state()["compression"]["blocks"][-1]["last_attempt_round"] == 1


async def test_wake_input_after_pending_tools_does_not_split_the_group_or_become_task():
    node, _ = mounted(Reply(content="收到"))
    node._append_input("原始任务")
    node.cursor.model_round = 1
    reply = batch()
    node._append_assistant(reply)
    node.cursor.pending_tool_calls = reply.tool_calls
    node.cursor.inputs_delivered = False
    await node.run("唤醒指示")
    state = node.export_state()
    assert [m["role"] for m in state["conversation"]] == ["user", "assistant", "tool", "user", "assistant"]
    rows = state["compression"]["blocks"]
    assert rows[0]["pins"] == ["task"] and rows[3]["pins"] == [] and rows[3]["round_end"] == 2
    ToolNode().restore_state(state)


def test_agent_hosts_pure_compression_plugins_without_a_container_and_rebinds(tmp_path):
    import asyncio
    from agent.context.compression import CompressionPolicy, NoCompression
    from agent.plugin.mount import requires_server
    from test_blackbox_node_compression import echo

    class LocalLogsNode(ToolNode):
        plugins = [Logs]
        tools = [echo]
        compression = CompressionPolicy(NoCompression(), [], allow_recent_plugins=[Logs])

    args = dict(tools=ToolRegistry(), first_node=LocalLogsNode, save_dir=tmp_path, plugins=[Logs])
    agent = Agent(llm=Script(batch()), **args)
    agent.initialize()
    key = agent.arrangement.start_node(LocalLogsNode, inputs="开始").node_id
    node = agent.arrangement.nodes[key]
    assert node.mount is not None and not requires_server(Logs)
    assert agent.server is None and not agent.task.container.started
    node.max_rounds = 1
    assert asyncio.run(node.run("开始")).outcome == NodeOutcome.LIMITED
    assert node.context[-1]["content"] == "z" * 300
    restored = Agent.from_file(agent.save(), llm=Script(Reply(content="完成")), **args)
    other = restored.task.nodes[key]
    assert other.mount is restored.mount and other.mount is not agent.mount
    other.extend_rounds(1)
    assert asyncio.run(other.run()).outcome == NodeOutcome.FINISHED
    assert other.context[-2]["content"] == "z" * 150
    restored.terminate()
    agent.terminate()


@pytest.mark.parametrize("complete", [True, False])
async def test_restore_rejects_missing_delivery_and_forged_delivery_on_tool(complete):
    from agent.context.compression import CompressionPolicy, NoCompression

    node, _ = mounted(Reply(content="完成") if complete else batch(), policy=CompressionPolicy(NoCompression(), []))
    node.max_rounds = 1
    await node.run("开始")
    state = node.export_state()
    state["compression"]["blocks"][-1]["pins"] = [] if complete else ["delivery"]
    with pytest.raises(ValueError, match="pins"):
        ToolNode().restore_state(state)


async def test_registration_captures_module_helpers_before_first_match(tmp_path, monkeypatch):
    import importlib
    import sys

    name = "_temporary_compression_logs"
    path = tmp_path / (name + ".py")
    source = (
        "from test_blackbox_node_compression import Logs\n\n"
        "def allowed():\n    return True\n\n"
        "class LocalLogs(Logs):\n"
        "    def match_compression(self, block):\n"
        "        return allowed() and super().match_compression(block)\n"
    )
    path.write_text(source, encoding="utf-8")
    monkeypatch.syspath_prepend(str(tmp_path))
    module = importlib.import_module(name)
    try:
        first, _ = mounted(batch(), handler=module.LocalLogs)
        first.max_rounds = 1
        path.write_text(source.replace("return True", "return not False"), encoding="utf-8")
        await first.run("开始")
        saved = first.export_state()
        assert saved["compression"]["blocks"][-1]["compressed_by"]
        other, plugin = mounted(Reply(content="结束"), handler=importlib.reload(module).LocalLogs)
        other.restore_state(saved)
        other.extend_rounds(1)
        await other.run()
        assert not plugin.requests
    finally:
        sys.modules.pop(name, None)


async def test_failed_match_is_reserved_before_awaiting_another_block():
    class FailSecond(Logs):
        def match_compression(self, block):
            if block.messages[0]["tool_call_id"] == "b":
                raise ValueError("匹配失败")
            return True

    reply = Reply(tool_calls=tuple(ToolCall(key, "echo", {"value": key * 500}) for key in ("a", "b")))
    node, plugin = mounted(reply, handler=FailSecond)
    node.max_rounds = 1
    saved = []
    plugin.hook = lambda: saved.append(node.export_state())
    await node.run("开始")
    assert saved[0]["compression"]["blocks"][-1]["last_attempt_round"] == 1
