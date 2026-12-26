"""从业务模型侧观察调度、归属、暂停和超限行为。"""
from __future__ import annotations

import pytest

from agent.context.compression import (
    BlockThreshold, CompressionEdit, CompressionPolicy, ContextCapacityError, ContextThreshold,
    NoCompression, RoundFinished, SummaryCompression,
)
from agent.nodes.nodes import NodeOutcome
from agent.plugin.mount import Mount
from agent.plugin.registry import PluginRegistry
from agent.plugin.types import Plugin
from agent.role.base import Role
from fixtures.node_examples import TextNode, ToolNode
from llm.reply import Reply, ToolCall
from task_mgr.task import Task


class Script:
    def __init__(self, *replies):
        self.replies = iter(replies)
        self.calls = []

    def chat(self, messages, tools=(), **kwargs):
        self.calls.append((messages, tools))
        return next(self.replies)


class Logs(Plugin):
    compression_triggers = [BlockThreshold(100), RoundFinished()]
    allow_recompress_own = True

    def __init__(self):
        self.requests = []
        self.hook = None

    def match_compression(self, block):
        return block.tool_name == "echo"

    async def compress(self, request):
        self.requests.append(request)
        if self.hook:
            self.hook()
        text = request.blocks[0].messages[0]["content"]
        return CompressionEdit(request.targets, "replace", text[:len(text) // 2])


async def echo(value: str) -> str:
    return value


def batch(text="z" * 600):
    return Reply(tool_calls=(ToolCall("same", "echo", {"value": text}),))


def mounted(*replies, handler=Logs, policy=None):
    registry = PluginRegistry()
    registry.register(handler)
    mount = Mount(None, registry)
    node = ToolNode(tools=[echo], plugins=[handler], compression=policy or CompressionPolicy(
        NoCompression(), [], allow_recent_plugins=[handler],
    ))
    node.task = Task()
    node.llm = Script(*replies)
    mount.apply(node, None)
    return node, mount.compression_plugins((handler,))[0]


async def test_completed_results_keep_protocol_and_recompress_only_on_later_rounds():
    node, plugin = mounted(batch(), batch(), Reply(content="ok"))
    result = await node.run("开始")
    assert result.outcome == NodeOutcome.FINISHED
    assert [r.model_round for r in plugin.requests] == [1, 2, 2, 3, 3]
    assert {r.phase for r in plugin.requests} == {"post_round"}
    assert len({r.blocks[0].group_id for r in plugin.requests}) == 2
    assert node.tool_receipts == {"echo": 2}
    assert node.cursor.completed_tool_ids == ("same", "same")
    second = node.llm.calls[1][0]
    assert second[-2]["tool_calls"][0]["function"]["name"] == "echo"
    assert second[-1] == {"role": "tool", "tool_call_id": "same", "content": "z" * 300}
    assert not any("compressed_by" in m for m in second)


async def test_role_switch_does_not_grant_previous_role_or_another_node_recent_access():
    node, plugin = mounted(batch(), Reply(content="ok"))
    mount = node.mount
    node.plugins = []
    class LogsRole(Role):
        plugins = [Logs]

    mount.apply(node, LogsRole())
    mount.apply(node, None)
    await node.run("开始")
    assert Logs in mount.mounted and not plugin.requests
    second = ToolNode(tools=[echo], plugins=[Logs], compression=CompressionPolicy(NoCompression(), []))
    second.llm = Script(batch(), Reply(content="ok"))
    second.task = node.task
    mount.apply(second, None)
    await second.run("开始")
    assert not plugin.requests


async def test_local_is_consumed_once_fixed_overflow_never_sends():
    node = TextNode(compression=CompressionPolicy(NoCompression(), []))
    node.task = Task()
    node.llm = Script(Reply(content="must not run"))
    node.context_limit = 900
    deliveries = []
    def local():
        deliveries.append(1)
        return {"role": "user", "content": "secret" * 200}
    node.arrangement_context = local
    with pytest.raises(ContextCapacityError) as error:
        await node.run("开始")
    assert error.value.fixed >= 900 and "secret" not in str(error.value)
    assert deliveries == [1] and not node.llm.calls
    assert len(node.context) == 1


async def test_unknown_percent_rejected_but_block_plugin_does_not_need_capacity():
    node = TextNode(compression=CompressionPolicy(SummaryCompression(), [ContextThreshold("80%")]))
    node.llm = Script(Reply(content="no"))
    with pytest.raises(ValueError, match="容量"):
        await node.run("开始")
    assert not node.llm.calls


async def test_revision_conflict_discards_edit_but_does_not_repeat_or_lose_new_input():
    node, plugin = mounted(batch(), Reply(content="ok"))
    plugin.hook = lambda: node._append_input("新输入")
    node.max_rounds = 1
    assert (await node.run("开始")).outcome == NodeOutcome.LIMITED
    assert len(plugin.requests) == 1
    assert node.context[-1]["content"] == "新输入"
    assert node.context[-2]["content"] == "z" * 600


async def test_pause_in_plugin_discards_proposal_and_no_business_request_escapes():
    node, plugin = mounted(batch(), Reply(content="ok"))
    plugin.hook = node.pause
    assert (await node.run("开始")).outcome == NodeOutcome.PAUSED
    assert len(node.llm.calls) == 1 and node.context[-1]["content"] == "z" * 600
    plugin.hook = None
    node.resume()
    assert (await node.run()).outcome == NodeOutcome.FINISHED
    assert [r.model_round for r in plugin.requests] == [1, 2]


async def test_one_batch_two_owners_one_pair_of_notices_and_no_group_summary():
    from events import EventBus, EventTypes

    class First(Logs):
        def match_compression(self, block):
            return block.messages[0]["content"].startswith("a")

    calls = tuple(ToolCall(c, "echo", {"value": c * 180}) for c in "ab")
    node, second = mounted(Reply(tool_calls=calls), policy=CompressionPolicy(
        SummaryCompression(), [RoundFinished()], 0, 0,
    ))
    node.mount.registry.register(First)
    node.plugins = [First, Logs]
    node.mount.apply(node, None)
    first = node.mount.compression_plugins((First,))[0]
    node.bus = EventBus()
    seen = []
    node.bus.subscribe(lambda e: seen.append(e.data["notice"]),
                       [EventTypes.CONTEXT_COMPRESS_STARTED, EventTypes.CONTEXT_COMPRESS_FINISHED])
    node.max_rounds = 1
    assert (await node.run("开始")).outcome == NodeOutcome.LIMITED
    assert len(node.llm.calls) == len(first.requests) == len(second.requests) == 1
    assert [req.blocks[0].messages[0]["tool_call_id"] for req in (first.requests + second.requests)] == ["a", "b"]
    assert first.requests[0].blocks[0].group_id == second.requests[0].blocks[0].group_id
    assert [m["content"] for m in node.context[-2:]] == ["a" * 90, "b" * 90]
    assert len(seen) == 2 and seen[0].tokens_after is None and seen[1].status == "applied"
    assert [edit.conversation_range for edit in seen[1].edits] == [(2, 3), (3, 4)]
    assert "a" * 10 not in repr(seen)


async def test_edits_remain_committed_when_remeasurement_still_forbids_next_send():
    node, plugin = mounted(batch("z" * 1800), Reply(content="不应发送"))
    node.context_limit = 1600
    with pytest.raises(ContextCapacityError) as exc:
        await node.run("开始")
    assert exc.value.tokens >= node.context_limit and len(node.llm.calls) == len(plugin.requests) == 1
    assert node.context[-1]["content"] == "z" * 900


async def test_pre_send_rechecks_capacity_if_finish_handler_changes_limit():
    from events import EventBus, EventTypes

    class PreSend(Logs):
        compression_triggers = [BlockThreshold(10000)]

    node, plugin = mounted(batch(), Reply(content="不应发送"), handler=PreSend)
    node.max_rounds = 1
    await node.run("开始")
    node.extend_rounds(1)
    plugin.compression_triggers = [BlockThreshold(10)]
    node.bus = EventBus()
    node.bus.subscribe(lambda e: setattr(node, "context_limit", 1), [EventTypes.CONTEXT_COMPRESS_FINISHED])
    with pytest.raises(ContextCapacityError):
        await node.one_time_conversation()
    assert len(node.llm.calls) == 1


async def test_configured_timeout_takes_precedence_over_client_default():
    import asyncio
    from types import SimpleNamespace
    from config import Config, LLMConfig

    class Slow(Logs):
        async def compress(self, request):
            await asyncio.sleep(0.05)
            return await super().compress(request)

    node, plugin = mounted(batch(), handler=Slow)
    node.max_rounds = 1
    node.task.agent = SimpleNamespace(config=Config(llm=LLMConfig(timeout=0.005)))
    await node.run("开始")
    assert not plugin.requests and node.context[-1]["content"] == "z" * 600


@pytest.mark.parametrize("failed", [False, True])
async def test_explicit_io_summary_is_pinned_without_changing_tool_result(failed):
    from llm.tools.io import IOInterceptor, IOSummary, io

    class Condense(IOInterceptor):
        def before_call(self, tool_name, arguments):
            return arguments

        def after_call(self, tool_name, result):
            return IOSummary("摘" * 180)

        def on_error(self, tool_name, error):
            raise error

    @io(Condense())
    async def echo(value: str):
        return {"error": "失败"} if failed else value

    node, plugin = mounted(batch(), Reply(content="完成"))
    node.tools = [echo]
    await node.run("开始")
    assert not plugin.requests
    state = node.export_state()
    ToolNode().restore_state(state)
    pins = state["compression"]["blocks"][-2]["pins"]
    original = await node.tool_view.get("echo")(value="原始结果")
    if failed:
        assert "失败" in node.context[-2]["content"] and pins == ["error"]
        assert not node.tool_receipts and original == {"error": "失败"}
    else:
        assert node.context[-2]["content"] == "摘" * 180 and pins == ["io_summary"]
        assert node.tool_receipts == {"echo": 1} and original == "原始结果"
