"""工具输出摘要：只改变回填正文，不改变实际工具调用。"""
import asyncio
import json
import threading
from typing import Any

import pytest

from agent.arrange.auto_node.node_state import NodeRecord
from agent.arrange.gate_conditions import GateManager, GateRegistry
from agent.arrange.gates import GateCondition, GateSource, HintMode, tool
from agent.nodes.nodes import Node, NodeContract, NodeOutcome
from events.bus import EventBus
from events.contracts import EventTypes
from events.envelope import Verdict
from llm import LLMClient, Reply, ToolCall, tools
from llm.pool import pool_for
from task_mgr.task import Task


async def test_summary_parameter_is_local_to_model_spec() -> None:
    local = tools.ToolOutputSummary(threshold=0)

    @tools.io(local)
    @tools.io(tools.ToolOutputSummary())
    def echo(value: str, **kwargs: Any) -> dict[str, Any]:
        return {"value": value, **kwargs}

    registry = tools.ToolRegistry()
    spec = tools.make_spec(echo)
    registry.register(echo, spec)
    registry.use(tools.ToolOutputSummary())
    view = registry.merged([])
    params = view.specs_for_model()[0]["function"]["parameters"]
    assert params["properties"]["summary_focus"]["type"] == "string"
    assert params["properties"]["summary_focus"]["description"]
    assert params["required"] == ["value"]
    assert spec == tools.make_spec(echo)
    assert view.get("echo").output_summary is local
    arguments = {"value": "原文", "summary_focus": "找名称"}
    assert await view.get("echo")(**arguments) == {"value": "原文"}
    assert arguments["summary_focus"] == "找名称"
    assert await registry.get("echo")(value="原文") == {"value": "原文"}


async def test_focus_does_not_become_an_input_to_business_io() -> None:
    seen = []

    class Record(tools.IOInterceptor):
        def before_call(self, tool_name: str, arguments: dict[str, Any]) -> dict[str, Any]:
            seen.append(dict(arguments))
            return arguments

        def after_call(self, tool_name: str, result: Any) -> Any:
            return result + "经处理"

        def on_error(self, tool_name: str, error: BaseException) -> Any:
            raise error

    @tools.io(tools.ToolOutputSummary())
    def echo(value: str) -> str:
        return value

    registry = tools.ToolRegistry()
    registry.use(Record())
    registered = registry.register(echo, tools.make_spec(echo))
    assert await registered(value="原文", summary_focus="关注点") == "原文经处理"
    assert seen == [{"value": "原文"}]


def test_summary_with_manual_spec_needs_no_introspectable_signature() -> None:
    import time

    registry = tools.ToolRegistry()
    registry.use(tools.ToolOutputSummary())
    registered = registry.register(time.time, {"name": "time"})
    assert "summary_focus" in registered.spec_for_model()["parameters"]["properties"]


async def test_unconfigured_tool_keeps_its_business_parameter() -> None:
    def echo(summary_focus: str) -> str:
        return summary_focus

    spec = tools.make_spec(echo)
    registry = tools.ToolRegistry()
    tool = registry.register(echo, spec)
    assert tool.spec_for_model() == spec
    assert await tool(summary_focus="业务字段") == "业务字段"
    registry.use(tools.ToolOutputSummary())
    with pytest.raises(ValueError, match="summary_focus"):
        registry.specs_for_model()


def test_tuple_required_in_handwritten_spec_is_checked_without_mutating_source() -> None:
    def echo(**kwargs: Any) -> Any:
        return kwargs

    registry = tools.ToolRegistry()
    registry.use(tools.ToolOutputSummary())
    spec: dict[str, Any] = {
        "name": "echo", "parameters": {"properties": {"key": {"type": "string"}}, "required": ("key",)},
    }
    registered = registry.register(echo, spec)
    params = registered.spec_for_model()["parameters"]
    assert "summary_focus" in params["properties"] and params["required"] == ["key"]
    assert spec["parameters"]["required"] == ("key",)


@pytest.mark.parametrize("params", [{"required": ("summary_focus",)}, {"required": "summary_focus"},
                                    {"properties": []}, None])
def test_manual_spec_cannot_hide_conflicts_or_silently_skip_summary(params: Any) -> None:
    def echo(**kwargs: Any) -> Any:
        return kwargs

    registry = tools.ToolRegistry()
    registry.use(tools.ToolOutputSummary())
    registry.register(echo, {"name": "echo", "parameters": params})
    with pytest.raises(ValueError, match="summary_focus"):
        registry.specs_for_model()


def test_summary_survives_io_between_two_bind_decorators() -> None:
    class NoArgs(tools.BoundProcessor):
        def arguments(self) -> tuple[tools.BoundArgument, ...]:
            return ()

    local = tools.ToolOutputSummary()

    @tools.bind(NoArgs())
    @tools.io(local)
    @tools.bind(NoArgs())
    def echo() -> str:
        return "输出"

    registry = tools.ToolRegistry()
    registered = registry.register(echo, {"name": "echo"})
    assert registered.output_summary is local
    assert "summary_focus" in registered.spec_for_model()["parameters"]["properties"]


def test_summary_detects_hidden_conflicts_and_preserves_bind_fields() -> None:
    class Extra(tools.BoundProcessor):
        def __init__(self, name: str):
            self.name = name

        def arguments(self) -> tuple[tools.BoundArgument, ...]:
            return (tools.BoundArgument("limit", 2, type_name="integer"),
                    tools.BoundArgument(self.name, visible_to_model=False))

    def echo(**kwargs: Any) -> dict[str, Any]:
        return kwargs

    registry = tools.ToolRegistry()
    bare = {"name": "echo"}
    assert tools.ToolRegistry().register(tools.bind(Extra("private"))(echo), bare).spec_for_model() == bare
    registry.use(tools.ToolOutputSummary())
    registry.register(tools.bind(Extra("private"))(echo), tools.make_spec(echo))
    fields = registry.specs_for_model()[0]["function"]["parameters"]["properties"]
    assert set(fields) == {"limit", "summary_focus"} and fields["limit"]["default"] == 2
    local = tools.ToolOutputSummary()
    wrapped = tools.bind(Extra("private"))(tools.io(local)(echo))
    assert tools.ToolRegistry().register(wrapped).output_summary is local

    def hidden(summary_focus: str = "") -> str:
        return summary_focus

    for func in (hidden, tools.bind(Extra("summary_focus"))(echo)):
        registry = tools.ToolRegistry()
        registry.use(tools.ToolOutputSummary())
        tool = registry.register(func, {"name": "other"}, name="other")
        with pytest.raises(ValueError, match="summary_focus"):
            tool.spec_for_model()


def test_summary_respects_node_decorators_and_bare_specs() -> None:
    local = tools.ToolOutputSummary()

    @tools.io(local)
    def echo() -> str:
        return "输出"

    registry = tools.ToolRegistry()
    registry.use(tools.ToolOutputSummary())
    assert registry.merged([echo]).get("echo").output_summary is local
    spec = {"name": "echo"}
    tool = registry.register(echo, spec)
    assert "summary_focus" in tool.spec_for_model()["parameters"]["properties"]
    assert spec == {"name": "echo"}


@pytest.mark.parametrize("value", [-1, True, 2.5, "4000"])
def test_summary_threshold_is_a_nonnegative_integer(value: Any) -> None:
    with pytest.raises(ValueError, match="threshold"):
        tools.ToolOutputSummary(threshold=value)


class SummaryNode(Node):
    contract = NodeContract("检查工具回填", ("input",), "答复", ("echo", "python_script"), "非空")


class Offline(LLMClient):
    """只消费预设回复，记录业务与摘要请求，不创建网络客户端。"""

    def __init__(self, *replies: Reply | Exception):
        self.replies = iter(replies)
        self.calls: list[dict[str, Any]] = []

    def chat(self, messages: Any, tools: Any = (), task_id: Any = None, node_id: Any = None) -> Reply:
        self.calls.append(dict(messages=messages, tools=tools, task_id=task_id, node_id=node_id))
        reply = next(self.replies, RuntimeError("多余的模型请求"))
        if isinstance(reply, Exception):
            raise reply
        return reply


def make_node(output: Any, summary: tools.ToolOutputSummary, *calls: ToolCall) -> SummaryNode:
    def echo(**kwargs: Any) -> Any:
        if isinstance(output, Exception):
            raise output
        return output

    registry = tools.ToolRegistry()
    registry.register(echo, tools.make_spec(echo, name=calls[0].name), name=calls[0].name)
    registry.use(summary)
    node = SummaryNode(shared_tools=registry)
    node.llm = Offline(Reply(tool_calls=calls), Reply("完成"))
    return node


def results(node: Node) -> list[Any]:
    return [m["content"] for m in node.context if m["role"] == "tool"]


@pytest.mark.parametrize("summary_first", [True, False])
async def test_summary_never_overrides_business_error_translation(summary_first: bool) -> None:
    class Translate(tools.IOInterceptor):
        def before_call(self, tool_name: str, arguments: dict[str, Any]) -> dict[str, Any]:
            return arguments

        def after_call(self, tool_name: str, result: Any) -> Any:
            return result

        def on_error(self, tool_name: str, error: BaseException) -> Any:
            raise ValueError("业务错误") from error

    def echo() -> str:
        raise RuntimeError("原始异常")

    registry = tools.ToolRegistry()
    client = Offline(Reply("不应请求"))
    summary = tools.ToolOutputSummary(client, threshold=0)
    for interceptor in ((summary, Translate()) if summary_first else (Translate(), summary)):
        registry.use(interceptor)
    registered = registry.register(echo, tools.make_spec(echo))
    with pytest.raises(ValueError, match="业务错误"):
        await registered(summary_focus="提取")
    node = SummaryNode(shared_tools=registry)
    node.llm = Offline(Reply(tool_calls=(ToolCall("c", "echo"),)), Reply("结束"))
    await node.run()
    assert json.loads(results(node)[0]) == {"error": "业务错误"}
    assert not client.calls and not node.tool_receipts


@pytest.mark.parametrize("size,focus,expected", [
    (4000, None, False), (4000, "", False), (4001, None, True), (4001, "  ", True),
    (1, "关注点", True), (0, "关注点", False),
])
async def test_summary_selects_mode_by_focus_or_length(size: int, focus: str | None, expected: bool) -> None:
    output = "字" * size
    client = Offline(Reply(" 摘要正文 "))
    args = {} if focus is None else {"summary_focus": focus}
    node = make_node(output, tools.ToolOutputSummary(client), ToolCall("c", "echo", args))
    assert (await node.run()).outcome is NodeOutcome.FINISHED
    assert results(node) == ["摘要正文" if expected else output]
    assert len(client.calls) == int(expected)
    assert node.tool_receipts == {"echo": 1} and node.cursor.model_round == 2


async def test_one_shot_uses_node_client_without_history_or_business_arguments() -> None:
    raw = {"名称": "唯一原始输出", "条数": 1}
    args = {"summary_focus": " 只取数量 ", "path": "内部路径"}
    calls = (ToolCall("a", "echo", args), ToolCall("b", "echo", {"summary_focus": "只取名称"}),
             ToolCall("c", "echo"))
    node = make_node(raw, tools.ToolOutputSummary(threshold=100), *calls)
    node.task = Task()
    client = Offline(Reply(tool_calls=calls), Reply("1"), Reply("名称"), Reply("完成"))
    node.llm = client
    await node.run("业务历史")
    assert len(client.calls) == 4 and node.cursor.model_round == 2
    serialized = json.dumps(raw, ensure_ascii=False)
    for request, focus in zip(client.calls[1:3], ["只取数量", "只取名称"]):
        assert request["tools"] == ()
        assert request["task_id"] == node.task.task_id and request["node_id"] == node.node_id
        system, user = request["messages"]
        assert system["role"] == "system" and user["role"] == "user"
        assert "业务历史" not in str(request) and "内部路径" not in str(request)
        assert json.loads(user["content"]) == {"tool": "echo", "summary_focus": focus, "output": serialized}
    messages = [m for m in client.calls[-1]["messages"] if m["role"] == "tool"]
    assert [(m["tool_call_id"], m["content"]) for m in messages] == [("a", "1"), ("b", "名称"), ("c", serialized)]
    assert len(node.context) == 6 and node.tool_receipts == {"echo": 3}


@pytest.mark.parametrize("reply", [Reply("原文"), Reply("回复更长")])
async def test_compression_must_shorten_content(reply: Reply) -> None:
    client = Offline(reply)
    node = make_node("原文", tools.ToolOutputSummary(client, threshold=1), ToolCall("c", "echo"))
    await node.run()
    assert len(client.calls) == 1 and results(node) == ["原文"]


@pytest.mark.parametrize("focus", ["", "只取行号"])
@pytest.mark.parametrize("reply", [RuntimeError("不可用"), Reply("  "), Reply("短", finish_reason="tool_calls"),
                                   Reply("短", tool_calls=(ToolCall("other", "echo"),))])
async def test_invalid_summary_falls_back_once(focus: str, reply: Reply | Exception) -> None:
    client = Offline(reply)
    call = ToolCall("c", "echo", {"summary_focus": focus})
    node = make_node("保留原文", tools.ToolOutputSummary(client, threshold=0), call)
    await node.run()
    assert len(client.calls) == 1 and results(node) == ["保留原文"]
    assert node.cursor.completed_tool_ids == ("c",) and node.tool_receipts == {"echo": 1}


@pytest.mark.parametrize("focus", ["", "找原因"])
@pytest.mark.parametrize("name,output,success", [
    ("echo", "  ", True), ("echo", {"error": ""}, False), ("echo", ValueError("失败"), False),
    ("python_script", {"success": False, "error": ""}, False),
    ("python_script", {"success": True, "error": ""}, True),
])
async def test_summary_uses_original_success_and_skips_blank_output(
    focus: str, name: str, output: Any, success: bool,
) -> None:
    client = Offline(Reply("摘要"))
    node = make_node(output, tools.ToolOutputSummary(client, threshold=0),
                     ToolCall("c", name, {"summary_focus": focus}))
    await node.run()
    assert node.tool_receipts == ({name: 1} if success else {})
    assert bool(client.calls) == (success and name == "python_script")
    if client.calls:
        assert results(node) == ["摘要"]
        assert "success" not in str(node.export_state())
    elif not success:
        assert "error" in json.loads(results(node)[0])
    else:
        assert results(node) == [output]


def observe_gate(node: SummaryNode, verdict: Verdict) -> list[Any]:
    seen: list[Any] = []

    class Check(GateCondition):
        hint_mode = HintMode.IO

        def watch(self):
            return [tool("echo")]

        def check(self, source: GateSource) -> bool:
            seen.append(source.payload["result"])
            return True

        def reason(self, source: GateSource) -> str:
            return "检查工具结果"

        def prompt(self, source: GateSource) -> str:
            return source.payload["arguments"].get("tag", "保留此提示")

    node.task = Task()
    node.task.records[node.node_id] = NodeRecord(node.node_id, SummaryNode)
    bus = EventBus()
    bus.subscribe(lambda _: verdict, EventTypes.GATE_TRIGGERED, wait=True)
    gates = GateRegistry()
    gates.register(Check())
    node.bus = bus
    node.gate_manager = GateManager(gates, bus)
    return seen


@pytest.mark.parametrize("focus", ["", "找到数量"])
@pytest.mark.parametrize("verdict", [Verdict.CONTINUE, Verdict.PAUSE, Verdict.ABORT])
async def test_gate_observes_original_result_before_summary_and_keeps_its_hint(focus: str, verdict: Verdict) -> None:
    client = Offline(Reply("3"))
    raw = {"数量": 3}
    node = make_node(raw, tools.ToolOutputSummary(client, threshold=0),
                     ToolCall("c", "echo", {"summary_focus": focus}))
    seen = observe_gate(node, verdict)
    outcome = (await node.run()).outcome
    assert seen == [raw] and node.tool_receipts == {"echo": 1}
    assert outcome is {Verdict.CONTINUE: NodeOutcome.FINISHED, Verdict.PAUSE: NodeOutcome.PAUSED,
                       Verdict.ABORT: NodeOutcome.ABORTED}[verdict]
    allowed = verdict is Verdict.CONTINUE
    assert len(client.calls) == int(allowed) and "保留此提示" not in str(client.calls)
    body = "3" if allowed else json.dumps(raw, ensure_ascii=False)
    assert results(node) == [body + "\n\n[Check] 保留此提示"]


async def test_concurrent_nodes_share_configuration_not_focus() -> None:
    class Extract(Offline):
        def chat(self, messages: Any, **kwargs: Any) -> Reply:
            data = json.loads(messages[1]["content"])
            return Reply(data["summary_focus"] + ":" + data["output"])

    ready = asyncio.Event()
    entered: list[str] = []
    client = Extract()

    @tools.io(tools.ToolOutputSummary(client))
    async def echo(value: str) -> str:
        entered.append(value)
        if len(entered) == 2:
            ready.set()
        await asyncio.wait_for(ready.wait(), 3)
        return value

    registry = tools.ToolRegistry()
    other = Offline(Reply("错误配置"))
    registry.use(tools.ToolOutputSummary(other))
    registry.register(echo, tools.make_spec(echo))
    nodes = [SummaryNode(shared_tools=registry) for _ in range(2)]
    for node, value in zip(nodes, ("甲", "乙")):
        call = ToolCall(value, "echo", {"value": value, "summary_focus": "提取" + value})
        node.llm = Offline(Reply(tool_calls=(call,)), Reply("完成"))
    await asyncio.gather(*(node.run() for node in nodes))
    assert [results(node) for node in nodes] == [["提取甲:甲"], ["提取乙:乙"]]
    assert not other.calls


async def test_cancel_while_summarizing_leaves_no_replay_or_locked_checkpoint() -> None:
    loop = asyncio.get_running_loop()
    started = asyncio.Event()
    release = threading.Event()
    workers: list[int] = []

    class Blocking(Offline):
        def chat(self, messages: Any, **kwargs: Any) -> Reply:
            workers.append(threading.get_ident())
            loop.call_soon_threadsafe(started.set)
            release.wait(5)
            return Reply("迟到的摘要")

    client = Blocking()
    worker = await pool_for(client, 1).run(threading.get_ident)
    config = tools.ToolOutputSummary(client, threshold=0)
    call = ToolCall("c", "echo")
    node = make_node("原始输出", config, call)
    running = asyncio.create_task(node.run())
    running.add_done_callback(lambda _: started.set())
    try:
        await asyncio.wait_for(started.wait(), 3)
        assert workers == [worker] and not running.done()

        def save():
            with node.checkpoint_lock:
                return node.export_state()

        state = await asyncio.wait_for(asyncio.to_thread(save), 2)
        running.cancel()
        with pytest.raises(asyncio.CancelledError):
            await running
    finally:
        release.set()
    assert state["unknown_tool_ids"] == ["c"] and not state["pending_tool_calls"]
    restored = make_node("不应重放", config, call)
    restored.restore_state(state)
    restored.llm = Offline(Reply("结束"))
    await restored.run()
    assert not restored.tool_receipts and workers == [worker]


@pytest.mark.parametrize("restore_snapshot", [False, True], ids=["same-instance", "snapshot"])
async def test_pause_during_summary_keeps_gate_hints_with_their_own_call(restore_snapshot: bool) -> None:
    class Interrupted(Offline):
        def chat(self, messages: Any, **kwargs: Any) -> Reply:
            raise asyncio.CancelledError

    first = ToolCall("a", "echo", {"summary_focus": "提取", "tag": "甲的提示"})
    second = ToolCall("b", "echo", {"tag": "乙的提示"})
    config = tools.ToolOutputSummary(Interrupted())
    node = make_node("原文", config, first, second)
    observe_gate(node, Verdict.CONTINUE)
    with pytest.raises(asyncio.CancelledError):
        await node.run()
    node.pause(immediate=True)
    if restore_snapshot:
        state = node.export_state()
        node = make_node("原文", config, first, second)
        node.restore_state(state)
        node.llm = Offline(Reply("完成"))
        observe_gate(node, Verdict.CONTINUE)
    else:
        node.mark_pending_unknown(inflight_only=True)
    node.resume()
    assert (await node.run()).outcome is NodeOutcome.FINISHED
    assert node.cursor.unknown_tool_ids == ("a",) and node.cursor.completed_tool_ids == ("b",)
    assert node.tool_receipts == {"echo": 1}
    unknown, completed = results(node)
    assert completed == "原文\n\n[Check] 乙的提示"
    assert "不得重放" in unknown and unknown.endswith("[Check] 甲的提示")


@pytest.mark.parametrize("reply, body, pins", [
    (Reply("三项"), "三项", ["io_summary", "gate"]),
    (RuntimeError("不可用"), "原始结果共三项", ["gate"]),
    (Reply("没有变短的摘要"), "原始结果共三项", ["gate"]),
])
async def test_only_adopted_summary_is_protected_on_restore(reply: Reply | Exception, body: str, pins: list[str]) -> None:
    node = make_node("原始结果共三项", tools.ToolOutputSummary(Offline(reply), threshold=0), ToolCall("c", "echo"))
    observe_gate(node, Verdict.CONTINUE)
    await node.run()
    state = node.export_state()
    restored = SummaryNode()
    restored.restore_state(state)
    assert results(restored) == [body + "\n\n[Check] 保留此提示"]
    compression: Any = restored.export_state()["compression"]
    block = compression["blocks"][-2]
    assert block["tool_name"] == "echo" and block["pins"] == pins
    if "io_summary" in pins:
        assert "原始结果共三项" not in str(state)


async def test_explicit_io_summary_prevents_a_second_request() -> None:
    from llm.tools.io import IOSummary

    class Condense(tools.IOInterceptor):
        def before_call(self, tool_name: str, arguments: dict[str, Any]) -> dict[str, Any]:
            return arguments

        def after_call(self, tool_name: str, result: Any) -> IOSummary:
            return IOSummary("工具自己的摘要")

        def on_error(self, tool_name: str, error: BaseException) -> Any:
            raise error

    client = Offline(Reply("不应请求"))
    call = ToolCall("c", "echo", {"summary_focus": "只提取数量"})
    node = make_node("原始结果", tools.ToolOutputSummary(client), call)
    assert node.shared_tools is not None
    node.shared_tools.use(Condense())
    seen = observe_gate(node, Verdict.CONTINUE)
    await node.run()
    assert seen == ["原始结果"] and not client.calls
    assert results(node) == ["工具自己的摘要\n\n[Check] 保留此提示"]
