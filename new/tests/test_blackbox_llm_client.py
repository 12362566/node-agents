"""模型客户端：整段、流式、重试、事件与用量。"""
from __future__ import annotations

import asyncio
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

import pytest

from events import Event, EventBus, EventType
from events.contracts import EventTypes
from llm.llm import LLMClient, LLMError, Model
from llm.retry import RetryPolicy
from llm.reply import Reply, ToolCall, Usage


class FakeCompletions:
    def __init__(self, items: list[Any]) -> None:
        self.items = list(items)
        self.calls: list[dict[str, Any]] = []

    def create(self, **kwargs: Any) -> Any:
        self.calls.append(kwargs)
        item = self.items.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


class FakeClient:
    def __init__(self, items: list[Any]) -> None:
        self.completions = FakeCompletions(items)
        self.chat = SimpleNamespace(completions=self.completions)


def _response(
    content: str = "回复",
    *,
    tool_calls: tuple[Any, ...] = (),
    finish: str | None = "stop",
    usage: tuple[int, int, int] | None = (3, 2, 5),
) -> Any:
    message = SimpleNamespace(content=content, tool_calls=list(tool_calls))
    raw_usage = None
    if usage is not None:
        raw_usage = SimpleNamespace(prompt_tokens=usage[0], completion_tokens=usage[1], total_tokens=usage[2])
    return SimpleNamespace(
        choices=[SimpleNamespace(message=message, finish_reason=finish)],
        usage=raw_usage,
    )


def _raw_call(call_id: str, name: str, arguments: str) -> Any:
    return SimpleNamespace(id=call_id, function=SimpleNamespace(name=name, arguments=arguments))


def _chunk(
    content: str | None = None,
    *,
    reasoning_content: str | None = None,
    tool_calls: tuple[Any, ...] = (),
    finish: str | None = None,
    usage: tuple[int, int, int] | None = None,
    empty_choices: bool = False,
) -> Any:
    choices = []
    if not empty_choices:
        delta = SimpleNamespace(content=content, reasoning_content=reasoning_content, tool_calls=list(tool_calls))
        choices = [SimpleNamespace(delta=delta, finish_reason=finish)]
    raw_usage = None
    if usage is not None:
        raw_usage = SimpleNamespace(prompt_tokens=usage[0], completion_tokens=usage[1], total_tokens=usage[2])
    return SimpleNamespace(choices=choices, usage=raw_usage)


#: 传给 _tool_delta 表示这一片根本没有 index 字段。
_MISSING: Any = object()


def _tool_delta(index: Any = _MISSING, *, call_id: str | None = None,
                name: str | None = None, arguments: str = "") -> Any:
    fields: dict[str, Any] = {"id": call_id, "function": SimpleNamespace(name=name, arguments=arguments)}
    if index is not _MISSING:
        fields["index"] = index
    return SimpleNamespace(**fields)


def test_chat_returns_reply_emits_events_and_passes_payload() -> None:
    call = _raw_call("call-1", "lookup", "{\"value\": \"x\"}")
    response = _response("先查询", tool_calls=(call,), finish="tool_calls")
    client = FakeClient([response])
    bus = EventBus()
    seen: list[tuple[str, dict[str, Any]]] = []

    def on_event(event: Event) -> None:
        data = event.data
        if isinstance(data, dict):
            seen.append((event.type.name, data))

    bus.subscribe(on_event)
    llm = LLMClient(Model("fake", "http://example.invalid"), bus=bus, client=client)
    reply = llm.chat([{"role": "user", "content": "hi"}], [{"type": "function", "function": {"name": "lookup"}}], task_id=uuid4())
    assert reply.content == "先查询"
    assert reply.tool_calls == (ToolCall("call-1", "lookup", {"value": "x"}),)
    assert reply.finish_reason == "tool_calls" and reply.usage == Usage(3, 2, 5)
    # 全量订阅也看到正文，但不能把工具参数当成正文。
    assert [name for name, _ in seen] == ["llm.started", "llm.content.delta", "llm.usage", "llm.finished"]
    assert seen[1][1]["delta"] == "先查询"
    assert seen[2][1]["total_tokens"] == 5
    payload = client.completions.calls[0]
    assert payload["model"] == "fake" and payload["stream"] is False
    assert payload["tools"] == [{"type": "function", "function": {"name": "lookup"}}]


def test_chat_publishes_only_validated_text_and_keeps_reasoning_out_of_reply() -> None:
    bus = EventBus()
    events: list[Event] = []
    bus.subscribe(events.append)
    bad = _response("截断", finish="length")
    bad.choices[0].message.reasoning_content = "无效"
    good = _response("正文")
    good.choices[0].message.reasoning_content = "说明"
    task_id, node_id = uuid4(), uuid4()
    llm = LLMClient(Model("fake", "http://example.invalid"), retry=RetryPolicy(backoff=0),
                    bus=bus, client=FakeClient([bad, good]))
    reply = llm.chat([], task_id=task_id, node_id=node_id)
    assert reply.content == "正文"
    assert [e.type.name for e in events] == [
        "llm.started", "llm.finished", "llm.started", "llm.reasoning.delta", "llm.content.delta",
        "llm.usage", "llm.finished",
    ]
    for event, text in zip(events[3:5], ("说明", "正文"), strict=True):
        assert (event.task_id, event.node_id) == (task_id, node_id)
        assert event.data == {"task_id": task_id, "node_id": node_id, "request_id": events[0].data["request_id"],
                              "attempt": 2, "delta": text}


def test_chat_stream_publishes_deltas_before_yield_without_mixing_tools_or_reasoning() -> None:
    bus = EventBus()
    events: list[Event] = []
    bus.subscribe(events.append)
    malformed = _chunk()
    malformed.choices[0].delta.reasoning_content = {"other": 1}
    chunks = [
        _chunk(reasoning_content="单独"), _chunk("", reasoning_content=""), malformed,
        _chunk("正", reasoning_content=" "), _chunk("文"),
        _chunk(tool_calls=(_tool_delta(0, call_id="c", name="lookup", arguments="{}"),), finish="tool_calls"),
        _chunk(empty_choices=True, usage=(3, 2, 5)),
    ]
    stream = LLMClient(Model("fake", "http://example.invalid"), bus=bus, client=FakeClient([chunks])).chat_stream([])
    assert next(stream) == "正"
    assert [(e.type.name, e.data.get("delta")) for e in events] == [
        ("llm.started", None), ("llm.reasoning.delta", "单独"), ("llm.reasoning.delta", " "), ("llm.content.delta", "正"),
    ]
    assert list(stream) == ["文"]
    assert [e.type.name for e in events[4:]] == ["llm.content.delta", "llm.usage", "llm.finished"]
    assert events[4].data["delta"] == "文"
    assert all(e.data["node_id"] is None and e.data["task_id"] is None for e in events[1:5])
    assert stream.to_reply() == Reply("正文", (ToolCall("c", "lookup", {}),), "tool_calls", Usage(3, 2, 5))


def test_stream_retry_marks_provisional_deltas_by_attempt() -> None:
    def broken() -> Any:
        yield _chunk(reasoning_content="旧片", usage=(1, 1, 2))
        raise ConnectionError("断开")

    bus = EventBus()
    events: list[Event] = []
    bus.subscribe(events.append)
    success = _chunk("正文", reasoning_content="新片", finish="stop", usage=(3, 2, 5))
    llm = LLMClient(Model("fake", "http://example.invalid"), retry=RetryPolicy(backoff=0), bus=bus,
                    client=FakeClient([broken(), [success]]))
    assert list(llm.chat_stream([])) == ["正文"]
    assert len({e.data["request_id"] for e in events}) == 1
    assert [e.data["total_tokens"] for e in events if e.type is EventTypes.LLM_USAGE] == [5]
    assert [(e.type.name, e.data["attempt"], e.data.get("delta") or e.data.get("status")) for e in events] == [
        ("llm.started", 1, None), ("llm.reasoning.delta", 1, "旧片"), ("llm.finished", 1, "failed"),
        ("llm.started", 2, None), ("llm.reasoning.delta", 2, "新片"), ("llm.content.delta", 2, "正文"),
        ("llm.usage", 2, None), ("llm.finished", 2, "succeeded"),
    ]


@pytest.mark.parametrize("stream", [False, True])
@pytest.mark.parametrize("calls", [
    (),
    (_tool_delta(0, name="lookup"),),
    (_tool_delta(0, call_id="c", name=""),),
    (_tool_delta(0, call_id="c", name="lookup", arguments="{"),),
], ids=["no-calls", "missing-id", "empty-name", "bad-json"])
def test_invalid_tool_cannot_commit_provisional_text(stream: bool, calls: tuple[Any, ...]) -> None:
    bus = EventBus()
    events: list[Event] = []
    bus.subscribe(events.append)
    if stream:
        response = [_chunk("暂存"), _chunk(tool_calls=calls, finish="tool_calls", usage=(3, 2, 5))]
    else:
        response = _response("暂存", tool_calls=calls, finish="tool_calls")
    llm = LLMClient(Model("fake", "http://example.invalid"), bus=bus, client=FakeClient([response]),
                    options={"stream": stream})
    with pytest.raises(LLMError, match="工具"):
        llm.chat([])
    assert [e.data["status"] for e in events if e.type is EventTypes.LLM_FINISHED] == ["failed"]
    assert [e.data["delta"] for e in events if e.type is EventTypes.LLM_CONTENT_DELTA] == (["暂存"] if stream else [])
    assert not any(e.type is EventTypes.LLM_USAGE for e in events)


async def test_agent_receives_live_deltas_while_node_waits_for_complete_reply(tmp_path: Path) -> None:
    from agent.agent import Agent
    from config import Config
    from fixtures.node_examples import TextNode, report_reply
    from llm.tools.registry import ToolRegistry

    order: list[tuple[str, str]] = []

    def conversation() -> Any:
        yield _chunk(reasoning_content="仅供监听")
        order.append(("服务", "下一片"))
        yield _chunk("正")
        order.append(("服务", "末片"))
        yield _chunk("文", finish="stop", usage=(3, 2, 5))

    sdk = FakeClient([conversation(), [_chunk(report_reply().content, finish="stop")],
                      [_chunk("结束", finish="stop")], [_chunk("结束", finish="stop")]])
    llm = LLMClient(Model("fake", "http://example.invalid"), options={"stream": True}, client=sdk)
    agent = Agent(llm=llm, tools=ToolRegistry(), first_node=TextNode, save_dir=tmp_path, config=Config())

    @agent.event(type=[EventTypes.LLM_REASONING_DELTA, EventTypes.LLM_CONTENT_DELTA])
    def listen(kind: EventType, data: Any) -> None:
        order.append((kind.name, data["delta"]))

    usage: list[Event] = []
    agent.bus.subscribe(usage.append, EventTypes.LLM_USAGE)
    task = await agent.async_run("输入")
    assert all(call["stream"] is True for call in sdk.completions.calls)
    assert order[:5] == [("llm.reasoning.delta", "仅供监听"), ("服务", "下一片"), ("llm.content.delta", "正"),
                         ("服务", "末片"), ("llm.content.delta", "文")]
    node_id = next(iter(task.records))
    assert task.records[node_id].result == "正文"
    assert [(e.node_id, e.data["total_tokens"]) for e in usage] == [(node_id, 5)]
    assert "仅供监听" not in str(task.nodes[node_id].context) and "仅供监听" not in str(sdk.completions.calls)


@pytest.mark.parametrize("explicit_bus", [False, True])
async def test_shared_client_routes_deltas_to_task_unless_bus_is_explicit(tmp_path: Path, explicit_bus: bool) -> None:
    from agent.agent import Agent
    from config import Config
    from fixtures.node_examples import TextNode, report_reply
    from llm.tools.registry import ToolRegistry

    bus = EventBus() if explicit_bus else None
    central: list[Event] = []
    if bus is not None:
        bus.subscribe(central.append, EventTypes.LLM_CONTENT_DELTA)
    sdk = FakeClient([_response(report_reply().content) for _ in range(8)])
    llm = LLMClient(Model("fake", "http://example.invalid"), bus=bus, client=sdk)
    agents = [Agent(llm=llm, tools=ToolRegistry(), first_node=TextNode, save_dir=tmp_path, config=Config())
              for _ in range(2)]
    local: list[list[Event]] = [[], []]
    for agent, seen in zip(agents, local, strict=True):
        agent.bus.subscribe(seen.append, EventTypes.LLM_CONTENT_DELTA)
    tasks = await asyncio.gather(*(agent.async_run("输入") for agent in agents))
    assert llm.bus is bus and all(call["stream"] is False for call in sdk.completions.calls)
    assert len(central) + sum(map(len, local)) == len(sdk.completions.calls)
    if explicit_bus:
        assert local == [[], []] and {e.task_id for e in central} == {task.task_id for task in tasks}
    else:
        for task, seen in zip(tasks, local, strict=True):
            assert {e.task_id for e in seen} == {task.task_id}
            assert {e.node_id for e in seen} == {None, *task.nodes}


def test_chat_retries_rate_limit_but_not_invalid_request() -> None:
    class RateLimited(Exception):
        status_code = 429

    policy = RetryPolicy(max_attempts=2, backoff=0.0, multiplier=1.0)
    client = FakeClient([RateLimited("busy"), _response("好了")])
    llm = LLMClient(Model("fake", "http://example.invalid"), retry=policy, client=client)
    assert llm.chat([]).content == "好了"
    assert len(client.completions.calls) == 2
    bad = FakeClient([ValueError("坏请求")])
    llm = LLMClient(Model("fake", "http://example.invalid"), retry=policy, client=bad)
    with pytest.raises(LLMError, match="坏请求"):
        llm.chat([])
    assert len(bad.completions.calls) == 1


def test_chat_retries_incomplete_reply() -> None:
    policy = RetryPolicy(max_attempts=2, backoff=0.0, multiplier=1.0)
    client = FakeClient([_response("截断", finish="length"), _response("完整")])
    llm = LLMClient(Model("fake", "http://example.invalid"), retry=policy, client=client)
    assert llm.chat([]).content == "完整"
    assert len(client.completions.calls) == 2


def test_chat_stream_yields_chunks_and_reads_metadata() -> None:
    stream_chunks = [
        _chunk("合", tool_calls=(_tool_delta(0, call_id="call-1", name="lookup", arguments="{\"value\":"),)),
        _chunk("计", tool_calls=(_tool_delta(0, arguments=" \"x\"}"),)),
        _chunk(finish="tool_calls"),
        _chunk(empty_choices=True, usage=(4, 3, 7)),
    ]
    client = FakeClient([stream_chunks])
    llm = LLMClient(Model("fake", "http://example.invalid"), client=client)
    reply = llm.chat_stream([{"role": "user", "content": "hi"}])
    assert list(reply) == ["合", "计"]
    assert reply.content == "合计"
    assert reply.tool_calls == (ToolCall("call-1", "lookup", {"value": "x"}),)
    assert reply.finish_reason == "tool_calls" and reply.usage == Usage(4, 3, 7)
    assert reply.to_reply().content == "合计"


def test_chat_stream_retries_and_invalidates_partial_output() -> None:
    def broken_stream() -> Any:
        yield _chunk("坏")
        raise ConnectionError("断开")

    good_chunks = [_chunk("好"), _chunk(finish="stop")]
    policy = RetryPolicy(max_attempts=2, backoff=0.0, multiplier=1.0)
    client = FakeClient([broken_stream(), good_chunks])
    invalidated: list[bool] = []
    llm = LLMClient(Model("fake", "http://example.invalid"), retry=policy, client=client)
    reply = llm.chat_stream([], on_invalidate=lambda: invalidated.append(True))
    assert list(reply) == ["坏", "好"]
    assert reply.content == "好"
    assert invalidated == [True]
    assert reply.to_reply().content == "好"


def test_tools_payload_and_token_estimate() -> None:
    llm = LLMClient(Model("fake", "http://example.invalid"))
    spec = {"type": "function", "function": {"name": "lookup"}}
    assert llm._tools_payload([spec]) == [spec]
    with pytest.raises(ValueError, match="function"):
        llm._tools_payload([{"type": "other"}])
    assert llm.count_tokens([]) == 0
    assert llm.count_tokens([{"role": "user", "content": "x" * 40}]) > 0
    assert llm.count_tokens([{"role": "user", "content": "xxxx"}]) > llm.count_tokens([])


def test_fake_client_shape_keeps_usage_recorder_compatible() -> None:
    from llm.usage import UsageRecorder

    bus = EventBus()
    recorder = UsageRecorder(bus)
    llm = LLMClient(
        Model("fake", "http://example.invalid"),
        usage=recorder,
        client=FakeClient([_response("ok")]),
    )
    llm.chat([])
    assert recorder.total == Usage(3, 2, 5) and recorder.requests == 1


_TOOL_SPEC = [{"type": "function", "function": {"name": "lookup"}}]


def test_no_tools_request_cannot_inherit_tools_from_client_options() -> None:
    client = FakeClient([_response("报告")])
    options = {"tools": _TOOL_SPEC, "tool_choice": "required", "parallel_tool_calls": True}
    llm = LLMClient(Model("fake", "http://example.invalid"), options=options, client=client)
    llm.chat([], tools=())
    assert not set(options).intersection(client.completions.calls[0])
    assert llm.options == options


def test_request_sends_parallel_tool_calls_only_with_tools_and_a_set_value() -> None:
    client = FakeClient([_response("一"), _response("二")])
    llm = LLMClient(Model("fake", "http://example.invalid"), parallel_tool_calls=True, client=client)
    llm.chat([], _TOOL_SPEC)
    llm.chat([])
    first, second = client.completions.calls
    assert first["parallel_tool_calls"] is True
    assert "parallel_tool_calls" not in second


def test_request_omits_parallel_tool_calls_by_default() -> None:
    client = FakeClient([_response("一")])
    llm = LLMClient(Model("fake", "http://example.invalid"), client=client)
    llm.chat([], _TOOL_SPEC)
    assert "parallel_tool_calls" not in client.completions.calls[0]


def test_request_option_is_kept_unless_the_client_field_overrides_it() -> None:
    kept = FakeClient([_response("一")])
    llm = LLMClient(Model("fake", "http://example.invalid"),
                    options={"parallel_tool_calls": False}, client=kept)
    llm.chat([], _TOOL_SPEC)
    assert kept.completions.calls[0]["parallel_tool_calls"] is False
    overridden = FakeClient([_response("二")])
    llm = LLMClient(Model("fake", "http://example.invalid"),
                    options={"parallel_tool_calls": False}, parallel_tool_calls=True,
                    client=overridden)
    llm.chat([], _TOOL_SPEC)
    assert overridden.completions.calls[0]["parallel_tool_calls"] is True


def _two_call_stream(with_index: Any) -> list[Any]:
    """两条调用的片段交织到达，参数各分两片；with_index 决定片段带不带 index。"""

    def delta(**kwargs: Any) -> Any:
        raw = _tool_delta(**kwargs)
        if with_index is not _MISSING:
            raw.index = with_index
        return raw

    return [
        _chunk(tool_calls=(delta(call_id="call-a", name="lookup", arguments='{"a": '),)),
        _chunk(tool_calls=(delta(call_id="call-b", name="lookup", arguments='{"b": '),)),
        _chunk(tool_calls=(delta(call_id="call-a", arguments="1}"),)),
        _chunk(tool_calls=(delta(call_id="call-b", arguments="2}"),)),
        _chunk(finish="tool_calls"),
    ]


def test_stream_groups_two_calls_by_id_when_index_is_absent() -> None:
    llm = LLMClient(Model("fake", "http://example.invalid"),
                    client=FakeClient([_two_call_stream(_MISSING)]))
    reply = llm.chat_stream([])
    assert list(reply) == []
    assert reply.tool_calls == (
        ToolCall("call-a", "lookup", {"a": 1}),
        ToolCall("call-b", "lookup", {"b": 2}),
    )


def test_stream_groups_two_calls_by_id_when_index_is_none() -> None:
    llm = LLMClient(Model("fake", "http://example.invalid"),
                    client=FakeClient([_two_call_stream(None)]))
    reply = llm.chat_stream([])
    assert list(reply) == []
    assert reply.tool_calls == (
        ToolCall("call-a", "lookup", {"a": 1}),
        ToolCall("call-b", "lookup", {"b": 2}),
    )


def test_stream_without_id_or_index_groups_fragments_into_one_call() -> None:
    # 两片参数没有编号也没有 index：归入同一组后拼成的参数是合法 JSON，
    # 于是报的是缺少编号，而不是把两片分成两组后各报一个 JSON 错误。
    stream_chunks = [
        _chunk(tool_calls=(_tool_delta(name="lookup", arguments='{"a": 1,'),)),
        _chunk(tool_calls=(_tool_delta(arguments=' "b": 2}'),)),
        _chunk(finish="tool_calls"),
    ]
    llm = LLMClient(Model("fake", "http://example.invalid"), client=FakeClient([stream_chunks]))
    reply = llm.chat_stream([])
    with pytest.raises(LLMError, match="流式工具调用不完整"):
        list(reply)


def test_stream_mixed_index_and_none_keeps_group_keys_integers() -> None:
    # 一片带 index=0，另一片 index 是 None：旧写法会把组键混成 0 与 None，
    # 取回复时按组键排序直接 TypeError。现在两片各自成组，键都是整数。
    stream_chunks = [
        _chunk(tool_calls=(_tool_delta(0, call_id="call-a", name="lookup", arguments='{"a": 1}'),)),
        _chunk(tool_calls=(_tool_delta(None, call_id="call-b", name="lookup", arguments='{"b": 2}'),)),
        _chunk(finish="tool_calls"),
    ]
    llm = LLMClient(Model("fake", "http://example.invalid"), client=FakeClient([stream_chunks]))
    reply = llm.chat_stream([])
    assert list(reply) == []
    assert reply.tool_calls == (
        ToolCall("call-a", "lookup", {"a": 1}),
        ToolCall("call-b", "lookup", {"b": 2}),
    )


# ---- 事件的成败、重试与顺序 ----

#: 订阅者折叠一次逻辑调用时看到的事件顺序：先计量，再宣告结束。
_SUCCESS_ORDER = ["llm.started", "llm.usage", "llm.finished"]


class _Recorder:
    """按发布顺序记下模型事件，提供按 request_id 折叠的视图。"""

    def __init__(self) -> None:
        self.bus = EventBus()
        self.events: list[Event] = []
        self.bus.subscribe(self.events.append, [EventTypes.LLM_STARTED, EventTypes.LLM_FINISHED, EventTypes.LLM_USAGE])

    @property
    def names(self) -> list[str]:
        return [event.type.name for event in self.events]

    @property
    def request_ids(self) -> set[str]:
        return {str(event.data["request_id"]) for event in self.events}

    def of(self, name: str) -> list[dict[str, Any]]:
        return [dict(event.data) for event in self.events if event.type.name == name]


def _assert_succeeded(data: dict[str, Any], attempt: int) -> None:
    assert data["status"] == "succeeded"
    assert data["attempt"] == attempt
    assert data["error_type"] == "" and data["error_message"] == "" and data["status_code"] is None
    assert data["will_retry"] is False and data["backoff_seconds"] is None


def _assert_failed(data: dict[str, Any], attempt: int, error_type: str, *, will_retry: bool) -> None:
    assert data["status"] == "failed"
    assert data["attempt"] == attempt
    assert data["error_type"] == error_type and data["error_message"]
    assert data["will_retry"] is will_retry
    if will_retry:
        assert data["backoff_seconds"] is not None and data["backoff_seconds"] > 0
    else:
        assert data["backoff_seconds"] is None


class _RateLimited(Exception):
    status_code = 429


class _Unavailable(Exception):
    status_code = 503


def test_chat_success_emits_started_usage_finished_with_one_request_id() -> None:
    seen = _Recorder()
    llm = LLMClient(Model("fake", "http://example.invalid"), bus=seen.bus, client=FakeClient([_response("好")]))
    llm.chat([])
    assert seen.names == _SUCCESS_ORDER
    assert seen.request_ids and len(seen.request_ids) == 1
    started, = seen.of("llm.started")
    assert started["attempt"] == 1 and started["max_attempts"] == llm.retry.max_attempts == 3
    _assert_succeeded(seen.of("llm.finished")[0], 1)
    usage, = seen.of("llm.usage")
    assert usage["attempt"] == 1 and usage["total_tokens"] == 5


def test_chat_logical_call_gets_a_fresh_request_id_per_chat() -> None:
    seen = _Recorder()
    llm = LLMClient(Model("fake", "http://example.invalid"), bus=seen.bus, client=FakeClient([_response("一"), _response("二")]))
    llm.chat([])
    llm.chat([])
    assert len(seen.request_ids) == 2 and len(seen.of("llm.started")) == 2


def test_chat_retryable_failure_reports_retry_then_success_under_same_request_id() -> None:
    policy = RetryPolicy(max_attempts=3, backoff=0.5, multiplier=2.0)
    seen = _Recorder()
    llm = LLMClient(Model("fake", "http://example.invalid"), retry=policy, bus=seen.bus,
                    client=FakeClient([_RateLimited("busy"), _response("好了")]))
    assert llm.chat([]).content == "好了"
    assert seen.names == ["llm.started", "llm.finished", "llm.started", "llm.usage", "llm.finished"]
    assert len(seen.request_ids) == 1
    first, second = seen.of("llm.started")
    assert (first["attempt"], second["attempt"]) == (1, 2)
    failed, succeeded = seen.of("llm.finished")
    _assert_failed(failed, 1, "_RateLimited", will_retry=True)
    assert failed["status_code"] == 429 and failed["backoff_seconds"] == 0.5
    _assert_succeeded(succeeded, 2)
    assert seen.of("llm.usage")[0]["attempt"] == 2


def test_chat_exhausted_retries_ends_with_failed_finished_that_will_not_retry() -> None:
    policy = RetryPolicy(max_attempts=2, backoff=0.5, multiplier=2.0)
    seen = _Recorder()
    llm = LLMClient(Model("fake", "http://example.invalid"), retry=policy, bus=seen.bus,
                    client=FakeClient([_Unavailable("down"), _Unavailable("down")]))
    with pytest.raises(LLMError, match="重试后仍失败"):
        llm.chat([])
    assert seen.names == ["llm.started", "llm.finished"] * 2 and seen.of("llm.usage") == []
    assert len(seen.request_ids) == 1
    first, last = seen.of("llm.finished")
    _assert_failed(first, 1, "_Unavailable", will_retry=True)
    assert first["status_code"] == 503
    _assert_failed(last, 2, "_Unavailable", will_retry=False)
    assert last["status_code"] == 503


def test_chat_non_retryable_error_emits_a_single_failed_finished() -> None:
    seen = _Recorder()
    llm = LLMClient(Model("fake", "http://example.invalid"), bus=seen.bus,
                    client=FakeClient([ValueError("坏请求")]))
    with pytest.raises(LLMError, match="坏请求"):
        llm.chat([])
    assert seen.names == ["llm.started", "llm.finished"]
    _assert_failed(seen.of("llm.finished")[0], 1, "ValueError", will_retry=False)


def test_chat_incomplete_reply_is_a_retryable_failure_with_its_own_error_type() -> None:
    policy = RetryPolicy(max_attempts=2, backoff=0.5, multiplier=1.0)
    seen = _Recorder()
    llm = LLMClient(Model("fake", "http://example.invalid"), retry=policy, bus=seen.bus,
                    client=FakeClient([_response("截断", finish="length"), _response("完整")]))
    assert llm.chat([]).content == "完整"
    failed, succeeded = seen.of("llm.finished")
    _assert_failed(failed, 1, "IncompleteReplyError", will_retry=True)
    assert failed["status_code"] is None and "length" in failed["error_message"]
    assert failed["backoff_seconds"] == 0.5
    _assert_succeeded(succeeded, 2)


def test_chat_stream_success_emits_the_same_order_and_fields_as_chat() -> None:
    seen = _Recorder()
    chunks = [_chunk("合"), _chunk("计"), _chunk(finish="stop"), _chunk(empty_choices=True, usage=(4, 3, 7))]
    llm = LLMClient(Model("fake", "http://example.invalid"), bus=seen.bus, client=FakeClient([chunks]))
    assert list(llm.chat_stream([])) == ["合", "计"]
    assert seen.names == _SUCCESS_ORDER
    assert len(seen.request_ids) == 1
    _assert_succeeded(seen.of("llm.finished")[0], 1)
    assert seen.of("llm.usage")[0]["total_tokens"] == 7


def test_chat_stream_retry_midway_reports_both_attempts_under_one_request_id() -> None:
    def broken() -> Any:
        yield _chunk("坏")
        raise ConnectionError("断开")

    policy = RetryPolicy(max_attempts=2, backoff=0.5, multiplier=2.0)
    seen = _Recorder()
    llm = LLMClient(Model("fake", "http://example.invalid"), retry=policy, bus=seen.bus,
                    client=FakeClient([broken(), [_chunk("好"), _chunk(finish="stop")]]))
    assert list(llm.chat_stream([])) == ["坏", "好"]
    assert seen.names == ["llm.started", "llm.finished", "llm.started", "llm.finished"]
    assert len(seen.request_ids) == 1
    failed, succeeded = seen.of("llm.finished")
    _assert_failed(failed, 1, "ConnectionError", will_retry=True)
    assert failed["status_code"] is None
    _assert_succeeded(succeeded, 2)


def test_chat_stream_exhausted_retries_raises_after_a_final_failed_finished() -> None:
    def broken() -> Any:
        yield _chunk("坏")
        raise ConnectionError("断开")

    policy = RetryPolicy(max_attempts=2, backoff=0.0, multiplier=1.0)
    seen = _Recorder()
    llm = LLMClient(Model("fake", "http://example.invalid"), retry=policy, bus=seen.bus,
                    client=FakeClient([broken(), broken()]))
    with pytest.raises(LLMError, match="重试后仍失败"):
        list(llm.chat_stream([]))
    assert seen.names == ["llm.started", "llm.finished"] * 2
    _assert_failed(seen.of("llm.finished")[-1], 2, "ConnectionError", will_retry=False)


def test_chat_stream_non_retryable_error_emits_a_single_failed_finished() -> None:
    def bad() -> Any:
        yield _chunk("x")
        raise ValueError("坏请求")

    seen = _Recorder()
    llm = LLMClient(Model("fake", "http://example.invalid"), bus=seen.bus, client=FakeClient([bad()]))
    with pytest.raises(LLMError, match="坏请求"):
        list(llm.chat_stream([]))
    assert seen.names == ["llm.started", "llm.finished"]
    _assert_failed(seen.of("llm.finished")[0], 1, "ValueError", will_retry=False)


def test_llm_finished_error_message_never_contains_the_api_key() -> None:
    # 真实 openai 客户端的鉴权错误会把密钥原样写进 str(error)；事件不能跟着泄漏。
    import json

    import httpx
    import openai

    request = httpx.Request("POST", "http://example.invalid/v1/chat/completions",
                            headers={"Authorization": "Bearer sk-live-SECRET-0123456789"})
    response = httpx.Response(401, request=request,
                              text=json.dumps({"error": {"message": "Incorrect API key provided: sk-live-SECRET-0123456789"}}))
    auth_error = openai.AuthenticationError("Incorrect API key provided: sk-live-SECRET-0123456789",
                                           response=response, body=None)
    assert "sk-live-SECRET" in str(auth_error), "夹具应能复现密钥出现在错误文本里"
    seen = _Recorder()
    llm = LLMClient(Model("fake", "http://example.invalid", api_key="sk-live-SECRET-0123456789"),
                    bus=seen.bus, client=FakeClient([auth_error]))
    with pytest.raises(LLMError):
        llm.chat([])
    finished, = seen.of("llm.finished")
    assert finished["status"] == "failed" and finished["error_type"] == "AuthenticationError"
    assert finished["status_code"] == 401 and finished["will_retry"] is False
    assert "sk-live-SECRET" not in finished["error_message"] and "Bearer" not in finished["error_message"]
    assert finished["error_message"], "脱敏后仍应留下可读的简短说明"


def test_llm_error_message_is_redacted_even_when_the_client_key_is_empty() -> None:
    # 密钥可能只存在于注入的客户端里；model.api_key 为空时也要按通用模式清洗。
    class Leaky(Exception):
        status_code = 400

    seen = _Recorder()
    llm = LLMClient(Model("fake", "http://example.invalid"), bus=seen.bus,
                    client=FakeClient([Leaky("rejected Authorization: Bearer sk-other-KEY-99 and body")]))
    with pytest.raises(LLMError):
        llm.chat([])
    message = seen.of("llm.finished")[0]["error_message"]
    assert "sk-other-KEY-99" not in message and "Bearer" not in message


def test_llm_error_message_is_bounded() -> None:
    seen = _Recorder()
    llm = LLMClient(Model("fake", "http://example.invalid"), bus=seen.bus,
                    client=FakeClient([ValueError("x" * 5000)]))
    with pytest.raises(LLMError):
        llm.chat([])
    message = seen.of("llm.finished")[0]["error_message"]
    assert 0 < len(message) <= 200


def test_llm_events_keep_task_id_and_node_id_for_existing_subscribers() -> None:
    # 向后兼容：只读 task_id / node_id 的订阅者照常工作。
    seen = _Recorder()
    task_id, node_id = uuid4(), uuid4()
    llm = LLMClient(Model("fake", "http://example.invalid"), bus=seen.bus, client=FakeClient([_response("好")]))
    llm.chat([], task_id=task_id, node_id=node_id)
    assert all(event.task_id == task_id and event.node_id == node_id for event in seen.events)
    assert all(data["task_id"] == task_id for data in seen.of("llm.started") + seen.of("llm.finished"))


def test_usage_event_from_injected_recorder_also_carries_request_id_and_attempt() -> None:
    from llm.usage import UsageRecorder

    seen = _Recorder()
    llm = LLMClient(Model("fake", "http://example.invalid"), usage=UsageRecorder(seen.bus), bus=seen.bus,
                    client=FakeClient([_response("ok")]))
    llm.chat([])
    assert seen.names == _SUCCESS_ORDER and len(seen.request_ids) == 1


def test_chat_retries_real_openai_timeout_and_reports_it_as_a_retry() -> None:
    # 端到端：真实 openai 客户端抛出的超时异常要真的触发重试，事件里也能看到。
    import httpx
    import openai

    request = httpx.Request("POST", "http://example.invalid/v1/chat/completions")
    policy = RetryPolicy(max_attempts=2, backoff=0.5, multiplier=1.0)
    seen = _Recorder()
    llm = LLMClient(Model("fake", "http://example.invalid"), retry=policy, bus=seen.bus,
                    client=FakeClient([openai.APITimeoutError(request=request), _response("好了")]))
    assert llm.chat([]).content == "好了"
    assert seen.names == ["llm.started", "llm.finished", "llm.started", "llm.usage", "llm.finished"]
    assert len(seen.request_ids) == 1
    failed, succeeded = seen.of("llm.finished")
    _assert_failed(failed, 1, "APITimeoutError", will_retry=True)
    assert failed["status_code"] is None
    assert failed["backoff_seconds"] == 0.5
    _assert_succeeded(succeeded, 2)
