"""模型客户端：向模型服务发出一次请求，返回模型的回复

只支持 OpenAI 兼容的接口。模型客户端只负责一次请求：
模型要求调用工具时，由节点执行工具，再把结果加入对话内容。
"""
import json
import re
import uuid
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from threading import Lock
from typing import Any

from openai import OpenAI

from events.bus import EventBus
from events.contracts import EventTypes
from events.envelope import Event, EventType
from llm.reply import TOOL_CALLS_FINISH_REASON, Reply, StreamReply, ToolCall, Usage
from llm.retry import RetryPolicy, sleep
from llm.usage import UsageRecorder

#: 事件里 error_message 的最长字符数。只给订阅者一个可读的简短说明，不带完整响应体。
_ERROR_MESSAGE_LIMIT = 200

#: 脱敏：不论密钥从哪里来（model.api_key 或只存在于注入的客户端里），都按通用模式清洗。
_SECRET_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(r"(?i)\bbearer\s+[A-Za-z0-9._~+/=-]+"),
    re.compile(r"\bsk-[A-Za-z0-9_-]{4,}"),
    re.compile(r"(?i)(api[_-]?key|authorization)\s*[:=]\s*\S+"),
)
_REDACTED = "[redacted]"

_task_bus: ContextVar[tuple[uuid.UUID, EventBus] | None] = ContextVar("llm_task_bus", default=None)


@contextmanager
def task_event_bus(task_id: uuid.UUID, bus: EventBus) -> Iterator[None]:
    """请求池会复制当前上下文，使并发任务共享客户端而不必改写客户端的总线。"""
    token = _task_bus.set((task_id, bus))
    try:
        yield
    finally:
        _task_bus.reset(token)


def _status_code_of(error: BaseException | None) -> int | None:
    """错误对象带的 HTTP 状态码；没有或不是整数时为 None。"""
    status = getattr(error, "status_code", None)
    return status if type(status) is int else None


def _redact_error_message(error: BaseException, api_key: str = "") -> str:
    """把异常文本整理成可以写进事件的简短说明。

    模型服务的鉴权错误会把密钥原样写进 str(error)，所以不能直接转发：先替换本次
    使用的密钥本身，再按通用模式清掉 Bearer 令牌、sk- 密钥与鉴权头，最后截断。
    """
    text = f"{type(error).__name__}: {error}"
    secret = api_key.strip()
    if secret:
        text = text.replace(secret, _REDACTED)
    for pattern in _SECRET_PATTERNS:
        text = pattern.sub(_REDACTED, text)
    text = " ".join(text.split())
    if len(text) > _ERROR_MESSAGE_LIMIT:
        text = text[: _ERROR_MESSAGE_LIMIT - 1] + "…"
    return text


@dataclass(frozen=True)
class Model:
    """用哪个模型。"""

    #: 模型的名称。
    name: str
    #: 模型服务的地址。
    base_url: str
    #: 访问模型服务用的密钥。
    api_key: str = field(default="", repr=False)


class LLMError(Exception):
    """调用模型失败。"""


class IncompleteReplyError(LLMError):
    """回复被截断或缺少正常结束原因，需要重试。"""


def _validate_finish(reason: str | None, *, has_tool_calls: bool) -> None:
    """两种传输共用成功条件，不能把缺失工具调用的文本确认为最终回复。"""
    if reason not in ("stop", TOOL_CALLS_FINISH_REASON):
        raise IncompleteReplyError(f"模型回复不完整: {reason!r}")
    if reason == TOOL_CALLS_FINISH_REASON and not has_tool_calls:
        raise LLMError("模型以 tool_calls 结束但未返回工具调用")


@dataclass
class _StreamState:
    """流式回复收齐之前的中间状态：正文之外，还要按组收齐工具调用。"""

    #: 每一组工具调用累积到的编号、工具名与参数文本；键是这个组的整数键。
    tool_calls: dict[int, dict[str, str]] = field(default_factory=dict)
    #: 工具调用的编号到所在分组键的映射；同一编号的片段始终归到同一组。
    call_ids: dict[str, int] = field(default_factory=dict)
    #: 最近创建的分组键；片段既没有编号也没有 index 时并入这一组。
    latest_key: int | None = None
    finish_reason: str | None = None
    usage: Usage | None = None

    def to_reply(self) -> Reply:
        calls: list[ToolCall] = []
        for index in sorted(self.tool_calls):
            entry = self.tool_calls[index]
            call_id = entry.get("id", "")
            name = entry.get("name", "")
            arguments_text = entry.get("arguments", "") or "{}"
            try:
                arguments = json.loads(arguments_text)
            except json.JSONDecodeError as error:
                raise LLMError(f"工具参数不是合法 JSON: {error}") from error
            if not isinstance(arguments, dict) or not call_id or not name:
                raise LLMError("流式工具调用不完整")
            calls.append(ToolCall(call_id, name, arguments))
        return Reply(
            tool_calls=tuple(calls),
            finish_reason=self.finish_reason,
            usage=self.usage,
        )


class LLMClient:
    """发出一次请求，返回模型的回复。

    它提供两种返回方式：chat 等模型把整段回复生成完再返回，
    chat_stream 在模型每生成一部分时返回一部分。

    构造时的 parallel_tool_calls 是三态开关：None 表示不把 parallel_tool_calls
    下发给模型服务，交给服务端决定默认；True 或 False 表示带工具时显式下发。
    """

    def __init__(self, model: Model, retry: RetryPolicy | None = None,
                 usage: UsageRecorder | None = None, bus: EventBus | None = None,
                 timeout: float = 60.0, options: dict[str, Any] | None = None,
                 parallel_tool_calls: bool | None = None, client: Any | None = None):
        #: 用哪个模型。
        self.model = model
        #: 重试的规则。没有传入时使用默认规则。
        self.retry = retry or RetryPolicy()
        #: 记录用量的对象。没有传入时不会记录用量。
        self.usage = usage
        #: 显式总线优先；未指定时使用当前任务的总线。
        self.bus = bus
        #: 单次请求最长等待的时间，单位是秒。
        self.timeout = timeout
        #: 请求的附加选项，例如 temperature，会原样交给模型服务。
        self.options: dict[str, Any] = dict(options or {})
        #: 是否让模型一轮内发出多条工具调用。三态：None 表示不下发、交给服务端默认；
        #: True 或 False 表示带工具时把同名请求字段显式下发。
        self.parallel_tool_calls = parallel_tool_calls
        #: 注入的 OpenAI 客户端；没有时在第一次请求时创建。
        self._client = client
        self._client_lock = Lock()

    def _openai_client(self) -> Any:
        with self._client_lock:
            if self._client is None:
                self._client = OpenAI(
                    api_key=self.model.api_key or "missing",
                    base_url=self.model.base_url or None,
                    timeout=self.timeout,
                )
            return self._client

    def chat(self, messages: Sequence[dict[str, Any]], tools: Sequence[dict[str, Any]] = (),
             task_id: uuid.UUID | None = None, node_id: uuid.UUID | None = None) -> Reply:
        """发出一次请求，等模型把整段回复生成完，返回这一轮的完整回复。

        messages 是到目前为止的对话内容。tools 是模型可以调用的工具，没有时为空。
        options 中 stream=True 时用流式传输实时发布分片，仍向调用方返回完整 Reply。
        请求失败时按重试规则重试，重试次数用完后抛出 LLMError。

        每次物理尝试发一对 llm.started / llm.finished，同一次逻辑调用的全部尝试共用
        一个 request_id。成功时顺序是 started → 可选分片 → 可选 usage → finished；finished 带 status、
        错误类型与是否重试，订阅者据此区分成功、失败与重试。
        """
        if self.options.get("stream") is True:
            stream = self.chat_stream(messages, tools, task_id=task_id, node_id=node_id)
            for _ in stream:
                pass  # 由 StreamReply 累积正文并在重试时清空失败尝试。
            return stream.to_reply()

        request_id = self._new_request_id()
        attempts = list(self.retry.attempts())
        last: Exception = LLMError("模型请求没有执行")
        for index, delay in enumerate(attempts, start=1):
            if delay:
                sleep(delay)
            self._emit_started(request_id, index, task_id, node_id)
            try:
                response = self._request(messages, tools, False)
                reply = self._to_reply(response)
                _validate_finish(reply.finish_reason, has_tool_calls=bool(reply.tool_calls))
                self._emit_deltas(response.choices[0].message, request_id, index, task_id, node_id)
                self._record_usage(reply.usage, task_id, node_id, request_id, index)
                self._emit_finished(request_id, index, task_id, node_id, None, False)
                return reply
            except Exception as error:
                retry = self._will_retry(error, index)
                self._emit_finished(request_id, index, task_id, node_id, error, retry)
                if not self._retryable(error):
                    raise LLMError(f"模型请求失败: {error}") from error
                last = error
        raise LLMError(f"模型请求重试后仍失败: {last}") from last

    def chat_stream(self, messages: Sequence[dict[str, Any]], tools: Sequence[dict[str, Any]] = (),
                    task_id: uuid.UUID | None = None, node_id: uuid.UUID | None = None,
                    on_invalidate: Callable[[], None] | None = None) -> StreamReply:
        """发出一次请求，返回一个迭代器，模型每生成一部分正文就返回一部分。

        流式返回时如果模型要求调用工具，按整段处理：全部取完后，在返回的对象上
        读取这一轮的工具调用。

        事件与 chat 相同：每次物理尝试一对 llm.started / llm.finished，同一次逻辑调用
        共用一个 request_id。分片在收到时发布，失败时按 request_id 和 attempt 作废。
        """
        metadata: Reply | None = None
        request_id = self._new_request_id()

        def run() -> Iterator[str]:
            nonlocal metadata
            attempts = list(self.retry.attempts())
            last: Exception = LLMError("模型请求没有执行")
            for index, delay in enumerate(attempts, start=1):
                if delay:
                    sleep(delay)
                emitted = False
                state = _StreamState()
                self._emit_started(request_id, index, task_id, node_id)
                try:
                    response = self._request(messages, tools, True)
                    for chunk in response:
                        delta = self._consume_chunk(chunk, state)
                        self._emit_deltas(delta, request_id, index, task_id, node_id)
                        content = getattr(delta, "content", None)
                        if content:
                            emitted = True
                            yield str(content)
                    _validate_finish(state.finish_reason, has_tool_calls=bool(state.tool_calls))
                    # 成功通知会让订阅者确认本次分片，必须先收齐并校验工具调用。
                    metadata = state.to_reply()
                    self._record_usage(state.usage, task_id, node_id, request_id, index)
                    self._emit_finished(request_id, index, task_id, node_id, None, False)
                    return
                except Exception as error:
                    retry = self._will_retry(error, index)
                    self._emit_finished(request_id, index, task_id, node_id, error, retry)
                    if emitted:
                        reply.invalidate()
                    if not self._retryable(error):
                        raise LLMError(f"模型流式请求失败: {error}") from error
                    last = error
            raise LLMError(f"模型流式请求重试后仍失败: {last}") from last

        def finalize() -> Reply:
            if metadata is None:
                raise LLMError("流式回复没有完整状态")
            return metadata

        reply = StreamReply(run(), finalize, on_invalidate=on_invalidate)
        return reply

    def count_tokens(self, messages: Sequence[dict[str, Any]]) -> int:
        """估算一段对话内容会消耗多少 token。用于在发送前判断是否超出上限。"""
        text = json.dumps(list(messages), ensure_ascii=False, sort_keys=True, default=str)
        return len(text) // 4

    def _request(self, messages: Sequence[dict[str, Any]], tools: Sequence[dict[str, Any]],
                 stream: bool) -> Any:
        """向模型服务发出一次请求，返回 OpenAI 客户端库给出的原始结果。"""
        payload = dict(self.options)
        payload.update({"model": self.model.name, "messages": list(messages), "stream": stream})
        if tools:
            payload["tools"] = self._tools_payload(tools)
            # options 里已经有同名键时先保留，字段不是 None 时再覆盖它。
            if self.parallel_tool_calls is not None:
                payload["parallel_tool_calls"] = self.parallel_tool_calls
        else:
            # 本轮明确没有工具，不能由客户端默认参数恢复权限。
            for key in ("tools", "tool_choice", "parallel_tool_calls", "functions", "function_call"):
                payload.pop(key, None)
        return self._openai_client().chat.completions.create(**payload)

    def _call_with_retry(self, stream: bool, messages: Sequence[dict[str, Any]],
                         tools: Sequence[dict[str, Any]]) -> Any:
        """带重试地发出请求。重试次数用完时抛出 LLMError。"""
        attempts = list(self.retry.attempts())
        last: Exception = LLMError("模型请求没有执行")
        for index, delay in enumerate(attempts, start=1):
            if delay:
                sleep(delay)
            try:
                return self._request(messages, tools, stream)
            except Exception as error:
                if not self.retry.should_retry(error):
                    raise LLMError(f"模型请求失败: {error}") from error
                last = error
        raise LLMError(f"模型请求重试后仍失败: {last}") from last

    @staticmethod
    def _new_request_id() -> str:
        """一次逻辑调用的稳定编号；整段与流式各自在进入重试循环前生成一个。"""
        return uuid.uuid4().hex

    def _retryable(self, error: Exception) -> bool:
        """这类错误是否值得重试。回复不完整总是在重试范围内；其余交给重试规则判断。"""
        if isinstance(error, IncompleteReplyError):
            return True
        return self.retry.should_retry(error)

    def _will_retry(self, error: Exception, attempt: int) -> bool:
        """这次失败之后框架是否真的还会再试：错误值得重试，且还有剩余的尝试次数。

        最后一次尝试失败时为 False，此时事件里的 backoff_seconds 为 None，随后抛出
        LLMError；订阅者据此区分“还会重试”与“重试耗尽”。
        """
        return attempt < self.retry.max_attempts and self._retryable(error)

    def _backoff_seconds(self, attempt: int, will_retry: bool) -> float | None:
        """将要退避的秒数，与下一轮循环开头实际等待的时间一致；不重试时为 None。"""
        if not will_retry:
            return None
        return self.retry.delay_for(attempt)

    def _emit_started(self, request_id: str, attempt: int, task_id: uuid.UUID | None,
                      node_id: uuid.UUID | None) -> None:
        """发出本次物理尝试的 llm.started。"""
        self._emit(
            EventTypes.LLM_STARTED,
            {
                "task_id": task_id,
                "request_id": request_id,
                "attempt": attempt,
                "max_attempts": self.retry.max_attempts,
            },
            task_id,
            node_id,
        )

    def _emit_deltas(self, message: Any, request_id: str, attempt: int, task_id: uuid.UUID | None,
                     node_id: uuid.UUID | None) -> None:
        """整段 message 与流式 delta 使用同一对字段。只通知服务返回的文本，不拼入对话。"""
        for field_name, kind in (("reasoning_content", EventTypes.LLM_REASONING_DELTA),
                                 ("content", EventTypes.LLM_CONTENT_DELTA)):
            text = getattr(message, field_name, None)
            if isinstance(text, str) and text:
                self._emit(kind, {
                    "task_id": task_id, "node_id": node_id, "request_id": request_id,
                    "attempt": attempt, "delta": text,
                }, task_id, node_id)

    def _emit_finished(self, request_id: str, attempt: int, task_id: uuid.UUID | None,
                       node_id: uuid.UUID | None, error: Exception | None,
                       will_retry: bool) -> None:
        """发出本次物理尝试的 llm.finished，带上成败、错误与重试信息。"""
        self._emit(
            EventTypes.LLM_FINISHED,
            {
                "task_id": task_id,
                "request_id": request_id,
                "attempt": attempt,
                "status": "succeeded" if error is None else "failed",
                "error_type": type(error).__name__ if error is not None else "",
                "error_message": "" if error is None else _redact_error_message(error, self.model.api_key),
                "status_code": _status_code_of(error),
                "will_retry": will_retry,
                "backoff_seconds": self._backoff_seconds(attempt, will_retry),
            },
            task_id,
            node_id,
        )

    def _emit(self, type: EventType, data: dict[str, Any],
              task_id: uuid.UUID | None, node_id: uuid.UUID | None) -> None:
        """发出一个与模型调用有关的事件。没有事件总线时不做任何事。"""
        bus = self.bus
        if bus is None:
            current = _task_bus.get()
            if current is None or current[0] != task_id:
                return
            bus = current[1]
        bus.publish(Event(type, data, task_id=task_id, node_id=node_id))

    def _record_usage(self, usage: Usage | None, task_id: uuid.UUID | None,
                      node_id: uuid.UUID | None, request_id: str | None = None,
                      attempt: int | None = None) -> None:
        """记录这一次物理尝试的用量，并把它归到具体的 request_id 与 attempt。"""
        if usage is None:
            return
        if self.usage is not None:
            self.usage.record(usage, task_id, node_id, request_id, attempt)
        else:
            self._emit(
                EventTypes.LLM_USAGE,
                {
                    "task_id": task_id,
                    "node_id": node_id,
                    "request_id": request_id,
                    "attempt": attempt,
                    "prompt_tokens": usage.prompt_tokens,
                    "completion_tokens": usage.completion_tokens,
                    "total_tokens": usage.total_tokens,
                },
                task_id,
                node_id,
            )

    @staticmethod
    def _to_reply(response: Any) -> Reply:
        """把整段返回的原始结果整理成一个 Reply。"""
        try:
            choice = response.choices[0]
        except (AttributeError, IndexError, TypeError) as error:
            raise LLMError("模型回复没有 choices") from error
        message = getattr(choice, "message", None)
        if message is None:
            raise LLMError("模型回复没有 message")
        content = getattr(message, "content", "") or ""
        calls: list[ToolCall] = []
        for raw in getattr(message, "tool_calls", None) or ():
            function = getattr(raw, "function", None)
            call_id = getattr(raw, "id", None)
            name = getattr(function, "name", None) if function is not None else None
            arguments_text = getattr(function, "arguments", "") if function is not None else ""
            if not isinstance(call_id, str) or not call_id or not isinstance(name, str) or not name:
                raise LLMError("模型工具调用缺少编号或名称")
            try:
                arguments = json.loads(arguments_text or "{}")
            except (json.JSONDecodeError, TypeError) as error:
                raise LLMError(f"工具参数不是合法 JSON: {error}") from error
            if not isinstance(arguments, dict):
                raise LLMError("工具参数必须是对象")
            calls.append(ToolCall(call_id, name, arguments))
        raw_usage = getattr(response, "usage", None)
        usage = None
        if raw_usage is not None:
            usage = Usage(
                prompt_tokens=getattr(raw_usage, "prompt_tokens", 0),
                completion_tokens=getattr(raw_usage, "completion_tokens", 0),
                total_tokens=getattr(raw_usage, "total_tokens", 0),
            )
        return Reply(
            content=str(content),
            tool_calls=tuple(calls),
            finish_reason=getattr(choice, "finish_reason", None),
            usage=usage,
        )

    @staticmethod
    def _tools_payload(tools: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
        """把工具列表整理成模型服务要求的格式。"""
        payload: list[dict[str, Any]] = []
        for tool in tools:
            if not isinstance(tool, dict) or tool.get("type") != "function" or not isinstance(tool.get("function"), dict):
                raise ValueError("工具说明必须是 OpenAI function 格式")
            payload.append(dict(tool))
        return payload

    @staticmethod
    def _next_group_key(state: _StreamState) -> int:
        """给新的一组分配组键：取现有整数键的最大值加一，还没有组时用 0。"""
        if not state.tool_calls:
            return 0
        return max(state.tool_calls) + 1

    @staticmethod
    def _group_key(raw: Any, state: _StreamState) -> int:
        """决定一个流式工具调用片段归到哪一组，组键始终是整数。

        OpenAI 的形状是 index 为整数、首片带编号：编号见过时复用原来的组，否则归到
        index 指向的那一组并在这一片绑定编号。片段不带 index 时按编号归组；编号也
        缺时并入最近创建的一组，没有任何组时用 0。这样多条调用不会被并成一条，
        组键也不会出现 None，取回复时的排序始终只面对整数。
        """
        call_id = getattr(raw, "id", None)
        index = getattr(raw, "index", None)
        if isinstance(call_id, str) and call_id:
            seen = state.call_ids.get(call_id)
            if seen is not None:
                return seen
            key: int | None = None
            if type(index) is int:
                entry = state.tool_calls.get(index)
                if entry is None or not entry.get("id"):
                    key = index
            if key is None:
                key = LLMClient._next_group_key(state)
            state.call_ids[call_id] = key
            return key
        if type(index) is int:
            return index
        if state.latest_key is not None:
            return state.latest_key
        return 0

    @staticmethod
    def _consume_chunk(chunk: Any, state: _StreamState) -> Any:
        """累积工具调用、结束原因和用量；返回本块的 delta，纯用量块返回 None。"""
        delta = None
        choices = getattr(chunk, "choices", None) or ()
        if choices:
            choice = choices[0]
            delta = getattr(choice, "delta", None)
            for raw in getattr(delta, "tool_calls", None) or ():
                key = LLMClient._group_key(raw, state)
                entry = state.tool_calls.get(key)
                if entry is None:
                    entry = {"id": "", "name": "", "arguments": ""}
                    state.tool_calls[key] = entry
                    state.latest_key = key
                call_id = getattr(raw, "id", None)
                if isinstance(call_id, str) and call_id:
                    entry["id"] = call_id
                function = getattr(raw, "function", None)
                if function is not None:
                    if getattr(function, "name", None):
                        entry["name"] = str(function.name)
                    if getattr(function, "arguments", None):
                        entry["arguments"] += str(function.arguments)
            finish = getattr(choice, "finish_reason", None)
            if finish:
                state.finish_reason = str(finish)
        raw_usage = getattr(chunk, "usage", None)
        if raw_usage is not None:
            state.usage = Usage(
                prompt_tokens=getattr(raw_usage, "prompt_tokens", 0),
                completion_tokens=getattr(raw_usage, "completion_tokens", 0),
                total_tokens=getattr(raw_usage, "total_tokens", 0),
            )
        return delta
