"""节点基类：声明工具、插件、技能，以及节点运行和上下文组装接口。"""
from __future__ import annotations

import json
import threading
from copy import deepcopy
from collections.abc import Callable, Mapping, Sequence
from dataclasses import replace
from datetime import datetime
from dataclasses import dataclass
from enum import StrEnum
from types import EllipsisType
from typing import TYPE_CHECKING, Any
from uuid import UUID, uuid4

from agent.context.compression.compressor import TokenCounter
from agent.context.compression.policy import CompressionPolicy
from agent.context.compression.runtime import Interrupted, NodeCompression
from agent.context.compression.state import BlockLedger
from agent.context.types import ContextParts, Message
from agent.nodes.completion import completion_summary, summary_messages
from agent.nodes.contract import NodeContract as NodeContract, require_contract
from agent.plugin.topics import Mailbox, TopicBus
from agent.skills.checkpoint import SavedSkills
from agent.skills.registry import SkillRegistry
from agent.skills.selection import NodeSkills
from llm.pool import pool_for
from llm.reply import Reply, ToolCall
from llm.tools.registry import Tool, ToolRegistry
from agent.arrange.gates import GateSource, HintMode, SourceKind
from agent.arrange.views import BoardPage, TreeEvent
from container.agent.client import NodeRef, TopicMessage
from events.contracts import EventTypes
from events.envelope import Event, merge_verdicts, Verdict
from task_mgr.checkpoint import CheckpointValue

if TYPE_CHECKING:
    from agent.plugin.mount import Mount
    from agent.plugin.types import Plugin
    from agent.role.base import Role
    from llm.llm import LLMClient
    from task_mgr.task import Task

ToolLike = Tool | Callable[..., Any]


class NodeOutcome(StrEnum):
    FINISHED = "finished"
    PAUSED = "paused"
    LIMITED = "limited"
    ABORTED = "aborted"


@dataclass
class NodeCursor:
    """待保存的执行位置，明确区分已完成与结果未知的工具调用。"""

    model_round: int = 0
    next_tool_index: int = 0
    pending_tool_calls: tuple[ToolCall, ...] = ()
    completed_tool_ids: tuple[str, ...] = ()
    unknown_tool_ids: tuple[str, ...] = ()
    #: 记录的输入是否已追加到对话；恢复或唤醒时据此避免重复投递。
    inputs_delivered: bool = False


@dataclass(frozen=True)
class NodeResult:
    """节点通过结果告知编排运行状态，异常不伪装成正常完成。"""

    outcome: NodeOutcome
    content: Any = None
    reason: str = ""


# 只识别脚本路径返回的不可变标记；自定义节点的 reason 字符串不是调度指令。
TOPIC_WAIT = NodeResult(NodeOutcome.PAUSED, reason="topic_wait")


class Node:
    """支持类内声明与构造参数；所有可变声明在初始化时复制。"""

    contract: NodeContract
    prompt: str = ""
    #: 只有暂停原因与声明匹配时才请求外部等待；普通暂停不带此标记。
    external_kind: str | None = None
    #: 单次授权最多允许多少轮模型请求；None 表示不设轮次上限。
    max_rounds: int | None = None
    #: 类级声明可以是任意序列（子类常用 tuple）；实例属性在 `__init__` 里统一复制为 list。
    tools: Sequence[ToolLike]
    skills: Sequence[str]
    plugins: Sequence[type[Plugin]]
    topic_group: str = "default"
    compression: CompressionPolicy | None = None

    def __init__(self, tools: Sequence[ToolLike] | None = None, skills: Sequence[str] | None = None,
                 plugins: Sequence[type[Plugin]] | None = None, context: Sequence[Message] | None = None,
                 *, shared_tools: ToolRegistry | None = None,
                 compression: CompressionPolicy | None | EllipsisType = ...):
        self.contract = require_contract(type(self))
        self.tool_receipts: dict[str, int] = {}
        self.node_id: UUID = uuid4()
        self.tools = list(getattr(type(self), "tools", ()) if tools is None else tools)
        self.skills = list(getattr(type(self), "skills", ()) if skills is None else skills)
        self.plugins = list(getattr(type(self), "plugins", ()) if plugins is None else plugins)
        self.topic_group = type(self).topic_group
        self.context = list(context or ())
        self.cursor = NodeCursor()
        self.checkpoint_lock = threading.RLock()
        declared = type(self).compression if compression is ... else compression
        if declared is not None and not isinstance(declared, CompressionPolicy):
            raise ValueError(f"{type(self).__name__}.compression 必须为 CompressionPolicy 或 None")
        self.compression = replace(declared) if declared is not None else None
        self._compression = NodeCompression(self)
        self._inflight_tool_id: str | None = None
        self.max_rounds = getattr(type(self), "max_rounds", None)
        self.summary = ""
        self.shared_tools = shared_tools
        self.task: Task | None = None
        self.llm: LLMClient | None = None
        self.role: Role | None = None
        self.mount: Mount | None = None
        self.topic_bus: TopicBus | None = None
        self.mailbox: Mailbox | None = None
        self.tree_events: tuple[TreeEvent, ...] = ()
        self.topic_ready: Callable[[UUID], None] | None = None
        # None 表示尚未 apply（兼容无参说明接口），空元组表示明确没有插件。
        self._mounted_plugins: tuple[type[Plugin], ...] | None = None
        self.skill_registry: SkillRegistry | None = None
        self._skills = NodeSkills(self)
        self.tool_view: ToolRegistry | None = None
        self.arrangement_tools: tuple[Tool, ...] = ()
        self.arrangement_context: Callable[[], Message] | None = None
        self.arrangement_preview: Callable[[], Message] | None = None
        self.arrangement_yield: Callable[[], bool] | None = None
        self.split_requested: Callable[[], bool] | None = None
        self.bus: Any = None
        self.gate_manager: Any = None
        self.compressor: Any = None
        self.counter: Any = None
        self.context_limit: int | None = None
        self.gate_prompts: list[str] = []
        self.gate_io_prompts: list[str] = []
        self._compression_handlers: list[Any] = []
        self._pause_requested = False
        self._pause_immediate = False
        self._abort_requested = False

    @property
    def topic_messages(self) -> tuple[TopicMessage, ...]:
        """最近一次送给模型的批次。读取不会消费消息或泄露下一轮来信。"""
        return self.mailbox.delivered if self.mailbox else ()

    @property
    def parent(self) -> NodeRef | None:
        record = self.task.records.get(self.node_id) if self.task else None
        return record.parent if record else None

    @property
    def sources(self) -> tuple[NodeRef, ...]:
        record = self.task.records.get(self.node_id) if self.task else None
        return record.sources if record else ()

    async def read_board(self, after: int = 0, limit: int = 20) -> BoardPage:
        """只走当前节点已获授权的面板工具，不绕过工具白名单和拦截器。"""
        if not any(t.name == "board_read" for t in self.arrangement_tools):
            raise PermissionError("节点没有读取协作面板的权限")
        view = self.tool_view or self.resolve_tools()
        return BoardPage.from_board(await view.get("board_read")(after=after, limit=limit))

    def _bind_plugins(self, mount: Mount | None, role: Role | None, declared: tuple[type[Plugin], ...]) -> None:
        """角色切换时清理旧订阅，并刷新树形编排可能提前建立的视图。"""
        cached = self.tool_view is not None
        self._unbind_compression_handlers()
        self.mount = mount
        with self.checkpoint_lock:
            if self.role is not role:
                self._skills.picks = ()
                self._skills.pending = None
            self.role = role
        self._mounted_plugins = declared
        self._compression.ledger.revision += 1
        self.tool_view = None
        if cached and mount is not None:
            self.tool_view = self.resolve_tools()

    def resolve_tools(self) -> ToolRegistry:
        """返回节点专属的合并注册表，保留公共 IO 配置。

        只有节点声明时也返回独立注册表。不得修改共享注册表；同名不同定义时报错。
        """
        shared = self.shared_tools if self.shared_tools is not None else ToolRegistry()
        tools = [*self.tools, *self.arrangement_tools]
        if "load_skill" in self.contract.allowed_tools:
            tools.append(self._skills.tool())
        if self.mount is not None and self._mounted_plugins:
            tools.extend(self.mount.native_tools(self._mounted_plugins))
        return shared.merged(tools, allowed_tools=self.contract.allowed_tools)

    def _available_tools(self) -> tuple[str, ...]:
        required = self.contract.required_tools
        if required and all(name in self.tool_receipts for name in required):
            # 必需业务回执收齐后仅保留树形收件箱和管理能力。
            return tuple(t.name for t in self.arrangement_tools) if self.arrangement_context else ()
        return self.contract.allowed_tools

    def build_context(self, *, tool_view: ToolRegistry, skill_registry: SkillRegistry | None = None) -> ContextParts:
        """从同一份有效注册表取得工具说明，按节点→角色/技能→工具→挂载→对话组装。

        不修改原始对话，不重新合并工具，也不直接读取共享注册表。
        """
        role = self.role
        instructions, spans = self._skills.text(skill_registry)
        mount = self.mount
        docs = ""
        if mount is not None:
            docs = mount.plugin_docs(self._mounted_plugins) if self._mounted_plugins is not None else mount.plugin_docs()
        return ContextParts(
            node_prompt=(self.prompt + "\n\n" + self.contract.instruction()).strip(),
            role_prompt=(role.prompt or "") if role is not None else "",
            skill_instructions=instructions,
            skill_spans=spans,
            tools=tuple(tool_view.specs_for_model(allowed_tools=self._available_tools())),
            mount_prompt=self._mount_prompt(mount),
            mount_docs=docs,
            conversation=tuple(dict(message) for message in self.context),
        )

    async def run(self, inputs: Any = None) -> NodeResult:
        """负责多轮对话和工具循环。"""
        if inputs is not None:
            self.contract.check_inputs(inputs)
        if self.llm is None:
            if not self.cursor.pending_tool_calls and self.max_rounds is not None and self.cursor.model_round >= self.max_rounds:
                return self._limit_result()
            raise RuntimeError("节点没有注入模型客户端")
        self._skills.rebind()
        self.tool_view = self.tool_view or self.resolve_tools()
        while True:
            if self._abort_requested:
                return self._abort_result()
            if self._pause_requested:
                return self._pause_result()
            if self.cursor.pending_tool_calls:
                status = await self._execute_pending_tools()
                if status is not None:
                    return status
                continue
            try:
                # 唤醒时可能还有上一批工具，输入不能插在调用消息和回执之间。
                if inputs is not None:
                    with self.checkpoint_lock:
                        self._append_input(inputs)
                        self.cursor.inputs_delivered = True
                    inputs = None
                await self._compression.post_round()
                self._skills.release()
                # 暂停或保存可能发生在最终回复落库与回合关闭之间。
                rows = self._compression.ledger.blocks
                if (rows and len(rows) == len(self.context) and rows[-1].source == "assistant"
                        and rows[-1].round_end == self.cursor.model_round and rows[-1].group_id is None
                        and "delivery" in rows[-1].pins and self.context[-1].get("role") == "assistant"
                        and not self.context[-1].get("tool_calls")):
                    return self.check_result(NodeResult(NodeOutcome.FINISHED, self.context[-1]["content"]))
                if self.max_rounds is not None and self.cursor.model_round >= self.max_rounds:
                    return self._limit_result()
                if self.split_requested is not None and self.split_requested():
                    return NodeResult(NodeOutcome.PAUSED, reason="split_review")
                reply = await self.one_time_conversation()
            except Interrupted:
                return self._abort_result() if self._abort_requested else self._pause_result()
            with self.checkpoint_lock:
                self.cursor.model_round += 1
                self._append_assistant(reply)
                self._skills.bound_round = self.cursor.model_round
                self.cursor.pending_tool_calls = tuple(reply.tool_calls)
                self.cursor.next_tool_index = 0

    def check_result(self, result: NodeResult) -> NodeResult:
        """直接运行和编排接收自定义 run 的结果时使用相同的交付条件。"""
        if result.outcome is NodeOutcome.FINISHED:
            missing = [name for name in self.contract.required_tools if name not in self.tool_receipts]
            if missing:
                return NodeResult(NodeOutcome.ABORTED, reason=f"缺少必需的成功回执：{', '.join(missing)}")
            if result.content is None or (isinstance(result.content, str) and not result.content.strip()):
                return NodeResult(NodeOutcome.ABORTED, reason="未返回有效交付物")
        return result

    def summarize(self, result: NodeResult) -> dict[str, Any]:
        """独立的一次只读交接；不写业务对话，不消耗获准的业务轮次。"""
        try:
            if self.llm is None:
                return completion_summary(result, None)
            task_id = self.task.task_id if self.task is not None else None
            messages = summary_messages(self, result)
            reply = self.llm.chat(messages, tools=(), task_id=task_id, node_id=self.node_id)
            response = None if reply.wants_tools else reply.content
        except Exception:
            # 业务已完成，不因总结服务不可用而重放或抹掉交付物。
            response = None
        return completion_summary(result, response)

    async def one_time_conversation(self) -> Reply:
        """只发起一轮模型请求；流式工具调用须收完整轮再处理。"""
        await self._skills.prepare()
        try:
            return await self._send_request()
        except BaseException:
            self._skills.release()
            raise

    async def _send_request(self) -> Reply:
        if self.llm is None:
            raise RuntimeError("节点没有注入模型客户端")
        view = self.tool_view or self.resolve_tools()
        self.tool_view = view
        self._bind_compression_handlers(view)
        with self.checkpoint_lock:
            if self.mailbox is not None:
                self.mailbox.delivered = tuple(self.mailbox.inbox)
                self.mailbox.inbox.clear()
                if self.topic_messages:
                    payload = json.dumps({"topic_messages": [m.to_dict() for m in self.topic_messages]},
                                         ensure_ascii=False)
                    self._compression.append({"role": "user", "content": payload}, "topic")
        local = deepcopy(self.arrangement_context()) if self.arrangement_context else None
        temporary = (local,) if local is not None else ()
        task_id = self.task.task_id if self.task is not None else None
        context = await self._compression.evaluate("pre_send", temporary)
        messages = context.messages()
        if local is not None:
            messages.append(local)  # 每轮重新投影，不把过期拓扑写进业务对话。
        reply = await pool_for(self.llm).run(
            self.llm.chat,
            messages,
            list(context.tools),
            task_id=task_id,
            node_id=self.node_id,
        )
        counter = getattr(self, "counter", None)
        if counter is not None and reply.usage is not None:
            if isinstance(counter, TokenCounter):
                counter.observe(context, reply.usage, temporary, model=self._compression.model)
            else:
                counter.observe(context, reply.usage)
        return reply

    def pause(self, *, immediate: bool = False) -> None:
        """请求在安全边界或立即暂停。"""
        self._pause_requested = True
        self._pause_immediate = immediate

    def resume(self) -> None:
        """清除暂停请求，下一次 run 从游标继续。"""
        self._pause_requested = False
        self._pause_immediate = False

    def extend_rounds(self, rounds: int) -> None:
        """续租轮次；当前授权结束后再增加一轮模型请求额度。"""
        if type(rounds) is not int or rounds <= 0:
            raise ValueError("续租轮次必须是正整数")
        self.max_rounds = (self.max_rounds or 0) + rounds
        self.resume()

    def terminate(self) -> None:
        """请求终止；未执行的调用记为结果未知。"""
        self._abort_requested = True

    def force_stop(self) -> None:
        """强行停止，与终止使用同一标记。"""
        self._abort_requested = True

    def _append_input(self, inputs: Any) -> None:
        self._compression.append({"role": "user", "content": inputs if isinstance(inputs, str) else str(inputs)}, "input")

    def _append_assistant(self, reply: Reply) -> None:
        message: Message = {"role": "assistant", "content": reply.content or ""}
        if reply.tool_calls:
            message["tool_calls"] = [
                {
                    "id": call.id,
                    "type": "function",
                    "function": {"name": call.name, "arguments": json.dumps(call.arguments, ensure_ascii=False) },
                }
                for call in reply.tool_calls
            ]
        self._compression.append(message, "assistant")

    async def _execute_pending_tools(self) -> NodeResult | None:
        pending = list(self.cursor.pending_tool_calls)
        start_index = self.cursor.next_tool_index
        wait_topic = False
        for index, call in enumerate(pending):
            if self._abort_requested:
                self.cursor.pending_tool_calls = tuple(pending[index:])
                return self._abort_result()
            verdict = self._emit(EventTypes.TOOL_CALLED, {"task_id": self._task_uuid(), "tool": call.name, "arguments": call.arguments})
            if verdict is Verdict.PAUSE:
                self.cursor.pending_tool_calls = tuple(pending[index:])
                return NodeResult(NodeOutcome.PAUSED, reason="tool_gate")
            if verdict is Verdict.ABORT:
                self.cursor.pending_tool_calls = tuple(pending[index:])
                return self._abort_result()
            # 执行期间可以保存，但不能假定这次调用还没有产生副作用。
            with self.checkpoint_lock:
                # TOOL_CALLED 同步订阅者可终止任务，必须在开始副作用前再核对一次。
                if self._abort_requested:
                    return self._abort_result()
                if self._pause_requested and self._pause_immediate:
                    return self._pause_result()
                self._inflight_tool_id = call.id
                self._skills.pending = None
            summaries: list[str] = []
            view = self.tool_view
            if call.name == "python_script" and self.topic_bus is not None:
                with self.topic_bus._script(self) as script:
                    result = await self._execute_tool(call, summaries)
                wait_topic = script.wait
            else:
                result = await self._execute_tool(call, summaries)
            if call.name == "python_script" and isinstance(result, Mapping) and "success" in result:
                # 脚本成功时仍带 error=""，不能仅按字段是否存在判定。
                succeeded = result["success"] is True and not result.get("error")
            else:
                succeeded = not (isinstance(result, Mapping) and "error" in result)
            wait_topic = wait_topic and succeeded
            gate_verdict = self._evaluate_gate(SourceKind.TOOL, call.name, {"arguments": call.arguments, "result": result})
            # 显式 IO 摘要优先。只在门控放行后请求模型，等待期间不持有检查点锁。
            if (succeeded and not summaries and gate_verdict is Verdict.CONTINUE
                    and view is not None and not self._abort_requested):
                summary = view.get(call.name).output_summary
                if summary is not None:
                    result = self._tool_content(result)
                    text = await summary.summarize(
                        call, result, llm=self.llm, task_id=self._task_uuid(), node_id=self.node_id,
                    )
                    if text is not None:
                        summaries.append(text)
            pins = () if succeeded else ("error",)
            if succeeded and summaries:
                result = summaries[-1]
                pins += ("io_summary",)
            if self.gate_io_prompts:
                result = self._append_gate_io(result)
                pins += ("gate",)
            with self.checkpoint_lock:
                if succeeded:
                    self.tool_receipts[call.name] = self.tool_receipts.get(call.name, 0) + 1
                    if call.name == "load_skill" and gate_verdict is Verdict.CONTINUE:
                        self._skills.commit()
                self._append_tool_result(call, result, pins=pins)
                self.cursor.completed_tool_ids += (call.id,)
                self.cursor.pending_tool_calls = tuple(pending[index + 1:])
                self.cursor.next_tool_index = start_index + index + 1 if self.cursor.pending_tool_calls else 0
                self._finish_inflight()
            verdict = self._emit(EventTypes.TOOL_FINISHED, {"task_id": self._task_uuid(), "tool": call.name})
            if verdict is Verdict.ABORT or gate_verdict is Verdict.ABORT:
                return self._abort_result()
            if verdict is Verdict.PAUSE or gate_verdict is Verdict.PAUSE:
                return NodeResult(NodeOutcome.PAUSED, reason="tool_gate")
            if self._pause_requested and self._pause_immediate:
                return self._pause_result()
        self.cursor.pending_tool_calls = ()
        self.cursor.next_tool_index = 0
        if self._abort_requested:
            return self._abort_result()
        if self._pause_requested:
            return self._pause_result()
        # 只有工具回执和门控全部通过才允许编排主动交还；不能把门控暂停当成交还。
        if self.arrangement_yield is not None and self.arrangement_yield():
            return NodeResult(NodeOutcome.PAUSED, reason="arrangement_yield")
        if (wait_topic and self.mailbox and self.mailbox.topics and not self.mailbox.inbox
                and (self.max_rounds is None or self.cursor.model_round < self.max_rounds)
                and not (self.split_requested and self.split_requested())):
            return TOPIC_WAIT
        return None

    async def _execute_tool(self, call: ToolCall, summaries: list[str] | None = None) -> Any:
        view = self.tool_view
        if view is None:
            return {"error": "工具视图没有建立"}
        try:
            if call.name not in self._available_tools():
                raise KeyError(call.name)
            tool = view.get(call.name)
        except KeyError:
            return {"error": f"工具 {call.name!r} 没有登记"}
        try:
            if self.task is None:
                return await tool.call_with_io(summaries, **call.arguments)
            with self.task.container.bind_skills(self._skills.mounts):
                return await tool.call_with_io(summaries, **call.arguments)
        except Exception as error:
            return {"error": str(error)}

    @staticmethod
    def _tool_content(result: Any) -> str:
        return result if isinstance(result, str) else json.dumps(result, ensure_ascii=False, default=str)

    def _append_tool_result(self, call: ToolCall, result: Any, *, pins: tuple[str, ...] = ()) -> None:
        content = self._tool_content(result)
        self._compression.append({"role": "tool", "tool_call_id": call.id, "content": content},
                                 "tool", name=call.name, pins=pins)

    def _bind_compression_handlers(self, view: ToolRegistry) -> None:
        if self.bus is None or self.task is None or self._compression_handlers:
            return
        self._compression_handlers.extend(view.bind_compression_handlers(self.bus, task_id=self.task.task_id, node_id=self.node_id))
        if self.mount is not None:
            self._compression_handlers.extend(self.mount.bind_compression_handlers(self.bus, task_id=self.task.task_id, node_id=self.node_id))

    def close(self) -> None:
        self.mailbox = None
        self.topic_bus = None
        self._unbind_compression_handlers()

    def _unbind_compression_handlers(self) -> None:
        if self.bus is not None:
            for handler in self._compression_handlers:
                self.bus.unsubscribe(handler)
        self._compression_handlers = []
        if self.mount is not None and self.bus is not None:
            unbind = getattr(self.mount, "unbind_compression_handlers", None)
            if callable(unbind):
                try:
                    unbind(self.bus, node_id=self.node_id)
                except TypeError:
                    unbind(self.bus)

    def _task_uuid(self) -> Any:
        return self.task.task_id if self.task is not None else None

    def _mount_prompt(self, mount: Any) -> str:
        parts = []
        if mount is not None:
            parts.append(mount.plugin_prompt(self._mounted_plugins) if self._mounted_plugins is not None else mount.plugin_prompt())
        parts.extend(self.gate_prompts)
        return "\n\n".join(part for part in parts if part)

    def _evaluate_gate(self, kind: SourceKind, name: Any, payload: Mapping[str, Any]) -> Verdict:
        if self.gate_manager is None or self.task is None:
            return Verdict.CONTINUE
        source = GateSource(
            kind=kind,
            name=name,
            task_id=self.task.task_id,
            node_id=self.node_id,
            payload=payload,
            time=datetime.now().astimezone(),
            node=self.task.node_view(self.node_id),
        )
        evaluation = self.gate_manager.evaluate(source)
        for notice in evaluation.notices:
            if notice.hint_mode in (HintMode.MOUNT, HintMode.BOTH):
                self.gate_prompts.append(f"[{notice.condition}] {notice.prompt}")
            if notice.hint_mode in (HintMode.IO, HintMode.BOTH):
                self.gate_io_prompts.append(f"[{notice.condition}] {notice.prompt}")
        return evaluation.verdict

    def _append_gate_io(self, result: Any) -> Any:
        # 快照也要渲染提示，但不能消费它；只在提交对应回填时一起清空。
        suffix = "\n\n" + "\n\n".join(self.gate_io_prompts)
        if isinstance(result, str):
            return result + suffix
        if isinstance(result, Mapping):
            rendered = json.dumps(dict(result), ensure_ascii=False, default=str)
            return rendered + suffix
        return str(result) + suffix

    def _emit(self, event_type: Any, data: dict[str, Any]) -> Verdict:
        if self.bus is None or self.task is None:
            return Verdict.CONTINUE
        event_verdict = self._evaluate_gate(SourceKind.EVENT, event_type, dict(data))
        bus_verdict = self.bus.publish(Event(event_type, data, task_id=self.task.task_id, node_id=self.node_id))
        return merge_verdicts([event_verdict, bus_verdict])
    def _limit_result(self) -> NodeResult:
        last = next((message.get("content", "") for message in reversed(self.context)
                     if message.get("role") == "assistant"), "")
        return NodeResult(
            NodeOutcome.LIMITED,
            content={
                "kind": "round_limit",
                "rounds_used": self.cursor.model_round,
                "max_rounds": self.max_rounds,
                "last_content": last,
                "summary": self.summary,
                "completed_tool_ids": list(self.cursor.completed_tool_ids),
                "pending_tool_ids": [call.id for call in self.cursor.pending_tool_calls],
                "unknown_tool_ids": list(self.cursor.unknown_tool_ids),
            },
            reason="轮次上限",
        )

    def _pause_result(self) -> NodeResult:
        return NodeResult(NodeOutcome.PAUSED, reason="暂停请求")

    def _unknown_result(self, call_id: str) -> Message:
        content = '{"error": "工具结果未知，不得重放"}'
        if call_id == self._inflight_tool_id and self.gate_io_prompts:
            content = self._append_gate_io(content)
        return {"role": "tool", "tool_call_id": call_id, "content": content}

    def _finish_inflight(self) -> None:
        self._inflight_tool_id = None
        self.gate_io_prompts.clear()

    def mark_pending_unknown(self, *, inflight_only: bool = False) -> None:
        """终止时关闭整批；立即暂停只关闭已发出但被中断的调用。"""
        with self.checkpoint_lock:
            if inflight_only and self._inflight_tool_id is None:
                return
            pending = self.cursor.pending_tool_calls
            stopped = pending[:1] if inflight_only else pending
            self.cursor.unknown_tool_ids += tuple(call.id for call in stopped)
            for call in stopped:
                self._compression.append(self._unknown_result(call.id), "tool", name=call.name, pins=("unknown",))
            self._finish_inflight()
            self.cursor.pending_tool_calls = pending[len(stopped):]
            self.cursor.next_tool_index = self.cursor.next_tool_index + 1 if self.cursor.pending_tool_calls else 0

    def _abort_result(self) -> NodeResult:
        self.mark_pending_unknown()
        return NodeResult(NodeOutcome.ABORTED, reason="终止请求")

    def export_state(self) -> dict[str, CheckpointValue]:
        """导出运行数据，排除模型、工具函数、Task 反向引用及挂载活对象。"""
        with self.checkpoint_lock:
            return self._export_locked()

    def _export_locked(self) -> dict[str, CheckpointValue]:
        ledger = self._compression.ledger
        ledger.sync(self, self._compression.counter)
        inflight = self._inflight_tool_id
        extra = None
        conversation: list[CheckpointValue] = [deepcopy(message) for message in self.context]
        unknown: list[CheckpointValue] = list(self.cursor.unknown_tool_ids)
        if inflight is not None:
            unknown.append(inflight)
            message = self._unknown_result(inflight)
            conversation.append(message)
            extra = ledger.tool_state(message, self.cursor.pending_tool_calls[0].name, ("unknown",),
                                      self._compression.counter)
        pending: list[CheckpointValue] = [
            {"id": call.id, "name": call.name, "arguments": dict(call.arguments)}
            for call in self.cursor.pending_tool_calls[1 if inflight is not None else 0:]
        ]
        next_index = self.cursor.next_tool_index
        if inflight is not None:
            next_index = next_index + 1 if pending else 0
        return {
            "conversation": conversation,
            "compression": ledger.export(extra),
            **self._skills.export(),
            "summary": self.summary,
            "max_rounds": self.max_rounds,
            "model_round": self.cursor.model_round,
            "next_tool_index": next_index,
            "pending_tool_calls": pending,
            "completed_tool_ids": list(self.cursor.completed_tool_ids),
            "unknown_tool_ids": unknown,
            "inputs_delivered": self.cursor.inputs_delivered,
            "tool_receipts": dict(self.tool_receipts),
            **({"topic_mailbox": self.mailbox.export()} if self.mailbox is not None else {}),
        }

    def restore_state(self, state: Mapping[str, CheckpointValue]) -> None:
        """恢复对话和执行游标；活资源由调用方重新注入。"""
        conversation = state.get("conversation", [])
        if not isinstance(conversation, list):
            raise ValueError("conversation: 必须是列表")
        messages: list[Message] = []
        for index, message in enumerate(conversation):
            if not isinstance(message, dict):
                raise ValueError(f"conversation[{index}]: 必须是字典")
            messages.append(deepcopy(dict(message)))
        summary = state.get("summary", "")
        if not isinstance(summary, str):
            raise ValueError("summary: 必须是字符串")
        max_rounds = state.get("max_rounds")
        if max_rounds is not None and type(max_rounds) is not int:
            raise ValueError("max_rounds: 必须是整数或空")
        cursor = NodeCursor()
        for field_name in ("model_round", "next_tool_index"):
            value = state.get(field_name, 0)
            if type(value) is not int:
                raise ValueError(f"{field_name}: 必须是整数")
            setattr(cursor, field_name, value)
        pending = state.get("pending_tool_calls", [])
        if not isinstance(pending, list):
            raise ValueError("pending_tool_calls: 必须是列表")
        calls: list[ToolCall] = []
        for index, call in enumerate(pending):
            if not isinstance(call, dict):
                raise ValueError(f"pending_tool_calls[{index}]: 必须是字典")
            call_id = call.get("id")
            name = call.get("name")
            arguments = call.get("arguments", {})
            if not isinstance(call_id, str) or not isinstance(name, str) or not isinstance(arguments, dict):
                raise ValueError(f"pending_tool_calls[{index}]: 字段不完整")
            calls.append(ToolCall(call_id, name, deepcopy(dict(arguments))))
        for field_name in ("completed_tool_ids", "unknown_tool_ids"):
            value = state.get(field_name, [])
            if not isinstance(value, list) or any(not isinstance(item, str) for item in value):
                raise ValueError(f"{field_name}: 必须是字符串列表")
            setattr(cursor, field_name, tuple(value))
        # 旧档可能在 TOOL_FINISHED 回调里保存，待执行队列还包括刚处理的调用。
        # 工具 ID 只在一轮回复内唯一；不能用前几轮的同号回执丢弃本轮调用。
        seen: set[str] = set()
        if calls and "compression" not in state:
            for message in reversed(messages):
                if message.get("role") == "assistant" and message.get("tool_calls"):
                    break
                if message.get("role") == "tool" and isinstance(call_id := message.get("tool_call_id"), str):
                    seen.add(call_id)
            else:
                # 旧快照可能没有结构化对话，只能保守采用当时的游标。
                seen.update(cursor.completed_tool_ids + cursor.unknown_tool_ids)
        cursor.pending_tool_calls = tuple(call for call in calls if call.id not in seen)
        delivered = state.get("inputs_delivered")
        if delivered is None:
            # 旧快照没有这个字段：有对话说明首次输入已经追加过。
            delivered = bool(conversation)
        elif type(delivered) is not bool:
            raise ValueError("inputs_delivered: 必须是布尔值")
        receipts = state.get("tool_receipts", {})
        if not isinstance(receipts, dict):
            raise ValueError("tool_receipts: 必须是字典")
        verified_receipts: dict[str, int] = {}
        for name, count in receipts.items():
            if name not in self.contract.allowed_tools or type(count) is not int or count <= 0:
                raise ValueError("tool_receipts: 无效的工具回执")
            verified_receipts[name] = count
        cursor.inputs_delivered = delivered
        ledger = BlockLedger.restore(state, messages, cursor, self._compression.counter)
        unfinished = bool(cursor.pending_tool_calls) or ledger.post_round_through < cursor.model_round
        skills = SavedSkills.parse(state, cursor.model_round, unfinished)
        if skills and len(skills.picks) > verified_receipts.get("load_skill", 0):
            raise ValueError("skills: 选用数超过成功回执数")
        mailbox = Mailbox.restore(state["topic_mailbox"], self) if "topic_mailbox" in state else None
        with self.checkpoint_lock:
            self.mailbox = mailbox
            self.max_rounds = max_rounds
            self.tool_receipts = verified_receipts
            self.context = messages
            self.summary = summary
            self.cursor = cursor
            self._finish_inflight()
            self._compression.ledger = ledger
            self._skills.release()
            self._skills.picks = ()
            self._skills.saved, self._skills.restoring = skills, True
