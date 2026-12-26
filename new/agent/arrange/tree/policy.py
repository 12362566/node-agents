"""模型边界：只投影相邻实例，工具闭包绑定实际调用者，不接收来源身份。"""
from __future__ import annotations

import json
from collections.abc import Callable
from copy import deepcopy
from dataclasses import replace
from typing import TYPE_CHECKING, Any
from uuid import UUID, uuid4

from agent.arrange.auto_node.node_state import NodeState
from agent.arrange.tree.state import COMMANDS, REPORTS, Branch, NodeMode, TreeRoot
from agent.arrange.tree.trigger import TRIGGER_KINDS, TreeTrigger
from agent.arrange.views import TreeEvent
from agent.nodes.contract import require_contract
from agent.nodes.nodes import Node
from container.agent.client import NodeRef
from llm.tools.registry import Tool
from task_mgr.checkpoint import _validate_checkpoint_value

if TYPE_CHECKING:
    from agent.arrange.tree.main import TreeArrange


_TEXT = {"type": "string"}
_SOURCES = {"type": "array", "items": _TEXT, "uniqueItems": True, "minItems": 1}
_SPECS: dict[str, tuple[str, dict[str, Any], list[str]]] = {
    "spawn": ("创建直属子节点，node 是 catalog 中的类型名。可按 sources 顺序把至少两份已完成的直属子交付"
              "复制到 field 字段（默认 sources），不得与 inputs 重复。",
              {"node": _TEXT, "mode": {"type": "string", "enum": [m.value for m in NodeMode]},
               "inputs": {"type": "object"}, "sources": {**_SOURCES, "minItems": 2}, "field": _TEXT}, ["node"]),
    "wait": ("放在本轮最后。event 等重要消息，children 等全部子节点结算（也响应求助和控制）。",
             {"until": {"type": "string", "enum": ["event", "children"]}}, []),
    "create_trigger": ("创建一次性外部触发器，返回 trigger_id。默认提醒自己，仅根可指定本树其他活动节点的 UUID。"
                       "message 只投信，wake（默认）还会唤醒主动等待的节点。要等待请另调 tree_wait。",
                       {"mode": {"type": "string", "enum": list(TRIGGER_KINDS)}, "target": _TEXT}, []),
    "finish": ("放在本轮最后。所有子节点结算后，用已成功的直属子节点 ID 选择真实交付，不能传正文。",
               {"sources": _SOURCES}, ["sources"]),
    "report": ("向唯一父节点报告。进度合并；需要答复时可随后调用 tree_wait。",
               {"kind": {"type": "string", "enum": list(REPORTS)}, "message": _TEXT}, ["kind", "message"]),
    "control": ("控制直属子节点。message、update_goal 需文字，resume 续租到限节点时需正整数 rounds。",
                {"target": _TEXT, "action": {"type": "string", "enum": list(COMMANDS)}, "message": _TEXT,
                 "rounds": {"type": "integer", "minimum": 1}}, ["target", "action"]),
}
RESERVED = {"tree_" + k for k in _SPECS} | {"next_node", "board_read", "board_post", "board_suggest"}


def check_grant(tree: TreeArrange, parent: UUID, cls: type[Node], mode: NodeMode) -> None:
    contract = require_contract(cls)
    if issubclass(cls, TreeRoot) or tree.branches[parent].mode is NodeMode.WORKER:
        raise ValueError("不得派发根节点或由执行者派发")
    if not set(contract.allowed_tools).isdisjoint(RESERVED):
        raise ValueError("业务契约不能声明编排保留工具")
    if mode is NodeMode.MANAGER and contract.required_tools:
        raise ValueError("管理者不能履行业务工具必需回执")
    if parent != tree.root_id:
        grant = require_contract(tree.records[parent].node_cls).allowed_tools
        if not set(contract.allowed_tools).issubset(grant):
            raise ValueError("派发不能超出上级授予的业务工具范围")


def source_ids(tree: TreeArrange, parent: UUID, sources: list[str], minimum: int) -> tuple[UUID, ...]:
    if not isinstance(sources, list) or len(sources) < minimum or not all(isinstance(i, str) for i in sources):
        raise ValueError(f"至少需要 {minimum} 份直属子交付")
    ids = tuple(UUID(i) for i in sources)
    if len(set(ids)) != len(ids) or any(i not in tree.branches[parent].children or
                                      not tree.records[i].finished for i in ids):
        raise ValueError("只能选择不重复、已正常完成的直属子交付")
    return ids


def selected_result(tree: TreeArrange, ids: tuple[UUID, ...]) -> Any:
    values = [deepcopy(tree.records[i].result) for i in ids]
    return values[0] if len(values) == 1 else values


class TreePolicy:
    def __init__(self, tree: TreeArrange, node: Node, branch: Branch):
        self.tree = tree
        self.node = node
        self.key = node.node_id
        self.branch = branch

    def bind(self) -> None:
        node, branch = self.node, self.branch
        actions = ["wait", "create_trigger"]
        if branch.parent is not None:
            actions.append("report")
        if branch.mode is not NodeMode.WORKER:
            actions.extend(("spawn", "control", "finish"))
        if any(getattr(t, "name", getattr(t, "__name__", "")) in RESERVED for t in node.tools):
            raise ValueError("节点工具占用编排保留名")
        contract = require_contract(type(node))
        business = () if branch.mode is NodeMode.MANAGER else contract.allowed_tools
        if branch.mode is NodeMode.MANAGER and branch.parent is not None:
            node.prompt += "\n只管理直属孩子；必须用 tree_finish 选择已完成子交付，禁止直接交卷。"
        node.arrangement_tools = tuple(self.tool(action, getattr(self, action)) for action in actions)
        node.contract = replace(contract, allowed_tools=business + tuple(t.name for t in node.arrangement_tools))
        node.arrangement_context = self.context
        node.arrangement_preview = self.preview
        node.topic_ready = self.tree._wake_if_ready
        node.arrangement_yield = lambda: bool(branch.waiting or branch.selected)
        node.tool_view = node.resolve_tools()
        node.checkpoint_lock = self.tree.signal_lock

    def tool(self, action: str, handler: Callable[..., Any]) -> Tool:
        name = "tree_" + action
        description, properties, required = _SPECS[action]
        schema = {"type": "object", "properties": properties, "required": required, "additionalProperties": False}
        spec = {"type": "function", "function": {"name": name, "description": description, "parameters": schema}}

        async def invoke(**args: Any) -> Any:
            with self.tree.signal_lock:
                if (self.tree.records[self.key].state is not NodeState.RUNNING or self.branch.selected
                        or self.tree.stopped or self.branch.held):
                    raise ValueError("当前节点不允许继续操作")
                if action in ("finish", "wait") and len(self.node.cursor.pending_tool_calls) != 1:
                    raise ValueError("等待或结案必须是本轮最后一个调用")
                result = handler(**args)
                if isinstance(result, NodeRef):
                    return {"node_id": str(result.id), "child": result.to_dict()}
                if isinstance(result, TreeTrigger):
                    return {"trigger_id": str(result.id), "trigger": result.to_dict()}
                return result

        return Tool(invoke, spec, name=name)

    def context(self) -> dict[str, Any]:
        """通知进入持久对话，拓扑只是本轮的局部投影。"""
        tree, branch = self.tree, self.branch
        with tree.signal_lock:
            self.node.tree_events = tuple(
                TreeEvent(item["seq"], item["kind"],
                          tree.records[UUID(item["sender"])].ref if item["sender"] else None, deepcopy(item["data"]))
                for item in branch.inbox
            )
            if self.node.tree_events:
                mail = json.dumps({"tree_events": [e.to_dict() for e in self.node.tree_events]},
                                  ensure_ascii=False, default=str)
                self.node._compression.append({"role": "user", "content": mail}, "tree")
                branch.inbox.clear()
            return self.preview()

    def preview(self) -> dict[str, Any]:
        """只投影拓扑；回合结束计量不提前消费通知。"""
        tree, branch = self.tree, self.branch
        with tree.signal_lock:
            catalog = {}
            if branch.mode is not NodeMode.WORKER:
                for name, contract in tree.node_registry.contracts().items():
                    try:
                        check_grant(tree, self.key, tree.node_registry.get(name), NodeMode.HYBRID)
                    except ValueError:
                        continue
                    catalog[name] = contract
            view = {"self": tree.describe(self.key), "catalog": catalog,
                    "parent": tree.describe(branch.parent) if branch.parent else None,
                    "children": [tree.describe(i) for i in branch.children]}
            return {"role": "user", "content": json.dumps({"tree": view}, ensure_ascii=False, default=str)}

    def spawn(self, node: str, inputs: Any = None, mode: str = "hybrid",
              sources: list[str] | None = None, field: str | None = None) -> NodeRef:
        cls = self.tree.node_registry.get(node)
        role = NodeMode(mode)
        check_grant(self.tree, self.key, cls, role)
        _validate_checkpoint_value(inputs, path="inputs")
        payload = deepcopy(inputs)
        refs: tuple[UUID, ...] = ()
        if sources is not None:
            refs = source_ids(self.tree, self.key, sources, 2)
            field = "sources" if field is None else field
            if payload is None:
                payload = {}
            if not isinstance(payload, dict) or not isinstance(field, str) or field in payload:
                raise ValueError("结果字段与输入冲突")
            payload[field] = selected_result(self.tree, refs)
        elif field is not None:
            raise ValueError("缺少复核来源")
        require_contract(cls).check_inputs(payload)
        branch = Branch(self.key, role, source_field=field)
        return self.tree.create_node(cls, payload, branch, refs)

    def create_trigger(self, mode: str = "wake", target: str | None = None) -> TreeTrigger:
        if target is not None and not isinstance(target, str):
            raise ValueError("提醒目标必须是节点 UUID")
        recipient = self.key if target is None else UUID(target)
        return self.tree.register_trigger(uuid4(), self.key, recipient, mode)

    def wait(self, until: str = "event") -> dict[str, str]:
        if until not in ("event", "children") or (until == "children" and not self.branch.children):
            raise ValueError("等待条件无效或没有子节点")
        self.branch.waiting = until
        return {"waiting": until}

    def finish(self, sources: list[str]) -> dict[str, bool]:
        refs = source_ids(self.tree, self.key, sources, 1)
        if not self.tree.settled(self.key):
            raise ValueError("还有未结算的直属子节点")
        if any(t not in self.node.tool_receipts for t in self.node.contract.required_tools):
            raise ValueError("缺少业务必需回执")
        self.branch.selected = refs
        return {"accepted": True}

    def report(self, kind: str, message: str) -> dict[str, bool]:
        parent = self.branch.parent
        if parent is None or kind not in REPORTS or not isinstance(message, str) or not message.strip():
            raise ValueError("报告类型、内容或目标无效")
        if kind in ("progress", "discovery"):
            self.branch.progress = message
        self.tree.post(parent, "child." + kind, self.key, message)
        return {"sent": True}

    def control(self, target: str, action: str, message: str = "", rounds: int | None = None) -> dict[str, bool]:
        child = UUID(target)
        if child not in self.branch.children or action not in COMMANDS:
            raise ValueError("只能控制直属子节点")
        if not isinstance(message, str) or (action in ("message", "update_goal") and not message.strip()):
            raise ValueError("需要非空指令文本")
        self.tree.control(child, action, message, rounds)
        return {"accepted": True}
