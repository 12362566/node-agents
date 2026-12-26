"""可控的业务与编排回复；用同一节点类验证运行时按实例标识调度。"""
from __future__ import annotations

import json
from collections import Counter
from typing import Any
from uuid import UUID

from agent.nodes.completion import SUMMARY_PROMPT
from agent.nodes.nodes import Node, NodeContract
from fixtures.node_examples import report_reply
from llm.reply import Reply, ToolCall
from llm.tools.registry import ToolRegistry


class Worker(Node):
    contract = NodeContract("处理指定部分", ("input", "part", "sources", "inputs"), "答复",
                            ("board_read", "board_post", "board_suggest", "count"), "提交答复")
    max_rounds = 5


def split(parent: str, child: str = "Worker") -> dict[str, Any]:
    return {"kind": "split", "parent": parent, "join": "Worker",
            "children": [{"node": "Worker", "inputs": {"part": 1}}, {"node": child, "inputs": {"part": 2}}]}


def decision(*items: dict[str, Any]) -> Reply:
    return Reply(tool_calls=(ToolCall("next", "next_node", {"decisions": list(items)}),))


class Model:
    def __init__(self, action: str = "accept"):
        self.action = action
        self.effects: list[int] = []
        self.tools = ToolRegistry()
        self.tools.register(self.count, {"type": "function", "function": {
            "name": "count", "description": "记录一次", "parameters": {"type": "object", "properties": {}},
        }})
        self.payloads: list[dict[str, Any]] = []
        self.calls: Counter[UUID] = Counter()
        self.first: UUID | None = None
        self.peer: UUID | None = None
        self.repeat = False
        self.nested = False

    def count(self) -> str:
        self.effects.append(1)
        return "已执行"

    def propose(self, node_id: UUID) -> Reply:
        item: dict[str, Any] = {"kind": "split", "parent": str(self.peer or node_id), "reason": "分两部分复核"}
        if self.action.startswith("join"):
            item = {"kind": "join", "sources": [str(self.peer), str(node_id)], "reason": "合并答复"}
        if self.action == "text":
            return Reply(tool_calls=(ToolCall("post", "board_post", {"text": json.dumps(split(str(node_id)))}),))
        calls = [ToolCall("proposal", "board_suggest", item)]
        if self.repeat:
            calls.append(ToolCall("again", "board_suggest", item))
        calls.append(ToolCall("effect", "count", {}))
        return Reply(tool_calls=tuple(calls))

    def decide(self, payload: dict[str, Any]) -> Reply:
        self.payloads.append(payload)
        if len(self.payloads) > 20:
            raise AssertionError("重复调度")
        suggestions = payload.get("suggestions", [])
        if not suggestions or self.action in ("decline", "join-decline"):
            return Reply(content="结束")
        if self.action == "fail":
            raise RuntimeError("编排暂时不可用")
        item = suggestions[0]
        if item["kind"] == "join":
            return decision({"kind": "join", "sources": item["sources"], "node": "Worker"})
        parent = item["parent"]
        if self.action == "wake":
            return decision({"kind": "wake", "target": parent, "inputs": {"input": "覆盖"}})
        if self.action == "unrelated":
            return decision({"kind": "create_node", "node": "Worker", "inputs": {"part": 3}})
        choice = split(parent, "Wide" if self.action == "wide" else "Worker")
        if self.action == "malformed":
            choice["children"] = []
        if self.action == "bad-input":
            choice["children"][1]["inputs"] = {"other": 1}
        return decision(choice)

    def chat(self, messages: Any, tools: Any = (), node_id: UUID | None = None, **kwargs: Any) -> Reply:
        if messages[0]["content"] == SUMMARY_PROMPT:
            return report_reply()
        if node_id is None:
            return self.decide(json.loads(messages[-1]["content"]))
        self.first = self.first or node_id
        self.calls[node_id] += 1
        if self.calls[node_id] == 1:
            if node_id == self.first:
                return self.propose(node_id)
            if self.nested:
                self.nested = False
                return self.propose(node_id)
        return Reply(content="节点已交付")

    @property
    def reviewed(self) -> list[dict[str, Any]]:
        return [p for p in self.payloads if p.get("suggestions")]
