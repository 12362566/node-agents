"""任务面板：只看同一任务的公开字段，身份与工具权限由实例决定。"""
from __future__ import annotations

import asyncio
import json
from typing import Any, cast

import pytest

from agent.arrange.auto_node.main import AutoNode
from agent.arrange.auto_node.node_state import NodeState
from agent.nodes.nodes import Node, NodeContract
from llm.llm import LLMClient
from llm.reply import Reply, ToolCall
from llm.tools.io.tool_interceptor import IOInterceptor
from llm.tools.registry import ToolConflictError, ToolRegistry
from task_mgr.task import Task


class Writer(Node):
    contract = NodeContract("交流", ("secret",), "答复", ("board_read", "board_post", "board_suggest"), "发布答复")


class Reader(Node):
    contract = NodeContract("查阅", (), "答复", ("board_read",), "返回答复")


def pair(shared: ToolRegistry | None = None) -> tuple[AutoNode, Node, Node]:
    arrange = AutoNode(cast(LLMClient, object()), Writer, tools=shared)
    arrange.bind_task(Task())
    left = arrange.start_node(Writer, {"secret": "私有输入"})
    right = arrange.start_node(Writer)
    return arrange, arrange.nodes[left.node_id], arrange.nodes[right.node_id]


def call(node: Node, name: str, **args: Any) -> Any:
    return asyncio.run(node.resolve_tools().get(name)(**args))


def test_directory_and_replies() -> None:
    arrange, left, right = pair()
    left.context.append({"role": "user", "content": "私有对话"})
    view = call(right, "board_read")
    ids = {row["node_id"] for row in view["nodes"]}
    assert ids == {str(left.node_id), str(right.node_id)}
    assert view["node_id"] == str(right.node_id) and view["messages"] == []
    assert all(row["name"] == "Writer" and row["status"] == "pending" for row in view["nodes"])
    assert "私有" not in str(view)
    first = call(left, "board_post", text="请复核")
    reply = call(right, "board_post", text="已核对", reply_to=first["seq"])
    assert reply["reply_to"] == 1 and reply["sender_node_id"] == str(right.node_id)
    assert call(right, "board_read", after=1)["messages"] == [reply]
    page = call(left, "board_read", limit=1)
    assert page["messages"] == [first]
    page["messages"][0]["text"] = "篡改"
    page["nodes"].clear()
    assert call(right, "board_read")["messages"] == [first, reply]
    target = arrange.records[right.node_id]
    target.transition(NodeState.RUNNING)
    proposal = call(left, "board_suggest", kind="split", reason="分成两组", parent=str(right.node_id))
    assert proposal["seq"] == 3 and proposal["sender_node_id"] == str(left.node_id)
    assert proposal["parent"] == str(right.node_id) and target.state is NodeState.RUNNING
    assert len(arrange.records) == 2 and len(call(right, "board_read")["nodes"]) == 2
    assert call(pair()[1], "board_read")["messages"] == []


async def test_node_can_navigate_board_and_parent_without_looking_up_ids() -> None:
    arrange, left, right = pair()
    record = arrange.start_node(Writer, parent_node_id=left.node_id)
    child = arrange.nodes[record.node_id]
    assert record.name == "Writer" and record.id == child.node_id and record.status == record.state.value
    await right.resolve_tools().get("board_post")(text="请核对")
    page = await child.read_board()
    assert page.messages[0].sender.name == "Writer" and page.messages[0].sender.id == right.node_id
    assert child.parent == record.parent == page.nodes[0].ref
    assert page.nodes[-1].ref == record.ref
    assert page.nodes[-1].parent == child.parent and record.sources == child.sources == ()
    assert child.parent is not None and child.parent.id == left.node_id
    view = await child.resolve_tools().get("board_read")()
    assert view["messages"][0]["sender"]["name"] == "Writer"
    assert view["nodes"][-1]["parent_ref"]["id"] == str(left.node_id)
    assert "私有" not in str(view)
    with pytest.raises((KeyError, PermissionError)):
        await arrange.nodes[arrange.start_node(Blind).node_id].read_board()


class Blind(Node):
    contract = NodeContract("无权限", (), "答复", (), "返回答复")


class Guard(IOInterceptor):
    def before_call(self, tool_name: str, arguments: dict[str, Any]) -> dict[str, Any]:
        if tool_name == "board_post":
            raise PermissionError("禁止发布")
        return arguments

    def after_call(self, tool_name: str, result: Any) -> Any:
        return result

    def on_error(self, tool_name: str, error: BaseException) -> Any:
        raise error


def test_board_permissions() -> None:
    shared = ToolRegistry()
    shared.use(Guard())
    arrange, left, _ = pair(shared)
    reader = arrange.nodes[arrange.start_node(Reader).node_id]
    assert reader.resolve_tools().names() == ["board_read"]
    assert sorted(left.contract.allowed_tools) == left.resolve_tools().names()
    assert shared.names() == []
    with pytest.raises(PermissionError, match="禁止发布"):
        call(left, "board_post", text="不可发送")
    shared.register(lambda: 1, name="board_read")
    with pytest.raises(ToolConflictError):
        reader.resolve_tools()


def test_foreign_or_forged_message() -> None:
    _, left, right = pair()
    foreign = str(pair()[1].node_id)
    local = str(right.node_id)
    invalid = [
        ("board_post", {"text": "伪造", "sender_node_id": local}),
        ("board_post", {"text": " "}), ("board_post", {"text": "回复", "reply_to": 1}),
        ("board_suggest", {"kind": "split", "reason": "拆分", "parent": foreign}),
        ("board_suggest", {"kind": "join", "reason": "汇总", "sources": [local, foreign]}),
        ("board_suggest", {"kind": "join", "reason": "汇总", "sources": [local, local]}),
        ("board_suggest", {"kind": "join", "reason": " ", "sources": [local, str(left.node_id)]}),
        ("board_suggest", {"kind": "split", "reason": "拆分", "parent": local, "children": []}),
        ("board_read", {"after": -1}), ("board_read", {"limit": 101}),
    ]
    for name, args in invalid:
        with pytest.raises((TypeError, ValueError)):
            call(left, name, **args)
    assert call(right, "board_read")["messages"] == []


async def test_unlisted_tool_calls_fail_without_receipts() -> None:
    class Model:
        def chat(self, messages: Any, tools: Any, **kwargs: Any) -> Reply:
            if messages[-1]["role"] == "tool":
                return Reply(content="完成")
            return Reply(tool_calls=(ToolCall("1", "board_post", {"text": "未授权"}),))

    arrange = AutoNode(cast(LLMClient, Model()), Reader, max_concurrent=0)
    arrange.bind_task(Task())
    reader = arrange.nodes[arrange.start_node(Reader).node_id]
    await reader.run()
    assert "error" in json.loads(str(reader.context[-2]["content"]))
    assert reader.tool_receipts == {}
    assert (await reader.resolve_tools().get("board_read")())["messages"] == []
