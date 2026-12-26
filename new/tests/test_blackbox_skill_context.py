from __future__ import annotations

import asyncio
from pathlib import Path

import pytest

from agent.context.compression import ContextCapacityError
from agent.context.compression.counter import TokenCounter
from agent.context.types import ContextParts
from agent.nodes.nodes import Node, NodeContract
from agent.plugin.mount import Mount
from agent.plugin.registry import PluginRegistry
from agent.role.base import Role
from agent.skills.registry import SkillRegistry
from agent.skills.runtime import SkillRuntime
from fixtures.node_examples import TextNode
from llm.reply import Reply, ToolCall


def package(root: Path, name: str = "report", body: str = "REPORT-V1") -> Path:
    path = root / name
    path.mkdir(parents=True, exist_ok=True)
    (path / "SKILL.md").write_text(f"---\nname: {name}\ndescription: describe-{name}\n---\n{body}")
    return path


class Reader(Node):
    contract = NodeContract("阅读", ("input",), "答复", ("load_skill",), "返回结果")


class Chat:
    def __init__(self, *replies):
        self.replies = iter(replies)
        self.calls = []
        self.on_send = None

    def chat(self, messages, tools, **kwargs):
        self.calls.append((messages[0]["content"], tools))
        if self.on_send:
            self.on_send()
        return next(self.replies)


def prepared(tmp_path, cls=Reader, *replies):
    runtime = SkillRuntime(SkillRegistry(), tmp_path / "versions", user=tmp_path / "user",
                           system=tmp_path / "system")
    package(tmp_path / "user", "charts", "CHARTS-TEXT")
    package(tmp_path / "system")
    runtime.refresh()
    node = cls()
    node.skill_registry = runtime.registry
    node.llm = Chat(*replies, Reply(content="done"))
    return node, runtime


def pick(name="charts"):
    return ToolCall("pick", "load_skill", {"name": name})


async def test_select_next_request(tmp_path):
    again = ToolCall("again", "load_skill", {"name": "charts"})
    node, _ = prepared(tmp_path, Reader, Reply(tool_calls=(pick(), again)), Reply(tool_calls=(pick(),)))
    await node.run("开始")
    (first, tools), (second, _), (third, _) = node.llm.calls
    assert "describe-charts" in first and "CHARTS-TEXT" not in first
    assert tools[0]["function"]["name"] == "load_skill"
    assert second.count("CHARTS-TEXT") == third.count("CHARTS-TEXT") == 1
    assert "describe-charts" not in second and "CHARTS-TEXT" not in repr(node.context)
    assert node.tool_receipts == {"load_skill": 3}
    other, _ = prepared(tmp_path, TextNode)
    await other.run("开始")
    prompt, tools = other.llm.calls[0]
    assert "REPORT-V1" in prompt and "charts" not in prompt and not tools


async def test_switch_back_before_next_request_forgets_picks(tmp_path):
    node, _ = prepared(tmp_path, Reader, Reply(tool_calls=(pick(),)))
    mount, role = Mount(None, PluginRegistry()), Role()
    mount.apply(node, role)
    node.max_rounds = 1
    await node.run("开始")
    mount.apply(node, Role())
    mount.apply(node, role)
    node.extend_rounds(1)
    await node.run()
    prompt, _ = node.llm.calls[-1]
    assert "describe-charts" in prompt and "CHARTS-TEXT" not in prompt


async def test_required_receipt_hides_catalog_not_selection(tmp_path):
    class Required(Node):
        contract = NodeContract("阅读", ("input",), "答复", ("load_skill",), "返回结果", ("load_skill",))

    node, runtime = prepared(tmp_path, Required, Reply(tool_calls=(pick(),)))
    package(tmp_path / "user", "other", "OTHER")
    runtime.refresh()
    await node.run("开始")
    prompt, tools = node.llm.calls[-1]
    assert "CHARTS-TEXT" in prompt and "describe-other" not in prompt and not tools


async def test_publish_during_compression_keeps_same_view(tmp_path):
    from test_blackbox_node_compression import Logs, batch, mounted

    entered, release = asyncio.Event(), asyncio.Event()

    class Slow(Logs):
        async def compress(self, request):
            entered.set()
            await release.wait()
            return await super().compress(request)

    _, runtime = prepared(tmp_path)
    node, plugin = mounted(batch(), Reply(content="结束"), handler=Slow)
    node.skill_registry = runtime.registry
    running = asyncio.create_task(node.run("开始"))
    async with asyncio.timeout(5):
        await entered.wait()
        package(tmp_path / "system", body="REPORT-V2")
        runtime.refresh()
        release.set()
        await running
    first, second = (messages[0]["content"] for messages, _ in node.llm.calls)
    assert "REPORT-V1" in first and "REPORT-V2" not in first
    assert "REPORT-V1" not in second and "REPORT-V2" in second
    assert [(r.phase, r.model_round) for r in plugin.requests] == [("post_round", 1), ("post_round", 2)]


async def test_update_during_request(tmp_path):
    node, runtime = prepared(tmp_path, Reader, Reply(tool_calls=(pick(),)))
    measured = []
    build = node.build_context

    def capture(**kwargs):
        parts = build(**kwargs)
        measured.append(parts.skill_instructions)
        return parts

    def update():
        package(tmp_path / "system", body="REPORT-V2")
        runtime.registry.disable("charts")
        runtime.refresh()
        node.llm.on_send = None

    node.build_context = capture
    node.llm.on_send = update
    await node.run("开始")
    first, second = (p for p, _ in node.llm.calls)
    assert "REPORT-V1" in first and "REPORT-V2" not in first
    assert measured.count(measured[0]) >= 2 and "REPORT-V1" in measured[0]
    assert second.count("REPORT-V2") == 1 and "REPORT-V1" not in second and "charts" not in second
    assert not node.tool_receipts


def test_fixed_layout():
    counter = TokenCounter()
    content = "目录\n\n内容"
    original = counter.layout(ContextParts(skill_instructions=content))
    parts = ContextParts(skill_instructions=content, skill_spans=(("skill_catalog", 0, 2), ("skill:a", 2, 6)))
    split = counter.layout(parts)
    assert split.total_tokens == original.total_tokens
    assert [b.section for b in split.blocks] == ["skill_catalog", "skill:a"]
    assert "".join(b.messages[0]["content"] for b in split.blocks) == content
    assert split.blocks[0].token_range[1] == split.blocks[1].token_range[0]
    assert parts.messages() == [{"role": "system", "content": content}]


async def test_capacity_names_fixed_skills(tmp_path):
    node, _ = prepared(tmp_path)
    node.context_limit = 1
    with pytest.raises(ContextCapacityError, match="skill:report") as exc:
        await node.run("开始")
    assert set(exc.value.skills) == {"skill:report", "skill_catalog"}
    assert not node.llm.calls
