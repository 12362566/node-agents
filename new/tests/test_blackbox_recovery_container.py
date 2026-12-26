"""未终止任务的容器恢复：PAUSED 存档 → Agent.from_file 重建运行资源 → resume 无重放。"""
from __future__ import annotations

import asyncio
import os
import shutil
import uuid
from pathlib import Path
from typing import Any, cast

import pytest

from agent.agent import Agent
from agent.nodes.nodes import Node, NodeContract
from agent.nodes.completion import SUMMARY_PROMPT
from fixtures.node_examples import report_reply
from agent.plugin.types import Plugin
from agent.arrange.auto_node.node_state import NodeState
from agent.resources import AgentResources
from config import Config
from container.types import ContainerConfig
from events import EventBus, EventTypes, Verdict
from llm.llm import LLMClient
from llm.reply import Reply, ToolCall
from llm.tools.registry import ToolRegistry, make_spec
from task_mgr.status import TaskStatus
from task_mgr.store import TaskStore

ARCHIVE = os.environ.get("AGENT_CONTAINER_ROOTFS")

pytestmark = [
    pytest.mark.skipif(not ARCHIVE, reason="没有设置 AGENT_CONTAINER_ROOTFS"),
]

INPUT = "开始"
TOOL_CALL_ID = "call-1"


class EchoPlugin(Plugin):
    """容器内可以调用的插件，用于验证恢复后的服务端与挂载。"""

    docs = "容器内：get_client().plugin('EchoPlugin').ping(value)"

    def ping(self, value: str) -> dict[str, str | int]:
        return {"value": value, "pid": os.getpid()}


class PausingAfterToolNode(Node):
    """第一个模型回复要求调用工具；工具完成后节点暂停。"""

    contract = NodeContract("记录一次", ("input",), "记录结果", ("record",), "已经记录")

    prompt = "调用工具后暂停"
    plugins = [EchoPlugin]
    skills = ["demo"]


class FakeLLM:
    """按 node_id 区分节点请求与编排请求，记录每次请求的上下文。"""

    def __init__(self, node_replies: list[Reply]) -> None:
        self.node_replies = list(node_replies)
        self.node_calls: list[list[dict[str, Any]]] = []
        self.orchestration_calls: list[list[dict[str, Any]]] = []

    def chat(self, messages: Any, tools: Any = (), task_id: Any = None, node_id: Any = None) -> Reply:
        if messages[0]["content"] == SUMMARY_PROMPT:
            return report_reply()
        recorded = [dict(message) for message in messages]
        if node_id is not None:
            self.node_calls.append(recorded)
            return self.node_replies.pop(0)
        self.orchestration_calls.append(recorded)
        return Reply(content="结束")


def _make_tools(effects: list[str]) -> ToolRegistry:
    def record(label: str) -> dict[str, str]:
        """记录一次工具效果。"""
        effects.append(label)
        return {"recorded": label}

    registry = ToolRegistry()
    registry.register(record, make_spec(record, description="记录一次工具效果"))
    return registry


def _make_skill(root: Path) -> Path:
    skills = root / "skills"
    demo = skills / "demo"
    demo.mkdir(parents=True, mode=0o755)
    (demo / "SKILL.md").write_text(
        "---\nname: demo\ndescription: 恢复验证技能\n---\n\n技能正文",
        encoding="utf-8",
    )
    os.chmod(skills, 0o755)
    os.chmod(demo, 0o755)
    os.chmod(demo / "SKILL.md", 0o644)
    return skills


def _plugin_roundtrip(container: Any, value: str) -> str:
    code = (
        "from container.agent.client.proxy import get_client\n"
        f"print(get_client().plugin('EchoPlugin').ping({value!r}))"
    )
    result = container.run_python(code)
    assert result.success, result.stderr + result.error
    return result.stdout


def _single_node(task: Any) -> Any:
    assert len(task.nodes) == 1
    return next(iter(task.nodes.values()))


def test_paused_checkpoint_restores_container_server_mount_skills_and_resumes_without_replay(tmp_path: Path) -> None:
    assert ARCHIVE is not None
    skill_root = Path("/var/tmp") / f"agent-recovery-skill-{uuid.uuid4().hex}"
    effects: list[str] = []
    container_config = ContainerConfig(user_name="", rootfs_archive=ARCHIVE, network=True)
    try:
        skills = _make_skill(skill_root)
        tools = _make_tools(effects)
        first_reply = Reply(content="", tool_calls=(ToolCall(TOOL_CALL_ID, "record", {"label": "once"}),))
        llm = FakeLLM([first_reply, Reply(content="完成")])
        agent = Agent(
            llm=cast(LLMClient, llm),
            tools=tools,
            first_node=PausingAfterToolNode,
            save_dir=tmp_path,
            config=Config(),
            plugins=[EchoPlugin],
            resources=AgentResources(user_skills_dir=skills),
            container_config=container_config,
        )
        armed = {"value": True}

        @agent.event(type=EventTypes.TOOL_FINISHED, wait=True)
        def pause_after_tool(event: Any, data: Any) -> Verdict | None:
            if not armed["value"]:
                return None
            armed["value"] = False
            return Verdict.PAUSE

        try:
            task = asyncio.run(agent.async_run(INPUT))
            assert len(effects) == 1
            assert len(llm.node_calls) == 1
            record = next(iter(task.records.values()))
            assert record.state is NodeState.PAUSED
            node = _single_node(task)
            assert node.cursor.completed_tool_ids == (TOOL_CALL_ID,)
            assert node.cursor.pending_tool_calls == ()
            assert node.context[0] == {"role": "user", "content": INPUT}
            assert [message["role"] for message in node.context] == ["user", "assistant", "tool"]

            # 任务级暂停后立即保存；本次检查点就是「未终止任务」的 PAUSED 存档。
            agent.pause()
            store = TaskStore(tmp_path)
            paused_path = next(
                path for path in sorted(tmp_path.glob("*.save"))
                if store.load(path).status is TaskStatus.PAUSED
            )
            checkpoint = store.load(paused_path)
            assert checkpoint.task_id == task.task_id
            assert len(checkpoint.nodes) == 1
            assert checkpoint.nodes[0].state is NodeState.PAUSED
            assert (checkpoint.nodes[0].runtime_data or {}).get("completed_tool_ids") == [TOOL_CALL_ID]
            assert (checkpoint.nodes[0].runtime_data or {}).get("pending_tool_calls") == []
        finally:
            agent._shutdown_runtime()

        # 原进程退出：容器、服务端与专用用户都已回收；存档是唯一的恢复来源。
        assert agent.task is not None and agent.task.container.started is False
        assert agent.task.container.uid is None

        restored_llm = FakeLLM([Reply(content="完成")])
        restored_tools = _make_tools(effects)
        bus = EventBus()
        restored = Agent.from_file(
            paused_path,
            llm=cast(LLMClient, restored_llm),
            tools=restored_tools,
            first_node=PausingAfterToolNode,
            save_dir=tmp_path,
            config=Config(),
            bus=bus,
            plugins=[EchoPlugin],
            resources=AgentResources(user_skills_dir=skills),
            container_config=container_config,
        )
        try:
            task = restored.task
            assert task is not None and task.task_id == checkpoint.task_id
            assert task.status is TaskStatus.PAUSED
            record = next(iter(task.records.values()))
            assert record.state is NodeState.PAUSED

            # 容器、服务端与 Mount 已重建；插件声明重新挂到新服务端。
            assert task.container.started and task.container.alive()
            assert restored.server is not None and restored.mount is not None
            assert restored.server.registered() == ["EchoPlugin"]
            assert [plugin.__name__ for plugin in restored.mount.mounted] == ["EchoPlugin"]
            expected_uid = task.container.uid if os.geteuid() == 0 else os.geteuid()
            assert restored.server.caller_check.allowed_uid == expected_uid
            assert _plugin_roundtrip(task.container, "after-restore")

            # 技能目录重新挂载到容器，并且只读可见。
            assert [mount.target for mount in task.container.skill_mounts] == ["/skills/demo"]
            listing = task.container.run_python("import os\nprint(sorted(os.listdir('/skills/demo')))")
            assert listing.success, listing.stderr + listing.error
            assert "SKILL.md" in listing.stdout

            # 恢复后的节点与新运行期依赖连通；没有被自动运行。
            node = _single_node(task)
            assert node.llm is restored.llm and node.task is task
            assert node.bus is restored.bus
            assert node.skill_registry is restored.skill_registry
            assert node.mount is restored.mount
            assert node.gate_manager is restored.gate_manager and node.gate_manager is not None
            assert node.compressor is restored.compressor and node.compressor is not None
            assert node.counter is restored.counter and node.counter is not None
            assert node.context[0] == {"role": "user", "content": INPUT}
            assert [message["role"] for message in node.context] == ["user", "assistant", "tool"]
            assert restored_llm.node_calls == [] and restored_llm.orchestration_calls == []
            assert len(effects) == 1
            assert restored._runner_active() is False

            # 手动 resume：从暂停处继续，已完成的工具与已发生的模型轮次都不重放。
            restored.resume()
            if restored._runner_task is not None:
                asyncio.run(_await_runner(restored._runner_task))
            elif restored._runner_thread is not None:
                restored._runner_thread.join(timeout=120)
            assert task.status is TaskStatus.COMPLETED
            assert record.state is NodeState.FINISHED
            assert record.result == "完成"
            assert len(restored_llm.node_calls) == 1
            assert len(restored_llm.orchestration_calls) >= 1
            assert len(effects) == 1
            assert [message["role"] for message in node.context] == ["user", "assistant", "tool", "assistant"]
            resumed_messages = restored_llm.node_calls[0]
            user_messages = [message for message in resumed_messages if message["role"] == "user"]
            assert user_messages == [{"role": "user", "content": INPUT}]
            assert any(message["role"] == "tool" and message.get("tool_call_id") == TOOL_CALL_ID
                       for message in resumed_messages)
            assert task.container.started is False and task.container.uid is None
        finally:
            restored._shutdown_runtime()
    finally:
        shutil.rmtree(skill_root, ignore_errors=True)


async def _await_runner(runner: Any) -> None:
    await runner
