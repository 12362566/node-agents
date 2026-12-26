"""纯数据助手：决策校验、工具说明、重试策略与容器资源换算。"""
from __future__ import annotations

from pathlib import Path
from typing import Any, cast
from uuid import uuid4

import pytest

from agent.arrange.auto_node.decisions import Decision, DecisionError, DecisionKind
from agent.arrange.auto_node.llm_tools import orchestration_tools
from agent.arrange.auto_node.main import AutoNode
from agent.arrange.auto_node.next_node_tool import NextNodeTool
from fixtures.node_examples import TextNode
from agent.nodes.registry import NodeDefinition, NodeRegistry
from container.container import Container
from container.env import Env
from container.exec import Exec
from container.limits import Limits
from container.rootfs import Rootfs
from container.types import DirectoryMount, ResourceLimits
from container.workspace import Workspace
from llm.llm import LLMClient
from llm.retry import RetryPolicy, sleep
from task_mgr.task import Task


def test_decision_validate_requires_kind_specific_fields() -> None:
    Decision(DecisionKind.CREATE, node_cls=TextNode).validate()
    Decision(DecisionKind.WAKE, target=uuid4()).validate()
    sources = (uuid4(), uuid4())
    Decision(DecisionKind.JOIN, node_cls=TextNode, sources=sources).validate()
    with pytest.raises(DecisionError, match="节点类"):
        Decision(DecisionKind.CREATE).validate()
    with pytest.raises(DecisionError, match="目标节点"):
        Decision(DecisionKind.WAKE).validate()
    with pytest.raises(DecisionError, match="来源"):
        Decision(DecisionKind.JOIN, node_cls=TextNode, sources=(uuid4(),)).validate()  # pyright: ignore[reportArgumentType]
    with pytest.raises(DecisionError, match="种类"):
        Decision(cast(DecisionKind, "create_node")).validate()


def test_next_node_spec_and_orchestration_tools() -> None:
    spec = NextNodeTool().spec()
    function = spec["function"]
    assert function["name"] == "next_node"
    decisions = function["parameters"]["properties"]["decisions"]
    assert decisions["type"] == "array"
    assert decisions["items"]["properties"]["kind"]["enum"] == ["create_node", "wake", "join", "renew", "split"]
    extra = [{"type": "function", "function": {"name": "lookup"}}]
    assert orchestration_tools(spec, extra) == [spec, extra[0]]


def test_bind_task_shares_the_task_node_and_record_collections() -> None:
    arrangement = AutoNode(llm=cast(LLMClient, None), first_node=TextNode)
    task = Task()
    arrangement.bind_task(task)
    assert arrangement.task is task
    assert arrangement.nodes is task.nodes and arrangement.records is task.records


def test_retry_delay_attempts_and_retryable_errors() -> None:
    policy = RetryPolicy(max_attempts=3, backoff=2.0, multiplier=3.0, max_backoff=10.0)
    assert policy.delay_for(1) == 2.0
    assert policy.delay_for(2) == 6.0
    assert policy.delay_for(3) == 10.0
    with pytest.raises(ValueError):
        policy.delay_for(0)

    class RateLimited(Exception):
        status_code = 429

    class Unauthorized(Exception):
        status_code = 401

    assert policy.should_retry(ConnectionError("down")) is True
    assert policy.should_retry(TimeoutError()) is True
    assert policy.should_retry(RateLimited()) is True
    assert policy.should_retry(Unauthorized()) is False
    assert policy.should_retry(ValueError("bad request")) is False
    assert list(policy.attempts()) == [0.0, 2.0, 6.0]
    with pytest.raises(ValueError):
        sleep(-1)


def test_retry_policy_retries_openai_transport_errors_by_type_not_by_name() -> None:
    # 真实客户端库的传输异常不是内置 TimeoutError / ConnectionError 的子类。
    # 旧实现只认内置类型，于是线上的超时与断连从不重试；这里按类型锚点识别，
    # 不依赖异常类名的字符串，也不硬依赖某个 httpx 变体。
    import httpx
    import openai

    request = httpx.Request("POST", "http://example.invalid/v1/chat/completions")
    policy = RetryPolicy()
    transport_errors = (
        openai.APITimeoutError(request=request),
        openai.APIConnectionError(message="Connection error.", request=request),
    )
    for error in transport_errors:
        assert policy.should_retry(error) is True, type(error).__name__

    # 传输异常被再包一层时也要认：沿 __cause__ 向下找到客户端库的基类或内置类型即可。
    for cause in (openai.APIConnectionError(message="Connection error.", request=request),
                  ConnectionError("refused"), TimeoutError("timed out")):
        wrapped = RuntimeError("wrapped")
        wrapped.__cause__ = cause
        assert policy.should_retry(wrapped) is True, type(cause).__name__

    # 与传输无关的包装不重试：不能因为“有个 cause”就放宽。
    unwrapped = RuntimeError("wrapped")
    unwrapped.__cause__ = ValueError("bad")
    assert policy.should_retry(unwrapped) is False

    # 鉴权与请求错误仍然不重试：它们不是传输失败。
    assert policy.should_retry(openai.AuthenticationError("bad key", response=httpx.Response(401, request=request), body=None)) is False
    assert policy.should_retry(openai.BadRequestError("bad", response=httpx.Response(400, request=request), body=None)) is False


def test_retry_policy_does_not_descend_into_cyclic_or_deep_cause_chains() -> None:
    # 防御：自引用的 cause 链不能让 should_retry 死循环或抛错。
    policy = RetryPolicy()
    loop = RuntimeError("loop")
    loop.__cause__ = loop
    assert policy.should_retry(loop) is False


def test_container_resource_helpers() -> None:
    limits = ResourceLimits(max_processes=8, memory_limit=1024, timeout=5.0, output_limit=100)
    helpers = Limits(limits)
    assert helpers.max_processes() == 8 and helpers.memory_bytes() == 1024
    assert helpers.timeout_seconds() == 5.0 and helpers.output_bytes() == 100
    exec_helper = Exec("/rootfs", "/workspace", 1, 2)
    assert exec_helper.timeout_seconds(limits) == 5.0 and exec_helper.output_bytes(limits) == 100


def test_env_build_keeps_base_home_and_safe_extra(tmp_path: Path) -> None:
    env = Env("/home/task")
    built = env.build({"CUSTOM": "yes", "PATH": "/custom", "PYTHONPATH": "/leak", "LD_PRELOAD": "x"})
    assert built["PATH"] == "/custom" and built["CUSTOM"] == "yes"
    assert built["HOME"] == "/home/task" and built["LANG"] == "C.UTF-8"
    assert "PYTHONPATH" not in built and "LD_PRELOAD" not in built
    assert Env().build() == {"PATH": "/usr/local/bin:/usr/bin:/bin", "LANG": "C.UTF-8", "HOME": "/home/sandbox"}


def test_workspace_rootfs_and_skill_mount_declarations(tmp_path: Path) -> None:
    workspace = Workspace(tmp_path / "task")
    assert workspace.path == tmp_path / "task" / "workspace"
    rootfs = Rootfs(tmp_path / "archive.tar", tmp_path / "rootfs")
    assert rootfs.ready is False
    rootfs.target_dir.mkdir()
    assert rootfs.ready is True
    container = Container("task-id")
    mount = DirectoryMount(tmp_path / "skill", "/skills/x", True)
    container.set_skill_mounts((mount,))
    assert container.skill_mounts == (mount,)
    with pytest.raises(ValueError, match="只读"):
        container.set_skill_mounts((DirectoryMount(tmp_path / "skill", "/skills/x", False),))


def _node_registry() -> NodeRegistry:
    registry = NodeRegistry()
    registry.register(NodeDefinition("TextNode", TextNode, Path("nodes/example.py"), "hash"))
    return registry


async def test_next_node_parses_registry_names_and_reports_invalid_choices() -> None:
    tool = NextNodeTool(_node_registry())
    parent = uuid4()
    result = await tool(
        decisions=[
            {"kind": "create_node", "node": "TextNode", "inputs": {"goal": "x"}, "parent": str(parent)},
            {"kind": "wake", "target": str(uuid4())},
        ],
    )
    assert result["accepted"] is True and len(tool.decisions) == 2
    assert tool.decisions[0].kind is DecisionKind.CREATE and tool.decisions[0].node_cls is TextNode
    assert tool.decisions[0].parent == parent
    assert tool.decisions[1].kind is DecisionKind.WAKE
    invalid = await tool(decisions=[{"kind": "create_node", "node": "Missing"}])
    assert invalid["accepted"] is False
    parsed = Decision.from_tool_arguments(
        {"decisions": [{"kind": "create_node", "node": "TextNode"}]}, _node_registry(),
    )
    assert parsed[0].node_cls is TextNode
    with pytest.raises(DecisionError, match="注册表"):
        Decision.from_tool_arguments({"decisions": [{"kind": "create_node", "node": "TextNode"}]})


def test_exec_build_orders_sandbox_arguments() -> None:
    limits = ResourceLimits()
    helper = Exec(
        "/rootfs",
        "/workspace/task",
        1,
        2,
        mounts=[("/host", "/skills/x", True)],
    )
    argv = helper.build(
        ["echo", "ok"],
        limits,
        Env("/home/task"),
        extra_env={"A": "B"},
        cwd="/workspace/sub",
    )
    assert argv[0] == "bwrap" and argv[-3:] == ["--", "echo", "ok"]
    assert "--die-with-parent" in argv and "--unshare-net" in argv and "--clearenv" in argv
    assert argv[argv.index("--ro-bind") + 1] == "/rootfs"
    assert argv[argv.index("--bind") + 1] == "/workspace/task"
    assert argv[argv.index("--chdir") + 1] == "/workspace/sub"
    assert argv[argv.index("--setenv") + 1] == "PATH"
    assert helper.build(["echo"], limits, Env(), extra_env={"A": "B"})[argv.index("--setenv") + 2] == "/usr/local/bin:/usr/bin:/bin"
    network = Exec("/rootfs", "/workspace/task", 1, 2, network=True)
    assert "--unshare-net" not in network.build(["echo"], limits, Env())
    with pytest.raises(ValueError, match="命令"):
        helper.build([], limits, Env())
    with pytest.raises(ValueError, match="绝对路径"):
        helper.build(["echo"], limits, Env(), cwd="workspace")
