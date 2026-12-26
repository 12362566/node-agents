"""实现范围审计：未实现异常只允许出现在执行链路模块中。"""
from __future__ import annotations

import ast
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
NEW = ROOT / "new"

#: 仍允许包含未实现方法的模块；它们都会调用模型、启动进程或执行工具。
ALLOWED = {
    "agent/arrange/base.py",
    "agent/arrange/gates.py",
    "agent/plugin/types.py",
    "llm/tools/bind/tool_interceptor.py",
    "llm/tools/io/tool_interceptor.py",
}


def _stub_files() -> set[str]:
    files: set[str] = set()
    for path in NEW.rglob("*.py"):
        relative = path.relative_to(NEW)
        if ".venv" in relative.parts or "__pycache__" in relative.parts:
            continue
        # 夹具是被测数据：长任务夹具的基线实现故意保留未实现方法，由被测 Agent 补全。
        if relative.parts[:2] == ("tests", "fixtures"):
            continue
        try:
            tree = ast.parse(path.read_text(encoding="utf-8"))
        except (SyntaxError, UnicodeDecodeError):
            continue
        for node in ast.walk(tree):
            if not isinstance(node, ast.Raise) or node.exc is None:
                continue
            exc = node.exc
            name = exc.func.id if isinstance(exc, ast.Call) and isinstance(exc.func, ast.Name) else exc.id if isinstance(exc, ast.Name) else ""
            if name == "NotImplementedError":
                files.add(str(path.relative_to(NEW)))
                break
    return files


def test_stubs_only_remain_in_execution_chain_modules() -> None:
    unexpected = _stub_files() - ALLOWED
    assert unexpected == set()


def test_offline_modules_have_no_unexpected_stubs() -> None:
    offline = {
        "events",
        "task_mgr",
        "agent/nodes/registry.py",
        "agent/nodes/loader.py",
        "agent/role",
        "agent/skills",
        "agent/plugin/mount.py",
        "agent/plugin/resolver.py",
        "agent/context/types.py",
        "llm/tools/io/tool_processor.py",
        "llm/retry.py",
        "llm/usage.py",
        "container/env.py",
        "container/limits.py",
        "container/workspace.py",
        "container/rootfs.py",
        "container/exec.py",
        "container/agent/server/caller_check.py",
        "container/agent/client/proxy.py",
        "container/container.py",
        "container/resident.py",
        "container/cleanup.py",
        "container/user.py",
        "llm/tools/base.py",
        "llm/reply.py",
        "llm/llm.py",
        "agent/context/summary/summarizer.py",
        "agent/nodes/nodes.py",
        "agent/agent.py",
        "agent/arrange/auto_node/main.py",
        "agent/context/compression/compressor.py",
        "llm/tools/bind/tool_processor.py",
        "llm/tools/registry.py",
        "agent/arrange/auto_node/decisions.py",
        "agent/arrange/auto_node/next_node_tool.py",
    }
    stubs = _stub_files()
    offenders = sorted(
        name
        for name in stubs
        if any(prefix in name for prefix in offline)
    )
    assert offenders == []

