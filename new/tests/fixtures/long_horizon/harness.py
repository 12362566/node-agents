"""mini_scheduler 长任务夹具的确定性测试支撑。

三部分：

- Workspace：受限本地工具，只允许在给定工作区目录内读、写、列目录、跑可见测试与隐藏验收；
  每次真实效果都记进 EffectLedger，用于断言暂停恢复后不重复执行工具。
- ScriptedLLM：确定性 FakeLLM，编排请求按记录状态推导下一步，节点请求按节点提示词标记给出
  脚本化的工具调用与最终结果；不启动模型服务、不访问网络、不启动容器。
- prepare_workspace：把夹具的可见部分复制到临时工作区；reference/ 与 variants/ 不进入工作区。
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
from collections.abc import Callable
from copy import deepcopy
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from agent.nodes.completion import SUMMARY_PROMPT
from fixtures.long_horizon import hidden_acceptance
from llm.reply import Reply, ToolCall
from llm.tools.registry import ToolRegistry, make_spec

FIXTURE_ROOT = Path(__file__).resolve().parent
WORKSPACE_SOURCE = FIXTURE_ROOT / "mini_scheduler"
REFERENCE_SOURCE = WORKSPACE_SOURCE / "reference" / "mini_scheduler.py"
VARIANT_SOURCE = FIXTURE_ROOT / "variants" / "mini_scheduler_buggy.py"
NODES_DIR = FIXTURE_ROOT / "nodes"
#: 复制进临时工作区的夹具内容；reference/ 与 variants/ 不在其中。
VISIBLE_ENTRIES = ("SPEC.md", "README.md", "src", "tests")

TOOL_NAMES = ("list_files", "read_file", "review_hidden_acceptance", "run_hidden_acceptance",
              "run_visible_tests", "write_file")

_MARKER = re.compile(r"\[mini-scheduler:(?P<marker>[A-Z_]+)\]")


def reference_source() -> str:
    """参考实现的文本；Repair 节点把它写回工作区。"""
    return REFERENCE_SOURCE.read_text(encoding="utf-8")


def variant_source() -> str:
    """故意有缺陷的变体文本；Implement 节点把它写进工作区。"""
    return VARIANT_SOURCE.read_text(encoding="utf-8")


def prepare_workspace(destination: str | Path) -> Path:
    """把夹具的可见部分复制到临时工作区并返回其根目录。"""
    target = Path(destination)
    target.mkdir(parents=True, exist_ok=True)
    for name in VISIBLE_ENTRIES:
        source = WORKSPACE_SOURCE / name
        if source.is_dir():
            shutil.copytree(source, target / name,
                            ignore=shutil.ignore_patterns("__pycache__", ".pytest_cache", "*.pyc"))
        else:
            shutil.copy2(source, target / name)
    return target


class WorkspaceError(ValueError):
    """打破工作区边界的路径请求。"""


@dataclass
class EffectLedger:
    """记录工具真实效果；同一效果重复出现即为重复执行。"""

    entries: list[tuple[str, str]] = field(default_factory=list)

    def record(self, tool: str, key: str = "") -> None:
        """记下一次实际执行的效果。"""
        self.entries.append((tool, key))

    def count(self, tool: str, key: str | None = None) -> int:
        """统计某类效果（可选按参数键）的出现次数。"""
        return sum(1 for entry_tool, entry_key in self.entries
                   if entry_tool == tool and (key is None or entry_key == key))

    def totals(self) -> dict[str, int]:
        """按工具名统计效果次数。"""
        totals: dict[str, int] = {}
        for tool, _ in self.entries:
            totals[tool] = totals.get(tool, 0) + 1
        return totals

    def snapshot(self) -> tuple[tuple[str, str], ...]:
        """效果顺序的只读快照。"""
        return tuple(self.entries)


class Workspace:
    """只允许在 root 内操作的受限工作区。"""

    def __init__(self, root: str | Path):
        self.root = Path(root).resolve()
        self.ledger = EffectLedger()
        self._reports: dict[tuple[str, str, str, str], dict[str, Any]] = {}

    def resolve(self, relative: str) -> Path:
        """把相对路径解析到工作区内；绝对路径、越界路径与空路径都拒绝。"""
        if not isinstance(relative, str) or not relative.strip():
            raise WorkspaceError("路径必须是非空字符串")
        candidate = Path(relative)
        if candidate.is_absolute():
            raise WorkspaceError(f"不允许绝对路径: {relative}")
        resolved = (self.root / candidate).resolve()
        if resolved != self.root and self.root not in resolved.parents:
            raise WorkspaceError(f"路径超出工作区: {relative}")
        return resolved

    def read_file(self, path: str) -> dict[str, Any]:
        """读取工作区内的文本文件。"""
        target = self.resolve(path)
        if not target.is_file():
            raise WorkspaceError(f"文件不存在: {path}")
        self.ledger.record("read_file", path)
        return {"path": path, "content": target.read_text(encoding="utf-8")}

    def write_file(self, path: str, content: str) -> dict[str, Any]:
        """写入工作区内的文本文件，必要时创建父目录。"""
        if not isinstance(content, str):
            raise WorkspaceError("写入内容必须是字符串")
        target = self.resolve(path)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content, encoding="utf-8")
        self.ledger.record("write_file", path)
        return {"path": path, "written": True, "bytes": len(content.encode("utf-8"))}

    def list_files(self, prefix: str = "") -> dict[str, Any]:
        """列出工作区内以 prefix 开头的文件，按路径排序。"""
        if prefix:
            self.resolve(prefix)
        self.ledger.record("list_files", prefix)
        files = [
            str(path.relative_to(self.root))
            for path in sorted(self.root.rglob("*"))
            if path.is_file() and str(path.relative_to(self.root)).startswith(prefix)
        ]
        return {"files": files}

    def _verify(self, suite: str, conditions: Path, purpose: str,
                execute: Callable[[], dict[str, Any]]) -> dict[str, Any]:
        """仅在本工作区复用相同版本、验收条件和目的下的已完成结果。"""
        candidate = self.resolve("src/mini_scheduler.py")
        if not candidate.is_file() or not conditions.is_file():
            return execute()
        version = hashlib.sha256(candidate.read_bytes()).hexdigest()
        checks = hashlib.sha256(conditions.read_bytes()).hexdigest()
        key = (suite, version, checks, purpose)
        if key in self._reports:
            return {**deepcopy(self._reports[key]), "reused": True}
        report = execute()
        report.update(version=version, conditions=checks, purpose=purpose, reused=False)
        if ("error" not in report and "import_error" not in report and report.get("exit_code", 0) in (0, 1)):
            self._reports[key] = deepcopy(report)
        return report

    def run_visible_tests(self) -> dict[str, Any]:
        return self._verify("visible", self.resolve("tests/test_visible.py"), "verify", self._run_visible)

    def _run_visible(self) -> dict[str, Any]:
        """在工作区里运行夹具自带的可见测试。"""
        self.ledger.record("run_visible_tests", "tests/test_visible.py")
        environment = dict(os.environ)
        environment.pop("PYTEST_ADDOPTS", None)
        environment["PYTHONPATH"] = ""
        environment["PYTHONDONTWRITEBYTECODE"] = "1"
        completed = subprocess.run(
            [sys.executable, "-m", "pytest", "tests/test_visible.py", "-q", "-p", "no:cacheprovider"],
            cwd=self.root, env=environment, capture_output=True, text=True, timeout=300,
        )
        return {
            "ok": completed.returncode == 0,
            "exit_code": completed.returncode,
            "stdout": _tail(completed.stdout),
            "stderr": _tail(completed.stderr),
        }

    def run_hidden_acceptance(self, *, purpose: str = "verify") -> dict[str, Any]:
        return self._verify("hidden", Path(hidden_acceptance.__file__), purpose, self._run_hidden)

    def _run_hidden(self) -> dict[str, Any]:
        """在工作区外运行 12 个隐藏验收，只按候选文件路径导入。"""
        self.ledger.record("run_hidden_acceptance", "hidden")
        candidate = self.resolve("src/mini_scheduler.py")
        if not candidate.is_file():
            return {
                "passed": 0,
                "failed": len(hidden_acceptance.ACCEPTANCE_CHECKS),
                "total": len(hidden_acceptance.ACCEPTANCE_CHECKS),
                "failures": [check.name for check in hidden_acceptance.ACCEPTANCE_CHECKS],
                "error": "候选实现不存在",
                "checks": [],
            }
        return hidden_acceptance.run_acceptance_file(candidate)


def _tail(text: str, limit: int = 400) -> str:
    """截取子进程输出的末尾，避免把整段日志写进检查点。"""
    return text[-limit:] if len(text) > limit else text


def build_tools(workspace: Workspace) -> ToolRegistry:
    """把工作区的受限操作登记成模型可调用的本地工具。"""

    def list_files(prefix: str = "") -> dict[str, Any]:
        """列出工作区内的文件。"""
        return workspace.list_files(prefix)

    def read_file(path: str) -> dict[str, Any]:
        """读取工作区内的一个文件。"""
        return workspace.read_file(path)

    def write_file(path: str, content: str) -> dict[str, Any]:
        """仅交付实现文件，不允许重写测试与契约。"""
        if path != "src/mini_scheduler.py":
            raise WorkspaceError("仅可修改 src/mini_scheduler.py")
        return workspace.write_file(path, content)

    def run_visible_tests() -> dict[str, Any]:
        """运行夹具自带的可见测试。"""
        return workspace.run_visible_tests()

    def run_hidden_acceptance() -> dict[str, Any]:
        """运行 12 个隐藏验收。"""
        return workspace.run_hidden_acceptance()

    def review_hidden_acceptance() -> dict[str, Any]:
        """以独立审查目的执行隐藏验收。"""
        return workspace.run_hidden_acceptance(purpose="review")

    registry = ToolRegistry()
    for func, description in (
        (list_files, "列出工作区内的文件"),
        (read_file, "读取工作区内的一个文件"),
        (write_file, "仅允许写入 src/mini_scheduler.py"),
        (run_visible_tests, "运行工作区自带的可见测试"),
        (run_hidden_acceptance, "运行工作区外的 12 个隐藏验收"),
        (review_hidden_acceptance, "独立审查当前实现，运行 12 个隐藏验收"),
    ):
        registry.register(func, make_spec(func, description=description))
    return registry


def parse_result(result: Any) -> dict[str, Any]:
    """把节点结果的 JSON 文本还原成字典；无法解析时返回空字典。"""
    try:
        parsed = json.loads(str(result))
    except (json.JSONDecodeError, TypeError):
        return {}
    return parsed if isinstance(parsed, dict) else {}


def _final(payload: dict[str, Any]) -> Reply:
    """把脚本化的最终结果包装成模型回复。"""
    return Reply(content=json.dumps(payload, ensure_ascii=False, sort_keys=True))


def _calls(*items: tuple[str, str, dict[str, Any]]) -> Reply:
    """把一组脚本化工具调用包装成模型回复。"""
    return Reply(tool_calls=tuple(ToolCall(call_id, name, dict(arguments))
                                  for call_id, name, arguments in items))


def _tool_results(messages: Any) -> list[dict[str, Any]]:
    """解析对话里已经返回的工具结果。"""
    results: list[dict[str, Any]] = []
    for message in messages:
        if message.get("role") != "tool":
            continue
        results.append(parse_result(message.get("content")))
    return results


def _node_marker(messages: Any) -> str:
    """从系统提示词里取出节点标记。"""
    system = next((message.get("content") for message in messages if message.get("role") == "system"), "")
    match = _MARKER.search(str(system))
    return match.group("marker") if match else ""


def _spec_sections(spec: str) -> list[str]:
    """取出 SPEC 里不带空格的段标题，作为调查结果的紧凑证据。"""
    return [line.strip() for line in spec.splitlines()
            if line.strip().endswith(":") and " " not in line.strip()]


def _api_names(source: str) -> list[str]:
    """按出现顺序取出模块定义的函数名。"""
    return re.findall(r"def ([a-z][a-z_]*)\(", source)


class ScriptedLLM:
    """确定性 FakeLLM：编排按状态推导，节点按标记给出脚本化回复。"""

    def __init__(self, reference: str, variant: str) -> None:
        self.reference = reference
        self.variant = variant
        self.node_calls: list[dict[str, Any]] = []
        self.summary_calls: list[dict[str, Any]] = []
        self.orchestration_calls: list[list[dict[str, Any]]] = []

    def chat(self, messages: Any, tools: Any = (), task_id: Any = None, node_id: Any = None) -> Reply:
        """实现 LLMClient 的一次请求接口；node_id 为空表示编排请求。"""
        recorded = [dict(message) for message in messages]
        if node_id is None:
            self.orchestration_calls.append(recorded)
            return self._orchestration_reply(messages)
        if messages[0]["content"] == SUMMARY_PROMPT:
            self.summary_calls.append({"node_id": node_id, "messages": recorded, "tools": list(tools)})
            data = json.loads(messages[-1]["content"])
            result = parse_result(data["result"])
            return _final({"completed": data["node"], "verification": result.get("verdict", "未验证"),
                           "changes": ["src/mini_scheduler.py"] if "write_file" in data["success_counts"] else [],
                           "unresolved": result.get("failures", [])})
        names = [tool["function"]["name"] for tool in tools]
        self.node_calls.append({"node_id": node_id, "messages": recorded, "tools": names})
        return self._node_reply(messages)

    def _orchestration_reply(self, messages: Any) -> Reply:
        """按当前记录状态推导下一步；没有新工作时返回结束回复。"""
        payload = parse_result(messages[-1].get("content")) if messages else {}
        status = [record for record in payload["nodes"] if isinstance(record, dict)]
        by_name = {record["name"]: record for record in status}
        finished = {record["name"] for record in status if record.get("status") == "finished"}

        def create(node: str, inputs: dict[str, Any]) -> dict[str, Any]:
            return {"kind": "create_node", "node": node, "inputs": inputs}

        if "Bootstrap" in finished and "SurveyA" not in by_name and "SurveyB" not in by_name:
            return self._decision(create("SurveyA", {"seed": "SURVEY_A"}),
                                  create("SurveyB", {"seed": "SURVEY_B"}))
        if {"SurveyA", "SurveyB"} <= finished and "JoinSurvey" not in by_name:
            sources = [by_name["SurveyA"]["node_id"], by_name["SurveyB"]["node_id"]]
            return self._decision({"kind": "join", "node": "JoinSurvey",
                                   "sources": sources, "inputs": {"joined": True}})
        if "JoinSurvey" in finished and "Implement" not in by_name:
            return self._decision(create("Implement", {"plan": {"$result": by_name["JoinSurvey"]["node_id"]}}))
        if "Implement" in finished and "VerifyFirst" not in by_name:
            return self._decision(create("VerifyFirst", {"attempt": 1}))
        first = by_name.get("VerifyFirst", {})
        if (first.get("status") == "finished" and first["completion_summary"].get("verdict") == "fail"
                and "Repair" not in by_name):
            failures = first["completion_summary"].get("failures", [])
            return self._decision(create("Repair", {"failures": failures}))
        if "Repair" in finished and "VerifySecond" not in by_name:
            return self._decision(create("VerifySecond", {"attempt": 2}))
        second = by_name.get("VerifySecond", {})
        if second.get("status") == "finished" and second["completion_summary"].get("verdict") == "pass" \
                and "Review" not in by_name:
            return self._decision(create("Review", {"verify": {"$result": second["node_id"]}}))
        return Reply(content="结束")

    def _decision(self, *items: dict[str, Any]) -> Reply:
        """把一组决策包装成一次 next_node 工具调用。"""
        call_id = f"orchestration-{len(self.orchestration_calls)}"
        return Reply(tool_calls=(ToolCall(call_id, "next_node", {"decisions": list(items)}),))

    def _node_reply(self, messages: Any) -> Reply:
        """按节点标记与已返回的工具结果给出脚本化回复。"""
        marker = _node_marker(messages)
        results = _tool_results(messages)
        if marker == "BOOTSTRAP":
            if not results:
                return _calls(("call-bootstrap-1", "list_files", {"prefix": ""}))
            return _final({"stage": "bootstrap", "ready": True, "files": results[0].get("files", [])})
        if marker == "SURVEY_A":
            if not results:
                return _calls(("call-survey-a-1", "read_file", {"path": "SPEC.md"}),
                              ("call-survey-a-2", "read_file", {"path": "tests/test_visible.py"}))
            spec_text = results[0].get("content", "")
            visible_text = results[1].get("content", "")
            return _final({"stage": "survey", "name": "SURVEY_A",
                           "sections": _spec_sections(str(spec_text)),
                           "visible_tests": str(visible_text).count("def test_")})
        if marker == "SURVEY_B":
            if not results:
                return _calls(("call-survey-b-1", "read_file", {"path": "src/mini_scheduler.py"}),
                              ("call-survey-b-2", "read_file", {"path": "README.md"}))
            source_text = results[0].get("content", "")
            return _final({"stage": "survey", "name": "SURVEY_B",
                           "api": _api_names(str(source_text)),
                           "stub": "raise NotImplementedError" in str(source_text)})
        if marker == "JOIN_SURVEY":
            return _final({"stage": "plan", "name": "JOIN_SURVEY",
                           "steps": ["implement", "verify", "repair", "review"], "sources": 2})
        if marker == "IMPLEMENT":
            if not results:
                return _calls(("call-implement-1", "read_file", {"path": "src/mini_scheduler.py"}),
                              ("call-implement-2", "write_file",
                               {"path": "src/mini_scheduler.py", "content": self.variant}))
            return _final({"stage": "implement", "attempt": 1, "written": True,
                           "defect": "priority tie-break + critical path tie-break"})
        if marker in {"VERIFY_FIRST", "VERIFY_SECOND"}:
            if not results:
                prefix = "verify-first" if marker == "VERIFY_FIRST" else "verify-second"
                return _calls((f"call-{prefix}-1", "run_visible_tests", {}),
                              (f"call-{prefix}-2", "run_hidden_acceptance", {}))
            attempt = 1 if marker == "VERIFY_FIRST" else 2
            return _verify_reply(results, attempt)
        if marker == "REPAIR":
            if not results:
                return _calls(("call-repair-1", "read_file", {"path": "src/mini_scheduler.py"}),
                              ("call-repair-2", "write_file",
                               {"path": "src/mini_scheduler.py", "content": self.reference}))
            return _final({"stage": "repair", "fixed": True,
                           "strategy": "restore deterministic tie-breaks"})
        if marker == "REVIEW":
            if not results:
                return _calls(("call-review-1", "review_hidden_acceptance", {}))
            summary = results[0]
            return _final({"stage": "review",
                           "verdict": "approve" if summary.get("failed") == 0 else "reject",
                           "passed": summary.get("passed", 0),
                           "failed": summary.get("failed", 0),
                           "failures": summary.get("failures", [])})
        return _final({"stage": "unknown", "marker": marker})


def _verify_reply(results: list[dict[str, Any]], attempt: int) -> Reply:
    """用真实工具结果生成验证节点的结论。"""
    visible = next((item for item in results if "exit_code" in item), {})
    hidden = next((item for item in results if "checks" in item), {})
    failed = int(hidden.get("failed", len(hidden_acceptance.ACCEPTANCE_CHECKS)))
    return _final({
        "stage": "verify",
        "attempt": attempt,
        "visible_ok": bool(visible.get("ok", False)),
        "passed": int(hidden.get("passed", 0)),
        "failed": failed,
        "failures": list(hidden.get("failures", [])),
        "verdict": "pass" if failed == 0 and visible.get("ok") else "fail",
    })
