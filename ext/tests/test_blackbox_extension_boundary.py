"""扩展与核心的依赖边界：核心不反向导入，扩展不接触执行相关模块。"""
from __future__ import annotations

import ast
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
EXTENSION = ROOT / "ext" / "agent_ext"

_STDLIB = {
    "__future__",
    "collections",
    "collections.abc",
    "dataclasses",
    "datetime",
    "enum",
    "hashlib",
    "hmac",
    "re",
    "typing",
    "uuid",
}
_CORE = {
    "agent.role.base",
    "agent.role.registry",
    "agent.arrange.gates",
    "agent.arrange.gate_conditions",
    "events",
    "events.contracts",
    "events.envelope",
}
_BANNED_BASES = {"Node", "Arrangement", "AutoNode"}


def _module_files() -> list[Path]:
    return sorted(path for path in EXTENSION.rglob("*.py") if "__pycache__" not in path.parts)


def _parsed() -> list[tuple[Path, ast.Module]]:
    return [(path, ast.parse(path.read_text(encoding="utf-8"))) for path in _module_files()]


def _imported_modules(tree: ast.Module) -> list[str]:
    modules: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            modules.extend(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            modules.append(node.module)
    return modules


def test_core_does_not_import_extension() -> None:
    offenders: list[str] = []
    for path in (ROOT / "new").rglob("*.py"):
        if ".venv" in path.parts or "__pycache__" in path.parts:
            continue
        try:
            tree = ast.parse(path.read_text(encoding="utf-8"))
        except (SyntaxError, UnicodeDecodeError):
            continue
        for module in _imported_modules(tree):
            if module == "agent_ext" or module.startswith("agent_ext."):
                offenders.append(str(path.relative_to(ROOT)))
    assert offenders == []


def test_extension_imports_only_allowed_modules() -> None:
    failures: list[tuple[str, str]] = []
    for path, tree in _parsed():
        for module in _imported_modules(tree):
            if module == "agent_ext" or module.startswith("agent_ext."):
                continue
            if module in _STDLIB or module in _CORE:
                continue
            failures.append((str(path.relative_to(ROOT)), module))
    assert failures == []


def test_extension_defines_no_node_or_arrangement_classes() -> None:
    offenders: list[tuple[str, str]] = []
    for path, tree in _parsed():
        for node in ast.walk(tree):
            if not isinstance(node, ast.ClassDef):
                continue
            for base in node.bases:
                name = base.id if isinstance(base, ast.Name) else base.attr if isinstance(base, ast.Attribute) else ""
                if name in _BANNED_BASES:
                    offenders.append((str(path.relative_to(ROOT)), f"{node.name}({name})"))
    assert offenders == []


def test_extension_never_uses_verdict_or_publish() -> None:
    offenders: list[tuple[str, str]] = []
    for path, tree in _parsed():
        for node in ast.walk(tree):
            if isinstance(node, ast.Name) and node.id == "Verdict":
                offenders.append((str(path.relative_to(ROOT)), "Verdict"))
            if isinstance(node, ast.Attribute) and node.attr == "publish":
                offenders.append((str(path.relative_to(ROOT)), "publish"))
            if isinstance(node, ast.ImportFrom):
                for alias in node.names:
                    if alias.name == "Verdict":
                        offenders.append((str(path.relative_to(ROOT)), "Verdict"))
    assert offenders == []
