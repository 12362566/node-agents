"""离线实现边界：不导入旧运行时，已实现模块不使用外部效果能力。"""
from __future__ import annotations

import ast
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
NEW = ROOT / "new"
EXT = ROOT / "ext"

_ROOTS = [NEW / "events", NEW / "task_mgr", NEW / "agent", NEW / "llm", NEW / "config.py", EXT / "agent_ext"]
_BANNED_ROOTS = {"subprocess", "socket", "httpx", "requests", "shutil", "multiprocessing", "ctypes"}


def _files(root: Path) -> list[Path]:
    if root.is_file():
        return [root]
    return [
        path
        for path in root.rglob("*.py")
        if ".venv" not in path.parts and "__pycache__" not in path.parts
    ]


def _imports(tree: ast.Module) -> list[tuple[str, str]]:
    found: list[tuple[str, str]] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                found.append((alias.name.split(".")[0], alias.name))
        elif isinstance(node, ast.ImportFrom) and node.module:
            found.append((node.module.split(".")[0], node.module))
    return found


def test_no_legacy_runtime_imports_in_new_or_extension() -> None:
    offenders: list[tuple[str, str]] = []
    for root in (NEW, EXT):
        for path in _files(root):
            if ".venv" in path.parts:
                continue
            try:
                tree = ast.parse(path.read_text(encoding="utf-8"))
            except (SyntaxError, UnicodeDecodeError):
                continue
            for _, module in _imports(tree):
                if module.startswith("pentest_agent") or module.startswith("src.pentest_agent"):
                    offenders.append((str(path.relative_to(ROOT)), module))
    assert offenders == []


def test_implemented_modules_do_not_import_external_effect_libraries() -> None:
    offenders: list[tuple[str, str]] = []
    for root in _ROOTS:
        for path in _files(root):
            tree = ast.parse(path.read_text(encoding="utf-8"))
            for root_name, module in _imports(tree):
                if root_name in _BANNED_ROOTS:
                    offenders.append((str(path.relative_to(ROOT)), module))
    assert offenders == []


def test_public_entry_points_still_raise_for_unimplemented_execution() -> None:
    import inspect

    from agent.arrange.base import Arrangement

    for method in (Arrangement.run, Arrangement.pause, Arrangement.resume):
        source = inspect.getsource(method)
        assert "NotImplementedError" in source

