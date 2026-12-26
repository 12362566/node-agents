"""扩展文档：章节齐全、相对链接可达、核心索引指向扩展。"""
from __future__ import annotations

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DOC = ROOT / "new" / "docs" / "extension-design.md"
FOUNDATION = ROOT / "new" / "docs" / "foundation-interfaces.md"
README = ROOT / "ext" / "README.md"

_REQUIRED = ("范围与边界", "依赖方向", "证据契约", "审查契约", "事件与门控", "接入方式", "文件表", "状态表", "验证命令")
_LINK = re.compile(r"]\(([^)#\s]+)\)")


def test_extension_design_has_required_sections() -> None:
    text = DOC.read_text(encoding="utf-8")
    headings = [line.lstrip("#").strip() for line in text.splitlines() if line.startswith("#")]
    missing = [name for name in _REQUIRED if not any(name in heading for heading in headings)]
    assert missing == []


def test_extension_design_links_resolve() -> None:
    text = DOC.read_text(encoding="utf-8")
    bad = []
    for target in _LINK.findall(text):
        if target.startswith(("http://", "https://", "mailto:")):
            continue
        if not (DOC.parent / target).resolve().exists():
            bad.append(target)
    assert bad == []


def test_extension_design_states_its_boundary() -> None:
    text = DOC.read_text(encoding="utf-8")
    for phrase in ("不驱动执行", "阶段节点", "不产生 Verdict", "硬性门控"):
        assert phrase in text


def test_foundation_index_points_to_extension() -> None:
    text = FOUNDATION.read_text(encoding="utf-8")
    assert "扩展库" in text and "extension-design.md" in text and "../ext/tests" in text


def test_extension_readme_points_to_design() -> None:
    assert README.exists()
    assert "new/docs/extension-design.md" in README.read_text(encoding="utf-8")
    assert "PYTHONPATH=new:ext" in README.read_text(encoding="utf-8")
