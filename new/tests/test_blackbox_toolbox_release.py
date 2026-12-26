"""工具环境发布产物：版本、SHA256、归档结构与构建可复现性检查。"""
from __future__ import annotations

import json
import os
import pathlib
import re
import subprocess
import sys
import tarfile
from typing import Any

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[2]
TOOLBOX = ROOT / "new" / "toolbox"
ARCHIVE = TOOLBOX / "agent-rootfs.tar.gz"
MANIFEST = TOOLBOX / "agent-rootfs.manifest.json"
CHECKSUMS = TOOLBOX / "SHA256SUMS"
VERSION = TOOLBOX / "VERSION"

if str(ROOT / "new") not in sys.path:
    sys.path.insert(0, str(ROOT / "new"))

from toolbox import verify_rootfs  # noqa: E402

pytestmark = pytest.mark.skipif(
    not (ARCHIVE.is_file() and MANIFEST.is_file() and CHECKSUMS.is_file() and VERSION.is_file()),
    reason="工具环境发布产物未构建",
)


def _manifest() -> dict[str, Any]:
    return json.loads(MANIFEST.read_text(encoding="utf-8"))


def test_version_file_is_semantic_version() -> None:
    version = VERSION.read_text(encoding="utf-8").strip()
    assert re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", version), version
    assert _manifest()["version"] == version


def test_manifest_matches_archive_digest_and_size() -> None:
    manifest = _manifest()
    assert manifest["manifest_version"] == verify_rootfs.MANIFEST_VERSION
    assert manifest["name"] == "agent-rootfs"
    assert manifest["archive"] == ARCHIVE.name
    assert manifest["sha256"] == verify_rootfs.sha256_file(ARCHIVE)
    assert manifest["size"] == ARCHIVE.stat().st_size
    build = manifest["build"]
    assert isinstance(build, dict)
    assert str(build["python"]).startswith("3.12")
    assert build["pyro5"] and build["serpent"]


def test_verify_tool_reports_no_problems() -> None:
    problems = verify_rootfs.verify_artifact(ARCHIVE, MANIFEST, VERSION)
    assert problems == [], "\n".join(problems)


def test_archive_membership_and_normalized_metadata() -> None:
    manifest = _manifest()
    required = [str(item) for item in manifest["required_paths"]]
    problems = verify_rootfs.inspect_archive(ARCHIVE, required)
    assert problems == [], "\n".join(problems)
    with tarfile.open(ARCHIVE, "r:gz") as archive:
        members = archive.getmembers()
        names = archive.getnames()
    assert names == sorted(names)
    assert not any("__pycache__" in name or name.endswith((".pyc", ".pyo")) for name in names)
    home = {name for name in names if name == "home" or name.startswith("home/")}
    assert home <= {"home", "home/sandbox"}
    assert "usr/lib/python3.12/site-packages/container/agent/client/proxy.py" in names
    assert not any("container/agent/server" in name for name in names)
    assert not any("proxy_runner.py" in name for name in names)
    assert all(member.uid == 0 and member.gid == 0 for member in members)
    assert all(member.uname == "root" and member.gname == "root" for member in members)
    assert all(member.mtime == 0 for member in members)
    content = verify_rootfs.read_member(ARCHIVE, "/etc/agent-rootfs-version")
    assert content is not None
    assert content.decode("utf-8").strip() == _manifest()["version"]


def test_sha256sum_checks_release_checksum() -> None:
    result = subprocess.run(["sha256sum", "-c", CHECKSUMS.name], cwd=TOOLBOX,
                            capture_output=True, text=True)
    assert result.returncode == 0, result.stdout + result.stderr
    assert ARCHIVE.name in result.stdout


def test_verify_detects_tampered_digest(tmp_path: pathlib.Path) -> None:
    manifest = _manifest()
    manifest["sha256"] = "0" * 64
    tampered = tmp_path / MANIFEST.name
    tampered.write_text(json.dumps(manifest), encoding="utf-8")
    problems = verify_rootfs.verify_artifact(ARCHIVE, tampered, VERSION)
    assert any("SHA256" in problem for problem in problems), problems


def test_copied_script_client_is_standalone(tmp_path: pathlib.Path) -> None:
    build_rootfs = pytest.importorskip("toolbox.build_rootfs", reason="需要 Pyro5 与 serpent")
    build_rootfs.copy_client(tmp_path, ROOT)
    site = tmp_path / "usr/lib/python3.12/site-packages"
    # 不借用宿主工程、独立内核或 Pyro5，直接在新复制的包中导入。
    code = "\n".join([
        "from container.agent.client import NodeRef, TopicMessage",
        "from container.agent.client.proxy import get_client, TopicClient",
        "assert isinstance(get_client().plugin('TopicBus'), TopicClient)",
        "assert not isinstance(get_client().plugin('Other'), TopicClient)",
    ])
    subprocess.run([sys.executable, "-ESB", "-c", code], cwd=site, check=True,
                   env={"AGENT_CLIENT_SOCKET": "client.sock"})


def test_build_script_declares_manifest_required_paths() -> None:
    build_rootfs = pytest.importorskip("toolbox.build_rootfs", reason="需要 Pyro5 与 serpent")
    manifest = _manifest()
    assert sorted(build_rootfs.REQUIRED_PATHS) == sorted(manifest["required_paths"])
    assert sorted(build_rootfs.FORBIDDEN_PREFIXES) == sorted(manifest["forbidden_paths"])


@pytest.mark.slow
@pytest.mark.skipif(os.environ.get("AGENT_TOOLBOX_REPRODUCE") != "1",
                    reason="设置 AGENT_TOOLBOX_REPRODUCE=1 才重建两次验证可复现性")
def test_build_is_reproducible() -> None:
    result = subprocess.run(
        [sys.executable, str(TOOLBOX / "verify_rootfs.py"), "--reproducible"],
        cwd=ROOT, capture_output=True, text=True,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert "可复现性通过" in result.stdout
    assert verify_rootfs.sha256_file(ARCHIVE) in result.stdout
