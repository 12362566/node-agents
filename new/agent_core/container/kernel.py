"""容器内核：任务持有基础 rootfs，每次调用创建独立 bwrap 隔离"""
from __future__ import annotations

import asyncio
import base64
import copy
import hashlib
import json
import math
import os
import posixpath
import re
import shutil
import signal
import stat
import subprocess
import tarfile
import tempfile
import time
from collections import deque
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Any
from urllib.parse import urlsplit

from .errors import (
    ContainerNotStartedError,
    ContainerPolicyError,
    ContainerStartError,
    ContainerUnavailableError,
)
from .handles import DirectoryWorkspaceHandle, PathWorkspaceHandle
from .types import (
    CallScope,
    CaptureRequest,
    CaptureResult,
    DirectoryMount,
    ExecResult,
    NetworkPolicy,
    OpaqueWorkspaceHandle,
    ResourceLimits,
    RuntimePolicy,
    ToolboxRef,
)

_SANDBOX_HOME = "/home/sandbox"
_BROWSER_LAYER = _SANDBOX_HOME + "/.cache/ms-playwright"
_NUL = chr(0)
_DEFAULT_ENV_NAMES = ("PATH", "HOME", "USER", "LANG", "PWD", "PLAYWRIGHT_BROWSERS_PATH", "TERM")
_CHANNEL_ENV_NAMES = ("AGENT_CLIENT_SOCKET", "AGENT_CALL_CAPABILITY")
_ALLOWED_ENV_NAMES = _DEFAULT_ENV_NAMES + _CHANNEL_ENV_NAMES
_PLUGIN_OVERLAY_TARGET = "/tmp/agent-client"
_PLUGIN_OVERLAY_DIR = Path(__file__).resolve().parent.parent / "incontainer"
_PLUGIN_SOCKET_TARGET = "/tmp/agent"
_FIXED_ENV = {
    "PATH": "/usr/local/bin:/usr/bin:/bin",
    "HOME": _SANDBOX_HOME,
    "USER": "sandbox",
    "LANG": "C.UTF-8",
    "PLAYWRIGHT_BROWSERS_PATH": _BROWSER_LAYER,
    "TERM": "xterm-256color",
}
_REQUIRED_ROOTFS_DIRS = ("workspace", "tmp", "proc", "home/sandbox", "dev", "etc")
_DNS_TARGETS = (("etc/resolv.conf", "/etc/resolv.conf"), ("etc/hosts", "/etc/hosts"))
_RESERVED_TARGETS = frozenset({
    "/", "/workspace", "/proc", "/sys", "/dev", "/tmp", "/home", "/home/sandbox",
    "/etc", "/etc/resolv.conf", "/etc/hosts",
})
_RESERVED_TARGET_PREFIXES = ("/workspace/", "/proc/", "/sys/", "/dev/", "/tmp/",
                             "/home/sandbox/", "/etc/")
_MINIMAL_PROCESS_ENV = {"PATH": "/usr/bin:/bin", "LANG": "C.UTF-8"}
_LAYER_DIR_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC
_TOOLBOX_DIGEST_MARKER = ".rootfs-source-digest"
_MAX_CAPTURE_URL = 16_384
_MAX_CAPTURE_HEADERS = 256
_MAX_CAPTURE_HEADER_BYTES = 65_536
_MAX_CAPTURE_COOKIE_BYTES = 65_536
_HEADER_NAME = re.compile(r"[!#$%&'*+.^_`|~0-9A-Za-z-]+\Z")
_CAPTURE_METHODS = frozenset({
    "GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS", "TRACE",
    "PROPFIND", "PROPPATCH", "MKCOL", "COPY", "MOVE", "LOCK", "UNLOCK", "REPORT", "SEARCH",
})

_RESOURCE_HELPER = r"""
import json, os, resource, sys
def main():
    try:
        if len(sys.argv) != 7:
            raise ValueError("invalid resource helper invocation")
        parent_namespace = sys.argv[1]
        pids = int(sys.argv[2])
        memory = int(sys.argv[3])
        core = int(sys.argv[4])
        command = json.loads(sys.argv[5])
        mounted_workspace = json.loads(sys.argv[6])
        nul = chr(0)
        if (not parent_namespace.startswith("user:[")
                or os.readlink("/proc/self/ns/user") == parent_namespace
                or pids <= 0 or pids > 1000000 or memory < 0 or core < 0
                or not isinstance(command, list) or not command
                or any(not isinstance(item, str) or nul in item for item in command)):
            raise ValueError("invalid private resource boundary")
        expected = [(resource.RLIMIT_CORE, core), (resource.RLIMIT_NPROC, pids)]
        if memory:
            expected.append((resource.RLIMIT_AS, memory))
        for kind, value in expected:
            resource.setrlimit(kind, (value, value))
            if resource.getrlimit(kind) != (value, value):
                raise RuntimeError("resource limit readback mismatch")
        if mounted_workspace is not None:
            if (not isinstance(mounted_workspace, list) or len(mounted_workspace) != 2
                    or any(type(value) is not int or value < 0 for value in mounted_workspace)):
                raise ValueError("invalid fixed workspace identity")
            actual = os.stat("/workspace", follow_symlinks=False)
            if [actual.st_dev, actual.st_ino] != mounted_workspace:
                raise RuntimeError("workspace FD mount readback mismatch")
            with open("/proc/self/mountinfo", encoding="utf-8") as mounts:
                mount_lines = list(mounts)
            home = [line for line in mount_lines if line.split()[4] == "/home/sandbox"]
            shm = [line for line in mount_lines if line.split()[4] == "/dev/shm"]
            if len(home) != 1 or home[0].split(" - ", 1)[1].split()[0] != "tmpfs":
                raise RuntimeError("private HOME tmpfs readback mismatch")
            if len(shm) != 1 or shm[0].split(" - ", 1)[1].split()[0] != "tmpfs":
                raise RuntimeError("private /dev/shm tmpfs readback mismatch")
    except Exception:
        sys.stderr.write("container resource policy failed before command execution\n")
        raise SystemExit(126)
    os.execvp(command[0], command)
main()
"""

_CAPTURE_HELPER = r"""
import base64, http.client, http.cookiejar, json, os, ssl, sys
import urllib.request
from urllib.parse import urlsplit

def parse_cookie_snapshot(raw):
    jar = http.cookiejar.CookieJar()
    if not raw:
        return jar
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise ValueError("cookie snapshot must be UTF-8") from exc
    for line in text.splitlines():
        line = line.rstrip("\r\n")
        if not line.strip():
            continue
        http_only = False
        if line.startswith("#HttpOnly_"):
            http_only = True
            line = line[len("#HttpOnly_"):]
        elif line.startswith("#"):
            continue
        fields = line.split("\t")
        if len(fields) != 7:
            raise ValueError("invalid cookie snapshot line")
        domain, include_sub, path, secure, expires_raw, name, value = fields
        if not domain or not name or not path.startswith("/"):
            raise ValueError("invalid cookie snapshot field")
        try:
            expires_value = int(expires_raw)
        except ValueError as exc:
            raise ValueError("invalid cookie snapshot expiry") from exc
        expires = expires_value if expires_value > 0 else None
        cookie = http.cookiejar.Cookie(
            version=0, name=name, value=value, port=None, port_specified=False,
            domain=domain, domain_specified=bool(domain),
            domain_initial_dot=domain.startswith("."),
            path=path, path_specified=True, secure=(secure.upper() == "TRUE"),
            expires=expires, discard=True, comment=None, comment_url=None,
            rest={"HttpOnly": None} if http_only else {}, rfc2109=False,
        )
        jar.set_cookie(cookie)
    return jar

def serialize_jar(jar, limit):
    lines = [
        "# Netscape HTTP Cookie File",
        "# This file was generated by agent-core capture helper. Do not edit.",
        "",
    ]
    for cookie in jar:
        domain = str(cookie.domain)
        if "HttpOnly" in getattr(cookie, "_rest", {}):
            domain = "#HttpOnly_" + domain
        include_sub = "TRUE" if cookie.domain_initial_dot else "FALSE"
        secure = "TRUE" if cookie.secure else "FALSE"
        expires = int(cookie.expires) if cookie.expires is not None else 0
        value = str(cookie.value)
        for unsafe in ("\r", "\n", "\t"):
            if unsafe in domain or unsafe in value or unsafe in str(cookie.name) or unsafe in str(cookie.path or "/"):
                raise ValueError("cookie value contains control separator")
        lines.append("\t".join([
            domain, include_sub, str(cookie.path or "/"), secure, str(expires),
            str(cookie.name), value,
        ]))
    data = ("\n".join(lines) + "\n").encode("utf-8")
    if len(data) <= limit:
        return data, False
    out = bytearray()
    for line in lines:
        chunk = (line + "\n").encode("utf-8")
        if len(out) + len(chunk) > limit:
            return bytes(out), True
        out.extend(chunk)
    return bytes(out), True

def main():
    try:
        raw = sys.stdin.buffer.read()
        request = json.loads(raw.decode("utf-8"))
        url = request.get("url")
        method = str(request.get("method", "GET")).upper()
        headers = request.get("headers") or []
        body = base64.b64decode(request.get("body_b64") or "", validate=True)
        cookie_snapshot = base64.b64decode(request.get("cookie_b64") or "", validate=True)
        timeout = float(request.get("timeout") or 30.0)
        tls_verify = bool(request.get("tls_verify", True))
        max_body = int(request.get("max_body") or 1048576)
        max_cookiejar = int(request.get("max_cookiejar") or 65536)
        max_header_bytes = int(request.get("max_header_bytes") or 65536)
        allowed_methods = {"GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS", "TRACE",
                           "PROPFIND", "PROPPATCH", "MKCOL", "COPY", "MOVE", "LOCK", "UNLOCK",
                           "REPORT", "SEARCH"}
        if not isinstance(url, str) or not url:
            raise ValueError("capture url is required")
        parts = urlsplit(url)
        if parts.scheme not in ("http", "https") or not parts.hostname:
            raise ValueError("capture url must be http(s)")
        if parts.username is not None or parts.password is not None:
            raise ValueError("capture url must not contain credentials")
        if parts.port is not None and not 1 <= parts.port <= 65535:
            raise ValueError("invalid capture port")
        if method not in allowed_methods:
            raise ValueError("unsupported capture method")
        if method == "HEAD" and body:
            raise ValueError("HEAD does not support a request body")
        path = parts.path or "/"
        if parts.query:
            path += "?" + parts.query
        port = parts.port or (443 if parts.scheme == "https" else 80)
        if parts.scheme == "https":
            context = ssl.create_default_context()
            if not tls_verify:
                context.check_hostname = False
                context.verify_mode = ssl.CERT_NONE
            connection = http.client.HTTPSConnection(parts.hostname, port, timeout=timeout, context=context)
        else:
            connection = http.client.HTTPConnection(parts.hostname, port, timeout=timeout)
        clean_headers = []
        for item in headers:
            if not isinstance(item, (list, tuple)) or len(item) != 2:
                raise ValueError("invalid capture headers")
            name, value = str(item[0]), str(item[1])
            if (not name or any(ord(ch) <= 32 or ord(ch) == 127 or ch == ":" for ch in name)
                    or any((ord(ch) < 32 and ch != "\t") or ord(ch) == 127 for ch in value)):
                raise ValueError("invalid capture header")
            clean_headers.append((name, value))
        jar = parse_cookie_snapshot(cookie_snapshot)
        probe = urllib.request.Request(url, method=method)
        jar.add_cookie_header(probe)
        cookie_header = probe.get_header("Cookie")
        if cookie_header and not any(str(name).lower() == "cookie" for name, _ in clean_headers):
            clean_headers.append(("Cookie", cookie_header))
        connection.request(method, path, body=body if body else None, headers=dict(clean_headers))
        response = connection.getresponse()
        data = response.read(max_body + 1)
        body_truncated = len(data) > max_body
        if body_truncated:
            data = data[:max_body]
        header_pairs = [[str(k), str(v)] for k, v in response.getheaders()]
        if len(json.dumps(header_pairs, ensure_ascii=False).encode("utf-8")) > max_header_bytes:
            raise ValueError("response headers exceeded limit")
        extract_request = urllib.request.Request(url, method=method)
        jar.extract_cookies(response, extract_request)
        cookiejar, cookie_truncated = serialize_jar(jar, max_cookiejar)
        result = {"ok": True, "status_code": int(response.status),
                  "headers": header_pairs,
                  "body_b64": base64.b64encode(data).decode("ascii"),
                  "cookiejar_b64": base64.b64encode(cookiejar).decode("ascii"),
                  "truncated": bool(body_truncated or cookie_truncated)}
        try:
            connection.close()
        except Exception:
            pass
        sys.stdout.write(json.dumps(result))
    except Exception as exc:
        try:
            sys.stdout.write(json.dumps({"ok": False, "error": str(exc)}))
        except Exception:
            pass
    return 0
raise SystemExit(main())
"""

def _parent_userns() -> str:
    try:
        value = os.readlink("/proc/self/ns/user")
    except OSError as exc:
        raise ContainerUnavailableError(f"无法读取宿主 user namespace：{exc}") from exc
    if not value.startswith("user:["):
        raise ContainerUnavailableError("宿主 user namespace 标识无效")
    return value


def _probe_bwrap(binary: str) -> bool:
    """检查 bwrap 支持冻结契约依赖的隔离选项；返回是否支持 cgroup 隔离。"""
    try:
        result = subprocess.run(
            [binary, "--help"], capture_output=True, text=True, timeout=10, check=False,
            env=_MINIMAL_PROCESS_ENV,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        raise ContainerUnavailableError(f"bwrap 不可用：{binary}：{exc}") from exc
    text = (result.stdout or "") + (result.stderr or "")
    required = ("--bind-fd", "--ro-bind-fd", "--unshare-user", "--unshare-pid",
                "--unshare-ipc", "--unshare-uts", "--unshare-net")
    missing = [flag for flag in required if flag not in text]
    if missing:
        raise ContainerUnavailableError(
            f"bwrap 缺少必需隔离选项：{', '.join(missing)}（fail-closed，不回退宿主）",
        )
    return "--unshare-cgroup-try" in text


def normalize_toolbox_digest(digest: Any) -> str:
    if not isinstance(digest, str) or not digest:
        raise ContainerPolicyError("ToolboxRef digest 必须是非空字符串")
    expected = digest.strip().lower()
    if expected.startswith("sha256:"):
        expected = expected[len("sha256:"):]
    if len(expected) != 64 or any(ch not in "0123456789abcdef" for ch in expected):
        raise ContainerPolicyError("ToolboxRef digest 必须是 sha256 十六进制")
    return expected


def toolbox_archive_digest(archive: str | Path) -> str:
    """计算 toolbox 压缩包的 sha256 十六进制摘要（可复用的归档入口）。"""
    path = Path(archive)
    hasher = hashlib.sha256()
    try:
        with path.open("rb") as handle:
            for chunk in iter(lambda: handle.read(1024 * 1024), b""):
                hasher.update(chunk)
    except OSError as exc:
        raise ContainerUnavailableError(f"工具环境压缩包不可读取：{path}：{exc}") from exc
    return hasher.hexdigest()


def toolbox_directory_digest(directory: str | Path) -> str:
    """读取已解包 toolbox 的摘要标记（可复用的目录入口）。"""
    path = Path(directory)
    try:
        root_entry = os.lstat(path)
    except OSError as exc:
        raise ContainerUnavailableError(f"工具环境目录不可访问：{path}：{exc}") from exc
    if stat.S_ISLNK(root_entry.st_mode) or not stat.S_ISDIR(root_entry.st_mode):
        raise ContainerUnavailableError(f"工具环境目录不安全：{path}")
    marker = path / _TOOLBOX_DIGEST_MARKER
    try:
        entry = os.lstat(marker)
    except OSError as exc:
        raise ContainerUnavailableError(f"工具环境目录缺少摘要标记：{path}：{exc}") from exc
    if stat.S_ISLNK(entry.st_mode) or not stat.S_ISREG(entry.st_mode):
        raise ContainerUnavailableError(f"工具环境目录摘要标记不安全：{marker}")
    try:
        value = marker.read_text(encoding="utf-8").strip()
    except OSError as exc:
        raise ContainerUnavailableError(f"工具环境目录摘要标记不可读：{marker}：{exc}") from exc
    return normalize_toolbox_digest(value)


def verify_toolbox_archive(archive: str | Path, digest: str) -> None:
    expected = normalize_toolbox_digest(digest)
    actual = toolbox_archive_digest(archive)
    if actual != expected:
        raise ContainerUnavailableError("工具环境压缩包摘要不匹配")


def verify_toolbox_directory(directory: str | Path, digest: str) -> None:
    expected = normalize_toolbox_digest(digest)
    actual = toolbox_directory_digest(directory)
    if actual != expected:
        raise ContainerUnavailableError("工具环境目录摘要不匹配")


def verify_toolbox_digest(path: str | Path, digest: str) -> None:
    """按路径类型（归档/已解包目录）复用同一摘要校验入口。"""
    target = Path(path)
    if target.is_file():
        verify_toolbox_archive(target, digest)
        return
    if target.is_dir():
        verify_toolbox_directory(target, digest)
        return
    raise ContainerUnavailableError(f"工具环境路径不可用：{target}")


def _validate_limits(limits: ResourceLimits, policy: RuntimePolicy) -> ResourceLimits:
    if not isinstance(limits, ResourceLimits):
        raise ContainerPolicyError("资源限制必须是 ResourceLimits")
    pids = limits.max_processes
    if type(pids) is not int or pids <= 0 or pids < policy.min_processes:
        raise ContainerPolicyError(f"无效的进程数上限：{pids!r}")
    memory = limits.memory_limit
    if memory is not None:
        if type(memory) is not int or memory < 0:
            raise ContainerPolicyError(f"无效的内存上限：{memory!r}")
        if memory == 0:
            memory = None
    core = limits.core_limit
    if core is None:
        core = 0
    elif type(core) is not int or core < 0:
        raise ContainerPolicyError(f"无效的 core 上限：{core!r}")
    timeout = limits.timeout
    if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or not math.isfinite(timeout) or timeout <= 0:
        raise ContainerPolicyError(f"无效的超时上限：{timeout!r}")
    output = limits.output_limit
    if type(output) is not int or output <= 0:
        raise ContainerPolicyError(f"无效的输出上限：{output!r}")
    return ResourceLimits(
        max_processes=pids, memory_limit=memory, core_limit=core,
        timeout=float(timeout), output_limit=output,
    )


def _normalize_cwd(cwd: str) -> str:
    if not isinstance(cwd, str) or not cwd.startswith("/") or _NUL in cwd:
        raise ContainerPolicyError("工作目录必须是绝对路径")
    normalized = posixpath.normpath(cwd)
    if not (normalized == "/workspace" or normalized.startswith("/workspace/")):
        raise ContainerPolicyError("工作目录必须位于 /workspace")
    return normalized


def _validate_env_allowlist(names: Any, *, channel_enabled: bool = False) -> tuple[str, ...]:
    if isinstance(names, (str, bytes)) or not isinstance(names, Sequence):
        raise ContainerPolicyError("env_allowlist 必须是变量名元组")
    result: list[str] = []
    for name in names:
        if not isinstance(name, str) or name not in _ALLOWED_ENV_NAMES:
            raise ContainerPolicyError(
                f"env_allowlist 只允许固定变量：{', '.join(_ALLOWED_ENV_NAMES)}",
            )
        if name in _CHANNEL_ENV_NAMES and not channel_enabled:
            raise ContainerPolicyError(f"{name} 仅在插件通道开启时允许")
        if name in result:
            raise ContainerPolicyError(f"env_allowlist 重复变量：{name}")
        result.append(name)
    return tuple(result)


def _build_env(cwd: str, names: Sequence[str], *, channel_socket: str | None = None,
               capability: str | None = None) -> dict[str, str]:
    values = dict(_FIXED_ENV)
    values["PWD"] = cwd
    env = {name: values[name] for name in names if name in values}
    # 私有 HOME 下的浏览器层与终端类型是任务级固定环境，不依赖调用方 allowlist。
    env.setdefault("PLAYWRIGHT_BROWSERS_PATH", values["PLAYWRIGHT_BROWSERS_PATH"])
    env.setdefault("TERM", values["TERM"])
    if channel_socket is not None and capability is not None:
        env["AGENT_CLIENT_SOCKET"] = channel_socket
        env["AGENT_CALL_CAPABILITY"] = capability
        env["PYTHONPATH"] = _PLUGIN_OVERLAY_TARGET
    return env


def _is_reserved_target(target: str) -> bool:
    if target in _RESERVED_TARGETS:
        return True
    return any(target.startswith(prefix) for prefix in _RESERVED_TARGET_PREFIXES)


def _ensure_rootfs_dir(rootfs: Path, target: str, *, owned: bool) -> None:
    parts = PurePosixPath(target).parts[1:]
    cur = rootfs
    for part in parts:
        cur = cur / part
        try:
            entry = os.lstat(cur)
        except FileNotFoundError:
            if not owned:
                raise ContainerUnavailableError(f"rootfs 缺少挂载目标：{target}")
            try:
                os.mkdir(cur, 0o755)
            except FileExistsError:
                pass
            except OSError as exc:
                raise ContainerUnavailableError(f"rootfs 无法创建挂载目标 {target}：{exc}") from exc
            continue
        except OSError as exc:
            raise ContainerUnavailableError(f"rootfs 挂载目标不可访问 {target}：{exc}") from exc
        if stat.S_ISLNK(entry.st_mode) or not stat.S_ISDIR(entry.st_mode):
            raise ContainerUnavailableError(f"rootfs 挂载目标不安全：{target}")


def _require_rootfs_file(rootfs: Path, relative: str, absolute: str) -> None:
    parts = PurePosixPath(relative).parts
    cur = rootfs
    for index, part in enumerate(parts):
        cur = cur / part
        try:
            entry = os.lstat(cur)
        except OSError as exc:
            raise ContainerUnavailableError(f"rootfs 缺少安全挂载目标 {absolute}：{exc}") from exc
        if stat.S_ISLNK(entry.st_mode):
            raise ContainerUnavailableError(f"rootfs 挂载目标不安全：{absolute}")
        if index == len(parts) - 1:
            if not stat.S_ISREG(entry.st_mode):
                raise ContainerUnavailableError(f"rootfs 挂载目标不是普通文件：{absolute}")
        elif not stat.S_ISDIR(entry.st_mode):
            raise ContainerUnavailableError(f"rootfs 挂载目标父路径不安全：{absolute}")


def _sanitize_toolbox_member(member: tarfile.TarInfo) -> tarfile.TarInfo:
    """把绝对符号/硬链接按成员目录改写为 rootfs 内相对目标，其余交给 filter=data。"""
    name_parts = [p for p in PurePosixPath(member.name).parts if p not in ("/", "", ".")]
    if member.name.startswith("/") or ".." in name_parts:
        raise ValueError(f"rootfs 条目路径不安全：{member.name!r}")
    if not name_parts:
        if member.isdir():
            return member
        raise ValueError(f"rootfs 条目路径不安全：{member.name!r}")
    if "/".join(name_parts) == _TOOLBOX_DIGEST_MARKER:
        raise ValueError("rootfs 不能包含保留摘要标记")
    if member.issym() and member.linkname.startswith("/"):
        target_parts = [p for p in PurePosixPath(member.linkname).parts if p not in ("/", "", ".")]
        if not target_parts or ".." in target_parts:
            raise ValueError(f"rootfs 符号链接目标非法：{member.name} -> {member.linkname}")
        parent = "/".join(name_parts[:-1])
        target_norm = "/" + "/".join(target_parts)
        relative = posixpath.relpath(target_norm, start="/" + parent if parent else "/")
        resolved = posixpath.normpath(posixpath.join("/" + parent if parent else "/", relative))
        if resolved != target_norm or resolved in ("/", "..") or resolved.startswith("../"):
            raise ValueError(f"rootfs 符号链接逃逸：{member.name} -> {member.linkname}")
        rewritten = copy.copy(member)
        rewritten.linkname = relative
        return rewritten
    if member.islnk() and member.linkname.startswith("/"):
        target_parts = [p for p in PurePosixPath(member.linkname).parts if p not in ("/", "", ".")]
        if not target_parts or ".." in target_parts:
            raise ValueError(f"rootfs 硬链接目标非法：{member.name} -> {member.linkname}")
        rewritten = copy.copy(member)
        rewritten.linkname = "/".join(target_parts)
        return rewritten
    return member


def extract_toolbox(archive: str | Path, target_dir: str | Path, *, digest: str | None = None) -> Path:
    """安全解包 toolbox；接受根内绝对符号链接改写，其他逃逸由 filter=data 拒绝。"""
    archive_path = Path(archive)
    target = Path(target_dir)
    if not archive_path.is_file():
        raise ContainerUnavailableError(f"工具环境压缩包不存在: {archive_path}")
    if target.exists() or target.is_symlink():
        raise ContainerUnavailableError(f"工具环境目录已存在: {target}")
    actual = toolbox_archive_digest(archive_path)
    if digest is not None and actual != normalize_toolbox_digest(digest):
        raise ContainerUnavailableError("工具环境压缩包摘要不匹配")
    try:
        target.mkdir(parents=True)
    except OSError as exc:
        raise ContainerUnavailableError(f"工具环境目录不可创建：{target}：{exc}") from exc
    try:
        with tarfile.open(archive_path, "r:*") as bundle:
            for member in bundle:
                if member.isdir() and not [p for p in PurePosixPath(member.name).parts if p not in ("/", "", ".")]:
                    continue
                sanitized = _sanitize_toolbox_member(member)
                tarfile.data_filter(sanitized, str(target))
                bundle.extract(sanitized, path=str(target), filter="data")
        marker_fd = os.open(target / _TOOLBOX_DIGEST_MARKER,
                            os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_CLOEXEC, 0o644)
        try:
            os.write(marker_fd, actual.encode("ascii"))
        finally:
            os.close(marker_fd)
        return target
    except (tarfile.TarError, OSError, ValueError) as exc:
        shutil.rmtree(target, ignore_errors=True)
        raise ContainerUnavailableError(f"工具环境解压失败: {exc}") from exc
    except BaseException:
        shutil.rmtree(target, ignore_errors=True)
        raise


def prepare_toolbox_directory(archive: str | Path, target_dir: str | Path, *, digest: str | None = None) -> Path:
    """可复用的解包缓存入口：标记/目录校验通过则复用，否则原子替换为新解包目录。"""
    archive_path = Path(archive)
    target = Path(target_dir)
    actual = toolbox_archive_digest(archive_path)
    expected = normalize_toolbox_digest(digest) if digest is not None else actual
    if actual != expected:
        raise ContainerUnavailableError("工具环境压缩包摘要不匹配")
    if target.is_dir() and not target.is_symlink():
        try:
            verify_toolbox_directory(target, actual)
            _validate_external_rootfs(target)
        except ContainerUnavailableError:
            pass
        else:
            return target
    if target.exists() or target.is_symlink():
        if target.is_symlink() or not target.is_dir():
            raise ContainerUnavailableError(f"工具环境缓存目标不安全：{target}")
        try:
            shutil.rmtree(target)
        except OSError as exc:
            raise ContainerUnavailableError(f"工具环境缓存清理失败：{exc}") from exc
    try:
        target.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        staging = Path(tempfile.mkdtemp(prefix=".toolbox-", dir=str(target.parent)))
        shutil.rmtree(staging)
    except OSError as exc:
        raise ContainerUnavailableError(f"工具环境缓存目录不可创建：{exc}") from exc
    try:
        extract_toolbox(archive_path, staging, digest=actual)
        os.replace(staging, target)
        return target
    except OSError as exc:
        shutil.rmtree(staging, ignore_errors=True)
        raise ContainerUnavailableError(f"工具环境缓存发布失败：{exc}") from exc
    except BaseException:
        shutil.rmtree(staging, ignore_errors=True)
        raise


def _extract_toolbox(archive: Path, target_dir: Path) -> None:
    extract_toolbox(archive, target_dir)


def _prepare_owned_rootfs(rootfs: Path) -> None:
    for relative in _REQUIRED_ROOTFS_DIRS:
        _ensure_rootfs_dir(rootfs, "/" + relative, owned=True)
    for relative, absolute in _DNS_TARGETS:
        path = rootfs / relative
        try:
            entry = os.lstat(path)
        except FileNotFoundError:
            try:
                fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_CLOEXEC, 0o644)
            except OSError as exc:
                raise ContainerUnavailableError(f"rootfs 无法准备挂载目标 {absolute}：{exc}") from exc
            os.close(fd)
            continue
        except OSError as exc:
            raise ContainerUnavailableError(f"rootfs 挂载目标不可访问 {absolute}：{exc}") from exc
        if stat.S_ISLNK(entry.st_mode) or not stat.S_ISREG(entry.st_mode):
            raise ContainerUnavailableError(f"rootfs 挂载目标不安全：{absolute}")


def _validate_external_rootfs(rootfs: Path) -> None:
    for relative in _REQUIRED_ROOTFS_DIRS:
        _ensure_rootfs_dir(rootfs, "/" + relative, owned=False)


def _rootfs_executable(rootfs: Path, absolute: str) -> bool:
    if not absolute.startswith("/") or _NUL in absolute:
        return False
    try:
        base = rootfs.resolve(strict=True)
        pending = deque(PurePosixPath(absolute).parts[1:])
        resolved: list[str] = []
        links = 0
        while pending:
            part = pending.popleft()
            if part in ("", "."):
                continue
            if part == "..":
                if not resolved:
                    return False
                resolved.pop()
                continue
            path = base.joinpath(*resolved, part)
            entry = path.lstat()
            if stat.S_ISLNK(entry.st_mode):
                links += 1
                if links > 40:
                    return False
                target = PurePosixPath(os.readlink(path))
                if target.is_absolute():
                    resolved.clear()
                pending.extendleft(reversed([p for p in target.parts if p != "/"]))
            else:
                if pending and not stat.S_ISDIR(entry.st_mode):
                    return False
                resolved.append(part)
        path = base.joinpath(*resolved)
        return stat.S_ISREG(path.lstat().st_mode) and os.access(path, os.X_OK)
    except (OSError, RuntimeError, ValueError):
        return False


def _toolbox_python(rootfs: Path) -> str | None:
    for absolute in ("/usr/local/bin/python3", "/usr/bin/python3"):
        if _rootfs_executable(rootfs, absolute):
            return absolute
    return None


def _browser_layer(rootfs: Path) -> Path | None:
    """只读浏览器工具层源（rootfs 内 /home/sandbox/.cache/ms-playwright）；不可信路径 fail-closed。"""
    cur = rootfs
    for index, part in enumerate(("home", "sandbox", ".cache", "ms-playwright")):
        cur = cur / part
        try:
            entry = os.lstat(cur)
        except FileNotFoundError:
            if index < 2:
                raise ContainerUnavailableError(f"rootfs 缺少必需目录：{cur}")
            return None
        except OSError as exc:
            raise ContainerUnavailableError(f"toolbox 浏览器工具层路径不可访问：{cur}：{exc}") from exc
        if stat.S_ISLNK(entry.st_mode) or not stat.S_ISDIR(entry.st_mode):
            raise ContainerUnavailableError(f"toolbox 浏览器工具层路径不安全：{cur}")
    return cur


def _shared_dns_mounts(policy: RuntimePolicy, rootfs: Path) -> tuple[tuple[str, str], ...]:
    sources = ((policy.resolv_conf, "/etc/resolv.conf"), (policy.hosts, "/etc/hosts"))
    result: list[tuple[str, str]] = []
    for source, destination in sources:
        if not isinstance(source, str) or not source.startswith("/") or _NUL in source:
            raise ContainerPolicyError("共享网络 DNS 源必须是固定绝对路径")
        try:
            info = os.stat(source)
        except OSError as exc:
            raise ContainerUnavailableError(f"后端 DNS 配置文件不可读取：{source}：{exc}") from exc
        if not stat.S_ISREG(info.st_mode) or not os.access(source, os.R_OK):
            raise ContainerUnavailableError(f"后端 DNS 配置文件不可读取：{source}")
        relative = destination.lstrip("/")
        _require_rootfs_file(rootfs, relative, destination)
        result.append((source, destination))
    return tuple(result)

def _open_workspace_fd(handle: OpaqueWorkspaceHandle) -> tuple[int, tuple[int, int], str]:
    if handle is None:
        raise ContainerUnavailableError("缺少不透明工作区句柄")
    try:
        handle_id = handle.handle_id
        identity = handle.identity()
    except Exception as exc:
        raise ContainerUnavailableError("工作区句柄不可用") from exc
    if not isinstance(handle_id, str) or not handle_id:
        raise ContainerUnavailableError("工作区句柄 ID 无效")
    if not isinstance(identity, Mapping) or "device" not in identity or "inode" not in identity:
        raise ContainerUnavailableError("工作区句柄缺少 device/inode 身份")
    try:
        fd = handle.open_fd()
    except Exception as exc:
        raise ContainerUnavailableError(f"工作区句柄不可用：{handle_id}") from exc
    if type(fd) is not int or fd < 0:
        raise ContainerUnavailableError("工作区句柄 FD 无效")
    try:
        info = os.fstat(fd)
        if not stat.S_ISDIR(info.st_mode):
            raise ContainerUnavailableError("工作区句柄不是目录")
        if str(info.st_dev) != str(identity["device"]) or str(info.st_ino) != str(identity["inode"]):
            raise ContainerUnavailableError("工作区句柄身份漂移")
        if "owner" in identity and not isinstance(identity["owner"], str):
            raise ContainerUnavailableError("工作区句柄 owner 身份无效")
    except BaseException:
        os.close(fd)
        raise
    return fd, (info.st_dev, info.st_ino), handle_id


def _validate_workspace_handle(handle: OpaqueWorkspaceHandle) -> str:
    fd, _identity, handle_id = _open_workspace_fd(handle)
    os.close(fd)
    return handle_id


def _validate_layers(layers: Any, rootfs: Path, *, owned: bool) -> tuple[tuple[Path, str], ...]:
    if isinstance(layers, (str, bytes)) or not isinstance(layers, Sequence):
        raise ContainerPolicyError("readonly_layers 必须是 DirectoryMount 元组")
    result: list[tuple[Path, str]] = []
    seen: set[str] = set()
    for mount in layers:
        if not isinstance(mount, DirectoryMount):
            raise ContainerPolicyError("readonly_layers 元素必须是 DirectoryMount")
        if mount.readonly is not True:
            raise ContainerPolicyError("只读层挂载必须是只读")
        target = mount.target
        if (not isinstance(target, str) or not target.startswith("/") or _NUL in target
                or posixpath.normpath(target) != target):
            raise ContainerPolicyError(f"只读层挂载目标非法：{target!r}")
        if _is_reserved_target(target):
            raise ContainerPolicyError(f"只读层挂载目标保留：{target}")
        if target in seen:
            raise ContainerPolicyError(f"只读层挂载目标重复：{target}")
        seen.add(target)
        source = mount.source
        if not isinstance(source, (str, Path)):
            raise ContainerPolicyError("只读层源必须是路径")
        source_path = os.path.abspath(str(source))
        if _NUL in source_path:
            raise ContainerPolicyError("只读层源含 NUL")
        try:
            fd = os.open(source_path, _LAYER_DIR_FLAGS)
        except OSError as exc:
            raise ContainerUnavailableError(f"只读层源不可用：{source_path}：{exc}") from exc
        try:
            entry = os.fstat(fd)
            if not stat.S_ISDIR(entry.st_mode):
                raise ContainerUnavailableError(f"只读层源不是目录：{source_path}")
        finally:
            os.close(fd)
        _ensure_rootfs_dir(rootfs, target, owned=owned)
        result.append((Path(source_path), target))
    return tuple(result)


def _open_layer_fd(source: Path) -> int:
    try:
        fd = os.open(str(source), _LAYER_DIR_FLAGS)
    except OSError as exc:
        raise ContainerUnavailableError(f"只读层源不可用：{source}：{exc}") from exc
    try:
        if not stat.S_ISDIR(os.fstat(fd).st_mode):
            raise ContainerUnavailableError(f"只读层源不是目录：{source}")
    except BaseException:
        os.close(fd)
        raise
    return fd


def _open_plugin_channel_fd(channel: ClientChannel) -> int:
    source = channel.source_dir
    if not isinstance(source, (str, Path)):
        raise ContainerPolicyError("插件通道目录必须是路径")
    try:
        resolved = Path(source).resolve(strict=True)
    except OSError as exc:
        raise ContainerUnavailableError(f"插件通道目录不可用：{exc}") from exc
    if not resolved.is_dir():
        raise ContainerUnavailableError("插件通道目录不存在")
    entry = os.lstat(resolved)
    if not stat.S_ISDIR(entry.st_mode) or stat.S_IMODE(entry.st_mode) & 0o077 or entry.st_uid != os.geteuid():
        raise ContainerPolicyError("插件通道目录必须 0700 且属于运行用户")
    if not isinstance(channel.socket_name, str) or not channel.socket_name or "/" in channel.socket_name:
        raise ContainerPolicyError("插件通道 socket 名称非法")
    if channel.container_dir != _PLUGIN_SOCKET_TARGET:
        raise ContainerPolicyError("插件通道挂载目标非法")
    socket_path = resolved / channel.socket_name
    try:
        sock_entry = os.lstat(socket_path)
    except OSError as exc:
        raise ContainerUnavailableError(f"插件通道 socket 不可用：{exc}") from exc
    if not stat.S_ISSOCK(sock_entry.st_mode):
        raise ContainerUnavailableError("插件通道缺少 Unix socket")
    if stat.S_IMODE(sock_entry.st_mode) != 0o600 or sock_entry.st_uid != os.geteuid():
        raise ContainerPolicyError("插件通道 socket 必须 0600 且属于运行用户")
    try:
        fd = os.open(str(resolved), _LAYER_DIR_FLAGS)
    except OSError as exc:
        raise ContainerUnavailableError(f"插件通道目录无法打开：{exc}") from exc
    try:
        opened = os.fstat(fd)
        if not stat.S_ISDIR(opened.st_mode):
            raise ContainerUnavailableError("插件通道 FD 不是目录")
    except BaseException:
        os.close(fd)
        raise
    return fd


def _open_plugin_overlay_fd() -> int:
    try:
        return _open_layer_fd(_PLUGIN_OVERLAY_DIR)
    except ContainerUnavailableError as exc:
        raise ContainerUnavailableError(f"框架容器内客户端覆盖层不可用：{exc}") from exc


def _limited_command(python: str, parent_userns: str, limits: ResourceLimits,
                     command: Sequence[str], workspace_identity: tuple[int, int] | None = None) -> list[str]:
    """在新用户命名空间内、实际命令执行前设置并回读硬限制。"""
    return [
        python, "-I", "-S", "-c", _RESOURCE_HELPER, parent_userns,
        str(limits.max_processes), str(limits.memory_limit or 0),
        str(limits.core_limit or 0), json.dumps(list(command), ensure_ascii=False),
        json.dumps(list(workspace_identity) if workspace_identity is not None else None),
    ]


def userns_command(rootfs: Path, limits: ResourceLimits, command: Sequence[str]) -> list[str]:
    """常驻服务复用同一限额启动器，避免先限制宿主 UID 导致 bwrap 无法创建进程。"""
    python = _toolbox_python(rootfs)
    if python is None:
        raise ContainerUnavailableError("toolbox rootfs 缺少固定 python3 helper（fail-closed）")
    return _limited_command(python, _parent_userns(), limits, command)


def client_overlay() -> DirectoryMount:
    """只读的纯 Python 客户端；不包含宿主服务端和代理进程代码。"""
    return DirectoryMount(_PLUGIN_OVERLAY_DIR, _PLUGIN_OVERLAY_TARGET)


def _bwrap_argv(
    *, binary: str, rootfs: str, workspace_fd: int | None,
    workspace_identity: tuple[int, int] | None,
    layers: Sequence[tuple[int, str]], network: NetworkPolicy,
    dns_mounts: Sequence[tuple[str, str]], env: Mapping[str, str], cwd: str,
    python: str, limits: ResourceLimits, command: Sequence[str],
    parent_userns: str, cgroup_try: bool, browser_layer: str | None = None,
    plugin_channel_fd: int | None = None, plugin_overlay_fd: int | None = None,
    workspace_readonly: bool = False,
) -> list[str]:
    argv = [binary, "--die-with-parent", "--unshare-user", "--unshare-pid",
            "--unshare-ipc", "--unshare-uts"]
    if cgroup_try:
        argv.append("--unshare-cgroup-try")
    argv += ["--uid", "0", "--gid", "0"]
    if network == NetworkPolicy.NONE:
        argv.append("--unshare-net")
    argv += ["--ro-bind", rootfs, "/", "--dev", "/dev", "--proc", "/proc",
             "--tmpfs", "/tmp", "--tmpfs", _SANDBOX_HOME, "--tmpfs", "/dev/shm"]
    if plugin_channel_fd is not None:
        argv += ["--dir", _PLUGIN_SOCKET_TARGET,
                 "--ro-bind-fd", str(plugin_channel_fd), _PLUGIN_SOCKET_TARGET]
    if plugin_overlay_fd is not None:
        argv += ["--dir", _PLUGIN_OVERLAY_TARGET,
                 "--ro-bind-fd", str(plugin_overlay_fd), _PLUGIN_OVERLAY_TARGET]
    if browser_layer is not None:
        argv += ["--dir", _SANDBOX_HOME + "/.cache",
                 "--ro-bind", browser_layer, _BROWSER_LAYER]
    if workspace_fd is not None:
        argv += ["--ro-bind-fd" if workspace_readonly else "--bind-fd",
                 str(workspace_fd), "/workspace"]
    for fd, target in layers:
        argv += ["--ro-bind-fd", str(fd), target]
    if network == NetworkPolicy.SHARED_BACKEND:
        for source, destination in dns_mounts:
            argv += ["--ro-bind", source, destination]
    argv += ["--hostname", "task", "--chdir", cwd, "--clearenv"]
    for key, value in env.items():
        argv += ["--setenv", key, value]
    argv += ["--", *_limited_command(python, parent_userns, limits, command, workspace_identity)]
    return argv


def _killpg(pid: int, sig: int = signal.SIGKILL) -> None:
    try:
        os.killpg(pid, sig)
    except (ProcessLookupError, PermissionError):
        pass


async def _await_cleanup(coro: Any) -> None:
    task = asyncio.create_task(coro)
    cancelled = False
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            cancelled = True
    task.result()
    if cancelled:
        raise asyncio.CancelledError


async def _cleanup_process(
    proc: asyncio.subprocess.Process,
    readers: Sequence[asyncio.Task[Any]],
    wait_task: asyncio.Task[Any],
    stdin_task: asyncio.Task[Any] | None,
    on_reap: Callable[[asyncio.subprocess.Process], None] | None,
) -> None:
    _killpg(proc.pid)
    if proc.stdin is not None:
        try:
            proc.stdin.close()
        except Exception:
            pass
    if stdin_task is not None and not stdin_task.done():
        stdin_task.cancel()
        await asyncio.gather(stdin_task, return_exceptions=True)
    for task in readers:
        if not task.done():
            task.cancel()
    await asyncio.gather(*readers, return_exceptions=True)
    try:
        await asyncio.shield(wait_task)
    except BaseException:
        pass
    if on_reap is not None:
        try:
            on_reap(proc)
        except Exception:
            pass


async def _supervise_process(
    proc: asyncio.subprocess.Process,
    *, input_text: str | None, timeout: float, output_limit: int,
    started: float, on_reap: Callable[[asyncio.subprocess.Process], None] | None,
) -> ExecResult:
    stdout_buf = bytearray()
    stderr_buf = bytearray()
    total = 0
    limit_hit = False

    async def read_stream(stream: asyncio.StreamReader | None, buf: bytearray) -> None:
        nonlocal total, limit_hit
        if stream is None:
            return
        while True:
            chunk = await stream.read(65536)
            if not chunk:
                return
            remaining = output_limit - total
            if remaining <= 0:
                limit_hit = True
                return
            if len(chunk) > remaining:
                buf.extend(chunk[:remaining])
                total = output_limit
                limit_hit = True
                return
            buf.extend(chunk)
            total += len(chunk)

    stdin_task: asyncio.Task[Any] | None = None
    stdin_stream = proc.stdin
    if input_text is not None and stdin_stream is not None:
        data = input_text.encode("utf-8")

        async def feed_stdin() -> None:
            try:
                stdin_stream.write(data)
                await stdin_stream.drain()
            except (BrokenPipeError, ConnectionResetError):
                pass
            finally:
                try:
                    stdin_stream.close()
                except Exception:
                    pass

        stdin_task = asyncio.create_task(feed_stdin())
    readers = [
        asyncio.create_task(read_stream(proc.stdout, stdout_buf)),
        asyncio.create_task(read_stream(proc.stderr, stderr_buf)),
    ]
    wait_task = asyncio.create_task(proc.wait())
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    failure = ""
    try:
        while True:
            if wait_task.done():
                break
            if limit_hit:
                failure = "输出超过大小上限"
                break
            remaining = deadline - loop.time()
            if remaining <= 0:
                failure = "命令超时"
                break
            await asyncio.wait(
                {wait_task, *readers}, timeout=remaining,
                return_when=asyncio.FIRST_COMPLETED,
            )
        if failure:
            await _await_cleanup(_cleanup_process(proc, readers, wait_task, stdin_task, on_reap))
            duration = int((time.monotonic() - started) * 1000)
            return ExecResult(
                False, None, bytes(stdout_buf).decode("utf-8", errors="replace"),
                bytes(stderr_buf).decode("utf-8", errors="replace"), failure, duration,
            )
        if not all(task.done() for task in readers):
            await asyncio.wait(readers, timeout=2.0)
        _killpg(proc.pid)
        for task in readers:
            if not task.done():
                task.cancel()
        await asyncio.gather(*readers, return_exceptions=True)
        if stdin_task is not None and not stdin_task.done():
            stdin_task.cancel()
            await asyncio.gather(stdin_task, return_exceptions=True)
        if on_reap is not None:
            on_reap(proc)
        exit_code = proc.returncode
        if not isinstance(exit_code, int):
            exit_code = None
        duration = int((time.monotonic() - started) * 1000)
        stdout_text = bytes(stdout_buf).decode("utf-8", errors="replace")
        stderr_text = bytes(stderr_buf).decode("utf-8", errors="replace")
        if limit_hit:
            return ExecResult(False, exit_code, stdout_text, stderr_text,
                              "输出超过大小上限", duration)
        success = exit_code == 0
        error = "" if success else (f"退出码 {exit_code}" if exit_code is not None else "进程被终止")
        return ExecResult(success, exit_code, stdout_text, stderr_text, error, duration)
    except asyncio.CancelledError:
        await _await_cleanup(_cleanup_process(proc, readers, wait_task, stdin_task, on_reap))
        raise


async def _run_bwrap_command(
    argv: Sequence[str], *, pass_fds: Sequence[int] = (), input_text: str | None = None,
    timeout: float, output_limit: int,
    on_spawn: Callable[[asyncio.subprocess.Process], None] | None = None,
    on_reap: Callable[[asyncio.subprocess.Process], None] | None = None,
) -> ExecResult:
    started = time.monotonic()
    fds = tuple(pass_fds)
    spawn_task = asyncio.create_task(asyncio.create_subprocess_exec(
        *argv,
        stdin=asyncio.subprocess.PIPE if input_text is not None else asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        pass_fds=fds,
        start_new_session=True,
        env=_MINIMAL_PROCESS_ENV,
    ))
    try:
        try:
            proc = await asyncio.shield(spawn_task)
        except asyncio.CancelledError:
            async def abandon() -> None:
                try:
                    late = await spawn_task
                except BaseException:
                    return
                _killpg(late.pid)
                try:
                    await asyncio.shield(late.wait())
                except (Exception, asyncio.CancelledError):
                    pass
                if on_reap is not None:
                    on_reap(late)
            await _await_cleanup(abandon())
            raise
        except OSError as exc:
            raise ContainerUnavailableError(f"bwrap 不可用或启动失败：{exc}") from exc
    finally:
        for fd in fds:
            try:
                os.close(fd)
            except OSError:
                pass
    if on_spawn is not None:
        on_spawn(proc)
    return await _supervise_process(
        proc, input_text=input_text, timeout=timeout, output_limit=output_limit,
        started=started, on_reap=on_reap,
    )

@dataclass(frozen=True)
class _ValidatedScope:
    task_id: str
    call_id: str
    node_id: str
    branch_id: str
    visit: int
    workspace: OpaqueWorkspaceHandle
    readonly_layers: tuple[tuple[Path, str], ...]
    network: NetworkPolicy
    limits: ResourceLimits
    env_allowlist: tuple[str, ...]
    pty: bool
    plugin_only: bool


def _command_list(argv: Any) -> list[str]:
    if isinstance(argv, (str, bytes)) or not isinstance(argv, Sequence):
        raise ValueError("命令必须是字符串序列")
    items = list(argv)
    if not items:
        raise ValueError("命令不能为空")
    result: list[str] = []
    for item in items:
        if not isinstance(item, str) or _NUL in item:
            raise ValueError("命令参数非法")
        result.append(item)
    if not result[0]:
        raise ValueError("命令不能为空")
    return result


def _validate_capture_request(request: Any) -> CaptureRequest:
    if not isinstance(request, CaptureRequest):
        raise ContainerPolicyError("capture_http 需要 CaptureRequest")
    url = request.url
    if not isinstance(url, str) or not url or len(url) > _MAX_CAPTURE_URL or _NUL in url:
        raise ContainerPolicyError("采集 URL 长度或类型非法")
    if any(ord(ch) <= 32 or ord(ch) == 127 for ch in url):
        raise ContainerPolicyError("采集 URL 不能含空白或控制字符")
    try:
        parts = urlsplit(url)
        hostname = parts.hostname
        port = parts.port
    except ValueError as exc:
        raise ContainerPolicyError("采集 URL 非法") from exc
    if parts.scheme.lower() not in ("http", "https") or not hostname:
        raise ContainerPolicyError("采集 URL 必须是绝对 http(s)")
    if parts.username is not None or parts.password is not None:
        raise ContainerPolicyError("采集 URL 凭据需通过显式 Authorization 头提供")
    if port is not None and not 1 <= port <= 65535:
        raise ContainerPolicyError("采集 URL 端口无效")
    method = request.method
    if not isinstance(method, str) or not method:
        raise ContainerPolicyError("采集方法非法")
    method_upper = method.upper()
    if method_upper not in _CAPTURE_METHODS:
        raise ContainerPolicyError("不支持的采集方法")
    headers = request.headers
    if isinstance(headers, Mapping):
        header_items: list[Any] = list(headers.items())
    elif isinstance(headers, (str, bytes)) or not isinstance(headers, Sequence):
        raise ContainerPolicyError("采集头必须是键值对元组")
    else:
        header_items = list(headers)
    if len(header_items) > _MAX_CAPTURE_HEADERS:
        raise ContainerPolicyError("采集头数量超过上限")
    clean_headers: list[tuple[str, str]] = []
    header_bytes = 0
    for item in header_items:
        if not isinstance(item, Sequence) or isinstance(item, (str, bytes)) or len(item) != 2:
            raise ContainerPolicyError("采集头必须是键值对元组")
        name, value = item[0], item[1]
        if not isinstance(name, str) or not isinstance(value, str) or not _HEADER_NAME.fullmatch(name):
            raise ContainerPolicyError("采集头名称非法")
        if any((ord(ch) < 32 and ch != "\t") or ord(ch) == 127 for ch in value):
            raise ContainerPolicyError("采集头值含控制字符")
        header_bytes += len(name.encode("utf-8")) + len(value.encode("utf-8"))
        if header_bytes > _MAX_CAPTURE_HEADER_BYTES:
            raise ContainerPolicyError("采集头总大小超过上限")
        clean_headers.append((name, value))
    if isinstance(request.body, str):
        body = request.body.encode("utf-8")
    elif isinstance(request.body, bytes):
        body = request.body
    else:
        raise ContainerPolicyError("采集请求体必须是 bytes")
    if method_upper == "HEAD" and body:
        raise ContainerPolicyError("HEAD 不支持请求体")
    cookie_snapshot = request.cookie_snapshot
    if not isinstance(cookie_snapshot, bytes):
        raise ContainerPolicyError("cookie_snapshot 必须是 bytes")
    if len(cookie_snapshot) > _MAX_CAPTURE_COOKIE_BYTES:
        raise ContainerPolicyError("cookie_snapshot 超过大小上限")
    if request.timeout is not None:
        if (isinstance(request.timeout, bool) or not isinstance(request.timeout, (int, float))
                or not math.isfinite(request.timeout) or request.timeout <= 0):
            raise ContainerPolicyError("采集超时非法")
    if type(request.tls_verify) is not bool:
        raise ContainerPolicyError("采集 tls_verify 必须是布尔值")
    return CaptureRequest(
        url=url, method=method_upper, headers=tuple(clean_headers),
        body=body, cookie_snapshot=cookie_snapshot, timeout=request.timeout,
        tls_verify=request.tls_verify,
    )


class TaskContainer:
    """任务持有的基础 rootfs 与生命周期；每次调用独立创建 bwrap 隔离。"""

    def __init__(self, task_id: str, *, runtime_policy: RuntimePolicy | None = None,
                 plugin_server: Any | None = None):
        if not isinstance(task_id, str) or not task_id or _NUL in task_id:
            raise ContainerPolicyError("task_id 必须是非空字符串")
        if runtime_policy is not None and not isinstance(runtime_policy, RuntimePolicy):
            raise ContainerPolicyError("runtime_policy 必须是 RuntimePolicy")
        self.task_id = task_id
        self._default_policy = runtime_policy
        self._policy: RuntimePolicy | None = runtime_policy
        self._started = False
        self._starting = False
        self._closing = False
        self._closed = False
        self._task_dir: Path | None = None
        self._rootfs_dir: Path | None = None
        self._owns_rootfs = False
        self._task_root: Path | None = None
        self._task_root_handle: OpaqueWorkspaceHandle | None = None
        self._owns_task_root = False
        self._python: str | None = None
        self._bwrap_binary: str | None = None
        self._cgroup_try = False
        self._has_browser_layer = False
        self._plugin_server: Any | None = plugin_server
        self._calls: set[CallSandbox] = set()

    @property
    def started(self) -> bool:
        return self._started and not self._closed

    @property
    def closed(self) -> bool:
        return self._closed

    @property
    def rootfs_dir(self) -> Path | None:
        return self._rootfs_dir

    @property
    def task_root(self) -> Path | None:
        return self._task_root

    async def start(self, *, rootfs_ref: ToolboxRef, runtime_policy: RuntimePolicy | None = None) -> None:
        if self._closed:
            raise ContainerStartError("容器已关闭")
        if self._started or self._starting:
            raise ContainerStartError("容器已经启动")
        if not isinstance(rootfs_ref, ToolboxRef):
            raise ContainerPolicyError("rootfs_ref 必须是 ToolboxRef")
        policy = runtime_policy if runtime_policy is not None else (self._default_policy or RuntimePolicy())
        if not isinstance(policy, RuntimePolicy):
            raise ContainerPolicyError("runtime_policy 必须是 RuntimePolicy")
        self._starting = True
        try:
            if not isinstance(policy.bwrap_binary, str) or not policy.bwrap_binary:
                raise ContainerPolicyError("bwrap_binary 必须是非空字符串")
            binary = shutil.which(policy.bwrap_binary)
            if binary is None:
                raise ContainerUnavailableError(
                    f"bwrap 不可用：{policy.bwrap_binary}（fail-closed，不回退宿主）",
                )
            cgroup_try = _probe_bwrap(binary)
            try:
                base_dir = Path(policy.base_dir)
                if not base_dir.exists():
                    os.makedirs(base_dir, mode=0o755, exist_ok=True)
                if not base_dir.is_dir():
                    raise ContainerUnavailableError(f"任务目录父路径不是目录：{base_dir}")
                task_dir = Path(tempfile.mkdtemp(
                    prefix=f"agent-core-{self.task_id[:8]}-", dir=policy.base_dir,
                ))
            except ContainerUnavailableError:
                raise
            except OSError as exc:
                raise ContainerUnavailableError(f"无法创建任务目录：{exc}") from exc
            self._task_dir = task_dir
            archive_ref = rootfs_ref.archive
            directory_ref = rootfs_ref.directory
            if (archive_ref is None) == (directory_ref is None):
                raise ContainerPolicyError("ToolboxRef 必须且只能提供 archive 或 directory")
            if archive_ref is not None:
                archive = Path(archive_ref)
                rootfs_dir = task_dir / "rootfs"
                extract_toolbox(archive, rootfs_dir, digest=rootfs_ref.digest)
                _prepare_owned_rootfs(rootfs_dir)
                self._owns_rootfs = True
            else:
                assert directory_ref is not None
                try:
                    rootfs_dir = Path(directory_ref).resolve(strict=True)
                except OSError as exc:
                    raise ContainerUnavailableError(f"工具环境目录不存在：{directory_ref}") from exc
                if not rootfs_dir.is_dir():
                    raise ContainerUnavailableError(f"工具环境不是目录：{rootfs_dir}")
                if rootfs_ref.digest is not None:
                    verify_toolbox_directory(rootfs_dir, rootfs_ref.digest)
                _validate_external_rootfs(rootfs_dir)
                self._owns_rootfs = False
            self._rootfs_dir = rootfs_dir
            self._has_browser_layer = _browser_layer(rootfs_dir) is not None
            python_abs = _toolbox_python(rootfs_dir)
            if python_abs is None:
                raise ContainerUnavailableError("toolbox rootfs 缺少固定 python3 helper（fail-closed）")
            self._python = python_abs
            if policy.task_root is not None:
                try:
                    task_root = Path(policy.task_root).resolve(strict=True)
                except OSError as exc:
                    raise ContainerUnavailableError(f"任务根目录不可用：{policy.task_root}") from exc
                if not task_root.is_dir():
                    raise ContainerUnavailableError(f"任务根不是目录：{task_root}")
                self._task_root = task_root
                self._owns_task_root = False
                self._task_root_handle = PathWorkspaceHandle(
                    task_root, handle_id=f"console-root:{self.task_id}",
                )
            else:
                task_root = task_dir / "task-root"
                try:
                    os.mkdir(task_root, 0o700)
                except OSError as exc:
                    raise ContainerUnavailableError(f"无法创建任务根目录：{exc}") from exc
                self._task_root = task_root
                self._owns_task_root = True
                self._task_root_handle = DirectoryWorkspaceHandle(
                    task_dir, "task-root", handle_id=f"console-root:{self.task_id}",
                )
            self._bwrap_binary = binary
            self._cgroup_try = cgroup_try
            self._policy = policy
            await self._probe_helper()
            self._started = True
        except Exception:
            self._cleanup_failed_start()
            raise
        finally:
            self._starting = False

    async def _probe_helper(self) -> None:
        assert self._policy is not None and self._bwrap_binary is not None
        assert self._rootfs_dir is not None and self._python is not None
        pids = max(64, self._policy.min_processes)
        limits = ResourceLimits(
            max_processes=pids, memory_limit=256 * 1024 * 1024, core_limit=0,
            timeout=10.0, output_limit=4096,
        )
        command = [self._python, "-I", "-S", "-c", "import sys; sys.stdout.write('1')"]
        env = _build_env("/workspace", _DEFAULT_ENV_NAMES)
        argv = _bwrap_argv(
            binary=self._bwrap_binary, rootfs=str(self._rootfs_dir),
            workspace_fd=None, workspace_identity=None, layers=(),
            network=NetworkPolicy.NONE, dns_mounts=(), env=env, cwd="/workspace",
            python=self._python, limits=limits, command=command,
            parent_userns=_parent_userns(), cgroup_try=self._cgroup_try,
        )
        result = await _run_bwrap_command(
            argv, timeout=limits.timeout, output_limit=limits.output_limit,
        )
        if not result.success or result.stdout != "1":
            detail = result.error or result.stderr.strip() or result.stdout.strip()
            raise ContainerUnavailableError(
                f"容器资源 helper 探测失败（fail-closed）：{detail}",
            )

    def _require_open(self) -> None:
        if self._closed or not self._started or self._starting:
            raise ContainerNotStartedError("容器还没有启动")
        if self._closing:
            raise ContainerUnavailableError("容器正在关闭")

    def set_plugin_server(self, server: Any | None) -> None:
        self._plugin_server = server

    def _prepare_scope(self, scope: Any, *, channel_enabled: bool = False) -> _ValidatedScope:
        self._require_open()
        assert self._rootfs_dir is not None and self._policy is not None
        if not isinstance(scope, CallScope):
            raise ContainerPolicyError("open_call 需要 CallScope")
        if scope.task_id != self.task_id:
            raise ContainerPolicyError("CallScope task_id 不匹配")
        if not isinstance(scope.call_id, str) or not scope.call_id:
            raise ContainerPolicyError("call_id 必须是非空字符串")
        if not isinstance(scope.node_id, str) or not scope.node_id:
            raise ContainerPolicyError("node_id 必须是非空字符串")
        if not isinstance(scope.branch_id, str):
            raise ContainerPolicyError("branch_id 必须是字符串")
        if type(scope.visit) is not int or scope.visit < 0:
            raise ContainerPolicyError("visit 必须是非负整数")
        if type(scope.pty) is not bool:
            raise ContainerPolicyError("pty 必须是布尔值")
        plugin_only = getattr(scope, "plugin_only", False)
        if type(plugin_only) is not bool:
            raise ContainerPolicyError("plugin_only 必须是布尔值")
        try:
            network = NetworkPolicy(scope.network)
        except Exception as exc:
            raise ContainerPolicyError(f"无效的网络策略：{scope.network!r}") from exc
        # plugin_only 脚本只允许 Unix 文件系统 socket 调宿主插件：强制无网络命名空间，
        # 不继承共享后端网络/解析文件；工作区只读（仅可经已挂载插件读数据）。
        if plugin_only:
            network = NetworkPolicy.NONE
        limits = _validate_limits(scope.limits, self._policy)
        env_names = _validate_env_allowlist(scope.env_allowlist, channel_enabled=channel_enabled)
        _validate_workspace_handle(scope.workspace)
        layers = _validate_layers(scope.readonly_layers, self._rootfs_dir, owned=self._owns_rootfs)
        if network == NetworkPolicy.SHARED_BACKEND:
            _shared_dns_mounts(self._policy, self._rootfs_dir)
        return _ValidatedScope(
            task_id=scope.task_id, call_id=scope.call_id, node_id=scope.node_id,
            branch_id=scope.branch_id, visit=scope.visit, workspace=scope.workspace,
            readonly_layers=layers, network=network, limits=limits,
            env_allowlist=env_names, pty=scope.pty, plugin_only=plugin_only,
        )

    async def open_call(self, scope: CallScope, *, plugin_server: Any | None = None,
                        plugin_fence: Any | None = None,
                        plugin_claim_generation: int | None = None) -> "CallSandbox":
        server = plugin_server if plugin_server is not None else self._plugin_server
        channel_enabled = server is not None
        prepared = self._prepare_scope(scope, channel_enabled=channel_enabled)
        call = CallSandbox(self, prepared, raw_scope=scope)
        self._calls.add(call)
        if server is not None:
            try:
                await call.open_plugin_channel(
                    server, claim_generation=plugin_claim_generation, fence=plugin_fence,
                )
            except BaseException:
                try:
                    await call.close()
                except Exception:
                    pass
                self._calls.discard(call)
                raise
        return call

    async def open_plugin_channel(self, scope: CallScope, *, server: Any | None = None,
                                   fence: Any | None = None,
                                   claim_generation: int | None = None) -> "CallSandbox":
        """便捷入口：打开带按调用插件通道的 CallSandbox（名称保留 plugin_channel）。"""
        return await self.open_call(scope, plugin_server=server, plugin_fence=fence,
                                    plugin_claim_generation=claim_generation)

    async def console(self, *, task_id: str, operator_request_ref: str,
                      network: NetworkPolicy, limits: ResourceLimits,
                      pty: bool = False) -> "CallSandbox":
        self._require_open()
        if not isinstance(task_id, str) or task_id != self.task_id:
            raise ContainerPolicyError("控制台 task_id 不匹配")
        if not isinstance(operator_request_ref, str) or not operator_request_ref:
            raise ContainerPolicyError("operator_request_ref 必须是非空字符串")
        if self._task_root_handle is None:
            raise ContainerUnavailableError("任务根控制台句柄不可用")
        scope = CallScope(
            task_id=self.task_id, call_id=f"console:{operator_request_ref}",
            node_id="console", branch_id="console", visit=0,
            workspace=self._task_root_handle, readonly_layers=(),
            network=network, limits=limits, env_allowlist=_DEFAULT_ENV_NAMES, pty=pty,
        )
        return await self.open_call(scope)

    async def close(self) -> None:
        if self._closed:
            return
        if self._closing:
            return
        self._closing = True
        call_errors: list[str] = []
        for call in list(self._calls):
            try:
                await call.close()
            except Exception as exc:
                call_errors.append(str(exc))
        if call_errors:
            self._closing = False
            raise ContainerUnavailableError("容器清理未完成：" + "；".join(call_errors))
        errors: list[str] = []
        if self._owns_task_root and self._task_root is not None and self._task_root.exists():
            try:
                shutil.rmtree(self._task_root)
            except OSError as exc:
                errors.append(str(exc))
        if self._owns_rootfs and self._rootfs_dir is not None and self._rootfs_dir.exists():
            try:
                shutil.rmtree(self._rootfs_dir)
            except OSError as exc:
                errors.append(str(exc))
        if self._task_dir is not None and self._task_dir.exists():
            try:
                shutil.rmtree(self._task_dir)
            except OSError as exc:
                errors.append(str(exc))
        if errors:
            self._closing = False
            raise ContainerUnavailableError("容器清理未完成：" + "；".join(errors))
        self._closed = True
        self._started = False
        self._closing = False
        self._calls.clear()
        self._task_dir = None
        self._rootfs_dir = None
        self._task_root = None
        self._task_root_handle = None
        self._python = None
        self._bwrap_binary = None
        self._cgroup_try = False
        self._has_browser_layer = False

    def _cleanup_failed_start(self) -> None:
        if self._task_dir is not None:
            shutil.rmtree(self._task_dir, ignore_errors=True)
        self._task_dir = None
        self._rootfs_dir = None
        self._owns_rootfs = False
        self._task_root = None
        self._task_root_handle = None
        self._owns_task_root = False
        self._python = None
        self._bwrap_binary = None
        self._cgroup_try = False
        self._has_browser_layer = False
        self._started = False
        self._calls.clear()

class CallSandbox:
    """一次调用持有的隔离策略；每次 exec/capture/PTY 新建独立 bwrap 隔离。"""

    def __init__(self, container: TaskContainer, scope: _ValidatedScope, *,
                 raw_scope: CallScope | None = None):
        self._container = container
        self._scope = scope
        self._raw_scope = raw_scope
        self._plugin_proxy: Any | None = None
        self._closed = False
        self._closing = False
        self._active_procs: set[asyncio.subprocess.Process] = set()
        self._ptys: set[PtySession] = set()

    @property
    def plugin_channel(self) -> Any | None:
        """按调用插件通道代理（ClientProxy）；未开启通道时为 None。"""
        return self._plugin_proxy

    @property
    def client_channel(self) -> Any | None:
        return self._plugin_proxy.container_channel if self._plugin_proxy is not None else None

    async def open_plugin_channel(self, server: Any, *, claim_generation: int | None = None,
                                  fence: Any | None = None, expected_uid: int | None = None) -> Any:
        self._require_open()
        if self._plugin_proxy is not None:
            raise ContainerPolicyError("该 CallSandbox 已开启插件通道")
        opener = getattr(server, "open_channel", None)
        if not callable(opener):
            raise ContainerPolicyError("plugin_server 必须提供 open_channel(CallScope)")
        raw_scope = self._raw_scope
        if raw_scope is None:
            raw_scope = CallScope(
                task_id=self._scope.task_id, call_id=self._scope.call_id,
                node_id=self._scope.node_id, branch_id=self._scope.branch_id,
                visit=self._scope.visit, workspace=self._scope.workspace,
                readonly_layers=self._scope.raw_readonly_layers if hasattr(self._scope, "raw_readonly_layers") else (),
                network=self._scope.network, limits=self._scope.limits,
                env_allowlist=self._scope.env_allowlist, pty=self._scope.pty,
                plugin_only=self._scope.plugin_only,
            )
        proxy = await opener(raw_scope, claim_generation=claim_generation, fence=fence,
                             expected_uid=expected_uid)
        self._plugin_proxy = proxy
        return proxy

    @property
    def scope(self) -> _ValidatedScope:
        return self._scope

    def _require_open(self) -> None:
        if self._closed or self._closing:
            raise ContainerNotStartedError("调用已关闭")
        self._container._require_open()

    def _on_spawn(self, proc: asyncio.subprocess.Process) -> None:
        self._active_procs.add(proc)
        if self._closed or self._closing:
            _killpg(proc.pid)

    def _on_reap(self, proc: asyncio.subprocess.Process) -> None:
        self._active_procs.discard(proc)

    def _extra(self, handle_id: str, identity: tuple[int, int]) -> dict[str, str]:
        limits = self._scope.limits
        memory = str(limits.memory_limit) if limits.memory_limit is not None else "unlimited"
        core = str(limits.core_limit if limits.core_limit is not None else 0)
        return {
            "task_id": self._scope.task_id,
            "call_id": self._scope.call_id,
            "node_id": self._scope.node_id,
            "branch_id": self._scope.branch_id,
            "visit": str(self._scope.visit),
            "workspace_handle": handle_id,
            "device": str(identity[0]),
            "inode": str(identity[1]),
            "workspace_device": str(identity[0]),
            "workspace_inode": str(identity[1]),
            "network": self._scope.network.value,
            "max_processes": str(limits.max_processes),
            "memory_limit": memory,
            "core_limit": core,
            "timeout": str(limits.timeout),
            "output_limit": str(limits.output_limit),
            "limits": json.dumps({
                "max_processes": limits.max_processes, "memory_limit": limits.memory_limit,
                "core_limit": limits.core_limit, "timeout": limits.timeout,
                "output_limit": limits.output_limit,
            }, sort_keys=True),
            "limits_readback": "fixed_toolbox_helper",
            "mount": "bwrap_bind_fd",
            "home": "private_tmpfs",
            "dev_shm": "private_tmpfs",
            "browser_layer": _BROWSER_LAYER if self._container._has_browser_layer else "",
            "readback": "fixed_toolbox_helper",
            "plugin_channel": ("scoped_unix_socket" if self._plugin_proxy is not None else ""),
            "plugin_only": ("1" if self._scope.plugin_only else ""),
        }

    def _plugin_env(self) -> dict[str, str | None]:
        proxy = self._plugin_proxy
        if proxy is None:
            return {"channel_socket": None, "capability": None}
        channel = proxy.container_channel
        return {"channel_socket": channel.container_socket, "capability": proxy.token}

    def _prepare_bwrap(
        self, *, command: Sequence[str], env: Mapping[str, str], cwd: str,
        limits: ResourceLimits,
    ) -> tuple[list[str], tuple[int, ...], str, tuple[int, int]]:
        container = self._container
        rootfs = container._rootfs_dir
        binary = container._bwrap_binary
        python = container._python
        policy = container._policy
        if rootfs is None or binary is None or python is None or policy is None:
            raise ContainerNotStartedError("容器还没有启动")
        opened: list[int] = []
        try:
            workspace_fd, identity, handle_id = _open_workspace_fd(self._scope.workspace)
            opened.append(workspace_fd)
            layer_specs: list[tuple[int, str]] = []
            for source, target in self._scope.readonly_layers:
                layer_fd = _open_layer_fd(source)
                opened.append(layer_fd)
                layer_specs.append((layer_fd, target))
            plugin_channel_fd: int | None = None
            plugin_overlay_fd: int | None = None
            if self._plugin_proxy is not None:
                plugin_channel_fd = _open_plugin_channel_fd(self._plugin_proxy.container_channel)
                opened.append(plugin_channel_fd)
                plugin_overlay_fd = _open_plugin_overlay_fd()
                opened.append(plugin_overlay_fd)
            if self._scope.network == NetworkPolicy.SHARED_BACKEND:
                dns_mounts = _shared_dns_mounts(policy, rootfs)
            else:
                dns_mounts = ()
            browser_layer = _browser_layer(rootfs)
            if container._has_browser_layer and browser_layer is None:
                raise ContainerUnavailableError("toolbox 浏览器工具层缺失（fail-closed）")
            argv = _bwrap_argv(
                binary=binary, rootfs=str(rootfs), workspace_fd=workspace_fd,
                workspace_identity=identity, layers=layer_specs,
                network=self._scope.network, dns_mounts=dns_mounts, env=env,
                cwd=cwd, python=python, limits=limits, command=command,
                parent_userns=_parent_userns(), cgroup_try=container._cgroup_try,
                browser_layer=str(browser_layer) if browser_layer is not None else None,
                plugin_channel_fd=plugin_channel_fd, plugin_overlay_fd=plugin_overlay_fd,
                workspace_readonly=self._scope.plugin_only,
            )
            return argv, tuple(opened), handle_id, identity
        except BaseException:
            for fd in opened:
                try:
                    os.close(fd)
                except OSError:
                    pass
            raise

    async def exec(self, argv: Sequence[str], *, cwd: str = "/workspace",
                   input_text: str | None = None) -> ExecResult:
        self._require_open()
        command = _command_list(argv)
        target_cwd = _normalize_cwd(cwd)
        if input_text is not None and not isinstance(input_text, str):
            raise ValueError("input_text 必须是字符串或 None")
        limits = self._scope.limits
        plugin_env = self._plugin_env()
        env = _build_env(target_cwd, self._scope.env_allowlist,
                         channel_socket=plugin_env["channel_socket"],
                         capability=plugin_env["capability"])
        bwrap_argv, fds, handle_id, identity = self._prepare_bwrap(
            command=command, env=env, cwd=target_cwd, limits=limits,
        )
        result = await _run_bwrap_command(
            bwrap_argv, pass_fds=fds, input_text=input_text, timeout=limits.timeout,
            output_limit=limits.output_limit, on_spawn=self._on_spawn,
            on_reap=self._on_reap,
        )
        return ExecResult(
            result.success, result.exit_code, result.stdout, result.stderr,
            result.error, result.duration_ms, self._extra(handle_id, identity),
        )

    async def capture_http(self, request: CaptureRequest) -> CaptureResult:
        self._require_open()
        clean = _validate_capture_request(request)
        container = self._container
        python = container._python
        if python is None:
            raise ContainerNotStartedError("容器还没有启动")
        limits = self._scope.limits
        header_bytes = sum(
            len(name.encode("utf-8")) + len(value.encode("utf-8"))
            for name, value in clean.headers
        )
        input_size = (len(clean.url.encode("utf-8")) + header_bytes
                      + len(clean.body) + len(clean.cookie_snapshot))
        if input_size >= max(1, limits.output_limit):
            raise ContainerPolicyError("采集输入达到/超过输出预算上限")
        timeout = limits.timeout
        if clean.timeout is not None:
            timeout = min(timeout, float(clean.timeout))
        total_budget = max(1, limits.output_limit)
        raw_budget = max(1, total_budget // 2)
        cookie_budget = min(_MAX_CAPTURE_COOKIE_BYTES, max(1, raw_budget // 4))
        body_budget = max(1, raw_budget - cookie_budget)
        header_budget = min(_MAX_CAPTURE_HEADER_BYTES, max(256, total_budget // 5))
        payload = {
            "url": clean.url, "method": clean.method,
            "headers": [[name, value] for name, value in clean.headers],
            "body_b64": base64.b64encode(clean.body).decode("ascii"),
            "cookie_b64": base64.b64encode(clean.cookie_snapshot).decode("ascii"),
            "timeout": timeout, "tls_verify": clean.tls_verify,
            "max_body": body_budget, "max_cookiejar": cookie_budget,
            "max_header_bytes": header_budget,
        }
        command = [python, "-I", "-S", "-c", _CAPTURE_HELPER]
        plugin_env = self._plugin_env()
        env = _build_env("/workspace", self._scope.env_allowlist,
                         channel_socket=plugin_env["channel_socket"],
                         capability=plugin_env["capability"])
        bwrap_argv, fds, handle_id, identity = self._prepare_bwrap(
            command=command, env=env, cwd="/workspace", limits=limits,
        )
        extra = self._extra(handle_id, identity)
        result = await _run_bwrap_command(
            bwrap_argv, pass_fds=fds, input_text=json.dumps(payload, ensure_ascii=False),
            timeout=timeout, output_limit=limits.output_limit,
            on_spawn=self._on_spawn, on_reap=self._on_reap,
        )
        if not result.success:
            error = result.error or result.stderr.strip() or result.stdout.strip() or "采集执行失败"
            return CaptureResult(ok=False, error=error, duration_ms=result.duration_ms, extra=extra)
        try:
            data = json.loads(result.stdout)
        except Exception:
            return CaptureResult(ok=False, error="采集结果不可解析",
                                 duration_ms=result.duration_ms, extra=extra)
        if not isinstance(data, dict) or not data.get("ok"):
            error = str(data.get("error")) if isinstance(data, dict) else "采集执行失败"
            return CaptureResult(ok=False, error=error, duration_ms=result.duration_ms, extra=extra)
        try:
            headers = tuple(
                (str(name), str(value)) for name, value in (data.get("headers") or [])
            )
            body = base64.b64decode(str(data.get("body_b64") or ""), validate=True)
            cookiejar = base64.b64decode(str(data.get("cookiejar_b64") or ""), validate=True)
            raw_status = data.get("status_code")
            status = int(raw_status) if raw_status is not None else None
        except Exception:
            return CaptureResult(ok=False, error="采集结果格式非法",
                                 duration_ms=result.duration_ms, extra=extra)
        return CaptureResult(
            ok=True, status_code=status, headers=headers, body=body, cookiejar=cookiejar,
            duration_ms=result.duration_ms, truncated=bool(data.get("truncated")),
            extra=extra,
        )

    async def open_pty(self, argv: Sequence[str]) -> "PtySession":
        self._require_open()
        if not self._scope.pty:
            raise ContainerPolicyError("此调用未启用 PTY 策略（fail-closed）")
        command = _command_list(argv)
        limits = self._scope.limits
        plugin_env = self._plugin_env()
        env = _build_env("/workspace", self._scope.env_allowlist,
                         channel_socket=plugin_env["channel_socket"],
                         capability=plugin_env["capability"])
        bwrap_argv, fds, handle_id, identity = self._prepare_bwrap(
            command=command, env=env, cwd="/workspace", limits=limits,
        )
        proc, master_fd = _spawn_pty_bwrap(bwrap_argv, fds)
        try:
            session = PtySession(
                proc, master_fd, output_limit=limits.output_limit,
                on_close=self._discard_pty, handle_id=handle_id, identity=identity,
            )
        except BaseException:
            _killpg(proc.pid)
            try:
                os.close(master_fd)
            except OSError:
                pass
            raise
        self._ptys.add(session)
        return session

    def _discard_pty(self, session: "PtySession") -> None:
        self._ptys.discard(session)

    async def close(self) -> None:
        if self._closed:
            return
        if self._closing:
            return
        self._closing = True
        errors: list[str] = []
        loop = asyncio.get_running_loop()
        deadline = loop.time() + 10.0
        while self._active_procs:
            for proc in list(self._active_procs):
                _killpg(proc.pid)
            if loop.time() > deadline:
                errors.append("仍有活动进程未回收")
                break
            await asyncio.sleep(0.02)
        for session in list(self._ptys):
            try:
                await session.close()
            except Exception as exc:
                errors.append(str(exc))
        if self._plugin_proxy is not None:
            try:
                self._plugin_proxy.close()
            except Exception as exc:
                errors.append(str(exc))
            self._plugin_proxy = None
        if errors:
            self._closing = False
            raise ContainerUnavailableError("调用清理未完成：" + "；".join(errors))
        self._closed = True
        self._closing = False
        self._ptys.clear()
        self._container._calls.discard(self)


def _spawn_pty_bwrap(argv: Sequence[str], pass_fds: Sequence[int]) -> tuple[subprocess.Popen[bytes], int]:
    master_fd, slave_fd = os.openpty()
    try:
        try:
            proc = subprocess.Popen(
                list(argv), stdin=slave_fd, stdout=slave_fd, stderr=slave_fd,
                close_fds=True, pass_fds=tuple(pass_fds), start_new_session=True,
                env=_MINIMAL_PROCESS_ENV,
            )
        except OSError as exc:
            raise ContainerUnavailableError(f"bwrap PTY 启动失败：{exc}") from exc
    except BaseException:
        try:
            os.close(master_fd)
        except OSError:
            pass
        try:
            os.close(slave_fd)
        except OSError:
            pass
        raise
    finally:
        for fd in pass_fds:
            try:
                os.close(fd)
            except OSError:
                pass
    try:
        os.close(slave_fd)
    except OSError:
        pass
    return proc, master_fd


class PtySession:
    """同一内核启动的交互 PTY；close 幂等终止并回收整个进程组。"""

    def __init__(self, process: subprocess.Popen[bytes], master_fd: int, *,
                 output_limit: int, on_close: Callable[["PtySession"], None],
                 handle_id: str, identity: tuple[int, int]):
        self._process = process
        self._master = master_fd
        self._output_limit = max(1, int(output_limit))
        self._on_close: Callable[["PtySession"], None] | None = on_close
        self.handle_id = handle_id
        self.identity = identity
        self._closed = False
        self._closing = False
        self._eof = False
        self._overflow = False
        self._buffer = bytearray()
        self._event = asyncio.Event()
        self._loop: asyncio.AbstractEventLoop | None = None
        self._reader_registered = False
        try:
            os.set_blocking(master_fd, False)
        except OSError:
            pass
        self._attach_loop(asyncio.get_running_loop())

    @property
    def pid(self) -> int:
        return int(self._process.pid)

    @property
    def overflow(self) -> bool:
        return self._overflow

    def _attach_loop(self, loop: asyncio.AbstractEventLoop) -> None:
        self._loop = loop
        if self._master >= 0 and not self._reader_registered:
            loop.add_reader(self._master, self._on_readable)
            self._reader_registered = True

    def _detach_reader(self) -> None:
        loop = self._loop
        if loop is not None and self._reader_registered and self._master >= 0:
            try:
                loop.remove_reader(self._master)
            except (OSError, ValueError):
                pass
        self._reader_registered = False

    def _kill_now(self) -> None:
        _killpg(self._process.pid, signal.SIGKILL)

    def _on_readable(self) -> None:
        if self._closed or self._master < 0:
            return
        try:
            data = os.read(self._master, 65536)
        except (BlockingIOError, InterruptedError):
            return
        except OSError:
            data = b""
        if data:
            remaining = self._output_limit - len(self._buffer)
            if len(data) > remaining:
                self._overflow = True
                if remaining > 0:
                    self._buffer.extend(data[:remaining])
                self._eof = True
                self._detach_reader()
                self._kill_now()
                self._event.set()
                return
            self._buffer.extend(data)
            self._event.set()
        else:
            self._eof = True
            self._detach_reader()
            self._event.set()

    async def read(self, timeout: float | None = None) -> bytes:
        if self._closed and not self._buffer:
            return b""

        async def wait_data() -> None:
            while not self._buffer and not self._eof:
                self._event.clear()
                if self._buffer or self._eof:
                    break
                await self._event.wait()

        if timeout is not None:
            await asyncio.wait_for(wait_data(), timeout)
        else:
            await wait_data()
        if self._buffer:
            data = bytes(self._buffer)
            self._buffer.clear()
            return data
        return b""

    async def write(self, data: bytes) -> None:
        if self._closed or self._closing or self._master < 0:
            raise ConnectionError("PTY 已关闭")
        if not isinstance(data, (bytes, bytearray)):
            raise TypeError("PTY 写入必须是 bytes")
        payload = bytes(data)
        if not payload:
            return
        loop = self._loop or asyncio.get_running_loop()
        self._loop = loop
        offset = 0
        while offset < len(payload):
            try:
                written = os.write(self._master, payload[offset:])
            except (BlockingIOError, InterruptedError):
                fut: asyncio.Future[None] = loop.create_future()

                def on_write() -> None:
                    if not fut.done():
                        fut.set_result(None)

                loop.add_writer(self._master, on_write)
                try:
                    await fut
                finally:
                    try:
                        loop.remove_writer(self._master)
                    except (OSError, ValueError):
                        pass
                continue
            except OSError as exc:
                raise ConnectionError(f"PTY 写入失败：{exc}") from exc
            if written <= 0:
                raise ConnectionError("PTY 写入失败")
            offset += written

    async def wait(self, timeout: float | None = None) -> int:
        async def wait_exit() -> int:
            while self._process.poll() is None:
                await asyncio.sleep(0.02)
            _killpg(self._process.pid)
            code = self._process.returncode
            return int(code if code is not None else -1)

        if timeout is not None:
            return await asyncio.wait_for(wait_exit(), timeout)
        return await wait_exit()

    async def close(self) -> None:
        if self._closed:
            return
        if self._closing:
            return
        self._closing = True
        try:
            loop = asyncio.get_running_loop()
            if self._process.poll() is None:
                _killpg(self._process.pid, signal.SIGTERM)
                deadline = loop.time() + 2.0
                while self._process.poll() is None and loop.time() < deadline:
                    await asyncio.sleep(0.02)
                if self._process.poll() is None:
                    _killpg(self._process.pid)
            else:
                _killpg(self._process.pid)
            deadline = loop.time() + 5.0
            while self._process.poll() is None and loop.time() < deadline:
                await asyncio.sleep(0.02)
            if self._process.poll() is None:
                try:
                    self._process.kill()
                except Exception:
                    pass
                try:
                    self._process.wait(timeout=2.0)
                except Exception:
                    pass
            if self._process.poll() is None:
                raise ContainerUnavailableError("PTY 进程未回收")
            callback = self._on_close
            self._on_close = None
            if callback is not None:
                try:
                    callback(self)
                except Exception:
                    pass
            self._detach_reader()
            self._close_master()
            self._eof = True
            self._event.set()
            self._closed = True
        finally:
            self._closing = False

    def _close_master(self) -> None:
        if self._master < 0:
            return
        self._detach_reader()
        try:
            os.close(self._master)
        except OSError:
            pass
        self._master = -1
