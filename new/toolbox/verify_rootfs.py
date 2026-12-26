"""校验容器工具环境发布产物：版本、SHA256、归档结构与构建可复现性。"""
from __future__ import annotations

import argparse
import hashlib
import json
import pathlib
import re
import sys
import tarfile
import tempfile

#: 与 build_rootfs.py 共用的一组发布产物名字。
NAME = "agent-rootfs"
ARCHIVE_NAME = "agent-rootfs.tar.gz"
MANIFEST_SUFFIX = ".manifest.json"
CHECKSUM_NAME = "SHA256SUMS"
VERSION_NAME = "VERSION"
MANIFEST_VERSION = 1

#: 本文件所在目录：默认从这里找归档、manifest 与 VERSION。
TOOLBOX_DIR = pathlib.Path(__file__).resolve().parent

#: 无论 manifest 怎么写都必须存在的路径；容器启动与 root 集成测试依赖它们。
CORE_PATHS = (
    "/bin/echo",
    "/usr/bin/python3",
    "/usr/lib/python3.12/site-packages/Pyro5/__init__.py",
    "/usr/lib/python3.12/site-packages/serpent.py",
    "/usr/lib/python3.12/site-packages/container/agent/client/client.py",
    "/usr/lib/python3.12/site-packages/container/agent/client/proxy.py",
    "/etc/agent-rootfs-version",
)

#: 归档内不得出现的内容：服务端代码与代理启动器只属于宿主机。
FORBIDDEN_PREFIXES = (
    "/usr/lib/python3.12/site-packages/container/agent/server",
    "/usr/lib/python3.12/site-packages/container/agent/client/proxy_runner.py",
)


def sha256_file(path: pathlib.Path) -> str:
    """计算文件的 SHA256。"""
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def read_version(path: pathlib.Path) -> str:
    """读取并校验三段式语义版本。"""
    version = path.read_text(encoding="utf-8").strip()
    if not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", version):
        raise ValueError(f"{path} 必须是三段式语义版本: {version!r}")
    return version


def manifest_path(archive: pathlib.Path) -> pathlib.Path:
    """由归档路径得到 manifest 路径。"""
    name = archive.name
    for suffix in (".tar.gz", ".tgz", ".tar"):
        if name.endswith(suffix):
            return archive.with_name(name[: -len(suffix)] + MANIFEST_SUFFIX)
    return archive.with_name(name + MANIFEST_SUFFIX)


def _normalized(name: str) -> str:
    """把归档成员名换成带前导斜杠的容器内路径。"""
    return "/" if name == "." else "/" + name


def read_member(archive: pathlib.Path, path: str) -> bytes | None:
    """读取归档内单个普通成员的内容；不存在时返回 None。"""
    name = path.lstrip("/")
    try:
        with tarfile.open(archive, "r:gz") as reader:
            try:
                member = reader.getmember(name)
            except KeyError:
                return None
            if not member.isfile():
                return None
            handle = reader.extractfile(member)
            return None if handle is None else handle.read()
    except (tarfile.TarError, OSError):
        return None


def inspect_archive(archive: pathlib.Path, required_paths: list[str]) -> list[str]:
    """检查归档成员路径、元数据、禁止内容与必需路径。"""
    try:
        with tarfile.open(archive, "r:gz") as reader:
            members = reader.getmembers()
    except (tarfile.TarError, OSError) as error:
        return [f"归档无法读取: {error}"]
    problems: list[str] = []
    names = [member.name for member in members]
    present: set[str] = set()
    for member in members:
        name = member.name
        if name != ".":
            if name.startswith(("/", "./")) or "//" in name or name.endswith("/"):
                problems.append(f"归档成员路径不合规: {name!r}")
            parts = name.split("/")
            if any(part in ("", "..") for part in parts):
                problems.append(f"归档成员路径包含空段或 ..: {name!r}")
        normalized = _normalized(name)
        present.add(normalized)
        if member.uid != 0 or member.gid != 0:
            problems.append(f"成员属主未归一化: {name} uid={member.uid} gid={member.gid}")
        if member.uname != "root" or member.gname != "root":
            problems.append(f"成员用户/组名未归一化: {name} {member.uname!r}/{member.gname!r}")
        if member.mtime != 0:
            problems.append(f"成员时间戳未归一化: {name} mtime={member.mtime!r}")
        if member.isdir():
            if member.mode != 0o755:
                problems.append(f"目录权限必须是 0755: {name} mode={oct(member.mode)}")
        elif member.isfile():
            if member.mode not in (0o644, 0o755):
                problems.append(f"文件权限必须是 0644/0755: {name} mode={oct(member.mode)}")
        elif member.issym():
            if member.linkname.startswith("/") or ".." in member.linkname.split("/"):
                problems.append(f"符号链接目标不合规: {name} -> {member.linkname}")
        else:
            problems.append(f"归档包含不支持的成员类型: {name}")
        if any(part == "__pycache__" for part in name.split("/")) or name.endswith((".pyc", ".pyo")):
            problems.append(f"归档包含宿主字节码: {name}")
        if normalized.startswith("/home/") and normalized != "/home/sandbox" and not normalized.startswith("/home/sandbox/"):
            problems.append(f"归档包含宿主机家目录: {normalized}")
        for prefix in FORBIDDEN_PREFIXES:
            if normalized == prefix or normalized.startswith(prefix + "/"):
                problems.append(f"归档包含禁止路径: {normalized}")
    if "." not in names:
        problems.append("归档缺少根目录成员 .")
    if names != sorted(names):
        problems.append("归档成员未按路径排序")
    if len(set(names)) != len(names):
        problems.append("归档成员路径重复")
    for required in required_paths:
        path = required if required.startswith("/") else "/" + required
        if path not in present:
            problems.append(f"归档缺少必需路径: {path}")
    return problems


def verify_checksums(path: pathlib.Path, digest: str, archive_name: str) -> list[str]:
    """校验 SHA256SUMS 中归档的摘要与 manifest 一致。"""
    if not path.is_file():
        return [f"缺少校验和文件: {path}"]
    problems: list[str] = []
    found: str | None = None
    for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        if not line.strip():
            continue
        parts = line.split()
        if len(parts) != 2 or not re.fullmatch(r"[0-9a-fA-F]{64}", parts[0]):
            problems.append(f"{CHECKSUM_NAME}:{number}: 格式应为 <sha256>  <文件名>")
            continue
        if parts[1].lstrip("*") == archive_name:
            found = parts[0].lower()
    if found is None:
        problems.append(f"{CHECKSUM_NAME} 缺少 {archive_name} 的摘要")
    elif found != digest:
        problems.append(f"{CHECKSUM_NAME} 摘要与 manifest 不一致")
    return problems


def verify_artifact(archive: pathlib.Path, manifest_file: pathlib.Path,
                    version_file: pathlib.Path) -> list[str]:
    """校验发布产物：版本、摘要、manifest 字段、校验和文件与归档结构。"""
    if not archive.is_file():
        return [f"归档不存在: {archive}"]
    if not manifest_file.is_file():
        return [f"缺少 manifest: {manifest_file}"]
    try:
        manifest = json.loads(manifest_file.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        return [f"manifest 无法解析: {error}"]
    problems: list[str] = []
    if manifest.get("manifest_version") != MANIFEST_VERSION:
        problems.append(f"manifest_version 必须是 {MANIFEST_VERSION}")
    if manifest.get("name") != NAME:
        problems.append(f"manifest.name 必须是 {NAME}")
    if not version_file.is_file():
        problems.append(f"缺少版本文件: {version_file}")
        version = ""
    else:
        try:
            version = read_version(version_file)
        except ValueError as error:
            problems.append(str(error))
            version = ""
    if version and manifest.get("version") != version:
        problems.append(f"manifest.version 与 {VERSION_NAME} 不一致: {manifest.get('version')!r} != {version!r}")
    if version:
        content = read_member(archive, "/etc/agent-rootfs-version")
        if content is None:
            problems.append("归档缺少版本文件: /etc/agent-rootfs-version")
        elif content.decode("utf-8", "replace").strip() != version:
            problems.append(f"归档内版本与 {VERSION_NAME} 不一致: {content.decode('utf-8', 'replace').strip()!r}")
    if manifest.get("archive") != archive.name:
        problems.append(f"manifest.archive 必须是 {archive.name}")
    digest = manifest.get("sha256")
    if not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest):
        problems.append("manifest.sha256 必须是 64 位小写十六进制")
        digest = ""
    actual = sha256_file(archive)
    if digest and digest != actual:
        problems.append(f"SHA256 不一致: manifest={digest} 实际={actual}")
    if manifest.get("size") != archive.stat().st_size:
        problems.append(f"manifest.size 与归档不一致: {manifest.get('size')!r} != {archive.stat().st_size}")
    build = manifest.get("build")
    if not isinstance(build, dict):
        problems.append("manifest.build 必须是对象")
    else:
        for key in ("python", "pyro5", "serpent", "platform", "libc"):
            value = build.get(key)
            if not isinstance(value, str) or not value:
                problems.append(f"manifest.build.{key} 缺失")
        if isinstance(build.get("python"), str) and not build["python"].startswith("3.12"):
            problems.append(f"构建使用的 Python 必须是 3.12: {build['python']}")
    required = manifest.get("required_paths")
    if not isinstance(required, list) or not required:
        problems.append("manifest.required_paths 必须是非空列表")
        required_list = [str(item) for item in CORE_PATHS]
    else:
        required_list = [str(item) for item in required]
        missing = [path for path in CORE_PATHS if path not in required_list]
        if missing:
            problems.append(f"manifest.required_paths 缺少核心路径: {missing}")
    if digest:
        problems += verify_checksums(manifest_file.with_name(CHECKSUM_NAME), digest, archive.name)
    problems += inspect_archive(archive, required_list)
    return problems


def reproduce(archive: pathlib.Path, manifest_file: pathlib.Path) -> tuple[list[str], list[str]]:
    """重建两次归档，并与 manifest 比对摘要。"""
    try:
        manifest = json.loads(manifest_file.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        return [f"无法读取 manifest: {error}"], []
    sys.path.insert(0, str(TOOLBOX_DIR))
    try:
        import build_rootfs
    except ImportError as error:
        return [f"无法导入构建脚本（需要 Pyro5 与 serpent）: {error}"], []
    problems: list[str] = []
    digests: list[str] = []
    archive_name = str(manifest.get("archive", ARCHIVE_NAME))
    with tempfile.TemporaryDirectory(prefix="agent-toolbox-reproduce-") as temporary:
        for number, label in enumerate(("first", "second"), 1):
            target = pathlib.Path(temporary) / label / archive_name
            try:
                build_rootfs.build(target, quiet=True)
            except (Exception, SystemExit) as error:
                problems.append(f"重建失败（第 {number} 次）: {error}")
                return problems, digests
            digests.append(sha256_file(target))
    expected = str(manifest.get("sha256", ""))
    if len(set([*digests, expected])) != 1:
        problems.append(f"构建不可复现: 两次重建={digests} manifest={expected}")
    return problems, digests


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="校验容器工具环境发布产物")
    parser.add_argument("--archive", type=pathlib.Path, default=TOOLBOX_DIR / ARCHIVE_NAME,
                        help="归档路径")
    parser.add_argument("--manifest", type=pathlib.Path, default=None,
                        help="manifest 路径；默认按归档路径推导")
    parser.add_argument("--version-file", type=pathlib.Path, default=TOOLBOX_DIR / VERSION_NAME,
                        help="版本文件路径")
    parser.add_argument("--reproducible", action="store_true",
                        help="重建两次并比对摘要（需要 Pyro5 与 serpent）")
    args = parser.parse_args(argv)
    manifest_file = args.manifest or manifest_path(args.archive)
    problems = verify_artifact(args.archive, manifest_file, args.version_file)
    if args.reproducible and not problems:
        reproduce_problems, digests = reproduce(args.archive, manifest_file)
        problems += reproduce_problems
        if not reproduce_problems:
            print(f"可复现性通过: 两次重建摘要 {digests[0]}")
    if problems:
        print("校验失败:")
        for problem in problems:
            print(f" - {problem}")
        return 1
    manifest = json.loads(manifest_file.read_text(encoding="utf-8"))
    print(f"校验通过: {args.archive.name} version={manifest.get('version')} "
          f"sha256={manifest.get('sha256')} size={manifest.get('size')}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
