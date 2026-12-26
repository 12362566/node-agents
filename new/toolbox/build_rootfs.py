"""构建可复现的容器工具环境压缩包。

同一套输入重复构建得到相同的归档：成员按路径排序，时间戳、属主、权限和 gzip 头都被
固定；宿主机的 __pycache__、依赖库路径和解释器前缀不进入发布物。
构建同时写出 manifest（版本、SHA256、构建输入、必需路径）与 SHA256SUMS。
"""
from __future__ import annotations

import argparse
import gzip
import hashlib
import importlib.metadata
import json
import os
import pathlib
import platform
import re
import shutil
import stat
import subprocess
import sys
import tarfile
import tempfile

import Pyro5
import serpent

#: 发布产物的名字与排版；校验脚本按同一组名字查找。
NAME = "agent-rootfs"
ARCHIVE_NAME = "agent-rootfs.tar.gz"
MANIFEST_SUFFIX = ".manifest.json"
CHECKSUM_NAME = "SHA256SUMS"
VERSION_NAME = "VERSION"
MANIFEST_VERSION = 1

#: 本文件所在的工具环境目录。
TOOLBOX_DIR = pathlib.Path(__file__).resolve().parent

#: 归档成员的固定元数据：时间戳、属主与用户/组名。
EPOCH = 0
OWNER = "root"

#: 构建时排除的宿主产物，避免把字节码与宿主路径带进发布物。
EXCLUDED_DIRS = ("__pycache__",)
EXCLUDED_SUFFIXES = (".pyc", ".pyo")

#: 归档内必须存在的内容；容器启动和 root 集成测试依赖这些路径。
REQUIRED_PATHS = (
    "/bin/echo",
    "/usr/bin/python3",
    "/usr/lib/python3.12/os.py",
    "/usr/lib/python3.12/site-packages/Pyro5/__init__.py",
    "/usr/lib/python3.12/site-packages/serpent.py",
    "/usr/lib/python3.12/site-packages/container/__init__.py",
    "/usr/lib/python3.12/site-packages/container/agent/__init__.py",
    "/usr/lib/python3.12/site-packages/container/agent/client/__init__.py",
    "/usr/lib/python3.12/site-packages/container/agent/client/client.py",
    "/usr/lib/python3.12/site-packages/container/agent/client/proxy.py",
    "/etc/agent-rootfs-version",
    "/workspace",
    "/skills",
    "/tmp",
    "/proc",
    "/dev",
    "/home/sandbox",
)

#: 归档内不得出现的内容：服务端代码与代理启动器只属于宿主机。
FORBIDDEN_PREFIXES = (
    "/usr/lib/python3.12/site-packages/container/agent/server",
    "/usr/lib/python3.12/site-packages/container/agent/client/proxy_runner.py",
)

#: 解释器前缀被改写为容器内路径，发布物不保留构建机的用户目录。
NORMALIZED_PREFIX = "/usr"


def sha256_file(path: pathlib.Path) -> str:
    """计算文件的 SHA256。"""
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def read_version(directory: pathlib.Path | None = None) -> str:
    """读取 VERSION，要求三段式语义版本。"""
    path = (directory or TOOLBOX_DIR) / VERSION_NAME
    if not path.is_file():
        raise SystemExit(f"缺少版本文件: {path}")
    version = path.read_text(encoding="utf-8").strip()
    if not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", version):
        raise SystemExit(f"{VERSION_NAME} 必须是三段式语义版本: {version!r}")
    return version


def manifest_path(archive: pathlib.Path) -> pathlib.Path:
    """由归档路径得到 manifest 路径：agent-rootfs.tar.gz -> agent-rootfs.manifest.json。"""
    name = archive.name
    for suffix in (".tar.gz", ".tgz", ".tar"):
        if name.endswith(suffix):
            return archive.with_name(name[: -len(suffix)] + MANIFEST_SUFFIX)
    return archive.with_name(name + MANIFEST_SUFFIX)


def _ignore_cache(directory: str, names: list[str]) -> list[str]:
    """copytree 的忽略规则：__pycache__、.pyc、.pyo 不进入发布物。"""
    ignored = [name for name in names if name in EXCLUDED_DIRS]
    ignored += [name for name in names if name.endswith(EXCLUDED_SUFFIXES)]
    return ignored


def _ldd_dependencies(binary: pathlib.Path) -> list[pathlib.Path]:
    """从 ldd 输出取动态库路径；只保留真实存在的文件。"""
    output = subprocess.check_output(["ldd", str(binary)], text=True)
    dependencies: list[pathlib.Path] = []
    for raw in output.splitlines():
        line = raw.strip()
        if "=>" in line:
            candidate = line.split("=>", 1)[1].strip().split(" ")[0]
        elif line.startswith("/"):
            candidate = line.split(" ")[0]
        else:
            continue
        dependency = pathlib.Path(candidate)
        if candidate and candidate != "not" and dependency.is_file():
            dependencies.append(dependency)
    return sorted(set(dependencies))


def _dependency_target(name: str) -> pathlib.Path:
    """动态库在归档里的规范位置；动态加载器必须留在 /lib64。"""
    if name.startswith("ld-linux"):
        return pathlib.Path("/lib64") / name
    return pathlib.Path("/usr/lib") / name


def copy_binary(root: pathlib.Path, source: pathlib.Path, target: pathlib.Path) -> None:
    """复制二进制及其动态库，放到归档里的规范位置。"""
    destination = root / target.relative_to("/")
    destination.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(source, destination)
    os.chmod(destination, 0o755)
    for dependency in _ldd_dependencies(source):
        dependency_target = root / _dependency_target(dependency.name).relative_to("/")
        dependency_target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(dependency, dependency_target)
        os.chmod(dependency_target, 0o755)


def copy_stdlib(root: pathlib.Path, base: pathlib.Path) -> None:
    """复制解释器标准库，并把 _sysconfigdata 里的构建机前缀改写成容器内前缀。"""
    target = root / "usr/lib/python3.12"
    shutil.copytree(base / "lib/python3.12", target, symlinks=True, ignore=_ignore_cache)
    for path in target.glob("_sysconfigdata*.py"):
        text = path.read_text(encoding="utf-8")
        if str(base) in text:
            path.write_text(text.replace(str(base), NORMALIZED_PREFIX), encoding="utf-8")


def copy_packages(root: pathlib.Path) -> None:
    """复制 Pyro5 与 serpent 到站点目录。"""
    site = root / "usr/lib/python3.12/site-packages"
    site.mkdir(parents=True, exist_ok=True)
    pyro5 = pathlib.Path(Pyro5.__file__).resolve().parent
    shutil.copytree(pyro5, site / "Pyro5", ignore=_ignore_cache)
    shutil.copyfile(pathlib.Path(serpent.__file__).resolve(), site / "serpent.py")
    os.chmod(site / "serpent.py", 0o644)


def copy_client(root: pathlib.Path, repo: pathlib.Path) -> None:
    """只复制容器内客户端；服务端、代理启动器和宿主机 Agent 不进入发布物。"""
    target = root / "usr/lib/python3.12/site-packages/container"
    source = repo / "new/container"
    (target / "agent/client").mkdir(parents=True, exist_ok=True)
    sdk = source / "incontainer/container"
    for name in ("__init__.py", "agent/__init__.py", "agent/client/__init__.py",
                 "agent/client/proxy.py", "agent/client/views.py"):
        shutil.copyfile(sdk / name, target / name)
    shutil.copyfile(source / "agent/client/client.py", target / "agent/client/client.py")


def _walk(root: pathlib.Path) -> list[tuple[str, pathlib.Path]]:
    """按相对路径排序遍历目录；不进入符号链接目录。"""
    entries: list[tuple[str, pathlib.Path]] = []
    for current, directories, files in os.walk(root, followlinks=False):
        current_path = pathlib.Path(current)
        relative = current_path.relative_to(root).as_posix()
        relative = "" if relative == "." else relative
        for name in list(directories) + list(files):
            child = current_path / name
            arcname = f"{relative}/{name}" if relative else name
            entries.append((arcname, child))
    entries.sort(key=lambda entry: entry[0])
    return entries


def normalize_modes(root: pathlib.Path) -> None:
    """固定目录与文件的权限：目录 0755，可执行文件 0755，其余 0644。"""
    os.chmod(root, 0o755)
    for _, path in _walk(root):
        if path.is_symlink():
            continue
        if path.is_dir():
            os.chmod(path, 0o755)
            continue
        mode = stat.S_IMODE(path.stat().st_mode)
        os.chmod(path, 0o755 if mode & 0o111 else 0o644)


def pack(root: pathlib.Path, output: pathlib.Path) -> None:
    """用固定的成员元数据与 gzip 头打包，保证同样内容得到同样字节。"""
    output.parent.mkdir(parents=True, exist_ok=True)
    entries: list[tuple[str, pathlib.Path]] = [(".", root), *_walk(root)]
    with output.open("wb") as raw:
        with gzip.GzipFile(filename="", mode="wb", fileobj=raw, mtime=EPOCH, compresslevel=9) as compressed:
            with tarfile.open(fileobj=compressed, mode="w", format=tarfile.PAX_FORMAT) as archive:
                for arcname, path in entries:
                    info = tarfile.TarInfo(arcname)
                    info.uid, info.gid = 0, 0
                    info.uname, info.gname = OWNER, OWNER
                    info.mtime = EPOCH
                    status = os.lstat(path)
                    if stat.S_ISDIR(status.st_mode):
                        info.type = tarfile.DIRTYPE
                        info.mode = 0o755
                        info.size = 0
                        archive.addfile(info)
                    elif stat.S_ISLNK(status.st_mode):
                        info.type = tarfile.SYMTYPE
                        info.mode = 0o777
                        info.linkname = os.readlink(path)
                        info.size = 0
                        archive.addfile(info)
                    elif stat.S_ISREG(status.st_mode):
                        info.type = tarfile.REGTYPE
                        info.mode = 0o755 if status.st_mode & 0o111 else 0o644
                        info.size = status.st_size
                        with path.open("rb") as content:
                            archive.addfile(info, content)
                    else:
                        raise SystemExit(f"不支持的归档成员类型: {path}")


def build_manifest(output: pathlib.Path, version: str) -> dict[str, object]:
    """生成发布 manifest；不含时间戳，同输入得到同内容。"""
    return {
        "manifest_version": MANIFEST_VERSION,
        "name": NAME,
        "version": version,
        "archive": output.name,
        "format": "tar.gz",
        "sha256": sha256_file(output),
        "size": output.stat().st_size,
        "reproducible": {
            "member_order": "sorted",
            "mtime": EPOCH,
            "uid": 0,
            "gid": 0,
            "uname": OWNER,
            "gname": OWNER,
            "gzip_mtime": EPOCH,
        },
        "build": {
            "python": platform.python_version(),
            "pyro5": importlib.metadata.version("Pyro5"),
            "serpent": importlib.metadata.version("serpent"),
            "platform": f"{sys.platform}-{platform.machine()}",
            "libc": "-".join(platform.libc_ver()) or "unknown",
            "excluded": [*EXCLUDED_DIRS, *EXCLUDED_SUFFIXES],
            "normalized_prefix": NORMALIZED_PREFIX,
        },
        "required_paths": list(REQUIRED_PATHS),
        "forbidden_paths": list(FORBIDDEN_PREFIXES),
    }


def write_manifest(output: pathlib.Path, manifest: dict[str, object]) -> pathlib.Path:
    """写出 manifest；键排序、固定缩进。"""
    path = manifest_path(output)
    text = json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    path.write_text(text, encoding="utf-8")
    return path


def write_checksums(output: pathlib.Path, manifest: dict[str, object]) -> pathlib.Path:
    """写出 SHA256SUMS，供 sha256sum -c 校验。"""
    path = output.with_name(CHECKSUM_NAME)
    path.write_text(f"{manifest['sha256']}  {output.name}\n", encoding="utf-8")
    return path


def build(output: pathlib.Path, *, quiet: bool = False) -> dict[str, object]:
    """构建归档并写出 manifest/校验和（在归档同目录）。"""
    version = read_version()
    base = pathlib.Path(sys.base_prefix)
    repository = pathlib.Path(__file__).resolve().parents[2]
    with tempfile.TemporaryDirectory(prefix="agent-toolbox-") as temporary:
        root = pathlib.Path(temporary)
        for directory in ("bin", "lib", "lib64", "usr/bin", "usr/lib", "usr/lib64",
                          "etc", "tmp", "home/sandbox", "skills", "proc", "dev", "workspace"):
            (root / directory).mkdir(parents=True, exist_ok=True)
        copy_binary(root, pathlib.Path("/bin/echo"), pathlib.Path("/bin/echo"))
        copy_binary(root, base / "bin/python3.12", pathlib.Path("/usr/bin/python3"))
        copy_stdlib(root, base)
        for name in ("libpython3.12.so", "libpython3.12.so.1.0", "libpython3.so"):
            source = base / "lib" / name
            if source.exists():
                destination = root / "usr/lib" / name
                shutil.copyfile(source, destination)
                os.chmod(destination, 0o755)
        copy_packages(root)
        copy_client(root, repository)
        (root / "etc/resolv.conf").touch()  # 只读根下的 DNS 绑定目标，不打包宿主配置。
        (root / "etc/agent-rootfs-version").write_text(version + "\n", encoding="utf-8")
        loader = pathlib.Path("/usr/lib64/ld-linux-x86-64.so.2")
        if loader.exists():
            destination = root / "lib64/ld-linux-x86-64.so.2"
            shutil.copyfile(loader, destination)
            os.chmod(destination, 0o755)
        normalize_modes(root)
        pack(root, output)
    manifest = build_manifest(output, version)
    write_manifest(output, manifest)
    write_checksums(output, manifest)
    if not quiet:
        print(f"toolbox: {output} size: {manifest['size']} sha256: {manifest['sha256']}")
    return manifest


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="构建可复现的容器工具环境压缩包")
    parser.add_argument("--output", type=pathlib.Path, default=TOOLBOX_DIR / ARCHIVE_NAME,
                        help="归档输出路径；manifest 与 SHA256SUMS 写到同目录")
    args = parser.parse_args(argv)
    build(args.output)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
