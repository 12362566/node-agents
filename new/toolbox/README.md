# 容器工具环境

`agent-rootfs.tar.gz` 由 `build_rootfs.py` 生成，包含：

- 当前 Python 3.12 解释器与标准库；
- `Pyro5` 与 `serpent`；
- `container.agent.client` 的客户端代码（新构建含 `views.py`），供容器内代码导入 `get_client()` 并读取类型化消息；
- `/bin/echo`，用于最小启动验证；
- `/etc/agent-rootfs-version`，容器内可读的发布版本。

归档是部署产物，不包含宿主机的 Agent、插件处理代码或服务端代码：
`container/agent/server` 与 `container/agent/client/proxy_runner.py` 不会进入归档。

主线运行时设置 `AGENT_CLIENT_SOCKET` 时，会把 `new/container/incontainer/` 下的轻量客户端只读挂入容器，优先于归档内的版本。因此已有归档也能使用 `bus.messages()` 和 `msg.sender.name`。新构建从同一目录复制客户端。

发布目录同时保留以下文件：

| 文件 | 作用 |
| --- | --- |
| `agent-rootfs.tar.gz` | 工具环境归档 |
| `agent-rootfs.manifest.json` | 版本、SHA256、大小、构建输入与归档内必需路径 |
| `SHA256SUMS` | 供 `sha256sum -c` 校验 |
| `VERSION` | 三段式语义版本，构建时写入 manifest |

## 构建

```bash
.venv/bin/python new/toolbox/build_rootfs.py
# 或输出到别处；manifest 与 SHA256SUMS 写到同一目录
.venv/bin/python new/toolbox/build_rootfs.py --output /tmp/agent-rootfs.tar.gz
```

构建要求：Linux x86_64、Python 3.12（使用 `sys.base_prefix` 指向的 CPython）、Pyro5 5.17、
serpent 1.43。构建脚本把这些输入记录在 manifest 的 `build` 字段；换构建环境前先比对。

## 可复现

归档字节由以下规则固定：

- 成员按路径排序；`mtime=0`；`uid=gid=0`；`uname=gname=root`；目录 `0755`，可执行文件 `0755`，其余 `0644`；
- gzip 头不写时间与文件名；
- 不打包 `__pycache__`、`*.pyc`、`*.pyo`；
- 动态库统一放到 `/usr/lib`，动态加载器留在 `/lib64`，不保留构建机的用户目录；
- 标准库 `_sysconfigdata` 里的解释器前缀改写为 `/usr`。

同一台构建机、同一套输入，两次构建得到相同的 SHA256。发布前运行：

```bash
.venv/bin/python new/toolbox/verify_rootfs.py --reproducible
```

该命令重建两次归档并与 manifest 比对。跨构建机复现要求相同的 CPython 发行包、依赖版本与
glibc；manifest 的 `build` 字段记录实际使用的版本。

## 校验

```bash
cd new/toolbox
sha256sum -c SHA256SUMS
.venv/bin/python verify_rootfs.py
```

`verify_rootfs.py` 检查 `VERSION` 与 manifest 一致、归档大小与 SHA256、成员元数据归一化与排序、
必需路径齐全，以及不含 `container/agent/server`、`proxy_runner.py`、`__pycache__`、`*.pyc` 和
宿主机家目录。

## 部署

1. 把 `agent-rootfs.tar.gz`、`agent-rootfs.manifest.json`、`SHA256SUMS`、`VERSION` 与
   `verify_rootfs.py` 一并拷到部署目录，例如 `/opt/agent-toolbox/`。`verify_rootfs.py` 只依赖标准库，
   可单独拷走用于部署校验。
2. 在部署目录执行 `sha256sum -c SHA256SUMS`，再执行 `python3 verify_rootfs.py`。
3. 把归档路径传给 `ContainerConfig(rootfs_archive="/opt/agent-toolbox/agent-rootfs.tar.gz")`；
   配置文件里对应 `container.rootfs_archive`。
4. 运行时每个任务把归档解压到自己的任务目录（`Rootfs.prepare`），只读挂载为容器根目录；
   摘要校验发生在发布/部署环节。归档缺失或解压失败时 fail-closed 抛 `ContainerUnavailableError`。

## root 集成验证

容器启动需要 root 与 `bwrap`：

```bash
sudo -n env PYTHONPATH="$PWD/new" \
  AGENT_CONTAINER_ROOTFS="$PWD/new/toolbox/agent-rootfs.tar.gz" \
  "$PWD/.venv/bin/python" -m pytest new/tests/test_blackbox_container_integration.py -q
```

集成测试覆盖 `/bin/echo`、容器内 Python、`RLIMIT_NPROC`/`RLIMIT_AS`、`python_script`、
Agent 初始化（服务端/容器/插件挂载）、技能只读挂载与插件代理调用；非 root 或未设置
`AGENT_CONTAINER_ROOTFS` 时自动跳过。

不需要 root 的发布检查：

```bash
PYTHONPATH=new .venv/bin/python -m pytest new/tests/test_blackbox_toolbox_release.py -q
```

设置 `AGENT_TOOLBOX_REPRODUCE=1` 时，发布检查会额外重建两次验证可复现性。

## 版本流程

内容、依赖或构建规则变化时：更新 `VERSION`，重新构建，运行 `--reproducible` 与发布测试，再更新
部署目录。manifest 的 `sha256` 是权威摘要，`SHA256SUMS` 是它的 `sha256sum` 形式。
