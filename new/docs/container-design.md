# 容器的实现方案

本文说明容器的实现方案。文件助手、调用方核对、纯数据换算、bwrap 参数组装、工具环境解压、任务身份、常驻进程、客户端代理、命令执行、rlimit 与无网预检已实现；已用 root 系统用户模式与非 root 用户命名空间模式，在仓库内工具环境上实测 `echo`、`python3`、`python_script`、插件 `get_client()` 调用、暂停恢复与回收。

## 一、已经确认的事实

以下内容都在这台机器上实际运行确认过。

| 事实 | 影响 |
| --- | --- |
| bwrap 0.12.0 可以运行 | 可以用 bwrap 创建隔离环境 |
| 这台机器可以免密码使用 sudo | root 系统用户模式可创建专用用户、设置文件属主 |
| 非 root 用户可创建 user namespace（`user.max_user_namespaces > 0`） | 非 root 模式可用；被内核禁用时 `Container.probe()` 与 `start()` 以 `ContainerUnavailableError` 拒绝 |
| 宿主已用线程数 > 128 时，启动 bwrap 前设 `RLIMIT_NPROC=128` 会让命名空间创建 `EAGAIN` | 非 root 模式把限额放到 bwrap 内部、用户命令之前设置（见第五节） |
| 网络命名空间在普通权限下不能使用 | 网络隔离由 bwrap 处理，见第六节 |
| 隔离环境有自己独立的 `/tmp` | 任务目录不能放在宿主机的 `/tmp` 下 |
| 任务的专用用户读不了当前用户 home 目录下的文件 | 容器用的解释器和代码不能放在 home 目录下 |
| `new/` 下部分源码、测试与文档的权限是 600 | 其他用户不能读这些文件，见第七节 |

## 二、已确定的设计

- 一个任务对应一个容器，容器随任务启动而启动，随任务结束而停止。
- 容器有一个常驻进程，在任务期间一直运行。
- 容器内每个任务一个独立的 uid/gid。root 下由真实系统用户承载；非 root 下只是 bwrap 用户命名空间内的数字，不写 `/etc/passwd`，不 `chown`，任务结束宿主零残留。两种模式由 `TaskUser.create()` 按 `os.geteuid()` 自动选择，`ContainerConfig.require_system_user=True` 可强制只允许系统用户模式。
- 工具环境重新制作一个全新的。
- 网络访问由容器控制开关，默认不允许访问。

## 三、整体结构

```
宿主机                                     任务容器（任务 uid/gid）
┌──────────────────────────┐              ┌──────────────────────────────┐
│ Task                     │              │ 常驻进程                     │
│  └─ Container ───────────┼──命令──────▶ │  接收命令，在隔离环境里执行  │
│                          │ ◀──输出───── │  并把输出返回                │
│ 任务服务端（插件）        │              │                              │
│  ▲                       │ ◀──插件调用─ │ 客户端代理                   │
│  └───────────────────────┼──────────────│  转发插件调用                │
└──────────────────────────┘              └──────────────────────────────┘
```

一个任务的容器由两部分组成，都在任务期间一直运行：

| 部分 | 运行身份 | 作用 |
| --- | --- | --- |
| 常驻进程 | root：本任务专用用户；非 root：后端自身用户 | 接收要执行的命令，在隔离环境里执行，返回输出 |
| 客户端代理 | root：本任务专用用户；非 root：后端自身用户 | 把插件调用转发给宿主机上本任务的服务端 |

工具代码把命令交给常驻进程，把插件调用交给客户端代理。任务代码本身永远在 bwrap 内，以任务 uid/gid 运行。
两种模式下，任务都只能经本任务的代理连到本任务的服务端（见第六节）。

## 四、生命周期

### 启动

1. 分配任务身份：root 创建专用系统用户（用户名由任务标识生成）；非 root 在进程内分配 `65536..131071` 内未被占用的 uid/gid（同起始槽并发不重复，`drop()` 后可复用）。
2. 在 `base_dir` 下创建本任务的目录（`0700`）。root 把属主设为专用用户；非 root 保留后端用户属主。
3. 准备工具环境（目录产物直接引用；归档按摘要共享解压，见 `rootfs.py`）。非 root 随后用与正式执行相同的 bwrap 做一次无网预检。
4. 启动任务的服务端，套接字文件放在本任务目录之外的公共位置，属主设为专用用户，权限 600。
5. 启动常驻进程和客户端代理，记下它们的进程号。
6. 把代理进程号和**宿主**用户号交给服务端，用于核对调用方（非 root 下即后端用户，`CallerCheck.allowed_uid` 由此而来）。

任何一步失败都报错，不在宿主机上直接运行；失败路径会回收已创建的用户、目录、常驻进程、客户端代理、服务端与容器对象状态，重复 stop 保持幂等。

### 运行

工具需要执行命令时，把命令交给常驻进程。常驻进程每次新建一个隔离环境来执行这条命令，
命令结束后隔离环境被回收。常驻进程本身一直运行。

### 停止

1. 从服务端撤销代理进程号。
2. 停止常驻进程和客户端代理。
3. 删除本任务的目录；root 另删专用用户，非 root 只释放进程内的身份编号。

`stop()` 用 `ExitStack` 逆序回收：任一步抛错仍继续释放其余资源并重置对象，任务可重试。工作区内被任务改成 `0` 权限的真实子目录会先恢复属主权限再删除；符号链接不被跟随、目标不被修改。

## 五、容器类

```python
class Container:
    def start(self, server_location, *, caller_check=None, server_socket=None): ...
    def run(self, command, cwd=None, timeout=None, env=None) -> ExecResult: ...
    def run_python(self, code, timeout=None) -> ExecResult: ...
    def stop(self): ...
```

| 方法 | 作用 |
| --- | --- |
| `probe` | 无网、无技能、无 RPC、无工作区的一次真实 bwrap 检查；不建系统用户、不启动常驻服务，失败抛 `ContainerUnavailableError`，结果不缓存 |
| `start` | 按第四节完成启动的六步 |
| `run` | 把命令交给常驻进程执行，返回退出码、标准输出和标准错误 |
| `run_python` | 把一段 Python 代码交给常驻进程执行，供「执行 Python 代码」工具使用 |
| `stop` | 按第四节完成停止的三步 |

常驻进程每次执行命令时，新建的隔离环境配置如下：

| 配置 | 取值 |
| --- | --- |
| 运行的用户 | 本任务的 uid/gid（root：系统用户；非 root：`--unshare-user --uid N --gid N` 映射） |
| 隔离的范围 | 进程、主机名、进程间通信，各自独立 |
| 根目录 | 工具环境，只读（`--ro-bind`） |
| 工作目录 | 本任务的工作目录，可读写 |
| `/tmp`、用户目录 | 独立的临时空间，命令结束后消失 |
| 环境变量 | 只保留指定的几项，其余清空 |
| 运行时长 | 由超时控制，超时后结束整个隔离环境 |

非 root 模式把 `RLIMIT_NPROC`/`RLIMIT_AS`/`RLIMIT_CORE` 放到 bwrap **内部**、用户命令之前设置并回读（复用逐调用内核的 `_RESOURCE_HELPER`）：后端进程自身的线程数往往已超过任务上限，在外部先设会让 `unshare(CLONE_NEWUSER)` 失败。root 模式沿用外部启动器。

非 root 模式下 `/tmp/agent` 只读挂载独立的 `rpc/` 目录（仅含 `client.sock`），任务看不到 `resident.sock`、代理进程代码、日志或其他任务目录。root 模式保留原来的整目录可写挂载。

主线 `Container` 在设置 `AGENT_CLIENT_SOCKET` 时，root 和非 root 都将 `container/incontainer` 的轻量客户端只读挂到 `/tmp/agent-client`，通过 `PYTHONPATH` 优先导入。这让旧工具镜像中的脚本也能直接读 `msg.sender.name`，无需挂载宿主的插件实现。

`Exec.build` 的当前参数顺序：只读绑定工具环境为根目录，`/dev`、`/proc`、`/tmp` 与用户目录使用临时空间，工作目录绑定到 `/workspace`，设置 `--chdir`，取消共享 PID/IPC/UTS，关闭网络时增加 `--unshare-net`，随后 `--clearenv` 并逐项 `--setenv`，额外挂载按可写性使用 `--bind` 或 `--ro-bind`，最后用 `--` 分隔命令。参数级测试与 root + bwrap 集成验证均已覆盖。

## 六、只允许本任务的容器调用

服务端在宿主机上运行。需要保证一个任务的容器不能调用另一个任务的服务端。

下面是四种做法的实测对比。

| 做法 | 能否拦住其他任务 | 是否需要 root | 实测结果 |
| --- | --- | --- | --- |
| 1. 只靠套接字文件权限 600 | 不能 | 不需要 | 同一用户下启动的其他进程可以直接调用 |
| 2. 服务端核对调用方的用户号 | 不能 | 不需要 | 同一用户下启动的其他进程用户号相同，调用被接受 |
| 3. 在容器里把进程映射成专用用户号 | 不能 | 不需要 | 服务端读到的仍是宿主机上的真实用户号，映射不起作用 |
| 4. 容器以真实的专用系统用户运行 | 能 | 需要 | 其他用户连接时被拒绝，专用用户可以连接 |

**root 模式采用做法 4。** 它需要 root 权限，用来创建专用用户和设置文件属主。

**非 root 模式不能依赖用户号**：所有任务的后端文件与代理都是同一个宿主用户（做法 2 的局限）。此时真正的边界是三道，均已在非 root 下实测：

1. 任务代码只在 bwrap 内，mount namespace 使它看不到其他任务的目录。
2. 服务端 `CallerCheck` 按代理 **pid 白名单** 放行；用户号只作纵深防御。
3. 代理本身也核对首跳：`SO_PEERCRED` 的 uid/gid 必须等于后端用户，且该进程的 `/proc/<pid>/uid_map`、`gid_map` 必须恰好是本任务的 `N → 后端用户` 单行映射。宿主上同用户的无关进程即使连上 `client.sock` 也会被拒绝。

做法 3 的观察仍然成立：映射只对容器内部有效，服务端读到的是宿主用户号——所以非 root 模式不把映射当鉴权依据。

### 核对方式

因为有了常驻进程，服务端可以同时核对进程号和用户号。**已验证。**

| 检查项 | 取值 | 实测结果 |
| --- | --- | --- |
| 用户号 | 必须等于本任务的宿主用户号（root：专用用户；非 root：后端用户） | 不符合时被拒绝 |
| 进程号 | 必须是本任务的客户端代理 | 经过客户端代理的调用被接受，同一用户下的其他进程被拒绝（两种模式均实测） |

只核对用户号时，同一个专用用户下的任何进程都能调用。加上进程号核对后，只有本任务的两个常驻进程能调用。

两个任务同时运行时，各自的服务端只登记本任务的插件对象，`CallerCheck` 也只允许本任务的用户号与进程号；
同名方法、不同插件、注销与并发调用均互不串用。宿主 root 连接会被各任务自己的检查按任务拒绝，
只放宽其中一个检查不影响另一个。详见[多任务 RPC 隔离测试](../tests/test_blackbox_plugin_rpc_isolation.py)。

## 七、文件位置和权限

验证过程中确认了几条规则，实现时必须遵守。

| 规则 | 原因 |
| --- | --- |
| 任务目录建在 `/var/tmp` 下 | 普通用户可以在里面创建目录，所有用户都能进入，并且带有防删除位 |
| 任务目录不放宿主机的 `/tmp` 下 | 隔离环境有自己独立的 `/tmp`，放在那里的文件在隔离环境里看不到 |
| 任务目录不放当前用户的 home 目录下 | root 模式下 home 通常是 700，专用用户进不去 |
| 任务目录 `0700`，属主为任务用户（root）或后端用户（非 root） | 常驻进程要在里面创建套接字文件；`0700` 只对其他宿主用户有效，不区分同用户任务 |
| 非 root 的 `rpc/` 目录 `0700`、`client.sock` `0600`，只读挂入沙箱 | 沙箱只需连 socket；目录内的其他文件不可见 |
| 工具环境放在任务目录里 | 专用用户读不了 home 目录下的解释器和依赖 |
| 服务端的套接字文件属主是专用用户，权限 600 | 只有专用用户能连接 |

`new/` 下部分源码、测试与文档的权限是 600，其他用户不能读；这些文件保持现有权限，不改为 644。
工具环境里只安装容器内客户端，见第九节。复制客户端时把它设为所有用户可读。

## 八、网络访问

网络访问由容器控制开关，默认不允许访问。

| 设置 | 效果 |
| --- | --- |
| 不允许访问网络（默认） | 容器里的工具不能发起任何网络请求 |
| 允许访问网络 | 容器里的工具可以直接访问网络 |

开关在创建容器时设置，对整个容器生效。网络限制不通过插件实现，插件不参与网络的开关。

开网且宿主有 `/etc/resolv.conf` 时，`Exec` 在绑定只读根后再只读挂载该文件。共享压缩包解包或复用旧缓存时只补缺失的空挂载点，不覆盖镜像配置；关网时不挂宿主 DNS。直接使用目录或只读文件系统镜像时，应在制作镜像时预留该文件。

两种设置下，容器与宿主机之间的通讯都不受影响，因为它走的是 Unix 套接字，不经过网络。

**已验证**：开关关闭时，容器访问网络被拦住；开关打开时，容器可以访问网络。开关关闭时，
容器通过 Unix 套接字与宿主机通讯正常。

### 技能资源的挂载合同

启用的技能目录只读映射到 `/skills/<name>`，由 `SkillRegistry.mounts_for` 生成 `DirectoryMount`，再通过 `Container.set_skill_mounts` 声明。停用后，后续执行不再提供该 user 技能资源。脚本只能在任务容器中执行，仍受容器网络与资源设置约束；不会借插件交回宿主机执行。

工具环境仍只安装客户端及其依赖；技能作为额外的用户资源挂载，不把宿主机 Agent、插件处理代码或服务端代码复制进去。技能目录由 `SkillRegistry.mounts_for` 生成只读 `DirectoryMount`，经 `Container.set_skill_mounts` 进入 `Exec.mounts` 的实际挂载参数；root 恢复测试已确认容器内 `/skills/demo` 存在。

## 九、需要新建或修改的文件

| 文件 | 内容 |
| --- | --- |
| `container/container.py` | 按第五节改写 `Container` |
| `container/resident.py` | 常驻进程：接收命令并在隔离环境里执行 |
| `container/user.py` | 任务身份：root 创建/删除系统用户；非 root 分配/释放命名空间内 uid/gid；`child_identity()` 决定子进程是否 `setuid` |
| `container/rootfs.py` | 解压本任务专用的工具环境 |
| `container/workspace.py` | 创建本任务的工作目录 |
| `container/exec.py` | 组装 bwrap 的启动参数 |
| `container/env.py` | 清理环境变量 |
| `container/limits.py` | 进程数、内存等资源限制 |
| `container/cleanup.py` | 回收隔离环境及其子进程 |
| `container/errors.py` | 容器模块的异常类型 |
| `container/agent/client/proxy.py` | 客户端代理：转发插件调用 |
| `container/agent/server/caller_check.py` | 同时核对进程号和用户号 |
| `container/agent/server/task_server.py` | 套接字文件放在私有目录，权限 600 |

另外需要一个制作工具环境的脚本，把以下内容打包进去：

- Python 解释器
- Pyro5
- 容器内客户端
- 常用的命令行工具

工具环境里只安装容器内客户端，不安装项目的其他部分。容器内客户端指客户端代理和它依赖的
`container/agent/client/` 下的代码，不包含 `container` 包的其余部分，也不包含 `agent/` 目录。

## 十、目前的状态

`Limits` 的资源值、`Env.build`、`Workspace` 的路径/创建/写入/删除、`Rootfs.ready/prepare/remove`、`Exec.available`/`build`/时限与输出、`Container.set_skill_mounts` 与启动前置检查、`CallerCheck` 的进程/用户核对已实现。`Container.start/run/run_python/stop/alive`、`TaskUser.create/drop/owns`、`ResidentProcess`/`ResidentHandle` 与 `ClientProxy`/`ClientProxyHandle`/`get_client` 已实现。客户端代理以任务用户子进程运行，任务目录映射到容器 `/tmp/agent`；`RLIMIT_NPROC` 与 `RLIMIT_AS` 由启动器设置，命令继承。`Rootfs.prepare` 只接受 tar/tar.gz，目标目录已存在时报错。容器内命令通过 bwrap 执行；专用用户需要 root。工具环境由 `new/toolbox/build_rootfs.py` 确定性生成；版本、摘要与可复现构建见 [工具环境 README](../toolbox/README.md)（`VERSION`、`SHA256SUMS` 与 `agent-rootfs.manifest.json` 记录版本和 SHA256，`verify_rootfs.py` 校验结构与两次重建一致性）。
容器启动失败由 `Container._cleanup_on_failure` 与 `_reset_state` 回收用户、目录、常驻进程、代理、服务端与活引用；Agent 级启动失败由 `Agent._discard_startup_runtime` 关闭服务端并清空 mount。root 集成测试覆盖 rootfs 缺失、损坏归档、用户创建失败、代理立即退出、启动中途异常、Agent 级失败与代理被 kill 七种路径。[容器失败清理测试](../tests/test_blackbox_container_failure_cleanup.py)
PAUSED 存档触发 `Agent.from_file` 时，容器、服务端、代理与任务身份由恢复装配重新创建；已用 root 与非 root 两种模式验证恢复后不自动运行且 `resume` 可继续。

非 root 模式的验收见 [test_blackbox_container_nonroot.py](../tests/test_blackbox_container_nonroot.py)：并发同槽分配不重复、`chown` 零调用、容器内 uid ≠ 宿主且 `setuid(0)` 被拒、根目录只读、限额回读、两任务 RPC 互不串用、无关进程经代理被拒、`stop()` 幂等并在清理异常时仍释放身份、只读子目录可回收、`probe()` 无残留、userns 被内核拒绝时在启动代理前失败、非 root 不自动 `mount -o loop`。

| 类 | 文件 |
| --- | --- |
| `Container` | `container/container.py` |
| `ResidentProcess`、`ResidentHandle` | `container/resident.py` |
| `ClientProxy`、`ClientProxyHandle` | `container/agent/client/proxy.py` |
| `TaskUser` | `container/user.py` |
| `Rootfs` | `container/rootfs.py` |
| `Workspace` | `container/workspace.py` |
| `Exec` | `container/exec.py` |
| `Env` | `container/env.py` |
| `Limits` | `container/limits.py` |
| `Cleanup` | `container/cleanup.py` |
| `ContainerConfig`、`ResourceLimits`、`ExecResult` | `container/types.py` |
| 容器模块的异常类型 | `container/errors.py` |
| `CallerCheck` | `container/agent/server/caller_check.py` |

`Container.start` 需要传入本任务服务端的地址，用来启动客户端代理。

原先按普通容器概念创建的 `image.py`、`network.py`、`mount.py`、`init.py`、`runtime/`，以及客户端的 `submit.py`、`query.py` 已删除。
网络开关已经由 `ContainerConfig.network` 负责，额外的目录挂载已经由 `Exec.mounts` 负责。

## 十一、已确定的事项

1. `new/` 下的文件保持现有权限。工具环境里只安装容器内客户端，复制时把客户端的文件设为所有用户可读。
2. 网络访问由容器控制开关，默认不允许访问。网络限制不通过插件实现。
3. 启动失败与 `stop` 都执行资源清理，容器对象不保留指向已回收资源的活引用，失败路径可以重试。


## 十二、按调用隔离的容器内核（TaskContainer / CallScope）

公共入口是自包含的 `agent_core.container` 包（仅标准库与包内相对导入）：
`agent_core/container/kernel.py` 提供冻结契约 §3.6 的逐调用内核；`agent_core/container/types.py` 定义
`NetworkPolicy`、`ResourceLimits`、`ToolboxRef`、`RuntimePolicy`、`CallScope`、
`CaptureRequest`/`CaptureResult` 与 `OpaqueWorkspaceHandle`/`PtyHandle` 协议；
`agent_core/container/handles.py` 提供 `DirectoryWorkspaceHandle` / `PathWorkspaceHandle`。
旧的 `new/container` 路径保留 legacy `Container`，并对新内核符号提供兼容重导出。
传统 `Container`（任务身份 + 常驻进程 + Pyro5 插件 RPC）保留给既有测试与 pentest-agent 的 `SandboxService`；
它现在在 root 与非 root 下均可运行（见第四至七节）。逐调用内核不使用它，也不把真实 UID/root/插件 RPC 作为运行前提。
非 root 的 `ResidentProcess` 复用逐调用内核的 `_RESOURCE_HELPER` 设置限额。两者的插件协议不同：只有逐调用内核使用 `agent_core/incontainer` 的能力通道客户端。

### 所有权与接口

```python
class TaskContainer:
    async def start(self, *, rootfs_ref: ToolboxRef, runtime_policy: RuntimePolicy | None = None) -> None: ...
    async def open_call(self, scope: CallScope) -> CallSandbox: ...
    async def console(self, *, task_id: str, operator_request_ref: str, network: NetworkPolicy,
                      limits: ResourceLimits, pty: bool = False) -> CallSandbox: ...
    async def close(self) -> None: ...
```

- 任务持有基础 toolbox rootfs（`ToolboxRef.archive` 由内核解压并持有；`directory` 由调用方持有）、
  任务根目录与事件探针；`start` 无缓存探测 bwrap 选项与固定 toolbox Python helper，缺失/失败即
  `ContainerUnavailableError`，绝不在宿主执行。
- `open_call` 只接受信任调用方构造的 `CallScope`：工作区必须是实现 `open_fd()/identity()/handle_id`
  的不透明句柄，内核在 `open_call` 与每次 `exec`/`capture_http`/`open_pty` 前重新核对目录 FD 与
  device/inode，缺失、非目录或漂移 fail-closed。读层/技能用只读 `DirectoryMount`（源须为真实目录，
  目标不得是 `/`、`/workspace`、`/etc`、解析文件、`/tmp` 等保留路径或重复目标）。
- `CallScope` 的 `network`、`limits`、`env_allowlist`、`pty`、`readonly_layers` 逐次生效；每次
  `exec`/`capture_http`/`open_pty` 都新建短生命周期 bwrap（`--unshare-user --unshare-pid --unshare-ipc
  --unshare-uts`，可选 `--unshare-cgroup-try`，只读 rootfs，私有 `/tmp`、`/home/sandbox` 与
  `/dev/shm` tmpfs）。
- 若 toolbox rootfs 含 `home/sandbox/.cache/ms-playwright`，每次调用在私有 HOME tmpfs 内只读挂载到
  `/home/sandbox/.cache/ms-playwright`，并固定注入 `PLAYWRIGHT_BROWSERS_PATH=/home/sandbox/.cache/ms-playwright`
  与 `TERM=xterm-256color`；浏览器层路径缺失/符号链接/非目录 fail-closed，兄弟调用共享只读二进制但不共享
  HOME profile/cookie/cache。
- 工作区与只读层使用 `--bind-fd` / `--ro-bind-fd`，`O_NOFOLLOW` 打开并在父进程 spawn 后关闭；
  固定 toolbox Python3 `-I -S` helper 在目标命令前于新 user namespace 内读回 `/workspace`
  device/inode、`/home/sandbox` 与 `/dev/shm` tmpfs，并设置/读回硬 `RLIMIT_NPROC`、`RLIMIT_CORE`、`RLIMIT_AS`。
- `NetworkPolicy.NONE` 加 `--unshare-net`，不挂载后端解析文件；`SHARED_BACKEND` 共享宿主网络，
  只读挂载 `RuntimePolicy.resolv_conf`/`hosts`（默认后端 `/etc/resolv.conf`、`/etc/hosts`）；
  rootfs 目标必须是普通非符号链接文件，任一源/目标缺失或不可读即 fail-closed。
- `env_allowlist` 允许固定 `PATH/HOME/USER/LANG/PWD/PLAYWRIGHT_BROWSERS_PATH/TERM`，其中
  `PLAYWRIGHT_BROWSERS_PATH`、`TERM` 始终按固定值注入；`--clearenv` 后显式设置，宿主环境、密钥与动态
  加载变量不进入沙箱。`cwd` 必须位于 `/workspace`。
- `exec` 返回 `ExecResult.extra` 携带 `task_id/call_id/node_id/branch_id/visit`、`workspace_handle`、
  `device`/`inode`（兼容 `workspace_device/workspace_inode`）、`network`、`limits`/逐项 limits 读回、
  `browser_layer` 与只读挂载/私有 HOME/`/dev/shm` 读回元数据。超时/输出超限/取消/close 全部终止并回收
  整个进程组后返回失败或传播取消；`close` 幂等，清理失败保留引用可重试；外部 `RuntimePolicy.task_root`
  不归内核所有，`console`/PTY 在 `/workspace` 可见其节点目录，`close` 永不删除外部根。
- `capture_http` 使用同一隔离入口内的固定 toolbox Python HTTP helper；`CaptureRequest` 支持有界
  `cookie_snapshot`（Netscape cookie 字节，最大 64 KiB）与 URL/方法/头/正文/超时校验（凭据 URL、控制字符、
  HEAD 正文、头数量/总字节超限 fail-closed），输入总量不得超过输出预算；`CaptureResult` 返回
  `cookiejar`（含快照与 Set-Cookie 更新，按预算截断并标记 `truncated`）、`headers`/`body` 以及同 `exec`
  的 `extra` 隔离元数据（失败结果也带 extra）。`open_pty` 仅在 `scope.pty=True` 时允许，PTY 以同一
  bwrap 隔离与 helper 启动并受输出上限约束；`console` 绑定任务根目录、走同一内核与同样的网络/资源/PTY 规则。
- 安全解包：`extract_toolbox(archive, target, digest=...)` / `prepare_toolbox_directory(...)` 逐成员
  把绝对符号/硬链接按成员目录改写为 rootfs 内相对目标（根内解析校验），再用 `tarfile.data_filter`
  拒绝其余路径/链接/特殊文件逃逸，写 `.rootfs-source-digest` 标记；`toolbox_archive_digest`、
  `toolbox_directory_digest`、`verify_toolbox_archive`、`verify_toolbox_directory`、`verify_toolbox_digest`
  是归档/目录可复用摘要入口，`ToolboxRef.digest` 在 archive 与 directory 两种来源都生效。
- 容器内核不提供宿主插件 RPC、业务写通道或模型指定的挂载源；脚本/命令结果只是待核查输出。

### 状态与测试

`new/tests/test_blackbox_container_percall.py` 在真实 bwrap + `new/toolbox/agent-rootfs.tar.gz` 上运行
（本机非 root uid=1000、unprivileged user namespace 可用，9 项全部通过）：
兄弟/父工作区不可见与 `..`/符号链接逃逸失败、私有 HOME/`/tmp`、只读 rootfs 与技能层写拒绝、
逐次 network/DNS（shared 访问本地靶场、none 拒绝且不继承解析文件、缺失 resolv/hosts/rootfs 目标 fail-closed）、
硬 limits 读回、句柄漂移/坏 FD fail-closed、超时/取消/输出超限/close 回收进程树、
PTY 与 console 同内核策略、缺失 bwrap/rootfs/helper 及伪 bwrap 失败不降级宿主。
`new/tests/test_blackbox_container_t20.py` 覆盖：绝对符号/硬链接安全解包与其他逃逸拒绝、归档/目录
摘要与缓存复用、浏览器层只读挂载与 `/dev/shm`/固定环境、cookie snapshot/cookiejar 有界语义与捕获输入
校验、外部 task_root 的 console/PTY 可见节点目录及可重试 close 不删外部根；并用真实产品 `toolbox-rootfs`
归档在非 root 单测进程内完成解包、Python 执行、浏览器层、捕获与外部任务根 console/PTY 回归。
既有 root 集成/失败清理/恢复测试保留，作为旧 `Container` 路径回归。
