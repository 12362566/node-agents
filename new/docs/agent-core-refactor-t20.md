# 容器内核 t20：真实 toolbox、浏览器层、捕获 cookie jar 与外部 task_root

> 对应 `tasks/runtime-agent-core-refactor-*` t20，公共入口 `agent_core.container`。

## 1. 真实 toolbox 安全解包与摘要入口

- `extract_toolbox(archive, target_dir, digest=None)` 逐成员解包：绝对符号链接/硬链接按成员所在目录
  改写为 rootfs 内相对目标（解析后必须仍在 rootfs 根内），随后调用 `tarfile.data_filter` 拒绝
  `..`/绝对成员路径/逃逸链接/特殊文件；拒绝归档伪装 `.rootfs-source-digest`。失败清理未完成目录。
- 解包成功后写入 `.rootfs-source-digest`（归档 sha256）。`prepare_toolbox_directory(archive, target, digest=None)`
  在摘要与必需目录校验通过时复用已有目录，否则解包到 staging 后原子替换；供产品缓存与容器启动共用。
- 可复用摘要入口：`toolbox_archive_digest(path)`、`toolbox_directory_digest(path)`、
  `verify_toolbox_archive(path, digest)`、`verify_toolbox_directory(path, digest)`、
  `verify_toolbox_digest(path, digest)`（按归档/目录自动分派）、`normalize_toolbox_digest`。
- `TaskContainer.start` 的 `ToolboxRef.archive` 解包前校验 digest；`ToolboxRef.directory` 在提供 digest 时
  校验目录摘要标记；产品真实 677MB toolbox 归档（40856 成员、221 绝对符号链接、1 硬链接）已回归。

## 2. 每次调用隔离（浏览器工具层、/dev/shm、固定环境）

- 每次 `exec`/`capture_http`/`open_pty` 都新建 bwrap：私有 `/tmp`、`/home/sandbox`、`/dev/shm` tmpfs；
  rootfs 只读挂载于 `/`。
- 若 toolbox rootfs 含 `home/sandbox/.cache/ms-playwright`，每调用在私有 HOME tmpfs 下创建 `.cache` 并
  只读挂载浏览器工具层到 `/home/sandbox/.cache/ms-playwright`；路径组件符号链接/非目录 fail-closed，
  启动后浏览器层消失时下次调用 fail-closed。
- 固定环境始终包含 `PLAYWRIGHT_BROWSERS_PATH=/home/sandbox/.cache/ms-playwright` 与 `TERM=xterm-256color`；
  `env_allowlist` 可列固定 `PATH/HOME/USER/LANG/PWD/PLAYWRIGHT_BROWSERS_PATH/TERM`，其余拒绝。
- 固定 toolbox Python3 `-I -S` helper 在命令前读回 `/workspace` device/inode、`/home/sandbox` 与 `/dev/shm`
  tmpfs，并设置/读回硬 `RLIMIT_NPROC/CORE/AS`。
- 兄弟调用共享只读浏览器二进制，但 HOME profile/cookie/cache、`/tmp` 与 `/dev/shm` 均为独立 tmpfs。

## 3. CaptureResult.extra 与受界 cookie jar

- `CaptureRequest` 新增 `cookie_snapshot: bytes = b""`（Netscape cookie 字节，最大 65,536 bytes）；
  `CaptureResult` 新增 `cookiejar: bytes = b""` 与 `extra: dict[str, str]`。
- 请求校验：URL 绝对 http(s)、长度 ≤16384、无空白/控制字符/凭据/非法端口；方法白名单（HEAD 禁止正文）；
  头 ≤256 个、合法 token 名称、值无控制字符（tab 除外）、头总字节 ≤65,536；body bytes/UTF-8 str；
  timeout 有限正数、tls_verify bool；输入总量不得超过输出预算；cookie_snapshot 类型/大小边界 fail-closed。
- 固定 toolbox Python helper 解析 Netscape 快照（包括 `#HttpOnly_` 与 curl 的 0 过期 session cookie），
  发送匹配 Cookie 头，提取响应 `Set-Cookie` 并序列化 Netscape jar；响应体/头/cookie jar 共享输出预算，
  cookie jar 按整行截断并标记 `truncated`。
- `CaptureResult.extra` 与 `ExecResult.extra` 共用读取元数据：`task_id/call_id/node_id/branch_id/visit`、
  `workspace_handle`、`device`/`inode`（兼容 `workspace_device/workspace_inode`）、`network`、
  `max_processes/memory_limit/core_limit/timeout/output_limit`、`limits` JSON、`limits_readback`、
  `mount=bwrap_bind_fd`、`home=private_tmpfs`、`dev_shm=private_tmpfs`、`browser_layer`、`readback`；
  失败结果（协议/网络/解析错误）仍带同一 extra。
- 默认 `isolation=native_bwrap_private_workspace`。

## 4. 外部持久 task_root 与可重试 close

- `RuntimePolicy.task_root` 指向产品持久任务根时内核不拥有该目录：`console`/PTY 以 `--bind-fd` 挂载该根，
  `/workspace/nodes/...` 等节点目录可见；`close` 永不删除外部根。
- `TaskContainer.close` 幂等，仅在全部清理成功后置 `closed`；`close` 中途失败保留引用并抛
  `ContainerUnavailableError`，重试 `close` 可完成剩余清理（含外部 rootfs/task_root 不删除）。

## 5. 测试与验证

- `new/tests/test_blackbox_container_t20.py`（真实 bwrap + agent-core toolbox + 产品真实 toolbox，非 root uid=1000）：
  绝对 symlink/hardlink 改写、逃逸拒绝、归档/目录摘要与缓存复用、浏览器层/`/dev/shm`/固定环境与兄弟隔离、
  捕获 cookie snapshot/cookiejar/extra/输入校验、外部 task_root console/PTY 与可重试 close、真实产品 rootfs
  全链路（Python/浏览器层/捕获/外部任务根）。
- 原有 `test_blackbox_container_percall.py` 回归同步更新固定环境断言；`new/tests` 全量与 `ext/tests`、pyright 留证见交付报告。
