# AGENTS.md — agent-core 工程入口

本文件是这个仓库的权威工程约定与索引。先读完这一页，再按第 7 节的表进入 `new/docs/`。
约定与源码不一致时以源码为准，并把文档改成与源码一致——不要留一条自相矛盾的说明。

## 1. 项目身份

agent-core 是一个**独立、自包含的多 Agent 任务运行时库**。它不依赖、也不服务任何特定上层应用：
调用方装配依赖（模型客户端、工具列表、首节点、保存目录）后直接驱动 `Agent`。

| 层 | 实现 |
| --- | --- |
| 执行内核 | 文件驱动的节点 + 由 LLM 通过 `next_node` 工具自行决定后继节点的编排；不依赖 LangChain / LangGraph |
| 状态 | 进程内 `Task` / `NodeRecord` + pickle 检查点（`task_mgr/store.py`，原子写入、不覆盖旧文件）；没有数据库、没有迁移 |
| 事件 | `EventType` 对象 + 同步 `EventBus`；订阅方决定是否等待，等待型订阅返回 `Verdict`（continue / pause / abort） |
| 工具 | `ToolRegistry` + IO 拦截器（`ScopeCheck` / `DestructiveCheck`）+ `bind` 参数注入 + `python_script` 在每任务 bwrap 容器内执行 |
| 隔离 | 每个任务一个独立 uid/gid（root：专用系统用户；非 root：bwrap 用户命名空间）、一份只读 toolbox rootfs、一个 bwrap 隔离环境（每条命令一个）、一个 Pyro5 Unix 套接字服务端 |
| 扩展点 | `Node` / `Role` / `Plugin` / `GateCondition` / `Arrangement` 五个用户可继承的基类，全部按目录 + 文件路径导入 |
| 职责边界 | 每个节点必须声明 `NodeContract`（职责 / 输入 / 输出 / 工具白名单 / 完成条件 / 必需回执）；职责是注册、执行与拆分的边界，不只是提示词 |

**当前落点**：运行时本体在 `new/`（顶层包 `agent`、`llm`、`events`、`container`、`task_mgr`、`config`），
证据与审查扩展库在 `ext/`（单向依赖核心，核心不导入扩展）。仓库根级的上一代运行时（`src/pentest_agent/`、`contracts/`、`scripts/`、旧 `docs/`、根 README）已于 2026-12-25 删除；
`new/` 是唯一运行时，`ext/` 是它的扩展库。根级只剩 `AGENTS.md`、`pyproject.toml`（pytest/pyright 配置）、`README.md`、`.python-version`、`.gitignore`。

编排入口是 `new/agent/agent.py::Agent`；线程/协程生命周期、保存、暂停/恢复/终止都在这一层，
后续节点全部由 `new/agent/arrange/auto_node/main.py::AutoNode` 推进。
`new/main.py` 是不可运行的草图（引用了不存在的名字），不是入口；真实入口由调用方构造。

## 2. 代码地图（`new/`）

| 目录 | 职责 | 关键入口 |
| --- | --- | --- |
| `agent/` | 入口、编排、节点、角色、插件、技能、上下文与压缩 | `agent.py`、`arrange/`、`nodes/` |
| `agent/agent.py` | 一个任务一个 `Agent`：装配、后台/异步运行、暂停/恢复、终止、保存、`from_file` 重建 | `Agent` / `event()` / `save()` |
| `agent/arrange/` | 编排抽象与默认实现 | `base.py::Arrangement`、`auto_node/main.py::AutoNode`、`gate_conditions.py`、`gates.py` |
| `agent/arrange/auto_node/` | 模型选择解析与节点状态机 | `decisions.py`、`node_state.py`、`next_node_tool.py`、`gate_loader.py` |
| `agent/nodes/` | 节点基类、契约、交接报告、注册表、加载器 | `nodes.py::Node`、`contract.py::NodeContract`、`completion.py`、`registry.py::NodeRegistry`、`loader.py::NodeLoader` |
| `agent/plugin/` | 插件基类、注册表、挂载 | `types.py::Plugin`、`registry.py`、`mount.py::Mount`、`resolver.py` |
| `agent/role/` | 角色基类、注册表、加载器 | `base.py::Role`、`registry.py`、`loader.py` |
| `agent/skills/` | SKILL.md 加载与管理（system 受保护、user 可关闭） | `types.py`、`registry.py`、`loader.py` |
| `agent/context/` | 上下文分段、压缩、摘要 | `types.py::ContextParts`、`compression/compressor.py`、`summary/summarizer.py` |
| `llm/` | 模型客户端、回复、重试、用量、工具 | `llm.py::LLMClient`、`reply.py`、`retry.py`、`usage.py`、`tools/` |
| `llm/tools/` | 工具注册与执行链 | `registry.py`、`base.py`（`python_script`）、`scope.py`、`destructive.py`、`io/`、`bind/` |
| `events/` | 事件对象、契约、总线 | `envelope.py`、`contracts.py`、`bus.py` |
| `container/` | 每任务隔离容器 | `container.py`、`exec.py`、`resident.py`、`rootfs.py`、`user.py`、`workspace.py` |
| `container/agent/` | 容器内插件 RPC（宿主机服务端 + 容器内客户端与代理） | `server/task_server.py`、`server/caller_check.py`、`client/client.py`、`client/proxy.py` |
| `task_mgr/` | 任务、状态、检查点、pickle 存储 | `task.py`、`status.py`、`checkpoint.py`、`store.py` |
| `config.py` | 显式加载的配置（`AGENT_` 环境变量 / TOML / 显式参数） | `Config.load` |
| `gates/` `nodes/` `roles/` | 用户目录的占位与示例（库不内置业务节点、角色、门控） | `nodes/test_nodes/` |
| `toolbox/` | 容器 rootfs 归档的确定性构建与校验 | `build_rootfs.py`、`verify_rootfs.py`、`VERSION` |
| `tests/` | 黑盒测试与长任务夹具 | `test_blackbox_*.py`、`fixtures/long_horizon/` |
| `docs/` | 设计文档与可行性报告 | `foundation-interfaces.md`（索引） |
| `../ext/` | 证据 / 审查扩展库（离线数据、审查角色、只返回结论的数据门控） | `agent_ext/`、`tests/`、`pyrightconfig.json` |
| `pyproject.toml` | `agent_core` 可分发包的清单（仅标准库，`dependencies = []`）；根 `pyproject.toml` 只是 pytest/pyright 配置 | — |

根级模块只有 `config.py`；`main.py` 是草图；`toolbox/` 是构建工具。`agent/nodes/`、`container/agent/`、`tests/` 没有 `__init__.py`，
新文件请沿用现有布局，不要顺手补包初始化而改变导入名。

## 3. 契约（唯一真源）

| 契约 | 位置 | 取值 |
| --- | --- | --- |
| 任务状态 | `task_mgr/status.py::TaskStatus` | `created` / `running` / `paused` / `completed` / `terminated`（完成与终止为终态；强行停止也进 `terminated`） |
| 暂停方式 | `task_mgr/status.py::PauseMode` | `safe` / `immediate` |
| 节点状态 | `agent/arrange/auto_node/node_state.py::NodeState` | `pending` / `running` / `paused` / `limited` / `finished` / `aborted` / `forked`；终态由 `FINAL_STATES` 冻结 |
| 节点结果 | `agent/nodes/nodes.py::NodeOutcome` | `finished` / `paused` / `aborted` / `limited` |
| 编排选择 | `agent/arrange/auto_node/decisions.py::DecisionKind` | `create_node` / `wake` / `join` / `renew` / `split` |
| 任务面板 | `agent/arrange/auto_node/board.py::TaskBoard` | `board_read` / `board_post` / `board_suggest`，按实例白名单绑定，只提建议，不直接调度 |
| 节点契约 | `agent/nodes/contract.py::NodeContract` | `objective` / `inputs` / `output` / `allowed_tools` / `completion` / `required_tools`（后两者可为空，`required_tools` 必须是 `allowed_tools` 的子集） |
| 交接报告 | `agent/nodes/completion.py` | `completed` / `changes` / `verification` / `unresolved` 四字段；无效总结走 `fallback` 并标注 |
| 处理意见 | `events/envelope.py::Verdict` | `continue` / `pause` / `abort`，按 `VERDICT_STRICTNESS` 合并取最严 |
| 事件类型 | `events/contracts.py::EventTypes` 与 `BUILTIN_CONTRACTS` | 21 个内置类型（`task` ×2、`node` ×5、`llm` ×5、`tool` ×2、`plugin` ×2、`container` ×2、`gate` ×1、`context.compress` ×2）；新增事件必须登记必填字段。五种模型事件 必带 `request_id`（一次逻辑调用一个，重试共用）与 `attempt`；`llm.reasoning.delta` / `llm.content.delta` 必带 `task_id`、`node_id` 和非空文本 `delta`；`llm.finished` 另必带 `status`（`succeeded` / `failed`）、`error_type`、脱敏的 `error_message`、`status_code`、`will_retry`、`backoff_seconds`；`chat` 与 `chat_stream` 同序：started → 零到多条分片 → 可选 usage → finished。`will_retry` 取自 `RetryPolicy.should_retry`：传输层失败按类型识别（内置 `ConnectionError` / `TimeoutError` 与 `openai.APIConnectionError`，沿 `__cause__` 向下查），不按异常类名匹配 |
| 来源种类 / 提示位置 | `agent/arrange/gates.py` | `SourceKind` = `event` / `tool`；`HintMode` = `mount` / `io` / `both` |
| 技能种类 | `agent/skills/types.py::SkillKind` | `system` / `user` |

- 状态机用 `can_transition` / `transition` 显式校验，非法迁移直接报错；`Task` 与 `NodeRecord` 各有一张迁移表。
- 事件类型必须是 `EventType` 对象，不接受字符串；`require_event_type()` 与 `EventBus.subscribe()` 都会拒绝脏值。
- 改上表任一项等于改协议：同步 `docs/` 对应设计文档与 `tests/` 里的契约测试。
- `NodeContract` 缺失在三个入口都会报错：`NodeRegistry.register`、`Node.__init__`、`Agent.initialize`；不要用提示词代替声明。

## 4. 架构不变量

以下是代码当前的实际形状。改动必须与它们一致；要动不变量本身，先改文档与验证再改代码。

1. **节点行动只走原生 tool calling。** 模型要求调用的工具由 `Reply.tool_calls` 产生，`Node._execute_pending_tools` 逐个执行并把结果写回对话（`tool_call_id` 对齐）；不手工分派、不做语义 action 映射。
   - 编排本身也是原生 tool calling：`next_node` 是唯一交给模型的编排工具（`next_node_tool.py::NextNodeTool.spec()`），解析出来的是 `Decision` 列表，不合法就记 `rejected` 而不是硬塞进执行。
   - 插件公开业务方法按定义二选一：`@plugin_method("native")` 仅供原生工具入口，不开放 RPC；显式 `container` 和未标注方法仅经容器客户端调用，不进入 `ToolRegistry`，也不经过 IO 拦截器。
2. **判定权在 LLM。** 下一步做什么、给什么输入、轮次用完是续租还是拆分，都由模型的选择决定；程序只做合法性校验与执行。
   - 但**交付合格不由模型自称**：`Node.check_result` 校验 `required_tools` 的成功回执与非空交付物，缺一即 `ABORTED`；`required_tools` 全部取得成功回执后，该节点的工具视图清空，防止反复调用凑数。
   - 输入同样受限：`NodeContract.check_inputs` 在 `start_node` / `fork_node` / `restore_state` 拒绝超界字段；下游要原文时用 `{"$result": "<node_id>"}` 引用已完成节点的结果，编排模型不转述全文。
3. **隔离不降级。** 命令一律经 bwrap：只读 rootfs、可写工作区、`network` 默认关、每任务独立 uid/gid、临时 `/tmp`；容器或工作区不可用时报 `ContainerUnavailableError`，绝不回退宿主机。root 下任务是真实系统用户；非 root 下 uid/gid 只是用户命名空间内的数字（不 `useradd`/`chown`），鉴权靠代理 pid 白名单 + 代理首跳的凭据与 `uid_map` 核对，不能靠宿主用户号。`Container.probe()` 用同一 bwrap 做无网真实检查，结果不缓存。`python_script` 同样在容器内常驻进程里执行。
4. **插件调用按任务隔离、按调用方核对。** 每任务一个 `TaskServer`（Unix 套接字，权限 600，Pyro5 daemon 内嵌主进程），`CallerCheck` 按「本任务常驻进程 / 代理进程」的 pid + uid 放行；未挂载的插件不存在，所以调用不了。
5. **外部效果不伪装。** 立即暂停与强行停止都**不回滚**已发生的效果；被中断或未执行的调用记入 `NodeCursor.unknown_tool_ids`，恢复时只投递尚未消费的输入（`inputs_delivered`），不重放任何已完成或结果未知的工具调用。
6. **完成需要最后一次询问。** 「队列为空」不等于任务结束：`AutoNode` 必须再问一次模型，模型不再调用 `next_node` 才置 `final_check_done` 并结束（`is_done()`）。
7. **两种工具来源合并，冲突即报错。** `ToolRegistry.merged()` 先公共后节点声明，同一声明引用保留首次，同名不同定义抛 `ToolConflictError`；合并视图保留统一 IO 配置，且不改动共享注册表。
   - 合并后再按 `contract.allowed_tools` 裁剪工具视图：模型看不到白名单外的工具，运行时也会拒绝调用（`Node._execute_pending_tools` 按 `_available_tools()` 校验），白名单外不存在「先调再说」。
   - `specs_for_model` 校验工具说明里的 `name` 必须等于登记名，避免用另一个工具的名字描述可执行工具。
8. **技能只承载文本与只读资源。** `SKILL.md` 只读解析（front matter + 正文），`system` 技能不能关闭或删除（`SystemSkillProtectedError`），脚本只在容器内执行，技能目录以 `/skills/<name>` 只读挂载。
9. **检查点只存数据。** `TaskCheckpoint` / `NodeCheckpoint` 只保存可 pickle 的标量、列表、字典（`_validate_checkpoint_value` 拒绝循环引用与自定义对象）；模型客户端、容器进程、RPC 连接、插件实例与插件状态都不进快照。恢复前 `CheckpointVerifier` 按节点源码 hash 拒绝不匹配的实现。
   - `NodeCheckpoint` 带 `completion_summary`：交接报告随检查点落盘，恢复时不再重新请求模型。
   - 业务已返回但交接尚未发布的中间态，由编排的 `arrange_state.record_memory` 保存 `pending_outcome`（`finished` / `limited`）；恢复后从交接继续，**不重放业务请求或工具**。`record_memory` 同时保存 `limit_proposal` / `join_sources` / `join_inputs`，恢复时校验 `pending_outcome` 与节点状态一致。
   - 任务面板保存于 `arrange_state.board`（消息与未决建议序号）；`record_memory` 另存 `fork_parent` 与 `split_review`。待审暂停不自动入队，实际到限仍为 `limited`。
10. **配置不由构造加载。** `Config` 构造不读文件；只有 `Config.load()` 才按「显式参数 → `AGENT_*` 环境变量 → TOML → 默认值」顺序合并，未知节 / 未知项一律报错。
11. **事件只通知，不驱动。** `EventBus.publish` 先校验必填字段，再按优先级派发；只有 `wait=True` 的订阅返回值被采纳为 `Verdict`，处理函数抛错记入 `bus.errors` 而不中断其它处理函数。
12. **交接是独立只读请求。** 正常完成或实际到限后由 `Node.summarize` 另发一次不允许工具调用的模型请求，生成 `completion_summary`；它不写业务对话、不占业务轮次，失败时只降级为 `fallback` 报告，**不重放业务、不抹掉交付物**。编排只看本轮有效建议和 `for_model()` 的交接视图（节点名、状态、报告、终止原因、轮次用量），不看原始全文。
13. **拆分不得扩权。** `fork_node` 要求子节点与汇总节点的 `allowed_tools` 是父节点白名单的子集，并且类名与注册定义一致；`$result` 引用只能指向 `finished` 的节点。

## 5. 编码约定

- 依赖方向单向：`events` / `config` 为叶子；`llm` → `events`、`config`、`container`（`python_script`）；`agent` → `llm`、`events`、`container`、`task_mgr`、`config`；`task_mgr` → `agent.arrange`（状态类型）与 `container`。`ext/` 只依赖 `new/`，核心不得反向导入 `ext`。
- 可执行逻辑留在 `new/` 的模块里；用户可继承的基类只有 `Node` / `Role` / `Plugin` / `GateCondition` / `Arrangement` 五个，新增扩展点先改设计文档。
- 用户目录一律按**文件路径**导入（`agent/loader_utils.py::import_from_path`，稳定内部模块名 + 失败清理 `sys.modules`），不做包级 `import`，也不按目录扫描出业务语义。
- 保存走 `TaskStore.save_checkpoint`：临时文件 + `fsync` + `os.link`，原子写入且不覆盖既有文件；节点结束时由 `AutoNode._save()` 触发。
- 每个 `Node` 实例持有自己的执行游标（`NodeCursor`）；类级声明（`contract` / `prompt` / `max_rounds` / `tools` / `skills` / `plugins`）在初始化时按实例复制，不要原地修改类属性。`contract` 是必需的，其余可选。
- 自定义 `Node.run()` 必须在返回前调用 `self.check_result(result)`，否则编排接收到的交付没有过必需回执与空交付物检查。
- 编排传给模型的包括 `NodeRegistry.contracts()`（职责与路由）、 `for_model()`（交接视图）与本轮 `suggestions`（数据而非指令），不要把完整提示词或原始结果塞进编排上下文；需要原文时用 `$result` 引用。
- 插件类用 `__init_subclass__` 自动 `expose` 容器方法；仅公开业务实例方法可标注，继承保留原定义，重写按新定义。私有方法与 `before_compress` / `after_compress` 不暴露。
- 压缩回调用事件绑定（`CONTEXT_COMPRESS_STARTED` / `CONTEXT_COMPRESS_FINISHED`），`wait` 与 `priority` 由绑定方决定；工具与插件的绑定都按 task_id + node_id 过滤，节点结束时解除。
- 节点、回调和容器脚本用有明确类型的只读引用访问关联节点（如 `msg.sender.name`、`event.node.name`）；属性读取不隐式发起 RPC，不暴露可操作的 `Node` 实例。UUID 用于寻址、存档与兼容，模型与传输边界用嵌套摘要。修改此类接口时同时验证权限、恢复和真实脚本调用。
- 文档与测试说明用中文；契约类改动必须同时在 `tests/` 留一条能反证它的黑盒测试。

## 6. 落笔前后（本地命令）

运行时依赖直接来自仓库根的 `.venv`（Python 3.12），用 `PYTHONPATH=new` 导入，不需要安装：

```bash
cd /maidea/sdc1/webstorm/agent-core
PYTHONPATH=new python -m compileall -q new                      # 语法编译，退出码须为 0
PYTHONPATH=new PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -m pytest -q -p no:cacheprovider new/tests   # 黑盒测试
PYTHONPATH=new:ext .venv/bin/python -m pytest -q -p no:cacheprovider ext/tests                          # 扩展库测试
PATH="$PWD/.venv/bin:$PATH" .venv/bin/pyright -p ext/pyrightconfig.json                               # 类型检查（覆盖 new 与 ext）
```

默认跳过的测试与打开方式：

| 条件 | 用例 |
| --- | --- |
| `AGENT_CONTAINER_ROOTFS`（root 与非 root 均可） | `test_blackbox_container_integration` / `recovery_container` / `container_nonroot` |
| `os.geteuid() == 0` + `AGENT_CONTAINER_ROOTFS` | `container_failure_cleanup` / `plugin_rpc_isolation`（依赖真实系统用户） |
| `AGENT_LIVE_LLM=1` + `AGENT_LLM_NAME` / `AGENT_LLM_BASE_URL` / `AGENT_LLM_API_KEY` | `test_blackbox_live_agent_e2e` / `live_long_horizon_agent` |
| `AGENT_TOOLBOX_REPRODUCE=1` | `test_blackbox_toolbox_release` 的可复现构建用例 |

容器与工具环境：`bwrap` 必须在 PATH 上，非 root 还需内核允许非特权 user namespace（`user.max_user_namespaces > 0`）；rootfs 用 `PYTHONPATH=new .venv/bin/python new/toolbox/build_rootfs.py` 构建，
发布前用 `new/toolbox/verify_rootfs.py --reproducible` 与 `sha256sum -c SHA256SUMS` 校验（见 `new/toolbox/README.md`）。

**已知偏差（如实记录，不要当成约定）**：

- 根 `pyproject.toml` 已改为只含 pytest/pyright 配置，不再声明任何依赖；运行时实际依赖 `openai`、`Pyro5`、`serpent`、`PyYAML`，直接由仓库根 `.venv` 提供、`PYTHONPATH=new` 导入。`new/pyproject.toml` 是 `agent_core` 的分发清单，刻意为 `dependencies = []`（`test_blackbox_agent_core_package` 锁定它只依赖标准库）。
- `python -m pytest new/tests` 当前 673 passed / 24 skipped（跳过项即上表按条件不满足的用例），没有失败；`ext/tests` 35 passed；`new/tests` 与 `ext/tests` 全绿是可预期的基线，出现失败就是回归。
- 入口文档是 [new/README.md](new/README.md)；根级 README 只做指向。

## 7. 文档索引

| 主题 | 文档 |
| --- | --- |
| 它是什么、怎么跑起来、最小示例 | [new/README.md](new/README.md) |
| 接口总索引、实现状态、七个模块 | [new/docs/foundation-interfaces.md](new/docs/foundation-interfaces.md) |
| 入口、运行、事件订阅与控制 | [new/docs/agent-design.md](new/docs/agent-design.md) |
| 编排、节点状态机、结束条件、续租与拆分 | [new/docs/arrange-design.md](new/docs/arrange-design.md) |
| 节点扫描、提示词回退与源码 hash | [new/docs/node-loader-design.md](new/docs/node-loader-design.md) |
| 上下文组成、暂停与恢复 | [new/docs/context-design.md](new/docs/context-design.md) |
| 压缩触发、摘要与裁剪 | [new/docs/compression-design.md](new/docs/compression-design.md) |
| 模型客户端、流式、重试与用量 | [new/docs/llm-design.md](new/docs/llm-design.md) |
| 工具定义、bind 与 IO 链 | [new/docs/tool-decorator-design.md](new/docs/tool-decorator-design.md) |
| 门控条件、事件与任务级控制 | [new/docs/gate-design.md](new/docs/gate-design.md) |
| 事件类型、契约、订阅与意见 | [new/docs/event-design.md](new/docs/event-design.md) |
| 任务状态、快照、恢复与角色边界 | [new/docs/task-design.md](new/docs/task-design.md) |
| 配置来源与加载 | [new/docs/config-design.md](new/docs/config-design.md) |
| 角色、插件声明与 Mount | [new/docs/role-design.md](new/docs/role-design.md) · [new/docs/plugin-mount.md](new/docs/plugin-mount.md) |
| 技能解析、开关与只读挂载 | [new/docs/skill-design.md](new/docs/skill-design.md) |
| 容器、调用方核对、失败清理与工具环境 | [new/docs/container-design.md](new/docs/container-design.md) |
| 证据与审查扩展库的离线边界 | [new/docs/extension-design.md](new/docs/extension-design.md) · [ext/README.md](ext/README.md) |
| 长任务编排的可行性、指标与缺口 | [new/docs/orchestration-feasibility.md](new/docs/orchestration-feasibility.md) |
| 设计边界讨论（五个会出错的问题） | [new/docs/design-boundary-notes.md](new/docs/design-boundary-notes.md) |
| 早期接口计划（历史，不作状态来源） | [new/docs/foundation-interfaces-plan.md](new/docs/foundation-interfaces-plan.md) |

`new/docs/` 共 20 篇，索引入口是 `foundation-interfaces.md`；各文档的「目前的状态」小节才是实现进度的来源。

## 8. 完成前自检

- [ ] `PYTHONPATH=new python -m compileall -q new` 退出码 0。
- [ ] `new/tests` 与 `ext/tests` 全绿（跳过项只应是 §6 表里按条件跳过的用例）。
- [ ] `pyright -p ext/pyrightconfig.json` 0 error。
- [ ] 动了状态 / 选择 / 事件：同步 §3 的表、对应设计文档与契约测试（`test_blackbox_foundation_contracts`、`test_blackbox_event_object_contracts`）。
- [ ] 动了检查点字段：同步 `task_mgr/checkpoint.py` 的校验、`Node.export_state` / `restore_state` 与 `tests/test_blackbox_checkpoint_values.py`。
- [ ] 动了用户目录格式（节点 / 角色 / 插件 / 技能 / 门控）：同步对应的 loader 与 `new/docs/` 设计文档。
- [ ] 动了 `NodeContract` 字段或交接报告字段：同步 `contract.py` / `completion.py`、`new/README.md` 的概念说明与 `test_blackbox_node_contract` / `test_blackbox_handoff`。
- [ ] 改了 `next_node` 参数或 `DecisionKind`：同步 `next_node_tool.py`、`decisions.py` 与 `test_blackbox_round_limits`、`test_blackbox_pure_helpers`。
- [ ] 改了依赖：`agent_core` 包的依赖写在 `new/pyproject.toml`（包边界测试要求它只依赖标准库）；运行时第三方依赖由根 `.venv` 提供，根 `pyproject.toml` 不声明依赖。
