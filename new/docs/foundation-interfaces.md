# 基础类接口索引

## 当前阶段

配置读取、事件载荷检查、检查点校验已可独立使用；事件总线、任务快照存取、节点/角色/门控/技能加载、插件挂载簿记、上下文组装、工具执行、Node 循环、AutoNode 编排、Agent 入口及节点轮次续租/拆分已实现。
核心之外的[证据与审查扩展库](extension-design.md)可离线使用：证据与审查记录、审查角色与只返回结论的数据门控。
容器模块中的资源换算、环境变量清理、工作目录文件操作、bwrap 参数组装、工具环境解压、启动前置检查、技能挂载声明与调用方核对已实现；流式回复、模型客户端、摘要器与压缩执行已完成实机验证。容器启动、专用用户、常驻进程、客户端代理、命令执行、rlimit 与 `python_script` 调用已实现，并完成 root 集成验证；插件调用经 `TaskServer`/`CallerCheck` 端到端通过，两个任务同时运行时的插件 RPC 已用 root 验证互不串用；容器启动失败会回收服务端、用户、目录与容器对象状态。工具环境由 `new/toolbox/build_rootfs.py` 确定性生成，发布产物带 `VERSION`、`SHA256SUMS` 与 `agent-rootfs.manifest.json`，`verify_rootfs.py` 校验结构与可复现构建。

未终止任务的恢复已用 root 验证：PAUSED 存档经 `Agent.from_file` 重建容器、服务端、挂载与节点依赖后不自动运行；`resume` 只投递尚未消费的输入，不重放工具效果。Agent + AutoNode + Node 工具循环已用 DSH 的 od 提供方（`deepseek-v4.1-flash-eco`，`reasoning_effort=max`）完成一次真实模型闭环，结果 `TOOL_OK 42`、9 类事件、usage 2451 tokens；对应测试默认跳过，设置 `AGENT_LIVE_LLM=1` 时运行。

长任务编排已在隔离的 mini_scheduler 夹具上验证：确定性 FakeLLM 完成 9 节点/6 阶段闭环（隐藏验收 12/12、14 次工具效果、暂停保存与 `from_file`/`resume` 不重放）；同一夹具换用 od/deepseek-v4.1-flash-eco（reasoning max）实机运行一次，7 个节点记录（6 finished/1 aborted）、53 次模型请求（7 次编排）、683,717 tokens、73 次工具效果、8 个检查点，隐藏验收 12/12，但墙钟在 Review 后到达、任务收束为 terminated。指标、边界与建议见[长任务编排可行性](orchestration-feasibility.md)。

## 设计决定索引

下表按确认编号列出设计位置。正文描述目标行为，具体实现进度见各文档的“目前的状态”。

| 编号 | 约定 | 实现状态 | 设计文件 |
| --- | --- | --- | --- |
| 1、20 | 非正常回复重试，流式重试前通知本次输出作废 | 模型请求、流式重试与作废通知已实现 | [模型客户端](llm-design.md) |
| 2 | `@bind(Limit(length=100))` 绑定处理器实例 | `bind` 工厂、处理器执行与文档示例已统一 | [工具装饰器](tool-decorator-design.md) |
| 3、22 | 传递 `EventType` 对象，区分节点级与任务级控制 | 订阅、派发、校验、意见合并、门控提示注入、节点控制与任务级门控已实现 | [事件](event-design.md) · [门控](gate-design.md) |
| 4、16、18 | 类提示词优先、恢复时读取最新文件、直接传入的类自动注册 | 加载、提示词回退、hash 与恢复控制已实现 | [节点加载](node-loader-design.md) |
| 5、6、13 | 区分任务启动与节点对话；不新增结果获取接口；`run()` 后台启动，`async_run()` 等待，任务暂停即返回 | 后台运行、等待入口、保存、控制与 AgentResources 目录加载已实现 | [Agent 入口](agent-design.md) |
| 7、8、14、15 | 单节点恢复和暂停通知、暂停立即保存、失败保持暂停、加载后手动恢复 | `NODE_PAUSED` 已发布；暂停保存、游标、恢复控制与 `resume_node` 已实现；from_file 运行时重装配与恢复输入去重已用 root 验证 | [暂停和恢复](context-design.md) · [任务管理](task-design.md) |
| 9、10 | 自定义编排的序列化、节点输入和结果的数据约束 | 构造校验、pickle、hash 与 AutoNode arrange_state 保存/恢复已实现；`NodeCursor.inputs_delivered` 随快照保存 | [任务快照](task-design.md) · [编排](arrange-design.md) |
| 11、12、21 | 配置来源优先级、单一压缩触发点和压缩失败处理 | `Config.load()`、计量、触发、裁剪、摘要、压缩与请求前接入已实现；Agent 只消费显式 Config | [配置](config-design.md) · [压缩](compression-design.md) |
| 17、19 | 编排和节点决定角色，引用缺失技能时报错 | 角色/技能加载、合并、挂载与节点上下文已实现；角色由节点/编排外部赋值 | [角色](role-design.md) · [技能](skill-design.md) |

## 已确认的衔接

- 工具同时支持调用方注入与节点声明。`Node.resolve_tools()` 与 `ToolRegistry.merged()` 都返回节点专属注册表；`Node.build_context(tool_view=..., skill_registry=...)` 复用该视图并解析技能说明。同名不同定义报错，不静默覆盖；两种来源都受统一 IO 配置约束。
- `AutoNode` 额外按节点白名单绑定 `board_read`、`board_post`、`board_suggest`。建议只供编排判断，`next_node` 仍是唯一的编排工具。见[任务面板](../tests/test_blackbox_board.py)、[提前分叉](../tests/test_blackbox_early_split.py)和[存档恢复](../tests/test_blackbox_board_recovery.py)。
- `TreeArrange` 只启动内置管理根。`tree_spawn`、`tree_wait`、`tree_create_trigger`、`tree_report`、`tree_control` 和 `tree_finish` 按实例授权，不注册到公共工具表。见[树形模式](arrange-design.md#单根树形编排)与[黑盒测试](../tests/test_blackbox_tree_arrange.py)。
- `Agent.run()` 按策略启动首节点或内置管理根。`Node.run()` 在指定节点上进行对话，向编排返回 `NodeResult`；`build_context` 按节点、角色及技能、工具、挂载、对话排列。
- 所有节点必须声明 [NodeContract](node-loader-design.md)。两种内置编排都在业务返回后调用 `Node.summarize()`，把精简交接报告交给编排模型，下游仍可引用原始交付物。见[交接测试](../tests/test_blackbox_handoff.py)和[职责边界测试](../tests/test_blackbox_node_contract.py)。
- Arrangement 定义运行、暂停、恢复、有序终止、强行停止。暂停支持安全边界和立即请求。
- 后继节点不设业务总数上限，超出并发数进入等待队列。空队列不代表任务完成：默认模式还需最后一次选择；树模式要有管理根选定的有效交付。
- 立即暂停或强行停止不会回滚已发生效果；节点游标区分待执行、已完成与结果未知的调用。
- 插件和原生工具的固定压缩回调通过事件绑定；wait 和 priority 由绑定方决定。技能没有这类回调。
- 技能是标准目录与 SKILL.md，加载后用 Skill 数据表示；脚本只在容器执行，资源只读挂载。
- `Task` 持有容器和节点对象；`TaskCheckpoint` 保存节点与编排的可序列化状态，不包含节点类或运行对象。插件实例与状态不进入快照；库不提供插件状态存取，需要时由插件自行持久化。
- 恢复只投递尚未消费的记录输入（`NodeCursor.inputs_delivered`）；角色不属于任务快照，调用方在 `resume` 前重新赋角色，角色插件经 `Mount.apply(node, node.role)` 重挂。
- `Config` 构造时不读外部内容。每项依次取代码显式参数或注入的客户端、环境变量、TOML 中第一个已设置的值，最后才用默认值。

## 七个模块

| 模块 | 主要数据/类 | 位置 |
| --- | --- | --- |
| 任务 | TaskStatus、PauseMode、Task、TaskCheckpoint、NodeCheckpoint、CheckpointVerifier、TaskStore | [任务](../task_mgr/task.py)、[快照](../task_mgr/checkpoint.py)、[存储](../task_mgr/store.py) |
| 节点加载 | NodeDefinition、NodeRegistry、NodeLoader | [注册](../agent/nodes/registry.py)、[加载](../agent/nodes/loader.py) |
| 门控 | GateCondition、GateSource、GateNotice、GateRegistry、GateManager、GateLoader | [条件](../agent/arrange/gates.py)、[协调](../agent/arrange/gate_conditions.py)、[加载](../agent/arrange/auto_node/gate_loader.py) |
| 技能 | Skill、SkillKind、SkillRegistry、SkillLoader | [数据](../agent/skills/types.py)、[管理](../agent/skills/registry.py)、[加载](../agent/skills/loader.py) |
| 配置 | Config、LLMConfig、CompressionConfig、ArrangeConfig | [配置](../config.py) |
| 摘要/压缩 | ContextParts、CompressionNotice、TokenCounter、Summarizer、Compressor、CompressionPolicy、CompressionManager | [上下文数据](../agent/context/types.py)、[摘要](../agent/context/summary/summarizer.py)、[策略](../agent/context/compression/policy.py)、[调度](../agent/context/compression/manager.py)、[兼容入口](../agent/context/compression/compressor.py) |
| 入口 | Agent | [入口](../agent/agent.py) |

## 扩展库（核心之外）

| 内容 | 位置 | 状态 |
| --- | --- | --- |
| 证据记录、审查记录、审查角色、数据门控 | [扩展设计](extension-design.md) · [扩展包](../../ext/agent_ext) · [扩展测试](../../ext/tests) | 离线可用；不驱动执行，不产生 Verdict，不覆盖硬性门控 |

## 设计文档

| 主题 | 文档 |
| --- | --- |
| 入口、运行、事件订阅与控制 | [Agent 入口](agent-design.md) |
| 编排、节点状态与结束条件 | [编排](arrange-design.md) |
| 节点扫描、提示词回退与 hash | [节点加载](node-loader-design.md) |
| 上下文组成、暂停与恢复 | [上下文结构](context-design.md) |
| 压缩触发、摘要与裁剪 | [压缩](compression-design.md) |
| 节点策略、插件独占与压缩状态恢复 | [分块上下文压缩框架设计](superpowers/specs/2026-12-27-context-compression-design.md) |
| 模型客户端、流式、重试与用量 | [模型客户端](llm-design.md) |
| 工具定义、bind 与 IO 链 | [工具装饰器](tool-decorator-design.md) |
| 门控条件、事件与任务级控制 | [门控](gate-design.md) |
| 事件类型、契约、订阅与意见 | [事件](event-design.md) |
| 任务状态、快照、恢复与角色边界 | [任务管理](task-design.md) |
| 配置来源与加载 | [配置](config-design.md) |
| 角色、插件声明与 Mount | [角色](role-design.md) · [插件挂载](plugin-mount.md) |
| 技能解析、开关与只读挂载 | [技能](skill-design.md) |
| 容器、调用方核对、失败清理与工具环境 | [容器](container-design.md) |
| 扩展库的离线数据与审查边界 | [扩展设计](extension-design.md) |
| 长任务编排的可行性、指标与边界 | [长任务编排可行性](orchestration-feasibility.md) |
| 早期设计讨论与历史接口计划 | [设计边界讨论](design-boundary-notes.md) · [历史计划](foundation-interfaces-plan.md) |

## 必要的既有类调整

| 类 | 合同 |
| --- | --- |
| [Node](../agent/nodes/nodes.py) | 类内可变声明按实例复制；按职责约束输入、工具和业务交付，交接报告独立于执行游标和压缩摘要 |
| [Arrangement](../agent/arrange/base.py) / [AutoNode](../agent/arrange/auto_node/main.py) / [TreeArrange](../agent/arrange/tree/main.py) | 统一异步运行与五种控制入口，排队合同 |
| [Role](../agent/role/base.py) | 增加 skills 名称声明 |
| [Plugin](../agent/plugin/types.py) / [Mount](../agent/plugin/mount.py) | 固定压缩回调及按任务/节点的事件绑定 |
| [Tool / ToolRegistry](../llm/tools/registry.py) | 两种工具来源的合并合同，函数工具也能传入压缩回调 |
| [Container](../container/container.py) | 接收技能只读 DirectoryMount 声明并接入 ResidentProcess/bwrap 的只读挂载 |
| [EventBus](../events/bus.py) | 订阅类型是一个 `EventType` 对象或其序列；`wait` 属于订阅，只合并等待型回调返回的 `Verdict` 对象 |

## 本阶段实现边界

本阶段已实现通用执行内核：Agent 入口、Node 模型/工具循环、AutoNode 编排、节点轮次上限的续租/拆分、事件发布与控制、节点/任务门控、门控提示注入、压缩接入、工具执行、容器命令/脚本、技能只读挂载与 AgentResources 目录加载。抽象基类（Arrangement、GateCondition、Plugin 可选回调、IO/BoundProcessor）保留为扩展点；扩展库保持不驱动执行的边界。
LLMClient 的整段、流式与工具循环已完成实机验证，容器已用 root 实测。配置由调用方显式 Config.load() 后传入 Agent，库不隐式读取。

### 抽象接口与明确非目标

下表区分保留下来的扩展点与本轮明确不做的事情；除这些扩展点和非目标外，其余接口都已按各文档实现。

| 内容 | 性质 | 说明 |
| --- | --- | --- |
| `Arrangement` | 抽象扩展点 | 使用者可替换编排；库提供 `AutoNode`（默认）和 `TreeArrange`（显式选择） |
| `GateCondition` | 抽象扩展点 | 使用者编写条件；库负责匹配、发事件、合并与执行控制 |
| `Plugin` 的 `before_compress` / `after_compress` | 可选扩展点 | 不实现时只是不绑定 |
| `IOInterceptor` / `BoundProcessor` | 抽象扩展点 | 强制实现三个钩子，供工具 IO 使用 |
| 角色随存档恢复 | 明确非目标 | 角色不在 checkpoint；调用方在 `resume` 前重新赋角色，角色插件经 `Mount.apply` 重挂 |
| 插件状态随存档恢复 | 明确非目标 | 插件实例与状态不进入快照；恢复时重新实例化，需要保留的状态由插件自行持久化 |
| 阶段节点、执行角色、自动判定 | 明确非目标 | 属于扩展库之外的业务层，见[扩展设计](extension-design.md) |
| 网络访问 | 配置项（默认关闭） | 由 `ContainerConfig.network` 控制，不是隐藏能力 |

容器隔离、`python_script` 工具与 root 集成已实现，不再是抽象接口：未启动容器时工具 fail-closed，不回退宿主机。
除上表与扩展库的非目标外，`new/` 不再保留只有声明、没有实现的模块；早期接口计划与讨论稿已标注历史属性。

离线检查验证数据行为与执行内核；模型客户端另有实机验证，容器另有 root 集成测试。
验证入口：[事件总线](../tests/test_blackbox_event_bus.py)、[任务快照](../tests/test_blackbox_task_snapshot.py)、[节点加载](../tests/test_blackbox_node_loading.py)、[角色门控技能](../tests/test_blackbox_role_gate_skill_loading.py)、[插件挂载](../tests/test_blackbox_plugin_mount.py)、[上下文压缩](../tests/test_blackbox_context_compression.py)、[工具定义](../tests/test_blackbox_tool_registry.py)、[纯数据助手](../tests/test_blackbox_pure_helpers.py)、[容器文件与核对](../tests/test_blackbox_container_files.py)、[流式回复](../tests/test_blackbox_stream_reply.py)、[模型客户端](../tests/test_blackbox_llm_client.py)、[摘要器](../tests/test_blackbox_summarizer.py)、[压缩执行](../tests/test_blackbox_compression_exec.py)、[工具执行](../tests/test_blackbox_tool_execution.py)、[节点运行](../tests/test_blackbox_node_run.py)、[编排](../tests/test_blackbox_auto_node.py)、[入口](../tests/test_blackbox_agent.py)、[门控](../tests/test_blackbox_gate.py)、[任务门控](../tests/test_blackbox_task_gate.py)、[压缩接入](../tests/test_blackbox_compression_integration.py)、[资源加载](../tests/test_blackbox_agent_resources.py)、[容器集成](../tests/test_blackbox_container_integration.py)、[未终止任务恢复（root）](../tests/test_blackbox_recovery_container.py)、[恢复输入去重](../tests/test_blackbox_recovery_resume.py)、[多任务 RPC 隔离（root）](../tests/test_blackbox_plugin_rpc_isolation.py)、[容器失败清理（root）](../tests/test_blackbox_container_failure_cleanup.py)、[工具环境](../toolbox/README.md)、[工具环境发布](../tests/test_blackbox_toolbox_release.py)、[真实模型闭环](../tests/test_blackbox_live_agent_e2e.py)、[离线边界](../tests/test_blackbox_offline_boundary.py)、[长任务确定性编排](../tests/test_blackbox_long_horizon_orchestration.py)、[长任务实机（默认跳过）](../tests/test_blackbox_live_long_horizon_agent.py)、[轮次续租与拆分](../tests/test_blackbox_round_limits.py)、[扩展库](../../ext/tests)。

其余定向检查：[合同](../tests/test_blackbox_foundation_contracts.py)、[检查点值](../tests/test_blackbox_checkpoint_values.py)、[配置迁移](../tests/test_blackbox_config_migration.py)、[事件对象契约](../tests/test_blackbox_event_object_contracts.py)、[门控登记](../tests/test_blackbox_gate_registry.py)、[角色登记](../tests/test_blackbox_role_registry.py)、[工具作用域](../tests/test_blackbox_stub_scope.py)。

## 本轮验证范围

- 定向合同检查：`PYTHONPATH=new .venv/bin/python -m pytest -q new/tests/test_blackbox_foundation_contracts.py`。
- 全量测试：`PYTHONPATH=new:ext PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -m pytest -q -p no:cacheprovider new/tests ext/tests`。
- 类型检查：`.venv/bin/pyright new/agent new/task_mgr new/config.py new/container new/llm new/events new/toolbox new/tests`。
- 扩展库检查：`PYTHONPATH=new:ext .venv/bin/python -m pytest -q -p no:cacheprovider ext/tests`。
- 语法检查覆盖 new 的 Python 源码，排除私有虚拟环境；导入检查不启动任何运行时。
- 仓库的 pytest 入口也能发现这些检查，但原有 testpaths 指向不存在的 tests 目录，会出现一条配置提示。本轮不修改根测试配置。
- 仓库原有的差异格式提示不纳入本轮结论；本轮以测试、类型检查与文档链接检查为准。
- root 集成测试需要 passwordless sudo 与已构建的 `new/toolbox/agent-rootfs.tar.gz`：`PYTHONPATH=new .venv/bin/python -m pytest -q -p no:cacheprovider new/tests/test_blackbox_recovery_container.py new/tests/test_blackbox_recovery_resume.py new/tests/test_blackbox_plugin_rpc_isolation.py new/tests/test_blackbox_container_failure_cleanup.py new/tests/test_blackbox_container_integration.py`。
- 真实模型闭环默认跳过：设置 `AGENT_LIVE_LLM=1`、`AGENT_LLM_REASONING_EFFORT=max` 与模型/密钥环境后运行 `new/tests/test_blackbox_live_agent_e2e.py`。
- 文档链接检查：逐篇解析 `new/docs/*.md` 的相对链接并确认目标存在，本轮 0 个坏链；扩展文档由 `ext/tests/test_blackbox_extension_docs.py` 覆盖。
- 长任务确定性编排：`PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=new .venv/bin/python -m pytest -q -p no:cacheprovider new/tests/test_blackbox_long_horizon_orchestration.py`。覆盖 12 条隐藏验收、受限工具边界、9 节点/6 阶段确定性编排、暂停保存与 `Agent.from_file`/`resume` 不重放工具效果。
- 长任务实机默认跳过：设置 `AGENT_LIVE_LLM=1`、`AGENT_LLM_NAME`/`AGENT_LLM_BASE_URL`/`AGENT_LLM_API_KEY` 与 `AGENT_LLM_REASONING_EFFORT=max` 后运行 `new/tests/test_blackbox_live_long_horizon_agent.py`（加 `-s` 才能看到打印的指标 JSON）；预算用 `AGENT_LIVE_BUDGET_SECONDS`、`AGENT_LIVE_GRACE_SECONDS`、`AGENT_LIVE_MAX_NODE_ROUNDS`、`AGENT_LIVE_MAX_LLM_CALLS`、`AGENT_LIVE_MAX_ORCHESTRATION_CALLS` 覆盖。任务、指标与边界见[长任务编排可行性](orchestration-feasibility.md)。
## 重构内核（t2 交付）

- 事务 TaskStore、规范事件日志/快照、硬性策略与义务端口、异步 NodeSession 与无模型宿主插件接口见 [agent-core-refactor-t2.md](agent-core-refactor-t2.md)。
- 唯一任务队列、待领取/恢复候选视图与原子 claim-next 契约见 [task-queue.md](task-queue.md)。
- 容器内核真实 toolbox 安全解包、浏览器只读工具层/`/dev/shm`、捕获 cookie jar/extra 与外部 task_root 契约见 [agent-core-refactor-t20.md](agent-core-refactor-t20.md)。
- TreeArrange 内嵌 AutoNode、硬性策略扩展点与强制义务编排见 [agent-core-refactor-t8.md](agent-core-refactor-t8.md)。
- TreeArrange/AutoNode 混合分支、wake 派生、subagent 决策与 Join 证明补提交见 [agent-core-refactor-t12.md](agent-core-refactor-t12.md)。
- 辅助模型调用 helper、压缩内核与插件上下文/工具/技能端口（t22，agent_core 0.2.3）见 [aux-model-compression-context.md](aux-model-compression-context.md)。
- 公开事件映射钩子、模型时间轴/请求明细、通用游标 helper 与 ArrangementState 节点查询（t27，agent_core 0.2.6）见 [event-projection-hooks-timeline.md](event-projection-hooks-timeline.md)。
