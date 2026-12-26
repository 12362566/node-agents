# agent-core 重构内核（t2 交付）：事务 TaskStore、事件日志与 NodeSession

> 本文件对应 `tasks/runtime-agent-core-refactor-*` t1 冻结契约的 t2 框架实现范围。
> 公开导入根为 `agent_core`（`new/agent_core/`），只依赖 Python 3.12 标准库，不导入产品代码或旧顶层包。

## 一、公开模块

| 模块 | 作用 | 关键接口 |
| --- | --- | --- |
| `agent_core.contracts` | JSON 规范序列化/摘要、ContentRef 原文引用、事件信封、TaskSnapshot/TaskView、NodeRef/NodeOutcome/RecoveryReport | `ContentRef`、`ClaimLease`、`IssuedClaimLease`、`WriteFence`、`EventDraft`、`CommittedEvent`、`TaskSnapshot`、`TaskView`、`make_snapshot` |
| `agent_core.events` | 事件契约注册表、v1 内置事件合约、提交后普通通知 | `EventRegistry`、`EventContract`、`BUILTIN_EVENT_CONTRACTS`、`NotificationBus` |
| `agent_core.task_store` | 可注入后端事务 TaskStore、claim 代次 fencing、原子提交/幂等、快照游标 | `TaskStore`、`TaskTransaction`、`TaskStoreBackend`、`TransactionalTaskStore`、`InMemoryTaskStoreBackend`、`FileTaskStoreBackend` |
| `agent_core.projections` | 只读事件投影：模型消息（含压缩 overlay）、公开事件游标分页 | `EventMessageProjector`、`EventPublicProjector` |
| `agent_core.policy` | 7 个硬性策略钩子、fail-closed PolicyEngine、合法义务校验 | `HostPolicy`、`PolicyEngine`、`Decision`、`PolicyResult`、`ObligationRequest`、`NodeCatalog` |
| `agent_core.obligations` | 强制义务账本、dedup_key 去重、证明验真、完成前门禁 | `ObligationLedger`、`build_satisfaction_draft` |
| `agent_core.guard` | 钩子决定与受控动作/事件同一 TaskStore 事务提交 | `PolicyCommitter`、`PolicyCommitResult` |
| `agent_core.session` | 异步 NodeSession、Model/Tool/Context 端口、最终参数冻结工具管线、恢复不重放 | `NodeSession`、`RuntimeNodeSession`、`GuardedToolPort`、`recover_task` |
| `agent_core.plugins` | 进程内宿主插件 DI、无模型确定性节点与业务写原子提交 | `HostPlugin`、`HostServices`、`PluginNode`、`DeterministicPluginRunner` |

## 二、TaskStore 不变量（F-01/F-02/F-03/F-11）

- 事件只追加：每任务 `seq` 从 1 连续递增，同一事务共享 `commit_id`，`time`/`claim_generation` 仅由提交分配；`event_id` 精确重复幂等、内容冲突拒绝；`tool.result`/`tool.admitted`/`tool.transport_started`/`model.responded`/`obligation.satisfied`/`business.write`/`node.finished` 具备唯一键冲突拒绝。
- 原子提交：后端事务使用乐观 revision（内存/文件测试后端提交瞬间整体替换；故障注入在提交点抛错时无半写）。提交成功后才通知普通订阅者；订阅者返回值和异常不参与授权/回滚提交。
- 领取代次 fencing：`acquire_claim` 原子递增 generation 并签发新令牌；旧代次在接管后 `begin`/`commit`/`renew_claim`/`release_claim` 均以 `StaleClaimError` 拒绝。`kind='control'` 按 `expected_version` CAS，不要求 runner 存活也不伪造租约。
- 快照边界：`TaskSnapshot.state` 只允许 JSON 状态/游标/ContentRef 引用；`validate_snapshot_state` 拒绝消息数组、对话/工具/摘要正文与活对象。`load()` 校验事件连续性、事件契约、快照 fingerprint、版本锚点与 `snapshot_seq`，任一不符 fail-closed，不回退旧快照/旧文件。
- 内容寻址：`put_content`/`get_content` 对原始字节计算 `sha256:<64hex>` 并校验 size/digest；缺失或损坏拒绝。
- 插件写：`TaskTransaction.plugin_write` 需要稳定 `operation_id`/`mutation_id`，同身份精确重放复用回执，同身份不同内容冲突拒绝，写入与事件/快照同一事务。

## 三、NodeSession 与恢复（F-08/F-10）

- C-MESSAGE：`ContextPort.build` 产出消息帧；框架校验 system digest/bind digest，经 `H-CONTEXT` 后在同一事务追加新增可见消息、`policy.decision(context)` 与 `model.requested`；拒绝时不落新增消息、不发起模型请求。
- C-MODEL：`model.responded` 与对应 `tool.call` 必须同一事务；模型失败只落 `model.failed`，不伪造 assistant。
- C-TOOL-PRE/TRANSPORT/TERMINAL：`GuardedToolPort` 先规范化冻结最终参数并写入 `tool.finalized`，再调用 `H-TOOL`，allow 时同事务 `tool.admitted`，deny 时同事务 `tool.result(pre_transport_rejected)` 且绝不进入执行器；`tool.transport_started` 单独 lease-fenced 提交后才执行；返回后提交 `tool.transport_sealed`+唯一终态 `tool.result`；执行后失租无法提交终态时由恢复追加 `effect_unknown`。
- 同 effect identity 精确复用 canonical receipt（不重新授权/准入/传输），同 call 最终参数变化拒绝复用旧决定/收据。
- 恢复：`recover` 扫描工具前沿——`transport_started` 无终态追加唯一 `tool.result(effect_unknown)`（保留 resume_error 失败文案、`failure_provenance=unknown`、不重发）；`admitted_not_started` 核验原最终参数/准入/allow 决定后最多启动一次；未准入 pending 批次仅在精确前沿/完整历史/零准入零效果证明通过后按新 claim 重新 `H-TOOL` 授权执行；全部义务保持未决。
- 消息历史只由 `EventMessageProjector` 从规范事件重建：`message.instruction`→user、`message.reference`→assistant+runtime_reference、`model.responded`→真实 assistant（含 tool_calls）、`tool.result`→配对 tool；`context.compressed` 生成新事件和 overlay，不删除旧消息/原文。

## 四、硬性策略与强制义务（F-04/F-05/F-07）

- `PolicyEngine` 对 7 个钩子（dispatch/next_node/control/context/tool_final_args/node_result/completion）统一 fail-closed：deny、异常、超时、非法返回值、非法义务均转为 DENY，消息清洗疑似密钥。普通 `NotificationBus` 订阅者（含 wait=True）的返回值与异常不改变裁决。
- `PolicyCommitter` 将 `policy.decision` 与受控动作（`on_allow`）、拒绝事件（`on_deny`）、`obligation.declared/scheduled` 置于同一事务；拒绝时不调用 `on_allow`。
- `ObligationLedger` 从事件重建义务；同一 `(task_id, dedup_key)` 精确复用同一确定性 obligation/node 身份，语义冲突 fail-closed；`build_satisfaction_draft` 必须校验证明原文摘要，`obligation.satisfied` 后才解除门禁；完成范围按 `node_complete < branch_complete < task_complete` 阻塞，框架在钩子 allow 但仍有开放义务时强制 deny `obligations_open`，仍同事务声明/排入新义务。
- `DeterministicPluginRunner` 用进程内 `HostPlugin`/`HostServices`/`PluginNode` 运行无模型节点：不调用 LLM/容器/RPC；`H-RESULT` 拒绝不落业务写/节点完成；allow 时业务写、`business.write`、公开投影、`node.finished` 原子提交；同 operation/mutation 幂等，提交失败无半成品。

## 五、包与依赖（F-12）

- `new/pyproject.toml` 声明版本化发行包 `agent-core`（wheel 包 `agent_core`，版本与 `agent_core.__version__` 一致，零第三方依赖）。
- `agent_core` 只依赖 Python 3.12 标准库；契约测试扫描 AST 拒绝产品代码、LangChain/LangGraph、Pyro5 与旧顶层包（`agent`/`events`/`container`/`task_mgr`/`llm`/`config`）导入，并在 `python -S` 无 site-packages 环境下验证可导入。
- `agent_core.container` 由 t3 以自包含子包提供（仅 stdlib + 包内相对导入）；t2 包边界测试扫描整个 `agent_core`（含 container 子包），拒绝产品代码、旧顶层包与第三方执行依赖。
- 框架自身行为测试位于 `new/tests/test_blackbox_agent_core_*.py`；旧 `new/` 运行时与 `ext/` 基线保持兼容。

## 六、验证命令

```bash
cd /maidea/sdc1/webstorm/agent-core
PYTHONPATH=new python -m compileall -q new
PYTHONPATH=new PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -m pytest -q -p no:cacheprovider new/tests
PYTHONPATH=new:ext .venv/bin/python -m pytest -q -p no:cacheprovider ext/tests
PATH="$PWD/.venv/bin:$PATH" .venv/bin/pyright -p ext/pyrightconfig.json
```
