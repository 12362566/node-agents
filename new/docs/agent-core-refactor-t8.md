# agent-core 重构编排（t8 交付）：TreeArrange 内嵌 AutoNode 与硬性策略扩展点

> 本文件对应 `tasks/runtime-agent-core-refactor-*` t1 冻结契约 §3.5、验收矩阵 F-04..F-07 的 t8 实现范围。
> 公开导入根为 `agent_core`；编排子包为 `agent_core.arrange`，不导入产品或旧顶层包，只依赖 Python 3.12 标准库。

## 一、交付模块

| 文件 | 作用 | 关键接口 |
| --- | --- | --- |
| `new/agent_core/arrange/contracts.py` | 编排数据契约与错误 | `BranchRef`、`DecisionDraft`、`NextOutcome`、`BranchOutcome`、`WaitOutcome`、`DeliveryRef`、`TaskOutcome`、`NodeResultOutcome`、`ObligationSatisfaction`、`ControlRequestRecord`、`ControlOutcome`、`ArrangementRecovery`、`ArrangementError`、`PolicyRejectedError` |
| `new/agent_core/arrange/state.py` | 只从规范事件重建的编排状态 | `ArrangementState`（分支/节点/交付/控制/义务）、`arrangement_snapshot_state`（快照白名单状态） |
| `new/agent_core/arrange/policy_batch.py` | 多钩子原子批的策略调用辅助 | `ArrangementPolicy`、`HookEvaluation`、`plan_obligations`、`denied_evaluation` |
| `new/agent_core/arrange/runtime.py` | 每 Task 唯一编排属主 | `TaskRuntime`、`EventSequencer`、`RuntimeConcurrency`、`Snapshotter`；控制请求/应用、义务节点查询、证明满足、恢复报告 |
| `new/agent_core/arrange/auto_node.py` | 目标分支内自适应节点选择 | `AutoNode.choose_next/finish_branch/record_node_result/commit_join/pause_node/limit_node/pending_obligations/open_obligations` |
| `new/agent_core/arrange/tree.py` | 任务根编排 | `TreeArrange.spawn_target_branch/spawn_review_branch/spawn_cleanup_branch/wait/select_delivery/finish_root` 及控制/恢复/快照直通 |

`agent_core/__init__.py` 公开导出上述类型与入口（`TaskRuntime`、`TreeArrange`、`AutoNode`、`ArrangementState`、`DecisionDraft` 等）。

## 二、共享运行时与编排语义

- **一个业务任务 = 一个 `Task`**：`TaskRuntime` 持有 `task_store`、`event_seq`（只派生稳定事件/操作 id，不保存事件序号；seq/commit_id/time 仅由 TaskStore 事务分配）、`concurrency`（所有分支/节点共享的 `node_slot`/`model_slot` 信号量）、`snapshotter` 与 `host_policy()`；本地编排写经 runtime 写锁串行化，跨实例由 claim 代次/令牌与 TaskStore 乐观冲突 fencing。
- **TreeArrange（根）**：`root_tools() == ()`（根不持有目标工具），仅暴露派发/等待/选择交付/收尾/控制动作。成员分支为根直属分支；`spawn_*` 通过 H-DISPATCH，`wait` 记录 `branch.waiting`，`select_delivery` 与 `finish_root` 通过 H-COMPLETE。分支收尾前须无活动物化节点；`select_delivery` 只接受根直属且 `completed` 的分支；`finish_root(completed)` 要求已选择交付且全部直属分支已收尾。
- **AutoNode（目标分支内）**：`choose_next(branch, decisions)` 接受 `create_node`/`continue`/`wake`/`join`/`renew`/`split`/`branch`/`wait`/`finish`。整批先规范化/H-NEXT 原子校验，再对每个被创建或唤醒的成员调用 H-DISPATCH；任一成员结构非法、H-NEXT 拒绝、H-DISPATCH 拒绝或义务语义冲突则整批原子拒绝：只提交 `policy.decision` 与 `orchestration.rejected`，不产生节点/分叉/义务。全部允许时在同一事务提交 `policy.decision`（H-NEXT + 每个 H-DISPATCH）、`orchestration.selected`、`node.created`/`node.forked`/`node.started`/`branch.waiting` 及 `obligation.declared/scheduled`。
- **节点身份/选择约束**：`create_node`/`join`/`branch`/`split` 子选择需显式合法 `node_type/role/stage/owner_scope`（来自插件注册目录，target 域必须匹配分支冻结精确目标）；`continue`/`wake` 需要显式 stage，`wake`/`renew` 不得改写冻结的 node_type/role/stage/owner_scope/target（换类型须新建节点）；`split` 来源必须 `paused/limited` 且未分叉；`join` 来源须已成功结束且主来源为父节点；`branch` 限制 2..16 子节点；`finish` 必须单独提交并转入 H-COMPLETE。
- **共享事件日志**：全部编排事件属于同一 Task、同一 TaskStore，seq 每任务连续；`orchestration.selected` 记录 `decisions_digest`、`created_node_ids`、`forked_node_ids`、`obligation_ids`。同一分支/决策摘要重放 `choose_next` 直接返回既有 `NextOutcome(replayed=True)` 而不重复派发；`spawn_*` 按 `operation_id` 确定性生成 branch/node 身份并重放；`branch.delivery_selected`/`task.finished`/`branch.finished`/`node.finished` 均幂等重放；同身份不同内容冲突显式拒绝。
- **Join**：`choose_next(join)` 创建 join 节点并记录 `node.forked(kind=join)`；`commit_join` 校验来源已成功结束、主来源/显式 `node:` 来源引用、`round_count>=2`、必需事实引用真实存在且摘要已交付，经 H-RESULT 同事务提交 `join.committed` 与 join 节点 `node.finished`；缺失/未完成即拒绝。

## 三、7 个硬性策略钩子在编排路径的接线

| 钩子 | 编排调用点 | 拒绝效果 |
| --- | --- | --- |
| H-DISPATCH | `TreeArrange.spawn_target_branch/spawn_review_branch/spawn_cleanup_branch`；`AutoNode.choose_next` 每个创建/分叉/继续/唤醒/续租/汇合/拆分成员（整批原子校验） | 不创建分支/节点/分叉/事件成功记录；整批选择拒绝 `orchestration.rejected`；返回结构化 `PolicyRejectedError`/`NextOutcome` |
| H-NEXT | `AutoNode.choose_next` 解析选择后、执行任何选择前（含 finish 单独选择） | 该批拒绝并记录 `orchestration.rejected`，不产生节点/分支/义务 |
| H-CONTROL | `TaskRuntime.apply_control` / `TreeArrange.apply_control`（消费 `control.requested` 前） | 返回 `control.applied(result=rejected)` 与拒绝原因；不改变暂停/停止/关闭状态、不派发后继 |
| H-CONTEXT / H-TOOL | 仍由 t2 `RuntimeNodeSession`/`GuardedToolPort` 在模型/工具路径调用；与编排共用同一 `TaskStore`、`PolicyEngine`/`PolicyCommitter`、`HostPolicy` 与 `NotificationBus` | 不发起模型请求/准入/传输（见 t2 交付） |
| H-RESULT | `AutoNode.record_node_result`、`AutoNode.commit_join`、`TaskRuntime.satisfy_obligation`（义务证明验真）及无模型 `DeterministicPluginRunner`/模型 `NodeSession` | 不提交 `node.finished`/`join.committed`/业务写/`obligation.satisfied`；不宣告完成 |
| H-COMPLETE | `AutoNode.finish_branch`、`TreeArrange.select_delivery`、`TreeArrange.finish_root`（含 `choose_next(finish)`） | 不产生 `branch.finished`/`branch.delivery_selected`/`task.finished`；义务未满足时强制 deny `obligations_open` 并保持开放 |

所有钩子经 `PolicyEngine.invoke` fail-closed：deny/异常/超时/非 `PolicyResult`/非法义务一律转 DENY 且消息清洗疑似密钥。`NotificationBus` 订阅者只在提交后收到通知，返回值（包括伪造的 allow/deny）与异常不参与裁决也不回滚已提交事实；等待型订阅者不能覆盖硬拒绝。

## 四、强制义务的一等接线

- 钩子 `allow` 返回的 `ObligationRequest` 经 `ObligationLedger.plan_declarations` 与触发提交同一事务提交 `obligation.declared` + `obligation.scheduled`（同一 `(task_id, dedup_key)` 语义相同复用、语义冲突 fail-closed 整批拒绝）。
- `TaskRuntime.pending_obligation_nodes()` 列出同一任务内已排入但未完成的义务节点 `NodeRef`，供 `DeterministicPluginRunner` 或 `NodeSession` 直接执行；`TreeArrange.spawn_cleanup_branch(obligation_id)` 可将义务节点物化为清理分支（节点身份复用 `node:{obligation_id}`）。
- 完成门禁：H-RESULT allow 但仍缺 `required_before=node_complete` 义务、H-COMPLETE allow 但仍有 `required_before<=branch_complete/task_complete` 义务时，框架强制把该决策改为 DENY `obligations_open`（`policy.decision` deny + `orchestration.rejected` 同事务），并把本钩子新声明的义务同事务声明/排入；`node.finished`/`branch.finished`/`task.finished` 均不产生。
- 证明验真：`satisfy_obligation(obligation_id, proof_ref=...)` 要求义务节点真实完成（`completed`/`no_model_completed`）、证明 `ContentRef` 原文存在且摘要匹配，并经 H-RESULT 钩子验真（facts 携带 `obligation_id`/`proof_kind`/`proof_digest`）后同事务提交 `obligation.satisfied`；未完成节点或缺失证明 fail-closed。

## 五、控制面与恢复/快照

- `request_control(kind, scope, scope_refs, stage, ...)` 只追加 `control.requested`（`kind=control` CAS fence，不要求 runner 存活；同 `request_id` 幂等重放、冲突拒绝）；`apply_control/apply_pending_controls` 经 H-CONTROL 提交 `policy.decision` + `control.applied`（applied/rejected/noop）并应用暂停/恢复/停止/关闭目标状态。暂停/停止/关闭目标阻止后续派发、选择与收尾；分支/目标域控制精确作用于引用分支/目标。
- `ArrangementState.from_view` 从 TaskStore 的最新快照 + 后续事件（全量历史）重建分支、节点、交付、控制与义务；若快照带 `agent-core/arrange-state-v1` 状态，会与按 `snapshot_seq` 前缀事件重建的状态逐字段比对，不一致 fail-closed 拒绝。
- `Snapshotter` 只在 claim fence 下写入 `TaskSnapshot`：`state` 仅含状态/游标/ContentRef 引用，不含消息/对话/工具原文，并经 `validate_snapshot_state` 校验。
- `TaskRuntime.recover()` / `TreeArrange.recover()` 返回分支/节点/交付/控制/开放义务/待执行义务节点摘要；恢复后旧 claim 代次写入被 `StaleClaimError` 拒绝，同 `operation_id`/决策摘要重放不重复派发，seq 连续。

## 六、验证证据（本轮框架层）

```bash
cd /maidea/sdc1/webstorm/agent-core
PYTHONPATH=new python3 -m compileall -q new/agent_core
PYTHONPATH=new PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -m pytest -q -p no:cacheprovider \
  new/tests/test_blackbox_agent_core_*.py
PYTHONPATH=new PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -m pytest -q -p no:cacheprovider new/tests
PYTHONPATH=new:ext PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -m pytest -q -p no:cacheprovider ext/tests
PATH="$PWD/.venv/bin:$PATH" .venv/bin/pyright -p ext/pyrightconfig.json
```

- 新增 t8 行为测试：`test_blackbox_agent_core_arrange.py`（8）、`test_blackbox_agent_core_arrange_policy.py`（5）、`test_blackbox_agent_core_arrange_plugins.py`（2），共 15 passed。
- agent_core 测试组（t2 6 个内核测试文件 + t8 3 个编排测试文件 + package 边界）：55 passed。
- 全量 `new/tests`：512 passed / 16 skipped；`ext/tests`：35 passed；pyright（ext 配置）：0 errors, 0 warnings。
- 说明：以上为框架自身外部行为测试结果，不证明真实模型、产品公开入口（t4/t6）或部署（t5/t6）验收；产品代码未在本任务修改。

## 七、边界与后续

- t8 仅扩展 `agent-core/new` 的框架编排层与框架测试/文档；未重新引入产品调度器、第二事件账本/第二 checkpoint/第二队列。
- 领域插件规则（Reviewer/清理/终态门/来源与认证等）由 t4 迁移并在产品公开入口验收；切库/旧路径删除/非 root 部署由 t5/t6 执行；消息与公开事件投影由 t9 完成。
- 每个目标分支的初始节点由 `spawn_target_branch` 随 `branch.spawned` 创建（`BranchRef.node_id`），分支收尾前该节点须经 `record_node_result`/`NodeSession` 正常完成或按策略被拒绝/分叉；义务节点由 `pending_obligation_nodes()` 暴露给同一任务的执行器强制排入。
