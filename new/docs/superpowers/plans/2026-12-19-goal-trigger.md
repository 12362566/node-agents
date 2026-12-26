# 目标节点与外部触发器 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use subagent-driven-development (recommended) or executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 按需注册两个中间节点，通过 Python 按实例放行当前任务中的一次等待。

**Architecture:** 节点负责输入、等待请求与交付；AutoNode 负责按 UUID 记账、排队及原有交接。Agent 只协调外部入口和执行者生命周期。

**Tech Stack:** Python 3.12、asyncio、threading、pytest、现有 pickle 检查点。

**Spec:** [已确认规格](../specs/2026-12-19-goal-trigger-design.md)

## Global Constraints

- 路径及命令相对 `new/`；当前 main 的 HEAD 不含此实现，保留工作区和索引，不暂存、不提交。
- 只通过 `resources.nodes_dir` 加载同名文件，恢复提供同来源；不默认注册、不启动网络服务，不新增依赖、状态、事件或模型工具。
- 目标不改 `initial_inputs`，不决定结束；编排只看交接，原文仅由已完成节点的 `{"$result": "实际节点 UUID"}` 引用。

## Review Focus

1. `1`、`"true"` 不是真布尔；`None` 是有效载荷。
2. 启动门控暂停不是外部等待；不能抢投。
3. 同步暂停回调立即投递不能死锁或丢信号。
4. 后台退出时两个线程抢投只能成功一次，不能遗留排队工作。
5. 交付后摘要前恢复只做交接，不重跑业务。

---

新增 `tests/test_blackbox_goal_trigger.py` 集中放以下测试；沿用 `tests/test_blackbox_agent.py` 和 `tests/test_blackbox_auto_node.py` 的 FakeLLM、临时目录与脚本化决策。每项先红后绿，使用同一条命令复跑。

```bash
export PYTHONPATH=. PYTHONDONTWRITEBYTECODE=1
check() { ../.venv/bin/python -m pytest -q -p no:cacheprovider tests/test_blackbox_goal_trigger.py -k "$1"; }
```

### Task 1：可选节点与确定性交付

**Files:** 新增 `nodes/goal_trigger/GoalNode.py`、`nodes/goal_trigger/TriggerNode.py`、上述测试；修改 `agent/nodes/nodes.py`。
**Interfaces:** 使用 `Node.run(inputs: Any = None) -> NodeResult`（异步）、`check_result`；给 Node 增加默认 `external_kind: str | None = None`，两类分别声明 `goal`、`trigger`，仅以 `NodeResult(NodeOutcome.PAUSED, reason=self.external_kind)` 请求对应等待。

- [ ] 写 `test_optional_loading`：临时目录复制零、单个、两个文件，断言注册名恰为所选集合；`test_optional_goal` 断言 `result.content == {"mode": mode, "goal": "发布"}`（set、milestone），check 真再含 `achieved=True`，假和无输入触发器返回 PAUSED。缺字段、空白目标、未知模式、非布尔检查值报错；创建时传 payload 不能放行。
- [ ] 跑 `check optional`，确认因节点文件缺失失败。
- [ ] 写同名 Node 子类、非空 prompt、无工具 NodeContract，输入分别为 `("mode", "goal", "achieved")`、`()`；显式校验必填项与类型，不做业务模型请求；所有返回经 `self.check_result`。
- [ ] 重跑 `check optional`，全过。

### Task 2：共享等待与原任务放行

**Files:** 修改 `agent/arrange/auto_node/{main,node_state}.py`、`agent/agent.py`、上述测试。
**Interfaces:** `Agent.trigger(node_id: UUID, payload: CheckpointValue) -> None`、`Agent.update_goal(node_id: UUID, *, achieved: bool) -> None` 委托 `AutoNode.accept_signal(node_id: UUID, kind: str, value: CheckpointValue) -> None`。NodeRecord 增 `external: dict[str, Any] | None`，内容为 `kind`、`phase`（waiting/received/consumed），仅 received 含 `value`。

- [ ] 写 `test_signal_isolation`：单并发、两个触发实例及独立工作，断言独立工作先完成、`not arrangement.is_done()`；乱序放行，分别断言 `record.result == {"payload": None}` 和嵌套载荷副本。`test_signal_goal` 校验 `achieved is True`、原目标与任务 ID 不变、下游收到整份结果、最后仍询问模型。
- [ ] 写 `test_signal_reject`：未知/跨任务 ID、错误接口、门控暂停、未等待、终态、重复、更新 False 或 1、循环/对象载荷均抛错且快照不变；`resume()`、`resume_node()`、模型 wake 均不能替代信号。`test_signal_race` 用 Event/Barrier 覆盖同步 NODE_PAUSED 回调、直接 async_run、后台退出交界双线程竞争，断言 `len(successes) == 1`、仅一次 NODE_FINISHED；不用 sleep。
- [ ] 跑 `check signal`，确认缺接口或普通唤醒绕过等待。
- [ ] 在 `_finish_tasks` 先核对声明与暂停原因、写 waiting 并转 PAUSED，再锁外发布事件。`wake_node` 在改输入前拒绝外部等待，`resume_node` 不提前改游标；`resume`、`_start_queued` 排除 waiting。保留独立调度，空闲无决策即返回，等待仍 active；拒绝的 wake 不导致空转。
- [ ] 外部入口先用 `task_mgr/checkpoint.py` 的 `_validate_checkpoint_value` 校验并复制载荷；任务级短锁内复核任务、实例、种类、PAUSED 和 waiting，再一次性改 received。手动暂停只接收；否则由执行循环去重排队。用同一锁协调 Agent.run、async_run 的执行权及退出前复查：活动时通知所属循环（含 asyncio.wait 等待中），退出已交权则启动唯一续跑者，不只看线程 is_alive；不持锁跨 await、发布事件或调用模型。
- [ ] `_execute_node` 优先续 `pending_outcome`；否则仅 received 时用原 `record.inputs` 的 check 目标加 `achieved=True` 或封装 `{"payload": value}`，经 `node.check_result`，原子写 result、consumed（去掉 value）与 pending_outcome，沿原保存、摘要、完成路径。普通输入保持 `_deliver_inputs` 语义。
- [ ] 重跑 `check signal`，全过。

### Task 3：三阶段恢复与回归

**Files:** 修改 `agent/arrange/auto_node/main.py`、`agent/agent.py`、上述测试、`README.md`、`docs/{agent,arrange,task}-design.md`。
**Interfaces:** `AutoNode.export_state() -> dict[str, Any]`、`restore_state(state: dict[str, Any]) -> None` 读写 `record_memory[str(node_id)]["external"]`；沿用 `Agent.save()`、`Agent.from_file()`。

- [ ] 写 `test_restore_phases`：两类节点在等待、手动暂停后接收、待交接三个时间点保存重建，断言 `restored.task.task_id == original_id`。恢复后任务为 PAUSED，显式 resume 后依次仍等待、无需重发、仅续摘要；断言一次交付、拒绝重投。`test_restore_invalid` 拒绝错种类、缺 value、非法阶段/状态组合，旧普通暂停快照仍可恢复。
- [ ] 跑 `check restore`，确认等待记录丢失或被自动排队。
- [ ] 扩展 record_memory 导出过滤条件，快照收集与信号变更互斥，磁盘写入在锁外；恢复校验阶段、节点声明与 pending_outcome 一致性，过滤原 pending 和自动补队，waiting 不排、received 去重、consumed 不重投。
- [ ] 重跑 `check restore`，全过；文档示例展示选装、从 `EventTypes.NODE_PAUSED` 取 `data["node_id"]`、两种调用与恢复条件。
- [ ] 运行下列回归，全部退出 0，仅允许仓库约定的条件跳过，类型检查 0 errors。

```bash
../.venv/bin/python -m compileall -q .
../.venv/bin/python -m pytest -q -p no:cacheprovider tests
PYTHONPATH=.:../ext ../.venv/bin/python -m pytest -q -p no:cacheprovider ../ext/tests
(cd .. && PATH="$PWD/.venv/bin:$PATH" .venv/bin/pyright -p ext/pyrightconfig.json)
```
