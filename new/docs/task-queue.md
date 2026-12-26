# 唯一任务队列：TaskStore 待领取视图与原子 claim-next

## 边界

- 不建立独立 queue/jobs/lease 表或产品调度器；队列事实只来自规范 TaskStore 行、事件/快照派生状态与既有 claim 记录。
- 任务可领取条件：`terminal == false`、状态不在 `NON_CLAIMABLE_TASK_STATUSES`（paused/blocked/external_wait/waiting/stopped）、`next_run_at` 已到（后端时钟）且没有活跃未过期 claim；已有过期 claim 的任务仍可领取并同时列为 `recovery_candidate`，原子接管会递增 generation 使旧 claim fencing 失效。
- 所有过期判定与 TTL 计算使用后端权威时钟：内存/文件测试后端用自身 `now()`；PostgreSQL 使用 `SELECT clock_timestamp()`。宿主墙钟不参与。
- 唤醒通知（`TaskWakeupHub`/`NotificationBus`/`WakeupTaskStoreNotifier`）仅在提交后触发重读/重扫，不是队列事实；claim/续租/release 通过可选 `notify_claim(ClaimNotification)` 通知唤醒，不追加事件、不改变日志。

## 公开 API（`agent_core`）

```python
@dataclass(frozen=True)
class TaskQueueEntry:
    task_id: str; status: str; terminal: bool
    claim_owner: str | None; claim_generation: int; claim_expires_at: str | None
    claim_active: bool; recovery_candidate: bool
    version: int; revision: int; last_seq: int
    next_run_at: str | None = None; retry_count: int = 0; ready: bool = True
    @property
    def claimable(self) -> bool: ...  # not terminal/not claim_active/ready/status claimable

@dataclass(frozen=True)
class TaskQueueView:
    generated_at: str                 # 后端时钟
    claimable: tuple[TaskQueueEntry, ...]   # 非终态且无活跃 claim（含 recovery 候选）
    recovery: tuple[TaskQueueEntry, ...]    # claimable 中已有过期 claim 的恢复候选
    active: tuple[TaskQueueEntry, ...]      # 非终态且 claim 活跃
    terminal: tuple[TaskQueueEntry, ...]    # 终态任务（永不可领取）

class TaskStore(Protocol):
    async def task_queue_view(self) -> TaskQueueView: ...
    async def list_claimable_tasks(self) -> tuple[TaskQueueEntry, ...]: ...
    async def claim_next_task(self, owner: str, *, ttl_seconds: int,
                              exclude_task_ids: Sequence[str] = ()) -> ClaimLease | None: ...
```

- `claim_next_task` 返回 `IssuedClaimLease`（含明文令牌供 `WriteFence`；仅内存持有，Store 不持久化明文），无可领取任务返回 `None`。排序：过期 claim 的 recovery 候选优先，其后按 `next_run_at`、再按 `task_id` 升序；`next_run_at`/`retry_count` 从最新 `task.state_changed` 的 `next_run_at`/`not_before`/`retry_at` 与 `retry_count` 字段派生，时间损坏或未到点 fail-closed 不可领取。
- 终态判定由 `derive_task_status(snapshot, events)` 统一派生：`task.finished`、`task.state_changed(terminal=true)`、快照 `task_terminal=true` 或 `status in TERMINAL_TASK_STATUSES` 任一命中即终态；后续事件可更新非终态文本。
- 过期时间不可解析时 fail-closed 视为活跃（不领取、不列为 recovery）。
- 可注入后端新增端口：`TaskStoreBackend.list_queue_records()` 返回 `TaskQueueRecord`；`TaskStoreBackend.claim_next_available(owner=..., token_digest=..., ttl_seconds=..., exclude_task_ids=...)` 在同一原子事务中完成选择+条件领取并返回 `ClaimNextResult`。

## PostgreSQL 实现（`pentest_agent.persistence.task_store.PostgresTaskStoreBackend`）

- 复用既有 `agent_tasks` / `agent_task_snapshots` / `agent_task_claims` / `agent_task_events` 表，不新增 schema/manifest。
- `claim_next_available` 在一个数据库事务内：取 `pg_advisory_xact_lock(hashtext('agent-task-queue'))` 串行化队列选择 → 用 `clock_timestamp()` 判定 `task.finished` / `task.state_changed` / 快照与 claim 过期 → 对候选取每任务 `agent-task:<task_id>` advisory lock 并与已有 `begin`/`acquire_claim` 锁序一致 → 复核终态/活跃 claim → 以 `revision` CAS 更新 `agent_tasks.revision/claim_generation` 并 upsert `agent_task_claims` → 提交后返回。并发 runner 不会重复领取同一任务；旧代次令牌/提交/续租仍由既有 fencing 拒绝。
- 框架内存/文件后端用进程内 `_queue_lock` + 每任务锁实现同样语义，供无数据库测试。
- `TransactionalTaskStore` 在 `begin`→`commit/rollback` 间持每任务事务锁串行化并发 NodeSession 提交；claim/续租/release 走后端乐观冲突重试，不阻塞已开启事务的接管测试。产品不再使用 `SerializedTaskStore` 旁路。

## 产品接线

- 产品直接使用 `TransactionalTaskStore`（不再包 `SerializedTaskStore`）；`WakeupTaskStoreNotifier.notify_claim` 将 claim/release 唤醒转发到 `TaskWakeupHub`。
- `HostTaskDriver` 继承框架 `TaskDriver`，仅保留 `HostDriverPorts`/`ControlDecisionSource`/`ModelPort` 端口；通用 step 排序、claim/心跳/recover、pending 节点/义务、控制、join/root 完成、事件驱动重试由 `agent_core.driver.ArrangementLoop` 执行，不再保留内存尝试集合。`adopt_claim(lease)` 复用 `claim_next_task` 原子租约并启动心跳。

## 测试

- 框架：`new/tests/test_blackbox_agent_core_queue.py`（视图分类/后端时钟、并发无重复、过期接管 fencing、终态排除、exclude、文件后端、通知非队列事实）。
- 产品 PG：`backend/tests/tooling/test_host_plugins_task_queue_pg.py`（真实 PostgreSQL 并发 claim-next、过期 takeover、终态事件/快照排除、`SerializedTaskStore` 转发与 DB 时钟）。
