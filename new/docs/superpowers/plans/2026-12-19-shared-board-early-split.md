# 任务共享面板和提前分叉 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use subagent-driven-development (recommended) or executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 节点通过白名单工具按 UUID 交流、建议拆分或合并，提前分叉只由编排器在安全点裁决。

**Architecture:** 在默认编排内持有任务级面板；向实例绑定受限原生工具，节点循环只检查是否需要交回。由编排器协调待审标记、单次决策、队列及现有汇总路径。检查点只存纯数据。

**Tech Stack:** Python 3.12、asyncio、ToolRegistry、pytest、pyright。

**Spec:** [节点共享交流面板与提前分叉](../specs/2026-12-19-shared-board-early-split-design.md)

## Global Constraints

- 文件相对 `new/`，命令在仓库根执行。使用现有工作区，保护已有未跟踪源码和暂存改动，不能把其他改动混入提交。
- 工具仅由 `NodeContract.allowed_tools` 授权。只用现有 `next_node` 执行调度。不上数据库、不启动服务、不改旧版实现。
- 工具批次完整写回后才允许交回；不能重放输入和已完成或结果未知的调用。保留真正到限、暂停、终止、门控、外部信号和最终询问语义。
- 下文 `T` 表示 `PYTHONPATH=new PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -m pytest -q -p no:cacheprovider`。每项先验证目标失败，再验证修复；未单独授权时不整文件提交未跟踪的用户源码。

## Review Focus

1. 同类实例和跨任务引用不能冒充发送者或读取其他任务数据。
2. 同轮剩余工具必须执行一次，最后一轮不允许伪续租。
3. 未采纳、越权和重复建议不能卡住父节点或重复分叉。
4. 嵌套分叉和单并发不能让上层汇总永久等待。
5. 恢复时区分普通暂停、外部信号、待审和已消费；拒绝不一致的快照。

### Task 1: 任务内目录、消息与建议

**Files:** 新建 `agent/arrange/auto_node/board.py` 和 `tests/test_blackbox_board.py`；修改 `agent/arrange/auto_node/main.py` 的实例装配与分叉、合并关系登记，按需调整 `agent/nodes/nodes.py`、`docs/tool-decorator-design.md`。

**Interfaces:** 复用 `NodeRecord`、`ToolRegistry.merged()`。任务级 `TaskBoard` 绑定 `board_read(after=0, limit=20)`、`board_post(text, reply_to=None)`、`board_suggest(kind, reason, parent=None, sources=None)`；返回目录、消息或带 `seq` 的回执。

- [ ] 写 `test_directory_and_replies`、`test_board_permissions`、`test_foreign_or_forged_message`。用实际节点工具调用，断言 `len(ids) == 2`、`reply["reply_to"] == 1`、`view["messages"] == []`（另一任务）。验证分页、修改副本无影响、未知 ID 和同源合并无写入。
- [ ] 运行 `T new/tests/test_blackbox_board.py`，确认缺少面板能力而失败。
- [ ] 实现按任务分配序号、按实例绑定身份、派生目录、记录父子和合并来源、校验引用与建议。只把已授权工具合并到该节点，沿用冲突检查。
- [ ] 重跑该文件及 `new/tests/test_blackbox_node_contract.py`，全部通过；核对变更范围。

### Task 2: 提前交回、决定、续跑和汇总

**Files:** 修改 `agent/nodes/nodes.py`、`agent/arrange/auto_node/{board,main,node_state,next_node_tool}.py`、`docs/{arrange,context}-design.md`；新建 `tests/test_blackbox_early_split.py`。

**Interfaces:** 节点循环在下一次模型请求前查询 `split` 建议，返回带专用原因的 `NodeOutcome.PAUSED`。`NodeRecord.split_review` 区分待审；`AutoNode` 向 `ask_model` 提供 `suggestions`，在 `apply` 后一次性清算。原有 `fork_node`、`join_nodes` 校验及返回类型保持不变。

- [ ] 写 `test_early_split_at_boundary` 和 `test_decline_continues`：首轮“建议 + 计数”，断言 `effects == [1]`，采纳时 `parent.state is NodeState.FORKED`，未采纳时 `cursor.model_round == 2` 且 `max_rounds == 5`。参数化无决定、非法拆分、重复建议、实际到限。
- [ ] 写 `test_join_suggestion`、`test_nested_split`、`test_pause_precedence`，断言只有合法编排调用能创建汇总、单并发汇总只运行一次，外部等待或普通暂停不能被分叉。
- [ ] 运行 `T new/tests/test_blackbox_early_split.py`，确认因没有待审和建议消费而失败。
- [ ] 插入安全点并保护 `wake`、队列和普通恢复。校验后才能从待审到 `forked`；仅消耗本次已呈交的建议。拒绝自动续跑；嵌套分叉把上级汇总来源更新为本次汇总 ID。更新编排工具说明。
- [ ] 运行 `T new/tests/test_blackbox_{early_split,round_limits,goal_trigger}.py`，核对调度事件及回执不变。

### Task 3: 检查点与回归

**Files:** 修改 `agent/arrange/auto_node/{board,main}.py` 的导出和恢复；若新增快照字段同步 `task_mgr/checkpoint.py` 和节点读写。新增 `tests/test_blackbox_board_recovery.py`，补充 `tests/test_blackbox_checkpoint_values.py`、`docs/task-design.md`、`README.md` 及接口索引。

**Interfaces:** `AutoNode.export_state() -> dict[str, Any]` 与 `restore_state(state: dict[str, Any]) -> None` 读写 `arrange_state.board` 和 `record_memory`，重绑实例工具，沿用 `Agent.from_file` 恢复入口。

- [ ] 写 `test_restore_review`、`test_restore_batch`、`test_restore_resolved`、`test_corrupt_board_rejected`，对比恢复前后 `sender_node_id`、`seq` 和父子关系，断言 `effects == [1]` 且没有重复建议、重复汇总；验证缺字段旧档和错配来源。
- [ ] 运行 `T new/tests/test_blackbox_board_recovery.py`，确认恢复缺少面板信息而失败。
- [ ] 导出独立纯数据，验证 ID/状态/引用一致，恢复时优先决策而非自动调度待审节点；同步使用说明和协议。
- [ ] 首先重跑恢复测试，再在仓库根执行 `PYTHONPATH=new .venv/bin/python -m compileall -q new`、`T new/tests`、`PYTHONPATH=new:ext .venv/bin/python -m pytest -q -p no:cacheprovider ext/tests` 和 `PATH="$PWD/.venv/bin:$PATH" .venv/bin/pyright -p ext/pyrightconfig.json`。要求无失败、无类型错误。检查最终差异和暂存区，记录跳过项。
