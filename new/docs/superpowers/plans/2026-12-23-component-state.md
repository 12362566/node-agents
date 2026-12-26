# 节点和插件的类型化状态 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use subagent-driven-development (recommended) or executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 组件通过自己的 dataclass 显式保存和恢复字段，失败策略由组件选择。

**Architecture:** 现有任务存储实例持有按任务和租约隔离的内存状态。快照只加入一个有版本的可选索引，每个组件的状态内容单独存储、分别校验。插件和节点共用同一套生命周期。

**Tech Stack:** Python >=3.12,<3.14，标准库，现有 pytest 黑盒用例。

**Spec:** [组件状态设计](../specs/2026-12-23-component-state-design.md)

## Global Constraints

- 不保存整个实例，不使用 pickle、动态导入或新增依赖。未接入的组件和旧快照不要求迁移。
- 只在任务快照时持久化；保留历史重放、指纹、claim 和授权校验。错误包含组件、字段路径，不包含数据值。
- 默认 `state_restore_policy = "raise"`；可选 `"reset"` 告警并恢复初值。保存失败一律保留原恢复点。
- 本工作区原有包和测试整体未跟踪，暂存区另有用户改动。各步只核对本次变更，不把既有工作纳入提交。

## Review Focus

1. `bool` 不当作 `int`；嵌套类型错误保留路径。
2. 恢复先修改再抛错，不能把半恢复对象交给业务。
3. 同一对象切换节点及不同任务的同名组件不得串值。
4. 保存时仍有组件执行或租约过期，不能推进恢复点。
5. 新快照不丢失尚未重建的组件；重置策略不能跳过编排校验。

---

### Task 1: 插件状态与快照往返

**Files:** 新建 `agent_core/component_state.py`、`tests/test_blackbox_agent_core_component_state.py`；修改 `agent_core/plugin_rpc.py:77-86,318-326,401-418,533-537,656-670`、`agent_core/task_store.py:1281-1289,1568-1586`、`agent_core/arrange/runtime.py:96-119`、`agent_core/arrange/state.py:197-207`、`agent_core/errors.py` 和 `agent_core/__init__.py`。

**Interfaces:** 消费 `TaskView`、`WriteFence`、`TaskStore.put_content/get_content` 和 `TaskServer.invoke`。产出 `ComponentStateError(SnapshotValidationError)`、`component_call(store, fence, kind, key, component)` 异步上下文、`snapshot_components(store, fence, view)` 异步上下文和 `state_index(snapshot_state)` 索引解析。

- [x] 写 `test_plugin_roundtrip`：两次调用后快照，第三次调用不保存，重建文件存储，应恢复 `CounterState(count=2)`、未导出字段为初值；`test_lifecycle_private` 断言状态方法不在公开列表且调用被拒。
- [x] `PYTHONPATH=. ../.venv/bin/python -m pytest -q tests/test_blackbox_agent_core_component_state.py`，确认先因状态丢失或方法泄露而失败。
- [x] 按组件声明的 `state_type` 递归编解码，仅接纳规格中的类型；首次业务调用前恢复，同实例不重复覆盖。将 `component_states` 索引按 `(kind, key)` 排序，每项仅存 `kind/key/state_ref`，保留未加载项。校验后仅排除此索引再比对事件重放。
- [x] 重跑上述命令及 `tests/test_blackbox_agent_core_plugin_rpc.py`、`tests/test_blackbox_agent_core_arrange.py`，全部通过后核对变更。

### Task 2: 失败策略与保存边界

**Files:** 修改 `agent_core/component_state.py`、`agent_core/driver.py:1016-1019`，补充 `tests/test_blackbox_agent_core_component_state.py`。

**Interfaces:** 复用上一步上下文和错误类型，接入 `state_restore_policy: Literal["raise", "reset"]`。

- [x] 写 `test_typed_fields`、`test_restore_policy`、`test_failed_snapshot`、`test_preserve_dormant`。断言嵌套错型、循环、未知字段、缺必填字段被拒；新增默认值可读；单项损坏不波及其他项；部分恢复报错后只允许初值或停止；忙碌、过期租约和导出失败都不替换原快照。
- [x] 运行第一步的测试命令，确认不具备相应策略的用例失败。
- [x] 只在声明允许时恢复初始值并告警。保护执行与快照边界，驱动不得吞掉组件保存失败。保留默认编排和指纹校验。
- [x] 重跑状态和 `tests/test_blackbox_agent_core_store.py` 用例，确认通过并检查失败路径。

### Task 3: 两类节点与使用说明

**Files:** 修改 `agent_core/plugins.py:498-540`、`agent_core/driver.py:261-272,486-504`、`agent_core/component_state.py`；补充同一黑盒测试；新增 `docs/agent-core-component-state.md`。

**Interfaces:** 复用 `component_call`，确定性节点和会话用 `kind="node"`、`key=ref.node_id`，插件用 `kind="plugin"`、`key=登记名`。

- [x] 写 `test_node_isolation`、`test_model_sessions`、`test_task_isolation`。共用实例按 A/B/A 调用分别读到 0/0/1；普通及义务会话重建后读到上次快照值；另一任务下同名组件仍为初值。
- [x] 运行第一步的测试命令，确认节点恢复和隔离用例先失败。
- [x] 在跳过已完成执行之后包裹 `PluginNode.execute`，两条模型分支合用会话执行入口。切换对象时仅在内存暂存类型化字段；释放租约时清理活绑定。写中文接入示例和恢复时效说明。
- [x] 重跑状态用例，随后按项目约定运行核心及扩展测试、语法编译与类型检查；核对差异，区分原有问题与回归。
