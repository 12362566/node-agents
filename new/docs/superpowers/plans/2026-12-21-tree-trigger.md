# 树形定向触发器 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use subagent-driven-development (recommended) or executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 让所有业务节点创建自提醒，根可指定树中其他活动节点。

**Architecture:** 轻量触发器与业务子树分离。原生工具绑定创建者，复用收件箱、信号锁和就绪判定。

**Tech Stack:** Python 3.12、asyncio、pytest。

**Spec:** [定向触发器](../specs/2026-12-21-tree-trigger-design.md)

## Global Constraints

不更改 AutoNode、公共工具表或业务派发权限。只保存纯数据；保留源码校验。沿用当前工作区未跟踪的树形实现，不代提交其他改动。

## Review Focus

- 非根 manager 和 worker 都不能改投他人。
- 消息先于等待到达时不能丢失或误唤醒。
- 非法载荷不消耗触发器，并发投递仅成功一次。
- 等待、门控与整任务暂停不得混用。
- 恢复不能复活已投递或越权的触发器。

### Task 1: 创建和投递

**Files:** `agent/arrange/tree/{trigger,policy,main,__init__}.py`、`agent/agent.py`、`tests/test_blackbox_tree_arrange.py`。

**Interfaces:** `tree_create_trigger(mode="wake", target=None)` 返回 `trigger_id`；`Agent.pending_triggers() -> tuple[TreeTrigger, ...]` 和既有 `Agent.trigger`。

- [x] 增加 `test_tree_trigger_*`，断言 `message` 后等待者仍暂停、`wake` 后收到有序两条消息；覆盖跨层、拒绝越权、等待前触发、门控、抢投和释放。
- [x] 运行 `PYTHONPATH=. ../.venv/bin/python -m pytest -q tests/test_blackbox_tree_arrange.py -k tree_trigger`，确认新接口缺失导致失败。
- [x] 绑定专用工具，按根实例授权。复用 `post` 和 `_wake_if_ready`，以 `trigger.message` 和 `trigger.wake` 区分行为，释放时清理。
- [x] 重跑上述测试并核对不新增业务记录、模型请求和控制授权。

### Task 2: 保存和恢复

**Files:** `agent/arrange/tree/checkpoint.py`、同一黑盒测试、`README.md`、`docs/{agent-design,arrange-design,task-design,foundation-interfaces}.md`。

**Interfaces:** `export_tree` 写入 `triggers` 和 `consumed_triggers`，`validate_tree` 核对路由、收件箱和已用标识。

- [x] 增加 `test_tree_trigger_restore*`，断言保存前后 UUID 一致、静默未读不唤醒、重复和越权抛出 `ValueError`；运行同一命令观察失败。
- [x] 持久化未消费项，复用运行时权限校验，补充调用示例和恢复规则。
- [x] 复核并发自动保存、已读后重放、校验时载荷变化和真实旧档升级，保持内置根源码校验。
- [x] 核对聚焦测试、内核与扩展完整测试、编译及 Pyright，检查工作区差异。
