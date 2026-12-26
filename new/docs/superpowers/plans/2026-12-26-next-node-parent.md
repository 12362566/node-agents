# next_node 派生边 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use subagent-driven-development (recommended) or executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 新建节点时保存可验证的 `parent_node_id`，让连线不依赖事件推导。

**Architecture:** `agent` 从本轮变更集合解析 `parent`，由节点记录暴露只读关系，并通过编排记忆持久化。`agent_core` 在普通创建决策中补齐缺省父节点，直接复用节点投影。

**Tech Stack:** Python、pytest、现有编排检查点与事件存储。

**Spec:** [派生边设计](../specs/2026-12-26-next-node-parent-design.md)

## Global Constraints

- 在当前目录实施，只提交本次派生关系改动，不覆盖已有改动。命令从仓库根执行。
- 不增加依赖、事件种类、数据读取权限；缺少依据时保留空值。

## Task 1: next_node 创建与恢复

- [x] 在 `test_blackbox_auto_node`、`test_blackbox_board_recovery` 等中断言单触发、并发指定与省略、无效来源、看板、恢复、拆分合并。
- [x] 先运行 `PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=new .venv/bin/python -m pytest -q -p no:cacheprovider new/tests/test_blackbox_auto_node.py new/tests/test_blackbox_board_recovery.py new/tests/test_blackbox_round_limits.py new/tests/test_blackbox_pure_helpers.py`，验证缺少记录时失败。
- [x] 修改 `agent/arrange/auto_node/` 的 `decisions.py`、`next_node_tool.py`、`main.py`：解析时校验本轮来源，由 `start_node(..., *, parent_node_id=None)` 在启动前保存。
- [x] `node_state.py` 和 `board.py` 输出 `parent_node_id` 与 `parent`；`main.py` 在 `record_memory` 中兼容旧数据，校验引用。同步编排与任务文档。
- [x] 重跑本组并核对差异，确认通过。

## Task 2: agent_core 实际编排者

- [x] 在 `test_blackbox_agent_core_arrange` 覆盖同分支调用者、显式优先、未落地标识、重放与历史授权隔离。
- [x] 运行 `PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=new .venv/bin/python -m pytest -q -p no:cacheprovider new/tests/test_blackbox_agent_core_arrange.py`，验证普通创建缺少父节点时失败。
- [x] `agent_core/arrange/auto_node.py` 仅在缺省父节点时读取同分支已落地编排者，不向 `source_refs` 追加隐式来源。同步元数据文档。
- [x] 重跑本组，检查节点投影、祖先、重放和来源引用。

## Review Focus

- [x] 对照设计审查两处创建及恢复路径；检查 `git diff --check`、编译、`new/tests` 与 `ext/tests`、`pyright -p ext/pyrightconfig.json`。
