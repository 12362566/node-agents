# 分块上下文压缩 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use subagent-driven-development (recommended) or executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 按[设计稿](../specs/2026-12-27-context-compression-design.md)在节点内实现可恢复、可仲裁的分块压缩。

**Architecture:** 对会话维护逐条状态，从实际请求派生只读视图；插件优先、节点策略次之；提交前在节点锁内校验修订。

**Tech Stack:** Python、asyncio、dataclasses、pytest、Pyright。

## Global Constraints

不另建用户继承层；不覆盖其他工作；固定区只计量；不在锁内执行外部调用；检查点不保存原文副本。

## Review Focus

重点反证同轮重复、跨所有者重压、拆散工具调用、冲突覆盖和容量过界。

### Task 1: 接口与计量

**Files:** agent/context/compression/{policy,counter}.py、agent/plugin/types.py、agent/context/types.py；tests/test_blackbox_block_compression.py

- [x] 验证阈值、只读视图、请求区间、输入用量校准和普通插件兼容性。
- [x] 先补失败测试，最小实现后复跑：`PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=. ../.venv/bin/python -m pytest -q -p no:cacheprovider tests/test_blackbox_block_compression.py`。
- [x] 审查变更，按任务仅提交涉及的文件。

### Task 2: 计划与执行

**Files:** agent/context/compression/{manager,state}.py；tests/test_blackbox_block_compression.py

- [x] 先用重叠匹配、工具组和失败样例反证越权，再实现分配、保留尝试、局部校验与重新计量。
- [x] 先补失败测试，最小实现后复跑：`PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=. ../.venv/bin/python -m pytest -q -p no:cacheprovider tests/test_blackbox_block_compression.py`。
- [x] 审查变更，按任务仅提交涉及的文件。

### Task 3: 接入业务循环

**Files:** agent/nodes/nodes.py、agent/context/compression/runtime.py、agent/arrange/tree/policy.py；tests/test_blackbox_node_compression.py

- [x] 用实际模型入口记录请求；验证回合、动态上下文、冲突丢弃、容量拒发和通知。
- [x] 先补失败测试，最小实现后复跑：`PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=. ../.venv/bin/python -m pytest -q -p no:cacheprovider tests/test_blackbox_node_compression.py`。
- [x] 审查变更，按任务仅提交涉及的文件。

### Task 4: 保存与恢复

**Files:** agent/nodes/nodes.py、agent/agent.py、agent/context/compression/state.py；tests/test_blackbox_compression_checkpoint.py

- [x] 覆盖挂起、未知结果、尝试水位、旧档迁移与新档拒读。
- [x] 先补失败测试，最小实现后复跑：`PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=. ../.venv/bin/python -m pytest -q -p no:cacheprovider tests/test_blackbox_compression_checkpoint.py`。
- [x] 审查变更，按任务仅提交涉及的文件。

### Task 5: 回归与说明

**Files:** docs/、tests/；tests

- [x] 核验两个测试套件和静态检查，记录行为变化及剩余限制。
- [x] 执行全量检查：`PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=. ../.venv/bin/python -m pytest -q -p no:cacheprovider tests`。
- [x] 审查变更，按任务仅提交涉及的文件。
