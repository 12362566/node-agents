# 共享 LLM 请求池 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 同一客户端默认并发两次请求；工具运行不占模型额度。

**Architecture:** 运行时按客户端身份复用独立线程池，不绑定单个事件循环。节点和编排仍由任务循环推进。同步工具用另一执行器，容器内执行的约束不变。

**Tech Stack:** Python、asyncio、concurrent.futures、pytest。

**Spec:** [请求池规格](../specs/2026-12-19-llm-request-pool-design.md)

## 全局约束与重点复核

不替换客户端、不序列化线程池、不改变节点并发配置和工具顺序。检查排队取消、在途取消、模型异常、同步命令阻塞、暂停后重放五种风险。

### 1. 请求边界与并发上限

- [x] 在 `tests/test_blackbox_llm_pool.py` 用受控的 chat 和事件证明两节点同时进入、第三个等待，异常和取消不影响后续请求。运行 `PYTHONPATH=. PYTHONDONTWRITEBYTECODE=1 ../.venv/bin/python -B -m pytest -q -p no:cacheprovider tests/test_blackbox_llm_pool.py --tb=short` 观察原实现失败。
- [x] 新建 `llm/pool.py`，实现 `pool_for(client, max_concurrent=None)`、异步执行与同步兼容路径。在 `config.py` 和 `agent/agent.py` 加入正整数配置和注入；保护 `llm/llm.py` 的懒初始化、`llm/usage.py` 的累计。
- [x] 接入 `agent/nodes/nodes.py`、`agent/arrange/auto_node/main.py`、`agent/context/compression/compressor.py` 的业务、交接、编排、压缩路径。验证各用途共享同一额度、决策回到原循环执行。

### 2. 释放事件循环与回归

- [x] 在同一测试文件以工具进入事件为起点，让第二个节点的模型响应解锁工具，先复现阻塞。
- [x] 修改 `llm/tools/base.py`、`llm/tools/registry.py` 和 `llm/tools/bind/tool_processor.py`，统一同步调用的线程切换并保留 awaitable 支持。验证普通、绑定和容器工具以及回执顺序。
- [x] 同步配置、模型、编排与工具文档。检查工作区差异，运行内核和扩展测试、compileall 和 Pyright；记录剩余限制。
