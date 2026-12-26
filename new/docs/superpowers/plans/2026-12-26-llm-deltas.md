# 模型分片事件 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use subagent-driven-development (recommended) or executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 让 `@agent.event` 分开监听模型返回的推理文本和正文。

**Architecture:** 在 `LLMClient` 解析响应时发布两种 `EventType`，不改变 `Reply`。显式开启流式传输时 `chat` 复用现有流迭代器；运行期使用按任务隔离的缺省总线。

**Tech Stack:** Python 3.12、OpenAI 兼容响应、EventBus、pytest。

**Spec:** [模型分片事件](../specs/2026-12-26-llm-deltas-design.md)

## Global Constraints

不增加依赖，不覆盖已有改动；只转发服务返回的文本。以下文件相对 `new/`，验证命令从仓库根执行。

## Review Focus

- 同一块双字段按推理、正文排序，不漏纯推理块。
- 空值不发事件，空白保留，不误发工具参数。
- 断流后按尝试号作废，重试不重复计量。
- 工具数据不合法时不能先发成功结束。
- 共享客户端不串任务，显式总线不重复发布。

---

### Task 1: 模型事件与失败语义

- [x] 在 `tests/test_blackbox_event_object_contracts.py` 校验必填键，在 `tests/test_blackbox_llm_client.py` 检查前四项及 `assert reply.content == "正文"`。
- [x] 执行 `PYTHONPATH=new .venv/bin/python -m pytest -q new/tests/test_blackbox_{llm_client,event_object_contracts}.py`，确认缺分片或错误结束状态导致失败。
- [x] 在 `events/contracts.py` 登记两种事件，在 `llm/llm.py` 共用分片发布逻辑，完整回复校验成功后再计量并结束。
- [x] 重跑本组，核对用量、重试和原迭代接口。

### Task 2: Agent 实时接入与回归

- [x] 在 `tests/test_blackbox_foundation_contracts.py` 覆盖订阅入口，在 `tests/test_blackbox_llm_client.py` 以离线响应验证下一块到达前已收到当前片、显式总线和并发隔离。
- [x] 执行 `PYTHONPATH=new .venv/bin/python -m pytest -q new/tests/test_blackbox_{foundation_contracts,llm_client}.py`，确认缺流式传输或默认接线时失败。
- [x] 在 `llm/llm.py` 让 `chat` 识别 `options["stream"] is True`，在 `agent/agent.py` 的编排调用处绑定任务总线，重跑本组。
- [x] 同步 `../AGENTS.md`、`README.md`、`docs/event-design.md` 与 `docs/llm-design.md`，执行根目录工程约定第 6 节的编译、两套测试、类型检查并审查差异。
