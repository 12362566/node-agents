# 工具输出按需提取与自动压缩 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use subagent-driven-development (recommended) or executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 用一个可选的工具 IO 拦截器为主模型回填定向提取结果或较短摘要。

**Architecture:** 工具视图选择唯一有效的 `ToolOutputSummary`，模型工具说明和参数剥离共用该配置。节点只在成功判定和工具门控通过后请求回填文本，保留直接调用的返回值。

**Tech Stack:** Python 3.12、原有 IO 链与模型请求池、pytest、pyright。

**Spec:** [已审核的双模式设计](../specs/2026-12-27-tool-output-summary-design.md)

## Global Constraints

- 不增加依赖、抽象钩子、事件或存档字段。默认关闭，局部优先，单次调用不共享关注点。
- 只有无关注点的自动压缩要求超过 4000 字符（可配置）且结果更短。显式提取不受长度限制。
- 工具错误、门控暂停或终止、空白输出不请求；请求失败只回退原文，取消继续传播。

## Review Focus

- 旧的工具说明、隐藏绑定参数与新增字段重名时不能被覆盖。
- `**kwargs`、模型的业务历史与工具实参不应成为额外的数据通道。
- 输出长度临界、同批不同关注点及并发复用客户端不得串扰。
- 脚本失败、门控和回执应只依赖实际结果，门控提示原样附加。
- 等待摘要中断时不持有检查点锁，恢复不重复执行工具。

### Task 1: 工具配置及参数隔离

**Files:** `llm/tools/summary.py`（新）、`llm/tools/__init__.py`、`llm/tools/registry.py`、`tests/test_blackbox_tool_output_summary.py`（新）。

**Interfaces:** 使用 `IOInterceptor` 和现有工具说明处理。导出 `ToolOutputSummary(llm=None, *, threshold=4000)`，通过 `Tool.output_summary` 选取本工具返回顺序中的第一个配置。

- [ ] 写入 `test_summary_parameter_is_local_to_model_spec`、重名和阈值测试：`assert "summary_focus" not in params["required"]`，直接调用只收到业务参数，原说明不变。
- [ ] 从仓库根执行 `PYTHONPATH=new .venv/bin/python -m pytest -q -p no:cacheprovider new/tests/test_blackbox_tool_output_summary.py`，确认缺少拦截器时失败。
- [ ] 实现可选参数、冲突检测与按次剥离；局部和全局配置合并后只注入一次，保持三个 IO 钩子和直接调用的语义。
- [ ] 复跑上面的测试及 `test_blackbox_tool_registry.py`、`test_blackbox_tool_execution.py`，预期全部通过。

### Task 2: 模型回填、降级及使用说明

**Files:** `llm/tools/summary.py`、`agent/nodes/nodes.py`、`tests/test_blackbox_tool_output_summary.py`、`docs/tool-decorator-design.md`。

**Interfaces:** 消费任务 1 的 `Tool.output_summary`。`ToolOutputSummary.summarize(call, content, *, llm, task_id, node_id)` 异步返回用于工具消息的文本。

- [ ] 用真实节点和离线模型编写双模式边界、单轮隔离、并发、异常、门控与取消用例，断言 `node.tool_receipts`、`node.cursor.model_round` 及 `role=tool` 的内容和调用编号。
- [ ] 运行新测试，确认未接入时回填原文且未请求摘要。
- [ ] 在工具门控后、附加提示前调用共享池的 `chat(..., tools=())`，只发送当次数据；不改变检查点锁内的回执写入和游标更新。同步工具设计文档与可运行用法。
- [ ] 重跑定向测试；从仓库根按工程约定运行 compileall、核心套件、扩展套件和 pyright，检查 diff。
- [ ] 仅在获准时提交本功能，排除工作区其他变更。
