# 插件方法互斥挂载 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use subagent-driven-development (recommended) or executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 在函数定义上为插件方法固定唯一调用入口，未标注方法兼容现有容器调用。

**Architecture:** Plugin 在类创建时解析入口；Mount 只持有任务实例，按节点组装绑定工具；Agent 在启动与恢复时安装同一套挂载逻辑。

**Tech Stack:** Python 3.12、Pyro5、pytest、pyright。

**Spec:** [决策与边界](../specs/2026-12-26-plugin-method-mount-design.md)

## Global Constraints

仅改现有运行时，不增加依赖，不让 container 反向导入 agent，不改变合同或快照字段。隔离分支本地提交，不合并主分支。命令从仓库根执行，使用主仓库 `.venv/bin` 下的 Python 和 pyright。

## Review Focus

1. 混合类的原生方法不能通过 RPC 访问，包括继承方法。
2. 原生工具不能绕过节点白名单、IO、成功回执和重名冲突。
3. 节点只看到自己与角色声明的插件，不能泄漏其他节点的说明、工具或回调。
4. 无容器时原生方法可用，但不把容器方法改成宿主直调。
5. 树形预绑定与恢复不能丢工具或序列化插件状态。

### Task 1：方法声明和 RPC 互斥

**Files:** `AGENTS.md`、`new/docs/plugin-mount.md`、`new/agent/plugin/{__init__,types}.py`、`new/container/agent/server/task_server.py`、`new/tests/test_blackbox_plugin_methods.py`。

**Interfaces:** `plugin_method(mode: Literal["native", "container"])` 返回保留签名的装饰器；插件类提供按有效定义解析的方法名。

- [ ] 先更新不变量与插件说明，写方法验证和本地 RPC 测试；`PYTHONPATH=new python -m pytest -q new/tests/test_blackbox_plugin_methods.py` 应因缺少声明 API 失败。
- [ ] 实现声明校验和 RPC 过滤；验证 `submit`、未标注方法可用，`query` 不可 RPC。重跑上述测试及 `new/tests/test_blackbox_plugin_mount.py` 通过后提交。

### Task 2：节点视图与共享实例

**Files:** `new/agent/plugin/mount.py`、`new/agent/nodes/nodes.py`、`new/tests/test_blackbox_plugin_methods.py`。

**Interfaces:** `Mount.apply(node, role)` 复用实例并更新节点绑定；`Node.resolve_tools()` 返回按合同过滤的独立 ToolRegistry。

- [ ] 新增混合调用和角色切换用例，断言 `Notes__query` 无 self、共用实例、成功回执生效、未声明节点无说明且拒绝调用；运行任务 1 测试命令观察失败。
- [ ] 用 `make_spec` 和已有合并逻辑接入原生方法；限制说明和回调范围，刷新已有缓存。运行任务 1 测试及 `new/tests/test_blackbox_tool_registry.py`、`new/tests/test_blackbox_tool_execution.py`，通过后提交。

### Task 3：无容器与恢复，回归交付

**Files:** `new/agent/agent.py`、`new/agent/arrange/runtime.py`、`new/tests/test_blackbox_plugin_methods.py`、`new/README.md`、`new/docs/tool-decorator-design.md`。

**Interfaces:** `Agent.initialize()`、`Agent.from_file()` 装配 `Mount(server: TaskServer | None, ...)`，启动和恢复沿用同一绑定。

- [ ] 增加无容器、树形和检查点恢复用例；运行任务 1 命令，观察缺少挂载的失败，恢复后应得到新实例且工具可执行。
- [ ] 实现挂载与清理，补齐示例。运行 `PYTHONPATH=new python -m compileall -q new`、`PYTHONPATH=new python -m pytest -q new/tests`、`PYTHONPATH=new:ext python -m pytest -q ext/tests`、`pyright -p ext/pyrightconfig.json`，核对跳过条件并提交。
- [ ] 独立审查分支差异，修复确认的问题并重验。
