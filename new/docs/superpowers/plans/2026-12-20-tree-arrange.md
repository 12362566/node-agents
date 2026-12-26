# TreeArrange Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use subagent-driven-development (recommended) or executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 在原入口显式选择独立的单根编排，旧用法保持不变。

**Architecture:** 两个编排共享节点装配与交接，不共享调度策略。树策略按调用实例绑定原生工具，保留收件箱、就绪队列与交接意图，恢复时重建绑定。

**Tech Stack:** Python 3.12、asyncio、现有 Node 和 TaskStore、pytest、pyright。

**Spec:** [单根树形编排](../specs/2026-12-20-tree-arrange-design.md)

## Global Constraints

不修改原默认策略，不注册全局编排工具，不引入新依赖。工作区含未提交的运行时，按用户选择原地修改，不提交或重置其他变更。以下聚焦命令从 new 目录执行：
`PYTHONPATH=. PYTHONDONTWRITEBYTECODE=1 ../.venv/bin/python -B -m pytest -q -p no:cacheprovider tests/test_blackbox_tree_arrange.py`。每项先观察指定新断言失败，再实现，检查通过后记录变更。

## Review Focus

- 旧存档缺少模式标记只能作为旧模式读取；树存档不能降格成旧存档。
- 工具执行期间存档，不能在恢复时重复外部副作用。
- 收到消息和进入等待的竞态不能丢信，暂停中的信件不能自动解除暂停。
- 已到限、暂停中和未开始的节点都要能被终止且不能复活。
- 用户工具、节点类或目标伪造内部名称时不能获得管理权限。

### Task 1: 单根和授权
- [x] 在 tests/test_blackbox_tree_arrange.py 用脚本模型验证只启动 TreeRoot、真实交付结案、伪造与直接交卷失败；执行聚焦命令确认入口尚不存在。
- [x] agent/agent.py 统一构造；agent/arrange/runtime.py 共享节点运行资源，auto_node/main.py 保留原策略。agent/arrange/tree/{main,policy}.py 实现 TreeArrange、TreeRoot、NodeMode 和按实例绑定的 tree_spawn、tree_wait、tree_finish。agent/nodes/nodes.py 每轮接入局部视图。
- [x] 验证并发一时父节点释放槽位、三级树和按序 N 路复核，检查工具授权反例。

### Task 2: 事件与控制
- [x] 增加报告、消息、外部唤醒、暂停、恢复、提前收尾、终止与越权反例并观察失败。
- [x] 在树策略接入 tree_report、tree_control；调度器管理收件箱、去重就绪队列、父子控制和任务级取消，沿用 EventBus 通知与共享池。
- [x] 验证暂停优先、有限轮次、部分成果拒绝和空闲驱动退出。

### Task 3: 可恢复树
- [x] 以 Agent.save/from_file 验证等待恢复、交接中恢复、损坏树、跨模式拒绝，先确认红灯。
- [x] 在 agent/arrange/tree/checkpoint.py 实现版本化纯数据编解码与状态校验。Agent 重建前校验模式，复用原源码校验。
- [x] 检查任务入口、二次存档、有效交付和工具调用次数。

### Task 4: 文档与验证
- [x] 同步 README.md、docs/{agent,arrange,task}-design.md 和接口索引，说明原生工具参数与非目标。
- [x] 在仓库根执行以下命令，检查退出码、跳过条件及工作区差异。
- `PYTHONPATH=new .venv/bin/python -m compileall -q new`
- `PYTHONPATH=new PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -m pytest -q -p no:cacheprovider new/tests`
- `PYTHONPATH=new:ext PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -m pytest -q -p no:cacheprovider ext/tests`
- `PATH="$PWD/.venv/bin:$PATH" .venv/bin/pyright -p ext/pyrightconfig.json`
