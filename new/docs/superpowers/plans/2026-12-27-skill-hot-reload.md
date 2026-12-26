# 技能热更新 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use subagent-driven-development (recommended) or executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 让运行中的业务节点自动发现和刷新技能，不混用不同版本的指令和只读资源。

**Architecture:** 任务持有一个技能运行时，原生事件驱动目录更新，以不可变快照交换版本。节点在请求前选定视图，固定区分块和本轮工具复用它，未关闭的批次通过版本引用恢复。

**Tech Stack:** Python 3.12、watchfiles 1.2.0、PyYAML、asyncio、bwrap、pytest、pyright。

**Spec:** [技能热更新与分块上下文设计](../specs/2026-12-27-skill-hot-reload-design.md)

## Global Constraints

- 仅改 `agent` 业务链及其容器、检查点支持，`agent_core` 和分发依赖不变。未配置根不引入监听依赖。
- Linux 使用 `force_polling=False`，静默 100 毫秒、至多合并 500 毫秒。文件复制、等待均在节点与编排锁外。
- 不改变白名单、门控、工具回执、压缩归属、模型重试和结果未知不重放的语义。
- 在 `new/` 下用 `PYTHONPATH=. ../.venv/bin/python -m pytest -q -p no:cacheprovider` 执行下文的测试文件。提交只包含本任务改动，禁止覆盖并行修改。

## Review Focus

1. 单根或根目录替换时，不扫描工作目录，不漏新根后续的文件事件。
2. 同名删除重建不复活按需选择；普通编辑保留选择，禁用状态不被重扫覆盖。
3. 只改脚本也要发布，不多计 token；计量途中发布不导致重复投递。
4. 空挂载、跨任务和过期票据不退回共享目录，取消等待时命令仍读原版本。
5. 旧档和损坏档须区分；有未完成工具时不能猜测资源版本。

---

### Task 1: 版本快照和注册表（S02、S04、S05）

**Files:** `agent/skills/{loader,registry,types,runtime}.py`；测试 `tests/test_blackbox_skill_runtime.py`。

**Interfaces:** 复用 `SkillLoader.validate(skill)`；提供 `SkillRuntime.refresh() -> None`、`acquire(selection: SkillSelection) -> SkillView`，保留 `SkillRegistry` 显式调用。

- [x] 写 `test_atomic_versions` 与 `test_controls`：`assert (old.active[0].path / "run.py").read_bytes() != (new.active[0].path / "run.py").read_bytes()` 的文件比较落在两份副本内的同名脚本；坏包保留旧版，`assert registry.names() == ["system"]` 验证删除和保护。
- [x] 运行该文件，确认缺少运行时或版本断言失败。
- [x] 将解析与登记分开，新增内容寻址的私有版本区、原子发布和选用序号；拒绝链接及特殊文件，保持开关、手工移除和重名规则。
- [x] 重跑该文件及 `tests/test_blackbox_role_gate_skill_loading.py`，全部通过后按路径提交。

### Task 2: 监听和生命周期（S01、S04、S10、S11）

**Files:** `agent/skills/runtime.py`、`agent/skills/watcher.py`、`agent/resources.py`、`agent/agent.py`；测试 `tests/test_blackbox_skill_watch.py`。

**Interfaces:** 复用任务 1 的注册表；`AgentResources.watch_skills: bool = True`，`SkillRuntime.start() -> None`、`stop() -> None`。

- [x] 写 `test_live_events`、`test_single_root_and_restart`，用截止时间等待目录发布后 `assert registry.names() == ["report"]`；写坏、修复、替换根、停止和重启对账。
- [x] 运行该文件，确认启动或自动发布失败。
- [x] 用原生父目录和根监听，订阅就绪后对账；`Agent._drive` 在退出路径停止，暴露错误，禁止轮询降级。
- [x] 重跑该文件和 `tests/test_blackbox_agent_resources.py`，确认通过并检查无线程遗留后提交。

### Task 3: 节点请求与固定分块（S01–S03、S06、S07、S11）

**Files:** `agent/skills/selection.py`、`agent/nodes/nodes.py`、`agent/arrange/runtime.py`、`agent/context/types.py`、`agent/context/compression/{counter,runtime}.py`；测试 `tests/test_blackbox_skill_context.py`。

**Interfaces:** 使用 `SkillView`；实现按节点绑定的 `load_skill(name: str)`，`ContextParts.skill_spans: tuple[tuple[str, int, int], ...]`，保持系统文本单份。

- [x] 写 `test_select_next_request`、`test_fixed_layout`、`test_update_during_request`：`assert prompt.count("REPORT-V2") == 1`；无权限不暴露目录；`assert split.total_tokens == original.total_tokens`；关闭回合前使用原快照。
- [x] 运行该文件，确认选用和分段断言失败。
- [x] 在原生工具成功回执提交时更新选择；`pre_send` 前冻结视图，`post_round` 后释放，角色变更重置选择。按字符区间分配原技能段权重，不增加历史行。
- [x] 重跑该文件和 `tests/test_blackbox_node_compression.py` 及两种编排相关测试，验证固定区超限不会发送后提交。

### Task 4: 单次调用挂载隔离（S08）

**Files:** `container/{container,resident}.py`、`agent/nodes/nodes.py`、`agent/arrange/runtime.py`；测试 `tests/test_blackbox_skill_mounts.py`。

**Interfaces:** `Container.bind_skills(mounts: tuple[DirectoryMount, ...])` 为上下文管理器；`run`、`run_python` 均使用宿主临时票据。

- [x] 写 `test_isolated_calls` 和 `test_real_skill_mounts`，并发同名不同版本，`assert sorted(results) == ["v1", "v2"]`，另验空集、过期引用、只读和线程传递。
- [x] 运行该文件，确认共享挂载不能满足并发断言。
- [x] 在宿主生成单次票据，常驻端取基础挂载加当前版本，不接收调用方路径；保留宿主静态接口；进程退出前不回收资源。
- [x] 重跑该文件和 `tests/test_blackbox_auto_node.py`；真实容器缺少根文件系统时标为未验证，不能以模拟通过代替。按范围提交。

### Task 5: 检查点与回归（S09、S11）

**Files:** `task_mgr/{checkpoint,task,store}.py`、`agent/agent.py`、`agent/nodes/nodes.py`、`agent/skills/`；测试 `tests/test_blackbox_skill_restore.py`、`tests/test_blackbox_checkpoint_values.py`；更新 `docs/skill-design.md`、`docs/context-design.md`。

**Interfaces:** `TaskCheckpoint.skill_controls` 和 `runtime_data["skills"]` 只存标量和内建容器。`Node.export_state()` / `restore_state(state)` 与 `Agent.from_file()` 重建已验证引用。

- [x] 写 `test_resume_pinned_batch`、`test_missing_version`、`test_skill_controls`：旧工具续跑后 `assert seen == ["v1", "v2"]`；破坏版本、序号或轮次必须报错。旧静态档无待执行工具时仍可读。
- [x] 运行新增测试，确认当前缺少状态或恢复错误。
- [x] 先确保持久版本可读再发布存档；来源校验通过后恢复控制、动态选择和未完批次。缺版本停止，禁止重放已完成或状态未知的工具。
- [x] 重跑恢复测试，更新运行说明。仓库根执行 `PYTHONPATH=new python -m compileall -q new`、`PYTHONPATH=new .venv/bin/python -m pytest -q -p no:cacheprovider new/tests`、`PYTHONPATH=new:ext .venv/bin/python -m pytest -q -p no:cacheprovider ext/tests`、`PATH="$PWD/.venv/bin:$PATH" .venv/bin/pyright -p ext/pyrightconfig.json`，核查失败与跳过原因并审阅差异后提交。
