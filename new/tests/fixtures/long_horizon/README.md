# Long Horizon Fixture Harness

mini_scheduler 长任务夹具的确定性测试支撑。全部离线：不启动容器、不访问网络、不调用真实模型。

## 目录

| 路径 | 内容 |
| --- | --- |
| `mini_scheduler/` | 被测试的工作区夹具：`SPEC.md`、基线 `src/mini_scheduler.py`（未实现）与 `tests/test_visible.py` |
| `mini_scheduler/reference/mini_scheduler.py` | 参考实现；不在工作区副本内 |
| `hidden_acceptance.py` | 12 个隐藏验收与运行器；不在工作区副本内 |
| `variants/mini_scheduler_buggy.py` | 故意有缺陷的变体：只失败 2 条隐藏验收，可见测试仍全过 |
| `nodes/` | 长任务节点定义（Survey A/B、Join、Implement、Verify×2、Repair、Review），由 `NodeLoader` 按类名加载 |
| `harness.py` | 受限工作区工具、效果账本、脚本化 FakeLLM、工作区复制 |

## 受限本地工具

`harness.build_tools(workspace)` 登记 5 个工具：`list_files`、`read_file`、`write_file`、
`run_visible_tests`、`run_hidden_acceptance`。路径相对工作区解析；绝对路径、`..` 越界与越界符号链接
一律抛 `WorkspaceError`，且失败尝试不记效果。每次真实效果写入 `EffectLedger`，跨暂停恢复共用同一账本，
因此“同一效果出现次数”就是重复执行的证据。

隐藏验收在工作区外运行：只按 `src/mini_scheduler.py` 路径导入候选模块，12 条验收互相独立。

## 确定性编排

`harness.ScriptedLLM` 区分编排请求（`node_id is None`）与节点请求：

- 编排请求按记录的 `status` 推导下一步（并行调查 → 合并 → 实现 → 验证 → 修复 → 复验 → 审查），
  不依赖脚本序号，暂停恢复后也能继续。
- 节点请求按系统提示词里的 `[mini-scheduler:标记]` 给出脚本化工具调用与最终结果；验证节点的结论
  来自真实工具结果，不是硬编码。

## 运行

```bash
cd /maidea/sdc1/webstorm/agent-core
PYTHONPATH=new .venv/bin/python -m pytest new/tests/test_blackbox_long_horizon_orchestration.py -q
```

该文件覆盖 12 条隐藏验收、受限工具边界、9 节点确定性编排（Survey A/B、Join、Implement、Verify 失败、
Repair、Review）以及暂停保存 + `Agent.from_file` + `resume` 不重放工具效果。

## 复用（真实模型测试）

真实模型测试只需替换模型：用 `harness.prepare_workspace(tmp)` 建工作区、`harness.build_tools(workspace)`
注册受限工具、`AgentResources(nodes_dir=harness.NODES_DIR)` 加载节点，把 `ScriptedLLM` 换成真实
`LLMClient`；隐藏验收与效果账本继续用于判定和去重。夹具自带的可见测试可用
`python -m pytest tests/test_visible.py -q` 在夹具目录直接运行。
