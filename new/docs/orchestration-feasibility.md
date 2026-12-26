# 长任务编排可行性报告

> **后续变更（离线验证）**：以下为改造前的历史记录。当前夹具已给每个节点限定输入和工具，首节点只允许列文件。相同产物内容、验收条件、测试套件和目的可在同一工作区内复用验收结果，独立审查另行执行。新[离线回归](../tests/test_blackbox_long_horizon_orchestration.py)的主流程包含 9 个节点、17 次业务请求、9 次无工具总结和 14 次工具执行，最终隐藏验收 12/12。此处没有重新测量真实模型效果。

本文报告一次长任务编排可行性验证的任务、指标、边界与建议。证据只有两组：隔离夹具上的确定性编排测试，以及同一夹具换用真实模型的一次实机运行。确定性结果已在本机复跑确认；实机数字取自 2026-12-16 的原始运行记录，按实际状态写入，不包装成完整成功，也不由一次运行外推为稳定性结论。

设计背景见[编排的设计](arrange-design.md)、[Agent 入口](agent-design.md)与[门控的设计](gate-design.md)；本文只记录验证事实与缺口。

## 一、结论

**编排机制可行，长任务作为无人值守交付形态尚不可行。**

- 确定性侧：同一夹具上完成 9 个节点、6 个阶段的闭环，隐藏验收 12/12；验证失败→修复→复审、暂停保存、`from_file` 重建与 `resume` 均通过，恢复没有重放工具效果。
- 实机侧：真实模型驱动了 7 个节点记录（6 个 finished、1 个 aborted），执行 53 次模型请求、73 次受限工具效果，隐藏验收 12/12、可见测试 4/4；但任务最终状态是 `terminated`，不是 `completed`。
- 提前停止来自测试侧守卫：首节点在 20 轮/节点预算用尽后的第 21 轮被终止，墙钟预算在 Review 完成后到达。两条原因都写入 `early_stops`，完成判定（队列为空且最后一次询问不再创建新工作）没有在预算内走完。
- 根因不在编排算法，而在库内缺少两件事：**全局预算**（墙钟、请求数、token、单节点轮次）与**完成前的验收门**。两者目前都由测试夹具外挂；`force_stop` 把任务收束为 `TERMINATED`，与调用方主动终止共用同一终态，检查点里也没有可读取的停止原因。
- 因此：作为可观测、可恢复的实验形态，长任务编排已经跑通；作为可靠交付形态，需要先补第六节的 P0 项，并把“节点职责=提示词”升级为“节点工具视图=权限边界”。

## 二、被验证的任务

夹具是 `mini_scheduler`：一个确定性的依赖调度器实现任务，规格在 [SPEC.md](../tests/fixtures/long_horizon/mini_scheduler/SPEC.md)。工作区只提供规格、基线桩、4 条可见测试与 README；参考实现、缺陷变体与隐藏验收都在工作区之外。

### 2.1 被实现的软件

| 内容 | 说明 |
| --- | --- |
| 必需 API | `validate_tasks`、`schedule`、`critical_path`、`replan` |
| 稳定错误码 | `DUPLICATE_ID`、`UNKNOWN_DEP`、`NEGATIVE_VALUE`、`CYCLE`、`DEADLOCK`、`INVALID_INPUT` |
| 可见测试 | 4 条（空调度、单任务、依赖顺序、资源容量）；基线桩全部失败 |
| 隐藏验收 | 恰好 12 条具名检查，互相独立；参考实现 12/12，缺陷变体 10/12，基线 0/12 |
| 缺陷变体 | 只失败 `priority_tiebreak` 与 `critical_path_longest_tie`，可见测试仍全过 |

12 条隐藏验收覆盖：合法图与空输入、重复标识、未知依赖、负值、非法结构、依赖环、优先级/标识排序、资源跳过、依赖分批、死锁、最长链与字典序破平、失败后重排与省略。

### 2.2 长任务编排

夹具用 8 个节点类表达完整工作流，另有测试侧定义的 `Bootstrap` 首节点，共 9 个节点；阶段是 survey、plan、implement、verify、repair、review 六个，`Bootstrap` 不在这六个阶段内。

| 阶段 | 节点 | 职责 |
| --- | --- | --- |
| 启动 | `Bootstrap` | 确认工作区就绪（提示词要求只读，见 5.4 的边界） |
| survey | `SurveyA`、`SurveyB` | 并行调查：A 读规格与可见测试，B 读基线实现与 README |
| plan | `JoinSurvey` | 合并两份调查，形成实现、验证、修复与审查计划 |
| implement | `Implement` | 写入第一版实现 |
| verify | `VerifyFirst` | 跑可见测试与隐藏验收，按真实工具结果给出结论 |
| repair | `Repair` | 按失败清单修复实现 |
| verify | `VerifySecond` | 复验修复结果 |
| review | `Review` | 独立复跑隐藏验收并给出审查结论 |

### 2.3 运行设置

两种运行共用同一套工作区、工具、账本与验收，只替换模型：

- 工作区：`harness.prepare_workspace()` 只复制 `SPEC.md`、`README.md`、`src`、`tests`；`reference/` 与 `variants/` 不进入工作区。
- 受限工具：`list_files`、`read_file`、`write_file`、`run_visible_tests`、`run_hidden_acceptance`。绝对路径、`..` 越界与越界符号链接一律抛 `WorkspaceError`；失败尝试不记效果。
- 效果账本：每次真实效果写入 `EffectLedger`，跨暂停恢复共用同一账本；同一效果的次数就是重复执行的证据。
- 隐藏验收：在工作区外按候选文件路径导入，12 条互相独立，失败一条不终止其余。
- 确定性模型：`ScriptedLLM` 区分编排请求与节点请求；编排按记录状态推导下一步，节点按提示词标记给出脚本化工具调用，验证结论来自真实工具结果。
- 实机模型：只把 `ScriptedLLM` 换成真实 `LLMClient` 的录制适配器；模型、提示词、工具与夹具不变。

## 三、确定性测试指标

命令与结果（本机 2026-12-16 复跑）：

| 指标 | 结果 |
| --- | --- |
| 测试文件 | `new/tests/test_blackbox_long_horizon_orchestration.py`，4 passed |
| 隐藏验收 | 12 条具名检查；参考实现 12/12，缺陷变体 10/12（恰好失败两条），基线 0/12 |
| 编排规模 | 9 个节点、6 个阶段；`JoinSurvey` 收到 SurveyA/B 两份 finished 来源 |
| 验证链路 | VerifyFirst 10/12 判 fail → Repair → VerifySecond 12/12 判 pass → Review approve |
| 工具效果 | 14 次：`list_files` 1、`read_file` 6、`write_file` 2、`run_visible_tests` 2、`run_hidden_acceptance` 3 |
| 事件 | 节点开始/结束各 9 次；`tool.called` 14 次；事件集合含 task/node 的 started/finished 与 tool.called/finished |
| 模型请求 | 节点内 17 次；编排 ≥8 次 |
| 检查点 | 完成态含 9 个节点名与代码 hash；暂停态含 6 个节点（Bootstrap、SurveyA、SurveyB、JoinSurvey、Implement、VerifyFirst） |
| 暂停/恢复 | VerifyFirst 隐藏验收后暂停；`from_file` 不自动运行；`resume` 继续完成，14 次效果无重放 |
| 耗时 | 7.66s（本机本次，不作为性能指标） |

## 四、实机运行指标

这一次运行是可行性证据，不是稳定性结论。指标由测试打印到 stdout，并写入 pytest 临时目录的 `live_metrics.json`；仓库不保留运行产物。

### 4.1 运行条件

| 项 | 值 |
| --- | --- |
| 提供方/模型 | od / `deepseek-v4.1-flash-eco` |
| base_url | `https://amr-link.open-design.ai/v1` |
| 推理强度 | `reasoning_effort=max` |
| 传输 | `LLMClient.chat_stream` 收完整轮（适配器记录 `transport=streaming`） |
| 并发 | `max_concurrent=2` |
| 预算 | 墙钟 1800s（30 分钟）+ 240s 宽限；20 轮/节点 |
| 未触发上限 | 模型请求上限与编排次数上限（`early_stops` 中没有这两项） |

### 4.2 结果

| 指标 | 原始记录 |
| --- | --- |
| 节点记录 | 7 个：6 finished / 1 aborted；顺序为 Bootstrap(aborted)、Bootstrap、SurveyA、SurveyB、JoinSurvey、VerifyFirst、Review；`reached_review=true` |
| 模型请求 | 53 次成功回复（7 次编排、46 次节点内） |
| token | 683,717（prompt 521,364 / completion 162,353） |
| 工具效果 | 73 次（含 `write_file` 8 次）；重复调用记录在 `duplicates` |
| 检查点 | 8 个；最终状态 `terminated` |
| 恢复 | `from_file` 重建 7 条记录，0 次模型请求、0 次效果重放；pending/unknown 均为 0 |
| 验收 | 隐藏验收 12/12；可见测试 4/4；实现 12,315 字节 |
| 耗时 | 1,900.23s |
| 提前停止 | `early_stops=[node-round-cap:Bootstrap, wall-clock-cap]` |

### 4.3 节点覆盖

| 节点 | 实机是否执行 | 说明 |
| --- | --- | --- |
| `Bootstrap` | 是（两条记录） | 第一条在 20 轮/节点预算用尽后的第 21 轮被终止；终止前已写出 12,315 字节、通过 12/12 的实现 |
| `SurveyA`、`SurveyB` | 是 | 两个调查节点；两者都 finished（并发上限 2） |
| `JoinSurvey` | 是 | 合并两份调查 |
| `VerifyFirst` | 是 | 验证节点；实现已通过验收，模型据此跳过 Implement/Repair/VerifySecond |
| `Review` | 是 | 审查节点；夹具职责是独立复跑隐藏验收 |
| `Implement` | 否 | 模型没有创建：工作区实现已通过验收 |
| `Repair` | 否 | 只在确定性测试中覆盖 |
| `VerifySecond` | 否 | 只在确定性测试中覆盖 |

### 4.4 完成判定被预算截断

墙钟在 Review 完成后到达。`thread.join(timeout=1800)` 返回时任务线程仍未结束，测试守卫记录 `wall-clock-cap` 并调用 `force_stop()`；`Agent.force_stop()` 把 RUNNING 任务转为 `TERMINATED`（这是库的既有终态，`task_mgr/status.py` 明确强行停止不增加失败/结算状态），最后一次保存落盘为 `terminated`。所以虽然 Review 已结束、隐藏验收 12/12，任务也没有进入 `completed`：完成判定被预算截断。

## 五、边界与失败模式

### 5.1 全局预算不在库内，提前停止是测试外挂

`LiveBudget` 与守卫都在测试文件里：订阅 `LLM_STARTED` 计轮次、`LLM_USAGE` 计 token、`TOOL_CALLED` 计效果；命中上限时调用 `node.terminate()` 或 `agent.force_stop()`。库本身没有墙钟、请求数、token 或单节点轮次的配置项。后果：

- 生产调用方必须自己实现预算，否则长任务没有硬性上界；
- 停止原因只存在于测试的 `early_stops`，没有写进检查点；`AutoNode.export_state()` 只保存 `pending` 与 `final_check_done`；
- `force_stop` 与调用方主动终止共用 `TERMINATED`，事后无法仅凭状态区分“预算耗尽”和“有人喊停”。

### 5.2 完成判定不看验收

`AutoNode.is_done()` 的条件是“没有活动节点 + 最后一次询问不再创建新工作”；`Agent.async_run()` 据此把任务置为 `COMPLETED`。库不检查隐藏验收、可见测试或任何验收收据。也就是说，模型只要说“不再开工”，即使验收失败，任务也可以 `completed`。本次实机运行恰好 12/12，不能反证这个缺口不存在。

现有门控有一条窄缝：`TASK_FINISHED` 在提交最终状态之前发出，任务级门控可以返回 `PAUSE`/`ABORT` 阻止完成；但 `TASK_FINISHED` 的载荷只有 `task_id` 与 `status`，门控读不到验收结果，`PAUSE` 之后也没有“带着新证据继续修改”的路径。因此它还不是验收门。

### 5.3 单节点轮次上限在请求发出之后才判断

守卫在 `LLM_STARTED` 事件上判断 `node_rounds > max_node_rounds`，此时第 21 次请求已经发出；随后 `node.terminate()` 只设置 `_abort_requested`，节点在该轮返回后中止。结果是“20 轮/节点”实际允许第 21 次请求。预算若要在网络成本上生效，应在发起下一次请求前检查。

### 5.4 节点被终止不等于它的工作无效

首个 Bootstrap 的提示词是“列出文件、不修改任何文件”，但它持有 `write_file`，实际写出了 12,315 字节的实现，并通过 12/12。这说明节点职责目前只是提示词约定；工具可用范围由注入的 `ToolRegistry` 决定。需要真实职责边界时，应使用 `Node.resolve_tools()` 给节点单独的只读工具视图，而不是只改提示词。

同时，节点被 `terminate()` 后记录为 `ABORTED`，即使它已经产出了通过验收的实现。记录里的 `abort_reason` 会随快照交给编排，模型可以据此决定后续，但“记录中止”与“工作无效”是两件不同的事，使用者需要自己区分。

### 5.5 完成与终止的语义由模型确认，预算可能截断最后一次确认

编排设计规定：所有节点结束后还要再问模型一次，模型不再创建工作时任务才完成。这个设计让模型保留最终判断权，但在长任务里，最后一次确认与预算竞争；本次就是 Review 完成后、确认尚未落地时被墙钟截断。结果是“工作已通过验收，任务仍未 complete”。

### 5.6 传输层：od 非流式最终总结会 524

od 提供方在 Cloudflare 后面。非流式的节点“最终总结”调用在源站超过 120 秒时直接收到 524，先前两次实机尝试因此中止。实机适配器改用 `LLMClient.chat_stream` 收完整轮，并保留最多 3 次的传输/524 重试；Node 仍是“一轮完整回复后才执行工具”，提示词、工具与夹具都没有改。这是传输适配，不是编排语义变更。

### 5.7 恢复只证明不重放，未证明可继续

`from_file` 重建检查点后不自动运行，`resume` 只投递未消费输入；确定性测试和实机运行都验证了 0 次效果重放、pending/unknown 为 0。但 `TERMINATED` 是终态（`Agent._apply_task_verdict` 与 `resume` 都不回退终态），预算耗尽后的“稍后接着跑”没有现成路径。

## 六、建议

| 优先级 | 建议 | 理由 |
| --- | --- | --- |
| P0 | 把任务预算做成库内能力：墙钟、总请求数、token、单节点轮次，命中时在安全边界停止 | 生产不能依赖测试守卫；预算还应写进 `Config`/`Arrangement`，并在检查点里保存用量与 `stop_reason` |
| P0 | 增加完成前的验收门：把 `is_done` 变成可注入的完成策略，或扩展 `TASK_FINISHED` 载荷让任务级门控读到验收收据 | 当前 `COMPLETED` 只表示“模型不再开工”，不表示验收通过；门控只能依据收据暂停/终止，不能代写证据 |
| P0 | 给节点单独的只读工具视图，用 `Node.resolve_tools()` / `ToolRegistry.merged()` 落实职责 | 首个 Bootstrap 已证明“提示词只读”挡不住 `write_file`；节点职责不能只靠提示词 |
| P1 | 预算检查放在发起下一次模型请求之前 | 现守卫在请求已发出后才计数，每个节点可能超发一轮 |
| P1 | 让预算停止可诊断、可续跑：区分“预算耗尽”与“主动终止”，或提供带新预算的显式继续语义 | 目前 `TERMINATED` 是终态且没有原因；长任务需要“停下来、以后接着跑” |
| P1 | 运行摘要持久化：模型/预算/请求/用量/节点时序/效果/验收与检查点放在一起 | 目前 `live_metrics.json` 只在 pytest 临时目录，不可追溯 |
| P2 | 多模型、多次运行与更长的修复链路实机化；补崩溃中断、未知效果与并发长任务 | 一次运行只证明可行，不证明稳定；Repair 路径目前只有确定性证据 |

预算终态有两种取舍：新增 `BUDGET_EXHAUSTED` 会改 `TaskStatus` 契约；维持 `TERMINATED` 但把原因与用量写进检查点，改动小但语义仍粗。两者都比只在测试里加守卫更接近可运营；本报告不修改任一契约。

## 七、未验证与不适用范围

- 只有一次实机运行、一个提供方和一个模型；不能据此给出稳定性、成本分布或吞吐结论。
- 只使用本地工作区与 5 个受限工具；没有容器、网络目标或外部系统效果，容器沙箱与工具越界只由确定性测试覆盖。
- 实机没有走 Implement、Repair、VerifySecond；“验证失败→修复→复验”的完整链路只有确定性证据。
- 供应商错误路径没有作为一次成功运行被验证；先前两次尝试因 524 中止，最终运行改用流式传输。
- 没有覆盖并发长任务、进程崩溃时工具结果未知、恢复后的未知效果处置；这些属于仓库已有设计边界，不在本夹具范围。
- 12 条隐藏验收由夹具编写，不是外部评审标准；夹具通过不代表任意软件任务都能用同样方式验收。

## 八、复现入口

### 8.1 确定性编排（离线，默认运行）

```bash
cd /maidea/sdc1/webstorm/agent-core
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=new .venv/bin/python -m pytest -q -p no:cacheprovider \
  new/tests/test_blackbox_long_horizon_orchestration.py
```

预期 4 passed；本机 2026-12-16 用时 7.66s。

### 8.2 实机长任务（默认跳过）

需要 `AGENT_LIVE_LLM=1`、三项模型设置与 `AGENT_LLM_REASONING_EFFORT=max`；缺一即跳过。模型设置由运行环境注入，仓库不保存密钥。

```bash
cd /maidea/sdc1/webstorm/agent-core
export AGENT_LIVE_LLM=1
export AGENT_LLM_NAME=deepseek-v4.1-flash-eco
export AGENT_LLM_BASE_URL=https://amr-link.open-design.ai/v1
export AGENT_LLM_REASONING_EFFORT=max
export AGENT_LIVE_BUDGET_SECONDS=1800
export AGENT_LIVE_GRACE_SECONDS=240
export AGENT_LIVE_MAX_NODE_ROUNDS=20
# AGENT_LLM_API_KEY 由运行环境提供，这里不写值
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=new .venv/bin/python -m pytest -q -p no:cacheprovider -s \
  new/tests/test_blackbox_live_long_horizon_agent.py
```

`-s` 用于看到测试打印的指标 JSON；`tmp_path/live_metrics.json` 随 pytest 临时目录销毁，仓库不保留运行产物。预算环境变量：

| 变量 | 默认 | 作用 |
| --- | --- | --- |
| `AGENT_LIVE_BUDGET_SECONDS` | 600 | 墙钟预算 |
| `AGENT_LIVE_GRACE_SECONDS` | 300 | 超时后的宽限 |
| `AGENT_LIVE_MAX_LLM_CALLS` | 60 | 总模型请求上限 |
| `AGENT_LIVE_MAX_NODE_ROUNDS` | 12 | 单节点模型轮次上限 |
| `AGENT_LIVE_MAX_ORCHESTRATION_CALLS` | 30 | 编排请求上限 |
| `AGENT_LLM_TIMEOUT` | 120 | 单次请求超时（秒） |

## 九、证据索引

| 内容 | 位置 |
| --- | --- |
| 确定性长任务测试 | [test_blackbox_long_horizon_orchestration.py](../tests/test_blackbox_long_horizon_orchestration.py) |
| 实机长任务测试（默认跳过） | [test_blackbox_live_long_horizon_agent.py](../tests/test_blackbox_live_long_horizon_agent.py) |
| 夹具说明与复用方式 | [long_horizon/README.md](../tests/fixtures/long_horizon/README.md) |
| 受限工具、效果账本与确定性模型 | [harness.py](../tests/fixtures/long_horizon/harness.py) |
| 12 条隐藏验收 | [hidden_acceptance.py](../tests/fixtures/long_horizon/hidden_acceptance.py) |
| 任务规格 | [SPEC.md](../tests/fixtures/long_horizon/mini_scheduler/SPEC.md) |
| 参考实现 | [reference/mini_scheduler.py](../tests/fixtures/long_horizon/mini_scheduler/reference/mini_scheduler.py) |
| 缺陷变体 | [variants/mini_scheduler_buggy.py](../tests/fixtures/long_horizon/variants/mini_scheduler_buggy.py) |
| 编排设计 | [arrange-design.md](arrange-design.md) |
| 门控设计 | [gate-design.md](gate-design.md) |
| 任务状态契约 | [status.py](../task_mgr/status.py) |
| 编排主体 | [auto_node/main.py](../agent/arrange/auto_node/main.py) |
| 节点循环 | [nodes.py](../agent/nodes/nodes.py) |
| Agent 入口 | [agent.py](../agent/agent.py) |

本报告只依据上述确定性测试与一次实机运行；不改变任何接口，也不把一次运行当作统计结论。
