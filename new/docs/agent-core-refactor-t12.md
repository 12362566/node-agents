# agent-core 重构 t12 补充：混合分支、wake 派生、subagent 决策与 Join 证明收口

> 对应 t8 编排内核的产品控制回合扩展（t12）；公开包 `agent_core` 版本保持 0.2.0，产品通过 vendor wheel 精确依赖。

## 框架新增/扩展
- `agent_core.arrange.DecisionDraft`：新增 `subagent` 选择种类（`node.forked kind=subagent`）；`branch` 子成员支持 `create_node/continue/wake/join` 混合整批（2..16），每个成员仍逐个经 H-DISPATCH 并同一事务提交；重复 wake/join 来源信号/操作身份与非法成员整批拒绝（仅 policy.decision + orchestration.rejected，无部分节点/分叉/义务）。
- `wake`：已结束来源支持显式新阶段派生新节点（原节点身份与收据不改写，`node.forked kind=continuation`）；暂停节点同阶段恢复保持原语义（`node.started` 新 visit）。
- `join`：`AutoNode.commit_join` 支持 NodeSession 已提交 join 节点 `node.finished` 后的证明补提交（仅追加 `join.committed`，幂等重放；不重复 node.finished）；来源显式 `node:` 引用、parent 主来源、必需事实 ContentRef 存在/摘要、round_count>=2 与 H-RESULT 原子提交语义保持不变。

## 测试
- `new/tests/test_blackbox_agent_core_arrange_collaboration.py`（3 项）：混合 branch 原子/重放/拒绝；wake 派生与 subagent 决策；join proof-only 提交与重放。
- 既有 t8 测试保持通过（18 passed 合计：arrange 8 + policy 5 + plugins 2 + collaboration 3）。
