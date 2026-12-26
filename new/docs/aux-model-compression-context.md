# 辅助模型调用、上下文压缩与插件上下文/工具/技能端口（t22）

> 对应 `agent_core` 0.2.3；全部为框架通用端口，不写死产品提示词/业务规则，不依赖产品代码或旧顶层包。

## 1. 统一辅助模型调用 helper（`agent_core.auxiliary`）

- `AuxiliaryModelCaller(store, policy_or_committer, model)`：支持 `purpose` 为 `control/review/admission/summary/compression/title/assistant/orchestration`（`AUXILIARY_MODEL_PURPOSES = MODEL_PURPOSES - {node_round}`），`node_round` 仍由 `RuntimeNodeSession` 执行。
- `call(site=ModelCallSite, fence=WriteFence, purpose=..., request_id=..., messages=..., system_prompt=..., binding=..., tools=..., new_message_drafts=..., reference_kind=..., instruction_source=..., reference_policy_decision_id=..., on_outcome=...) -> AuxiliaryModelOutcome`
  - 自动派生未提交的消息草稿（`message.instruction` 或 `message.reference`，payload 带 `purpose` 与扩展 reference kind），经 H-CONTEXT `PolicyCommitter` 与 `policy.decision(context)`+`model.requested` 同一事务提交；拒绝时无消息/请求/模型调用。
  - `model.requested` 先于模型调用提交；成功后 `model.responded`（usage 规范四字段 + tool_calls 引用）与 `tool.call` 草稿及 `on_outcome(tx, outcome)` 回调同一事务提交，便于产品把准入/业务收据与模型结果原子落账；失败提交 `model.failed(error_class,retryable,attempt,terminal,error_message 清洗)` + 可选 `on_outcome`。
  - 同一 `request_id` 幂等：已提交 `model.requested` 校验 purpose/node/branch/visit/digests/message_ids 一致；可恢复重试（requested 已提交但无回复，含崩溃后）、非终态失败按 attempts 递增重试、终态失败/已成功直接返回且 `replayed=True`（成功响应正文/tool_calls 参数由 ContentRef 重建），冲突 `IdempotencyConflictError` 拒绝。
- `EventMessageProjector` 只投影 `purpose=node_round` 的 `model.requested/responded`、对应 `tool.call/tool.result` 以及默认/node_round purpose 的 `message.instruction/reference`；辅助 purpose 的请求/回复/工具/消息事件留在规范日志但不进入节点对话。
- `MODEL_PURPOSES`、`MESSAGE_REFERENCE_KINDS`（新增 `orchestration_facts`、`control_context`、`summary_input`、`compression_input`、`skill_catalog`、`skill_instructions`、`plugin_context`）、`MESSAGE_INSTRUCTION_SOURCES` 在 `agent_core.events` 导出。

## 2. 上下文压缩通用内核（`agent_core.compression`）

- `ContextBudget(context_window, max_output_tokens, safety_margin_tokens=0, trigger_ratio=0.8)`：`available_input_tokens`、`trigger_tokens`、`should_compress()`、`fits()`、`reserve(estimated_input_tokens, max_output_tokens=...) -> BudgetReservation`（`within_budget/out_of_budget/should_compress`）。
- `CompressionKernel(store, *, committer=None, projector=None, token_counter=None, protection=None, actor=None)`：
  - 产物 `CompressionPlan`：覆盖消息/摘要/来源 seq 区间/保留消息/tokens_before/after；`build_plan()` 校验消息存在、非 system、`source_seq`、`covered_digests`、`covered_seq_range`、`summary_ref` 原文摘要与 `summary_digest`、`preserved` 与 `covered` 互斥，并消费插件 `CompressionProtection.protected_message_ids()` 强制保留业务保护消息。
  - `build_draft(plan, policy_decision_id=...)` 生成 `context.compressed` 草稿；`validate_draft(draft, view=..., node_ref=...)` 对任意草稿做覆盖/保护/摘要原文/契约校验（fail-closed）；`commit_draft(draft, fence)` 校验后原子追加；`commit_plan(plan, fence, via_policy=True)` 在配置 `PolicyCommitter` 时经 H-CONTEXT（`facts.operation=context.compression`，记录 `policy_decision_id`）同事务提交，否则直接原子提交。
  - `summarize_and_commit(caller=..., fence=..., node_ref=..., request_id=..., covered_message_ids=..., summary_system_prompt=..., summary_messages=..., binding=..., purpose='summary', protected_message_ids=..., ...)`：用 `AuxiliaryModelCaller` 执行摘要辅助调用（purpose=summary/compression，H-CONTEXT、事件/usage），去除首尾空白后写摘要 ContentRef、生成计划并原子提交 `context.compressed`；摘要失败/拒绝返回 `CompressionWorkflowResult(plan=None, commit=None)`，空摘要抛 `CompressionError`。
  - `token_counter` 默认按字符数估算，产品可注入精确 tokenizer；框架不包含任何产品摘要/压缩提示词。

## 3. 插件上下文/工具/技能真实端口

- `agent_core.context_sources`：`ContextSourceProvider`（可子类覆盖 `provide`，或注入 `contributors`/`provider` 回调）、`ContextSourceRequest`、`ContextSourceContribution(message_id, kind, content_ref, source_refs, policy_decision_id, extra)`、`ContextSourceConsumer.collect()`（校验 kind 属于 `MESSAGE_REFERENCE_KINDS`、消息 ID 不冲突、`content_ref` 原文可读、授权 `policy_decision_id` 非空），生成 `message.reference` 草稿与当轮 `ProjectedMessage`（role=assistant, runtime_reference=True, purpose 随请求）。
- `agent_core.context.PluginContextPort(store, *, plugin=None, system_provider=..., binding_provider=..., context_sources=..., instruction_provider=..., tool_schema_digest_provider=..., projector=...)`：真实可消费 `ContextPort`——投影节点历史 + 消费插件 `context_sources` + 可选 `ContextInstruction` user 指令 + system/binding 摘要；`plugin` 提供时工具 schema 摘要仅由 `HostPlugin.tools()` 生成。
- `HostPlugin.tools()` 成为唯一工具声明来源：`tool_specs_from_plugin(plugin, allowed_tools=...)`、`tool_schema_digest_from_plugin(...)`、`PluginToolCatalog`；`GuardedToolPort(..., plugin=plugin)` 从插件声明派生工具，传 `plugin` 与 `specs` 同时存在即报错，白名单只能收窄，声明未注册工具或重复声明 fail-closed。
- `agent_core.skills`：迁入无第三方依赖的 `SkillKind`/`Skill`/`SkillIndexEntry`/`SkillIndex`/`SkillRegistry`/`SkillLoader`：
  - `SkillLoader.scan()/index()` 用标准库 frontmatter 解析只建轻量索引（name/description/kind/path/metadata，不载入正文）；`load_skill(name)` 按需读取校验并登记；`load_all()`/`load()`/`errors` 兼容目录错误收集；拒绝符号链接与越界路径；`SkillRegistry.resolve()/disable()/enable()/remove()` 保留 system 保护与 user 启停。
  - `skill_catalog_contribution(store, entries, policy_decision_id=...)`（kind=`skill_catalog`）与 `skill_instruction_contribution(store, skill, policy_decision_id=...)`（kind=`skill_instructions`）把技能索引/正文写成运行时参考进入上下文；技能只是文本，不增加工具白名单、ToolPort 工具或任何权限。

## 4. 测试与边界

- 框架行为测试：`new/tests/test_blackbox_agent_core_aux_model.py`、`test_blackbox_agent_core_compression.py`、`test_blackbox_agent_core_plugin_context_skills.py`（及既有 projection/session/plugins 回归）。
- 全部仅测试框架自身外部行为，不依赖产品代码、旧顶层包、容器 RPC 或第三方运行依赖；产品适配由 t23 接入本文件公开接口。
