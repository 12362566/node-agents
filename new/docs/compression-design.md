# 节点上下文压缩

业务节点按内容块压缩对话。先让当前节点和角色的插件处理各自匹配的内容，再重新计量，只有节点自己的条件仍成立时才执行节点策略。**归属随内容保留**：插件缩短过的工具结果不会再被另一插件改写，也不会被节点摘要或裁剪。

## 示例：只保留长日志的末尾

假设 `read_log` 是已注册的工具。下面的插件只处理至少 5,000 token 的成功日志回执，保留最后 1,000 个字符。即使整份请求不到容量的 80%，插件也可以独立触发。

```python
from agent.context.compression import (
    BlockThreshold, CompressionEdit, CompressionPolicy, CompressionRequest,
    ContextBlock, ContextThreshold, SummaryCompression,
)
from agent.nodes.nodes import Node, NodeContract
from agent.plugin import Plugin


class LogTail(Plugin):
    compression_triggers = [BlockThreshold(5_000)]
    compression_priority = 100
    allow_recompress_own = False

    def match_compression(self, block: ContextBlock) -> bool:
        return block.tool_name == "read_log"

    async def compress(self, request: CompressionRequest) -> CompressionEdit | None:
        text = request.blocks[0].messages[0].get("content")
        if not isinstance(text, str) or len(text) <= 1_000:
            return None
        return CompressionEdit(request.targets, "replace", text[-1_000:])


class ReviewLogs(Node):
    contract = NodeContract(
        objective="定位构建失败原因", inputs=("input",), output="故障结论与证据",
        allowed_tools=("read_log",), completion="给出失败步骤和依据",
    )
    plugins = [LogTail]
    compression = CompressionPolicy(
        strategy=SummaryCompression(),
        triggers=[ContextThreshold("80%")],
        allow_recent_plugins=[LogTail],
    )
```

在创建 `Agent` 时用 `plugins=[LogTail]` 登记插件，在节点或角色的 `plugins` 中选择它。只提供压缩能力的插件不需要容器。示例里 `allow_recent_plugins` 让它能处理刚收到的日志；移除这项授权后，新日志要等到离开保护区才会成为候选。名单本身不会登记或挂载插件。

## 节点策略和触发器

`Node(compression=...)` 的显式参数优先于类属性。`None` 使用[全局配置](config-design.md)的 `compression.trigger`（默认 `"80%"`）和 `SummaryCompression()`。显式策略替代全局设置，空触发列表只停用节点层。

| 策略 | 对合格历史的操作 |
| --- | --- |
| `SummaryCompression()` | 从最旧的连续段开始摘要，不穿过受保护内容。成功后若仍达总量阈值，只能裁剪其他未尝试且可删的完整旧回合。 |
| `SlidingWindowCompression(keep_rounds=5)` | 仅删除窗口外的完整合格回合，仍遵守通用保护。 |
| `NoCompression()` | 不执行节点编辑。插件和发送前的容量检查仍然生效。 |

节点的 `triggers` 与插件的 `compression_triggers` 各自判断。列表内条件取**或**，命中多项也只尝试一次。

- `ContextThreshold("80%")` 或 `ContextThreshold(60_000)`：完整输入达到百分比或固定 token 数时，检查全部历史。
- `BlockThreshold(5_000)`：只选达到阈值的块，不带入邻居。
- `RoundFinished()`：业务回复以及该批全部工具结果落库后触发一次。只想在回合结束时处理长日志，可单用此项，在 `match_compression` 内再比较 `block.current_tokens`。

## 谁可以改写什么

1. 固定说明、工具定义和临时拓扑只计量。原始任务、未消费输入、待交付结果、门控提示、错误或未知回执、来源不明的旧历史以及未完成工具组不可改写。
2. 默认保护最近 3 轮和完整请求最后 20% 的内容，满足任一条件就保护。`protect_recent_rounds`、`protect_tail_ratio` 分别设为 `0` 可关闭对应条件。与尾部有交集即受保护；摘要沿用来源轮次。近期授权不能绕过固定保护、归属或同轮限制。
3. `compression_priority` 越高越先匹配，同级按节点、角色的声明顺序去重。首个匹配者独占该块；相邻普通文本可成段分配，每条工具回执单独分配。不同插件可以处理同一批中的不同结果。
4. `match_compression` 同步读取候选块，`compress` 异步接收只属于本次分配的只读请求。用 `request.targets` 原样返回有序的 ID 和版本。单块 `replace` 只改正文，连续普通文本可用 `summarize` 合成历史摘要。只有节点可按完整工具组合并，或按完整回合删除。工具调用、顺序、回执计数和门控结论不变。
5. 匹配返回 `False` 会继续匹配。匹配异常、认领后返回 `None`、超时、异常、空文本、越权或长度不减都保留原文，本轮不转交。成功后才记录归属。以后只有同一实现的原插件设置 `allow_recompress_own=True` 才能重新竞争自己的块，仍要通过触发和保护检查。

压缩方法不应执行工具或产生业务副作用。它们是宿主机方法，不标注 `plugin_method`。未声明压缩能力的旧插件仍可使用同名业务方法。

登记压缩插件时，框架按插件类及其各级基类所在模块的源码计算实现指纹。同名插件重新加载后，模块内辅助函数的修改也会使指纹变化；无法确认源码时，只有当前进程的原类可以继续处理自己的块。

工具 IO 若已完成摘要，可在 `after_call` 返回 `llm.tools.io.IOSummary("摘要内容")`。只有成功回执写入对话时使用该文本，且标记 `io_summary`，不再二次压缩。多个拦截器提供摘要时以最后一个为准。门控、成功判定和直接调用工具仍使用工具结果；错误回执不能被摘要替代。

## 何时计量和提交

- `post_round` 在完整业务回合结束后检查，不消费收件箱。`pre_send` 在正式投递新消息后检查，只在确实需要发送业务请求时执行。这两个阶段共享同轮尝试记录。模型重试、流式片段、摘要、编排和[交接报告](arrange-design.md)不增加业务轮次。
- `TokenCounter.layout` 计算固定说明、技能、工具定义、挂载、持久对话、临时拓扑的完整输入。工具只计一次，拓扑不写回历史。相同模型、消息、工具和计量配置才可用 `usage.prompt_tokens` 校准；不使用含输出的总量或累计用量。`estimate` 是估算，`exact` 要求注入匹配的 `tokenizer`。
- 节点在锁内取得快照和登记尝试，锁外等待插件、通知及摘要模型。摘要只接收合格片段，不附加工具或再次拼入旧摘要。提交时校验修订、游标和依赖；冲突时丢弃整批提案，不覆盖新内容。失败的摘要不会退化为强制删除。
- 软触发点不是硬上限。容量为 100,000 时，压缩失败后若仍为 85,000 可以继续；若达到 100,000 则保留成功的独立编辑，抛出 `ContextCapacityError`，不发业务请求。容量未知时显式百分比配置报错，继承的百分比停用并提示；固定、单块和回合触发仍有效，但无法保证不超窗。

## 通知、存档与兼容

有候选时，每次评估只发送一对 `CONTEXT_COMPRESS_STARTED` / `CONTEXT_COMPRESS_FINISHED`。[插件及工具的事件回调](plugin-mount.md)仅观察，不参与分配。`CompressionNotice` 报告阶段、轮次、计量、状态和逐项 `edits`，不含正文。旧摘要和裁剪范围只有能精确表示为一个连续区间时才填写。

检查点的 `runtime_data["compression"]` 保存版本、修订、已检查的回合和逐条块状态，不另存被替换原文。恢复先续完待执行工具，不重放已完成或结果未知的调用，再补未关闭的回合。旧档缺少该键时固定原有历史；已有键但格式损坏时拒绝恢复。精确模式恢复也须传 `Agent.from_file(..., tokenizer=...)`。

`Node.summary` 记录节点摘要，与 `completion_summary` 分开。节点使用 `CompressionManager` 调度，不再叠加旧压缩流程。单独调用 `Compressor` 的旧入口仍保留。手动注入的旧适配器只在首次接收未跟踪的纯文本历史，且有任务和容量、无显式策略或压缩插件时生效；结果仍须通过修订和容量检查。完整字段、时序与恢复示例见[分块压缩设计](superpowers/specs/2026-12-27-context-compression-design.md)。
