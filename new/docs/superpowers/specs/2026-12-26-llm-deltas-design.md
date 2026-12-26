# 通过 Agent 事件监听模型返回的推理和正文

## 契约

- 使用 `EventTypes.LLM_REASONING_DELTA`（`llm.reasoning.delta`）和 `EventTypes.LLM_CONTENT_DELTA`（`llm.content.delta`）。两者都带 `task_id`、`node_id`（可空）、`request_id`、`attempt` 和 `delta`（本片字符串，不是累计值）。
- 只转发服务明确返回的 `reasoning_content` 与 `content`。缺失、空串和非文本不发布，空白文本原样保留。同一片先推理后正文。工具参数不作为正文。
- 推理只进事件，不进 `Reply`、流式正文、节点上下文、交接或检查点。全量订阅也能收到分片；不需要正文时应按事件类型订阅。

## 数据流与取舍

- `chat` 默认整段调用，通过完整性校验后每个非空字段只发一次。显式 `options={"stream": True}` 才改用 `chat_stream` 收完整轮，节点、交接、编排和压缩不用改接口。单纯订阅不应改变网络行为；只在完成后回放则无法实时展示。
- `chat_stream` 在消费当前块时发布，不等到取完整轮。每次尝试按开始、零到多条分片、可选用量、结束排序；只有校验通过后才成功。失败用 `llm.finished` 的 `status=failed` 作废该 `(request_id, attempt)` 的两路文本，不重放旧片段。
- 通过现有 `@agent.event` 和 `EventBus` 收取。未给 `LLMClient` 指定总线时，在编排运行期间按任务上下文使用 Agent 总线；不改写共享客户端。显式客户端总线优先。

## 验收

用离线传输驱动真实客户端与 Agent，检查同块双字段、纯推理、空值、重试、坏工具参数、任务并发、事件时机和正文隔离。保留只订阅旧事件的顺序和正常工具调用。
