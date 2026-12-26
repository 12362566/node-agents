# 事件的设计

本文说明事件的设计。类型校验、契约登记、载荷必填字段检查、事件订阅、派发和意见合并已实现。

## 一、事件要解决的问题

事件是库向外部通知“发生了什么”的方式。库的使用者不需要了解库内部的运行过程，
只需要订阅关心的事件。

使用者通过 `agent` 订阅事件：

```python
from events import EventTypes

@agent.event()                 # 订阅全部事件
def on_any(event, data): ...

@agent.event(type=EventTypes.GATE_TRIGGERED)   # 只订阅一种事件
def on_gate(event, data): ...
```

`agent.event` 是对外的订阅入口，它内部使用事件总线。使用者不需要直接使用事件总线。
`type` 只接受 `EventType` 对象或它们的列表；省略表示订阅全部。直接传字符串或在列表里混入字符串会报 `TypeError`。
回调参数 `event` 是该类型对象，`data` 是事件数据。订阅、契约登记、创建、发布和内部转发都使用 `EventType` 对象。内置事件使用 `EventTypes` 中的对象，自定义事件使用已登记的类型对象。`event.name` 仅用于展示，不作为事件类型传递。

## 二、是否等待，由处理函数决定

事件只说明发生了什么。发布一个事件时，库是否等待处理函数执行完，不由事件的类型决定，
而由处理函数在订阅时决定。

| 订阅时的选择 | 含义 |
| --- | --- |
| 不等待（默认） | 库把处理函数调用一遍后继续 |
| 等待 | 库等处理函数执行完再继续，并收集它返回的 `Verdict` 对象 |

```python
@agent.event(type=EventTypes.GATE_TRIGGERED, wait=True)   # 发布这个事件时，等待这个处理函数
def on_gate(event, data): ...
```

同一个事件可以同时有两种处理函数。只要其中有一个要求等待，库就等全部处理函数执行完再继续，
并且只收集要求等待的处理函数返回的意见。

这样执行顺序是固定的，不会因为处理函数要求的不同而改变。

已经确定采用这种做法。

## 三、处理函数只返回意见

要求等待的处理函数不直接执行暂停、终止这类动作，只返回 `Verdict` 对象。

```python
from events import EventTypes, Verdict

@agent.event(type=EventTypes.GATE_TRIGGERED, wait=True)
def on_gate(event, data):
    return Verdict.PAUSE
```

动作由库里统一执行。处理函数不需要了解任务是怎样暂停的，也不需要拿到任务对象。

意见有下面几种：

| 意见 | 含义 |
| --- | --- |
| `Verdict.CONTINUE` | 没有问题，继续运行 |
| `Verdict.PAUSE` | 节点级事件暂停该节点，任务级事件暂停整个任务 |
| `Verdict.ABORT` | 节点级事件终止该节点，任务级事件终止整个任务 |
| `None` | 没有提交动作意见 |

字符串返回值（如 `"pause"`、`"abort"` 或 `Verdict.PAUSE.value`）会被忽略，不转换成动作，也不影响其他回调的有效意见。
合并只看有效的 `Verdict`：有 `Verdict.ABORT` 就终止，否则有 `Verdict.PAUSE` 就暂停；没有更严格的意见时默认继续。

作用范围由事件决定。例如 `EventTypes.TASK_STARTED` 不需要当前节点，返回 `Verdict.PAUSE` 时暂停整个任务。节点级事件按 `node_id` 定位，不影响其他并行节点。

`TASK_STARTED`、`TASK_FINISHED` 还会先经过门控条件。`Agent` 生成任务级依据，把
`GATE_TRIGGERED` 意见与等待型订阅者的意见合并后统一执行；`TASK_FINISHED` 在提交最终状态前
发出，`PAUSE`/`ABORT` 可以让本应完成的任务停在已暂停或进入已终止。

## 四、处理函数的执行顺序

一个事件可以有多个处理函数。它们按优先级从高到低执行，优先级相同时按注册的先后顺序执行。

优先级在订阅时指定，数值越大越先执行：

```python
@agent.event(type=EventTypes.GATE_TRIGGERED, priority=10)
def first(event, data): ...
```

没有指定优先级时使用默认值 0。

## 五、处理函数出错时继续

一个处理函数抛出异常时，记录这个异常，然后继续执行其他处理函数。

异常不会中断发出事件的地方，也不影响其他处理函数。出错的那个处理函数的意见视为 `None`。

## 六、事件的组成

| 文件 | 内容 |
| --- | --- |
| `events/envelope.py` | `Event`、`EventType`、`Verdict` 和动作意见合并 |
| `events/bus.py` | `EventBus`：发布事件，调用处理函数 |
| `events/contracts.py` | `EventTypes` 内置类型对象和契约登记 |

### Event

一个事件包含以下内容：

| 字段 | 含义 |
| --- | --- |
| `type` | `EventType` 对象，例如 `EventTypes.GATE_TRIGGERED`；名称为 `type.name` |
| `data` | 事件携带的数据 |
| `time` | 事件发生的时间 |
| `task_id` | 所属的任务 |
| `node_id` | 所属的节点，与节点无关时为空 |
| `node` | 派发时的只读 `NodeView`，可读 `name`、`id`、`role`、`status`、`parent` 和有序 `sources`；任务级事件或节点无法解析时为 `None` |

门控回调的 `GateSource.node` 也提供该视图。先判断引用非空再访问 `event.node.name` 等属性；读取属性不会请求远端，也不能借此操作节点。

### EventBus

| 方法 | 作用 |
| --- | --- |
| `publish(event)` | 有处理函数要求等待时，等全部匹配的处理函数执行完，但只合并要求等待的处理函数返回的 `Verdict`；否则默认继续 |
| `subscribe(handler, event_type, priority, wait)` | 类型须为 `EventType` 对象或其序列，不指定时订阅全部事件。`wait` 表示发布事件时是否等待它 |
| `unsubscribe(handler)` | 取消登记一个处理函数 |

### 事件契约

事件契约登记每种事件的 `EventType` 对象，以及数据里有哪些字段。自定义类型可用 `EventType("notes.ready")` 创建，再用 `EventContracts.register()` 登记对应的 `EventContract`。类型对象按名称区分，同名契约不能重复登记，也不能用字符串查找契约。
事件的类型不决定是否等待。
它有两个用途：发出事件前检查数据是否完整，以及让使用者能查到有哪些事件可以订阅。

`EventContracts.validate(event)` 按登记顺序返回 `Event.data` 中缺少的键。已存在的键即使值为 `0`、`False` 或 `None`，也不视为缺失。
非映射载荷视为没有键；不从信封其他字段补值。未登记的事件类型沿用 `get()` 的 `KeyError`。发布事件前会做这项检查。

## 七、事件的类型

下面是运行过程中会产生的事件。

| 类型 | 何时产生 |
| --- | --- |
| `EventTypes.TASK_STARTED`、`EventTypes.TASK_FINISHED` | 任务启动和结束时 |
| `EventTypes.NODE_STARTED`、`EventTypes.NODE_FINISHED` | 每个节点运行前后 |
| `EventTypes.NODE_PAUSED` | 节点实际进入暂停状态时，携带 `task_id` 和 `node_id`，供调用者用 `agent.resume_node(node_id)` 恢复；不表示快照已写入成功 |
| `EventTypes.NODE_LIMITED` | 节点跑满本轮轮次授权，进入轮次等待时；携带 `task_id` 和 `node_id`，由编排模型决定续租或拆分 |
| `EventTypes.NODE_FORKED` | 节点被拆分，父节点进入已拆分时；携带 `task_id` 和 `node_id` |
| `EventTypes.LLM_STARTED`、`EventTypes.LLM_FINISHED` | 每次物理尝试模型请求前后；同一次逻辑调用的全部尝试共用 `request_id`，`attempt` 从 1 递增（见下节） |
| `EventTypes.LLM_REASONING_DELTA` | `llm.reasoning.delta`，仅转发服务返回的非空 `reasoning_content` 文本 |
| `EventTypes.LLM_CONTENT_DELTA` | `llm.content.delta`，仅转发非空 `content` 正文，不含工具参数 |
| `EventTypes.LLM_USAGE` | 成功且有用量时，在 `LLM_FINISHED` 之前携带 token 数量与所属的 `request_id` / `attempt` |
| `EventTypes.TOOL_CALLED`、`EventTypes.TOOL_FINISHED` | 每次调用工具前后 |
| `EventTypes.PLUGIN_MOUNTED`、`EventTypes.PLUGIN_UNMOUNTED` | 插件挂载状态变化时 |
| `EventTypes.CONTAINER_STARTED`、`EventTypes.CONTAINER_STOPPED` | 容器启动和停止时 |
| `EventTypes.GATE_TRIGGERED` | 门控判断成立时 |
| `EventTypes.CONTEXT_COMPRESS_STARTED` | 对话内容开始被压缩之前 |
| `EventTypes.CONTEXT_COMPRESS_FINISHED` | 对话内容压缩完成之后 |

这些事件都可以按需要选择等待或不等待。通常需要等待的是 `EventTypes.GATE_TRIGGERED` 和
`EventTypes.CONTEXT_COMPRESS_STARTED`，因为库需要等到处理函数给出意见或完成保存之后再继续。

### 模型调用事件的成败与重试

每次物理尝试都以 `llm.started` 开始，以 `llm.finished` 结束。中间可以有零到多条分片；成功且有用量时，最后一条分片之后才发 `llm.usage`。

`chat` 默认在完整回复校验通过后按字段各发一次。`chat_stream`（或 `options={"stream": True}` 的 `chat`）消费每一块时立即发布，同一块先推理后正文。空串、缺失字段和非文本不发事件，空白字符原样保留。推理字段不写入 `Reply`、对话历史或检查点。

订阅者按 `(request_id, attempt)` 暂存两路文本。收到 `llm.finished` 时，`status=succeeded` 才确认；`status=failed` 作废该次尝试的两路文本，即使仅收到推理片段也一样。重试时 `attempt` 递增。

`@agent.event()` 全量订阅也会收到文本；仅需统计时请显式订阅开始、用量和结束事件。一个 Agent 的业务、交接、编排和压缩请求应按 `request_id` 区分。

| 字段 | 出现在 | 含义 |
| --- | --- | --- |
| `request_id` | 五种模型事件 | 一次逻辑调用的稳定编号（`uuid4().hex`），整段与流式各自在进入重试循环前生成；重试全程不变 |
| `attempt` | 五种模型事件 | 当前是第几次物理尝试，从 1 开始 |
| `task_id`、`node_id` | 两种分片均必带 | 与信封一致；未传任务或节点编号时相应值为 `None` |
| `delta` | 两种分片 | 当前文本，不是累计值 |
| `max_attempts` | `LLM_STARTED` | `RetryPolicy.max_attempts` |
| `status` | `LLM_FINISHED` | `succeeded` 或 `failed`，与 `task.finished` 的 `status` 风格一致 |
| `error_type` | `LLM_FINISHED` | 失败时的异常类名，例如 `RateLimitError`、`IncompleteReplyError`；成功为空串 |
| `error_message` | `LLM_FINISHED` | 脱敏后的简短说明（不超过 200 字符，替换本次密钥并清掉 Bearer 令牌、`sk-` 密钥与鉴权头）；成功为空串 |
| `status_code` | `LLM_FINISHED` | 错误对象带的 HTTP 状态码，没有时为 `None`；按 429 / 5xx 归类时直接读它，不必解析类名 |
| `will_retry` | `LLM_FINISHED` | 本次失败之后框架是否真的还会再试；最后一次尝试失败时为 `False` |
| `backoff_seconds` | `LLM_FINISHED` | 将要退避的秒数，与下一轮实际等待的时间一致；不重试时为 `None` |

把 N 对 `started` / `finished` 按 `request_id` 折叠就是一次逻辑调用：耗时取首个 `started` 到最后一个
`finished`，成败取最后一个 `finished` 的 `status`；`will_retry` 为真计一次重试，再按 `status_code`
或 `error_type` 归类。失败不要靠“`finished` 之后没有 `usage`”推断——流式路径与不返回用量的服务
都会误判。只读 `task_id` 的既有订阅者不受影响：`task_id` 仍是第一个字段，信封上的
`task_id` / `node_id` 照常携带。

## 八、目前的状态

| 内容 | 状态 |
| --- | --- |
| 是否等待由处理函数在订阅时决定 | `EventBus.subscribe` 的 `wait` 已实现 |
| 有处理函数要求等待时，等全部处理函数执行完 | 已实现，只合并等待型回调返回的 `Verdict` |
| 处理函数只返回意见 | `merge_verdicts` 只合并 `Verdict` 对象，已实现 |
| 按优先级执行 | 已实现，按优先级降序、注册顺序升序 |
| 处理函数出错时继续 | 已实现，异常记入 `errors` 并继续 |
| 事件的类型和契约 | 已支持内置与自定义类型对象，已登记 `NODE_PAUSED`、`NODE_LIMITED`、`NODE_FORKED`；TASK/NODE/TOOL/PLUGIN/CONTAINER 通知已在实际运行时发布；`TASK_STARTED`/`TASK_FINISHED` 的等待型 Verdict 与任务级门控意见由 `Agent` 合并并执行 PAUSE/ABORT |
| `agent.event` 订阅入口 | 已实现，回调收到类型对象与数据 |
| 模型调用事件的成败与重试 | 已实现：五种模型事件 共用 `request_id` 与 `attempt`，`llm.finished` 带 `status`、`error_type`、脱敏的 `error_message`、`status_code`、`will_retry`、`backoff_seconds`；`chat` 与 `chat_stream` 顺序统一为 started → 可选分片 → 可选 usage → finished |
