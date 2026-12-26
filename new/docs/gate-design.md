# 门控的设计

本文说明门控设计。判断、事件发布、意见合并、MOUNT/IO 提示注入、节点控制与任务级控制已实现。

## 一、门控的职责

门控用来在运行过程中发现问题。例如模型要访问一个范围之外的目标，或者工具的执行结果出现了异常。

门控判断成立时，称为触发。触发后做两件事：

- 用某种方式提示模型出现了什么问题。
- 发出一个事件，由外部决定接下来继续、暂停还是终止。

## 二、门控条件的写法

一个门控条件是一个类，继承门控条件的基类 `GateCondition`。使用者编写门控条件时，
实现其中的方法，并用 `hint_mode` 声明挂载、IO 或两者同时提示。

```python
from agent.arrange.gates import GateCondition, event, tool
from events import EventTypes

class OutOfScope(GateCondition):
    def watch(self):
        return [tool("fetch_page"), event(EventTypes.TOOL_FINISHED)]

    def check(self, source):
        ...

    def reason(self, source):
        return "要访问的目标不在授权范围内"

    def prompt(self, source):
        return "要访问的目标不在授权范围内，请更换目标。"
```

门控条件需要说明四件事：

| 要说明的事 | 含义 |
| --- | --- |
| 监听哪些来源 | 这个条件关心哪些事件和工具 |
| 怎样判断 | 收到一个来源后，判断条件是否成立 |
| 出现了什么问题 | 条件成立时，说明出现了什么问题 |
| 怎样提示模型 | 触发后用哪种方式提示，以及提示的内容 |

## 三、门控条件放在哪里

门控条件由使用者编写，放在 `gates/` 目录下。库启动时扫描这个目录，把找到的门控条件登记起来，
做法和节点、角色一致。

## 四、什么时候判断

已经确定：门控只在使用者指定的来源上判断。

每个门控条件自己声明它关心哪些事件和工具。一个事件发生或一个工具被调用时，
库只把它交给声明关心它的门控条件，不关心它的条件不会被调用。
`event(...)` 接收 `EventType` 对象；`tool(...)` 仍接收工具名字符串。

## 五、触发后怎样提示模型

已经确定：用哪种方式提示，由门控条件自己决定。

触发后有三种提示方式：

| 方式 | 含义 | 适合的情况 |
| --- | --- | --- |
| 挂载 | 把一段提示词挂载给模型，模型在下一次请求时看到 | 需要模型在之后的运行中都记住这件事 |
| `io` 拦截器 | 在工具调用时，把提示附在工具返回的内容里 | 需要模型马上知道这次调用出了问题 |
| 两种都用 | 既挂载提示词，也在工具返回的内容里附上提示 | 两种都需要时 |

## 六、触发后发出事件

已经确定：门控触发时发出事件。

门控触发时，库发出类型为 `EventTypes.GATE_TRIGGERED` 的事件。处理函数订阅时选择等待，
就可以返回 `Verdict` 对象；字符串返回值不触发动作。

| 处理函数返回的意见 | 结果 |
| --- | --- |
| `Verdict.CONTINUE` | 节点级事件继续该节点；任务级事件继续整个任务 |
| `Verdict.PAUSE` | 节点级事件暂停该节点，可由模型通过编排唤醒，也可由外部调用方恢复；任务级事件暂停整个任务 |
| `Verdict.ABORT` | 节点级事件终止该节点；任务级事件终止整个任务 |

已经确定：使用者没有订阅这个事件时，默认继续运行。订阅了但没有选择等待的处理函数，
它返回的意见不会被使用，门控同样按继续运行处理。

门控条件只负责判断、提示和发出事件，不自己决定暂停或终止。

### 任务级事件

`Agent` 发出 `TASK_STARTED` 与 `TASK_FINISHED` 时，会为门控条件生成任务级依据：
`GateSource` 的 `node_id` 为空，载荷与事件数据相同。判断、`GATE_TRIGGERED` 事件发布、
意见合并与节点级一致，区别只在执行控制的位置。

`PAUSE` 与 `ABORT` 由 `Agent._apply_task_verdict` 统一执行：运行中的任务改记为已暂停，
或改记为已终止并回收运行时。已完成与已终止是终态，意见不再改变状态。
`TASK_FINISHED` 在提交最终状态之前发出，`status` 是未受意见影响时任务将进入的状态；
等待型处理函数返回 `PAUSE` 或 `ABORT` 时以意见为准，例如本应完成的任务可以停在已暂停。

任务级依据没有节点对话，`MOUNT`/`IO` 提示不会注入给模型；需要在上下文里提示时，
应监听工具或节点事件。`CONTAINER_STARTED`、`CONTAINER_STOPPED` 等任务侧通知
不生成任务级依据，仍只经事件总线发布。

## 七、门控的记录

已经确定：记录通过事件发出，库不另外保存。

每次触发时，`EventTypes.GATE_TRIGGERED` 事件携带以下内容：

| 内容 | 含义 |
| --- | --- |
| 触发的时间 | 什么时候触发的 |
| 所属的任务和节点 | 在哪个任务的哪个节点上触发的 |
| 门控条件的名称 | 是哪个条件触发的 |
| 原因 | 出现了什么问题 |
| 依据 | 触发时依据的事件或工具调用 |

使用者需要保存这些记录时，自己订阅这个事件。记录中的时间、任务和节点来自 `GateSource`，条件名、原因和提示来自 `GateNotice`。管理器只返回/发出这些信息，不建立判定或证据数据库。

## 八、组成

| 文件 | 内容 |
| --- | --- |
| `agent/arrange/gates.py` | `GateCondition`、`GateWatch`、`GateSource`、`GateNotice`、`HintMode` |
| `agent/arrange/gate_conditions.py` | `GateRegistry`：登记门控条件；以及门控的调度，把事件和工具调用交给关心它们的门控条件 |
| `agent/arrange/auto_node/gate_loader.py` | 扫描 `gates/` 目录并登记门控条件 |

`agent/arrange/scheduler.py` 原本打算按图调度节点。编排已经由 `auto_node` 负责，这个文件已经删除。

## 九、目前的状态

本阶段的判断、事件发布、意见合并、节点控制与任务级控制都已实现；扩展库的数据门控仍只返回 `GateNotice`，不驱动执行。

| 内容 | 状态 |
| --- | --- |
| `GateCondition`、`GateWatch`、`HintMode` | 已定义判断和提示合同 |
| `GateSource`、`GateNotice`、`GateEvaluation` | 已定义依据、问题记录和返回意见的数据结构 |
| `GateRegistry` | 登记、匹配、列出已实现，见 `agent/arrange/gate_conditions.py` |
| `GateManager` | 已实现事件发布与等待型意见合并；任务级意见由 `Agent._apply_task_verdict` 执行，节点级由节点执行 |
| 任务级门控 | `Agent._emit` 为 `TASK_STARTED`/`TASK_FINISHED` 生成 `node_id` 为空的门控依据，合并意见并统一执行 PAUSE/ABORT，见 `agent/agent.py` |
| `GateLoader` | 已实现目录导入与登记 |
| 扩展库的数据门控 | 四个条件只用 `evaluate()` 返回 `GateNotice`，不发布事件，见[扩展设计](extension-design.md) |
| 事件、IO 提示和挂载提示的接入 | 门控事件已发出；IO/挂载提示已注入，PAUSE/ABORT 已转为节点控制与任务控制 |
