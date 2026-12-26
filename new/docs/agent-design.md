# agent 的设计

本文说明 `Agent` 的接口设计。构造只保存依赖；初始化会按配置启动容器、任务服务端并挂载插件；运行、事件与资源生命周期已实现。

## 一、agent 的职责

agent 是使用这个库的入口。它把各个部分组合起来，完成一个任务的运行：

- 创建任务
- 启动容器
- 启动任务的服务端
- 挂载插件
- 运行编排
- 提供订阅事件的入口

已经确定：一个 agent 对应一个任务。需要同时运行多个任务时，创建多个 agent。

## 二、创建一个 agent

已经确定：模型客户端和工具列表由使用者创建后传入。使用者还要选择编排的类，并给出第一个节点的类。

```python
agent = Agent(
    llm=my_llm_client,
    tools=my_tool_registry,
    arrange=AutoNode,
    first_node=collect,
    save_dir="/path/to/saves",
)
```

| 参数 | 含义 | 由谁提供 |
| --- | --- | --- |
| 模型客户端 | 向模型发出请求 | 使用者创建后传入 |
| 通用工具注册表 | 由编排传给节点；节点也可声明专用工具 | 使用者创建后传入 |
| 编排的类 | 默认 `AutoNode`，也可传 `TreeArrange` 或自定义编排 | 使用者选择 |
| 第一个节点的类 | 初始化时自动注册；默认模式直接运行，树模式只作为可派发的业务类型 | 使用者提供 |
| 保存目录 | 任务保存到哪个目录 | 使用者提供 |

编排类遵守 `agent/arrange/base.py` 中的 `Arrangement`。统一接口包括异步 `run`、`pause(immediate=False)`、`resume`、`terminate` 和 `force_stop`；`AutoNode` 继承该接口。

## 三、运行一个任务

`AutoNode` 由 `first_node` 开始，把 `inputs` 作为全局目标保存，首节点只接收[职责声明](node-loader-design.md)允许的部分。`TreeArrange` 只启动内置 `TreeRoot`，由它根据原目标和类型目录派发业务。两种运行入口的区别在于调用者是否等待：

| 入口 | 调用行为 |
| --- | --- |
| `agent.run(inputs)` | 异步启动任务，调用者不必等待任务结束 |
| `agent.async_run(inputs)` | 等待本轮推进；任务结束、整个任务暂停或只剩等待且无新派发时返回 `Task`，外部等待时任务可仍为 `RUNNING` |

```python
# 异步启动
agent.run("整理会议记录")
```

给已有节点发消息用 `node.run(inputs)`，它在该节点的上下文里继续对话，不创建新任务。`Task` 本身没有 `run()`；持有任务对象时，通过 `task.agent.run()` 调用所属 Agent。任务结果如何对外获取不在本次设计范围内。

启动一个新任务时，agent 依次完成下面的事：

1. 显式 `initialize()` 阶段统一加载声明，创建任务并装配配置。
2. 装配容器身份、任务服务端端点与客户端依赖；身份尚未准备好时不接受执行请求。
3. 启动任务的常驻容器进程与客户端代理，完成调用方身份绑定。
4. 创建选择的编排类并绑定任务，注入调用方提供的模型与通用工具。
5. 按编排策略创建起始节点。节点通过 `resolve_tools()` 获取有效注册表，上下文和工具调用使用同一份视图。
6. 正常结束或停止后统一回收资源。暂停保留可恢复的任务状态。

以上流程已实现：容器、任务服务端与代理会在初始化时创建；启动失败时清理已经启动的部分。暂停时保存失败的处理见第五节。

## 四、订阅事件

处理函数保留 `event` 和 `data` 两个参数。`type` 接受一个 `EventType` 对象或一组 `EventType` 对象，不接收字符串。

```python
from events import EventTypes, Verdict

@agent.event()                          # 订阅全部事件
def on_any(event, data): ...

@agent.event(type=EventTypes.GATE_TRIGGERED)     # 订阅一种事件
def on_gate(event, data): ...

@agent.event(type=[EventTypes.LLM_STARTED, EventTypes.LLM_FINISHED])   # 订阅多种事件
def on_llm(event, data): ...
```

处理函数通过装饰器登记。登记后，库发出相应的事件时，会调用这个处理函数。

`event` 是 `EventType` 对象，不是类型名称；`data` 是事件携带的数据。

订阅时可以用 `wait` 指定，库发出这个事件时是否等待处理函数执行完：

```python
@agent.event(type=EventTypes.GATE_TRIGGERED, wait=True)
def on_gate_waiting(event, data):
    return Verdict.PAUSE

@agent.event(type=EventTypes.LLM_USAGE)   # 不等待
def on_usage(event, data):
    return None
```

不指定 `wait` 时不等待。只有 `wait=True` 的处理函数返回的 `Verdict` 对象会被采纳：

| 返回的意见 | 含义 |
| --- | --- |
| `None` 或 `Verdict.CONTINUE` | 不请求暂停或终止 |
| `Verdict.PAUSE` | 节点级事件暂停该节点；任务级事件暂停整个任务 |
| `Verdict.ABORT` | 节点级事件终止该节点；任务级事件终止整个任务 |

返回 `"pause"` 等字符串不触发动作。详见[事件设计](event-design.md)。

`TASK_STARTED` 和 `TASK_FINISHED` 还会先经过门控条件：`Agent` 生成任务级判断依据，
把 `GATE_TRIGGERED` 返回的意见与等待型订阅者的意见合并，再由 `Agent` 统一执行暂停或终止。
`TASK_FINISHED` 在提交最终状态前发出，因此门控可以把本应完成的任务留在已暂停。

## 五、暂停、恢复和终止

agent 提供控制一个任务运行的方法：

| 方法 | 作用 |
| --- | --- |
| 暂停任务 | `agent.pause(immediate=False)` 等安全边界；`immediate=True` 请求立即暂停 |
| 恢复任务 | `agent.resume()` 从任务暂停处继续，包括手动恢复已加载的存档 |
| 恢复单个节点 | `agent.resume_node(node_id)` 只恢复指定节点，不解除整个任务的暂停 |
| 终止 | `terminate()` 有序结束任务，不再恢复 |
| 强行停止 | `force_stop()` 强制请求停止在途工作 |
| 加载存档 | `Agent.from_file(...)` 加载并校验存档，不自动继续运行 |

节点实际暂停时发布 `EventTypes.NODE_PAUSED`，携带 `task_id` 和 `node_id`。单个节点暂停不等于任务暂停，其他节点可以继续。

节点或整个任务一旦暂停，立即将任务快照写入文件。保存失败时保留暂停状态，通知调用者保存失败及原因；暂停通知不代表文件已写入。

立即暂停或强行停止不能回滚已经发生的工具效果。

加载存档时，调用者重新传入模型、工具、编排和首节点类。库核对节点代码 hash，并按[节点加载规则](node-loader-design.md)解析提示词。未结束的任务停在暂停状态，等待 `agent.resume()`。已完成的节点不重跑，结果未知的调用不自动重放。恢复装配会统一事件总线，回接节点的 bus、技能、门控、压缩、计数与挂载依赖，并重放技能挂载声明。

角色不进入任务快照：`from_file` 不恢复 `node.role`。调用方在 `resume` 前重新给节点赋角色，再调用 `Mount.apply(node, node.role)` 重挂角色声明的插件；节点声明的插件已按 `node.role=None` 补挂。详见[任务保存和恢复](task-design.md)。

### 释放外部等待

[树形模式](arrange-design.md#一次性外部触发器)提供两种投递地址：

- `agent.pending_triggers()` 按创建顺序返回只读的 `TreeTrigger` 元组，非树形模式返回空元组。可直接读 `trigger.id`、`trigger.creator.name`、`trigger.target.status` 和 `trigger.mode`，原有 `trigger_id`、`creator_id`、`target_id`（UUID）仍可用。`agent.trigger(trigger, payload)` 和 `agent.trigger(trigger_id, payload)` 都按预设路由一次性投递。并发投递只有一个成功，其余抛出 `ValueError`。
- `agent.trigger(node_id, payload)` 和 `agent.update_goal(node_id, achieved=True)` 仍可直接向活动实例投信，不消费该实例登记的提醒。

收信不会解除门控、父节点控制或任务级暂停。`resume_node` 只解除单节点暂停，不作为树内等信的替代。这里的 `manager` 等是实例编排权限，随树存档恢复，与上文的 `node.role` 不同。

以下为默认 `AutoNode` 的触发器和目标节点协议：

订阅 `EventTypes.NODE_PAUSED`，从 `data["node_id"]` 取得实例 UUID。普通暂停也会通知，先核对 `agent.task.records[node_id].waiting_external` 和节点类型；同类多个实例分别保存 ID。

- `agent.trigger(node_id, payload)` 只向等待中的触发器投递检查点允许的数据，`None` 也有效。
- `agent.update_goal(node_id, achieved=True)` 只确认正在检查的目标，不接受其他值。

错投、重复投递或终态投递抛出 `ValueError`。运行中收信会唤醒调度，任务已暂停则只收信，不启动执行；调用 `agent.resume()` 继续。需要持久化收信时显式 `save()`。见[选装示例](../README.md#选装目标节点和触发器)。

## 六、组成

| 文件 | 内容 |
| --- | --- |
| `agent/agent.py` | `Agent`：库的入口 |

直接从 `agent.agent` 导入 `Agent`；实例化只保存调用方传入的依赖。

## 七、目前的状态

本阶段已实现入口、后台运行、保存、恢复、控制，以及容器、任务服务端与插件的自动装配；通过 AgentResources 显式声明目录后统一加载节点/角色/门控/技能。

| 内容 | 状态 |
| --- | --- |
| `Agent` | 已实现依赖注入、`initialize`、`run`、`async_run`、`event`、`save` 与 `from_file`；传入 `container_config` 时自动启动容器与 `TaskServer`，`plugins` 自动登记并挂到节点 `Mount` |
| `event` | 已实现，把类型对象与数据交给回调 |
| 任务与节点控制 | `pause`、`resume`、`resume_node`、`terminate`、`force_stop` 已实现 |
| 任务级门控 | `TASK_STARTED`、`TASK_FINISHED` 已生成任务级 `GateSource`；`Agent` 合并 `GATE_TRIGGERED` 与订阅意见并统一执行 PAUSE/ABORT，见[门控设计](gate-design.md) |
| `from_file`、`save` | 均已实现；from_file 支持 AgentResources 节点注册、编排状态恢复、统一 EventBus、节点依赖回接、技能挂载重放与非终态检查点装配 |
| 角色恢复边界 | 角色不随存档恢复；调用方在 `resume` 前重新赋角色，角色插件经 `Mount.apply` 重挂，见[角色设计](role-design.md) |
| 真实模型闭环 | 已用 DSH 的 od 提供方（`deepseek-v4.1-flash-eco`）跑通 Agent + AutoNode + Node 工具循环；对应 live 测试默认跳过 |
