# agent-core 运行时（`new/`）

一个用文件定义节点、由模型决定下一步的多 Agent 任务运行时。库只负责边界——模型调用、工具执行、隔离容器、检查点、事件和门控；
下一步做什么、做到什么程度算完成，由模型自己判断。

> 这是仓库里**当前在开发**的运行时。同一仓库下一层的 `src/pentest_agent/` 与根级 `README.md` / `docs/` 属于上一代实现，不描述 `new/` 的行为。
> 工程约定与改动入口见根级 [AGENTS.md](../AGENTS.md)。

## 目录

- [它是什么](#它是什么)
- [它不是什么](#它不是什么)
- [快速开始](#快速开始)
- [一次任务怎么跑](#一次任务怎么跑)
- [核心概念](#核心概念)
- [代码地图](#代码地图)
- [安装与运行](#安装与运行)
- [测试](#测试)
- [配置](#配置)
- [容器与插件调用](#容器与插件调用)
- [已知限制](#已知限制)
- [文档](#文档)

## 它是什么

| 能力 | 实现 |
| --- | --- |
| 节点 | 继承 `Node` 的 Python 类，按目录或单文件加载；必须声明 `NodeContract` 说明职责、输入、输出、工具白名单与完成条件 |
| 编排 | 默认 `AutoNode` 用 `next_node` 选后继；显式传 `arrange=TreeArrange` 则由内置根逐层派发，父节点只管理直属孩子 |
| 模型 | OpenAI 兼容接口的 `LLMClient`，支持流式与重试；也可注入任何实现 `chat()` 的替身 |
| 工具 | `ToolRegistry` 登记原生工具，IO 拦截器做范围与破坏性命令检查，`bind` 可注入隐藏参数 |
| 隔离 | 每个任务一个独立 uid/gid（root：系统用户；非 root：用户命名空间）与只读工具环境，每条命令一个 bwrap 隔离环境，`python_script` 在容器内执行 |
| 插件 | 宿主机执行，按方法选择原生工具或容器 RPC；同一任务内共享插件实例 |
| 状态 | 进程内 `Task` / `NodeRecord`，节点结束后写入 pickle 检查点，可从检查点重建继续 |
| 事件 | `EventType` 对象 + 同步总线，订阅方决定是否等待，等待型订阅可返回 `pause` / `abort` 意见 |
| 门控 | 用户继承 `GateCondition` 声明关心的事件或工具，命中后发事件、出提示，并可请求暂停 |

## 它不是什么

- 不是框架全家桶：没有 HTTP 服务、没有数据库、没有迁移、没有前端。
- 不内置业务节点：`nodes/` / `roles/` / `gates/` 只是留给调用方的目录，示例节点在 `tests/fixtures/`。
- 不替模型做判断：程序只校验合法性、执行选择、拒绝越权与伪造完成。
- 不承诺回滚：立即暂停与强行停止都不回滚已经发生的外部效果。

## 快速开始

下面的程序不访问网络，用离线替身模型跑完「节点调用工具 → 交回结果 → 编排收尾 → 保存检查点」的完整链路。
存成任意 `.py`，在仓库根的 `.venv` 里以 `PYTHONPATH=new` 运行即可。

```python
"""最小可运行示例：一个节点、一个工具、一次编排。"""
import asyncio
import json
from pathlib import Path

from agent.agent import Agent
from agent.nodes.contract import NodeContract
from agent.nodes.nodes import Node
from llm.reply import Reply, ToolCall
from llm.tools.registry import ToolRegistry, make_spec, register


@register
def add(a: int, b: int) -> str:
    """把两个整数相加，以字符串返回结果。"""
    return str(a + b)


REPORT = json.dumps({
    "completed": "已用 add 算出 20 + 22", "changes": [],
    "verification": "add 返回 42，未做额外验证", "unresolved": [],
}, ensure_ascii=False)


class Adder(Node):
    contract = NodeContract(
        objective="把给定的两个数相加",
        inputs=("left", "right"),
        output="一句包含结果的答复",
        allowed_tools=("add",),
        completion="给出相加后的数字，并且已经取得 add 的成功回执",
        required_tools=("add",),
    )
    max_rounds = 4


class OfflineLLM:
    """离线替身：按请求类型返回固定回复，不访问网络。"""

    def __init__(self) -> None:
        self.node_rounds = 0

    def chat(self, messages, tools=(), task_id=None, node_id=None) -> Reply:
        if node_id is None:  # 编排询问：不调用 next_node 表示不再派发
            return Reply(content="finish", finish_reason="stop")
        system = messages[0]["content"] if messages else ""
        if system.startswith("[completion_summary]"):  # 交接报告
            return Reply(content=REPORT, finish_reason="stop")
        self.node_rounds += 1
        if self.node_rounds == 1:  # 业务第一轮：要求调用 add
            return Reply(
                tool_calls=(ToolCall("call-1", "add", {"a": 20, "b": 22}),),
                finish_reason="tool_calls",
            )
        return Reply(content="20 + 22 = 42", finish_reason="stop")


def main() -> None:
    tools = ToolRegistry()
    tools.register(add, spec=make_spec(add))
    save_dir = Path("runs")
    save_dir.mkdir(exist_ok=True)
    agent = Agent(llm=OfflineLLM(), tools=tools, first_node=Adder, save_dir=save_dir)

    @agent.event()
    def trace(event, data):
        print("event:", event.name)

    task = asyncio.run(agent.async_run({"left": 20, "right": 22}))
    print("status:", task.status.value)
    for record in task.records.values():
        print("node:", record.state.value, record.result)
        print("handoff:", record.completion_summary)


if __name__ == "__main__":
    main()
```

```bash
cd /maidea/sdc1/webstorm/agent-core
PYTHONPATH=new PYTHONDONTWRITEBYTECODE=1 .venv/bin/python demo.py
```

```text
event: task.started
event: node.started
event: tool.called
event: tool.finished
event: node.finished
event: task.finished
status: completed
node: finished 20 + 22 = 42
handoff: {'completed': '已用 add 算出 20 + 22', 'verification': 'add 返回 42，未做额外验证', 'changes': [], 'unresolved': []}
```

换成真实模型只需要把 `OfflineLLM` 替换成 `LLMClient(Model(name=..., base_url=..., api_key=...))`；
测试里 `test_blackbox_live_agent_e2e.py` 就是这个形状。

### 分开监听模型的推理文本和正文

要实时接收分片，在上例中用 `LLMClient(model, options={"stream": True})` 创建客户端并传给 `Agent`，在运行前注册回调：

```python
from events import EventTypes

@agent.event(type=[EventTypes.LLM_REASONING_DELTA, EventTypes.LLM_CONTENT_DELTA])
def on_text(event, data):
    print(event.name, data["request_id"], data["attempt"], data["delta"], flush=True)
```

只有服务返回 `reasoning_content` 时才有推理事件，它不会混入正文。默认不启用流式传输，校验成功后每个非空字段一次发完。
业务、交接和编排可能分别调用模型。展示时按 `(request_id, attempt)` 分组；收到 `LLM_FINISHED` 且 `status == "failed"` 时丢弃该次分片。详见[事件设计](docs/event-design.md)。

### 选用单根树形编排

复用上面示例中 `Adder` 和 `OfflineLLM` 的定义，用以下代码替换 `main` 及其调用。`Adder` 只注册为候选类型。先运行的 `TreeRoot` 不会调用 `add`，只能派发工作并选择子节点的真实交付。

```python
from agent.arrange.tree import TreeArrange


class TreeLLM(OfflineLLM):
    def chat(self, messages, tools=(), task_id=None, node_id=None):
        if not any(t["function"]["name"] == "tree_finish" for t in tools):
            return super().chat(messages, tools, task_id, node_id)
        children = json.loads(messages[-1]["content"])["tree"]["children"]
        if not children:
            return Reply(tool_calls=(
                ToolCall("child", "tree_spawn", {"node": "Adder", "mode": "worker",
                                                "inputs": {"left": 20, "right": 22}}),
                ToolCall("wait", "tree_wait", {"until": "children"}),
            ))
        return Reply(tool_calls=(ToolCall("done", "tree_finish", {
            "sources": [children[0]["node_id"]],
        }),))


tools = ToolRegistry()
tools.register(add, spec=make_spec(add))
save_dir = Path("runs")
save_dir.mkdir(exist_ok=True)
agent = Agent(llm=TreeLLM(), tools=tools, first_node=Adder, arrange=TreeArrange, save_dir=save_dir)
task = asyncio.run(agent.async_run("计算 20 + 22"))
root = agent.arrangement.root_id
print(task.status.value, task.records[root].result)  # completed 20 + 22 = 42
```

`tree_wait` 会释放并发名额。没有就绪节点时，`async_run()` 可能返回仍为 `running` 的任务。宿主可用 `agent.trigger(node_id, payload)` 直接投信，也可以让节点建立一次性提醒。读档时仍传 `arrange=TreeArrange` 和原业务类。

#### 一次性提醒

节点调用 `tree_create_trigger` 取得 `trigger_id`，要等外部通知时，再在本轮最后调用 `tree_wait`。默认提醒自己，只有根能传 `target` 指向本树其他活动节点。执行节点也能创建提醒，不需要派发权限。

例如，某个节点创建了一个默认的 `wake` 触发器并进入等待，宿主收到通知后这样投递：

```python
reminder, = agent.pending_triggers()  # 此例只有一个待触发项
agent.trigger(reminder.trigger_id, {"状态": "材料已齐"})
```

`mode="message"` 只投信，下次模型请求时读取；`mode="wake"` 还会唤醒主动等待者，但不会解除人工、门控或任务暂停。每个地址只能成功投递一次。详见[树形工具与权限](docs/arrange-design.md#一次性外部触发器)。

### 选装目标节点和触发器

以下为默认 `AutoNode` 的外部等待协议。

只需一种时，把 `nodes/goal_trigger/GoalNode.py` 或 `TriggerNode.py` 原名复制到自己的 `AgentResources.nodes_dir`；两种都要时可直接指定该目录。默认不加载。

`GoalNode` 要求非空 `goal`；`mode` 为 `set` 或 `milestone` 时直接交付用途和说明，不修改全局目标。`check` 还要求布尔值 `achieved`，仅为 `False` 时等待。`TriggerNode` 不接收创建载荷；触发后交付 `{"payload": payload}`。两者完成后才能用 `$result` 引用。

以下代码接在快速开始的类定义之后，替换原来的 `main` 及其调用，从 `new/` 运行。离线模型只派发一次；示例复用这个模型实例以保留其派发记录。

```python
from threading import Event
from agent.resources import AgentResources
from events.contracts import EventTypes

class DemoModel(OfflineLLM):
    dispatched = False

    def chat(self, messages, tools=(), **kwargs):
        if kwargs.get("node_id") is None and tools and not self.dispatched:
            self.dispatched = True
            decisions = [
                {"kind": "create_node", "node": "TriggerNode"},
                {"kind": "create_node", "node": "GoalNode",
                 "inputs": {"mode": "check", "goal": "发布", "achieved": False}},
            ]
            return Reply(tool_calls=(ToolCall("2", "next_node", {"decisions": decisions}),))
        return super().chat(messages, tools=tools, **kwargs)

tools = ToolRegistry()
tools.register(add, spec=make_spec(add))
directory = Path("runs")
directory.mkdir(exist_ok=True)
deps = dict(llm=DemoModel(), tools=tools, first_node=Adder, save_dir=directory,
            resources=AgentResources(nodes_dir=Path("nodes/goal_trigger")))
agent = Agent(**deps)
ids = {}

@agent.event(EventTypes.NODE_PAUSED)
def remember(event, data):
    node_id = data["node_id"]
    record = agent.task.records[node_id]
    if record.waiting_external:
        ids[record.node_cls.__name__] = node_id  # 本例每类只有一个实例

task = asyncio.run(agent.async_run({"left": 20, "right": 22}))
agent.pause()
agent.trigger(ids["TriggerNode"], {"批次": 1})
agent.update_goal(ids["GoalNode"], achieved=True)
restored = Agent.from_file(agent.save(), **deps)
assert restored.task.task_id == task.task_id
done = Event()

@restored.event(EventTypes.TASK_FINISHED)
def on_finish(event, data):
    if data["status"] == "completed":
        done.set()

restored.resume()
assert done.wait(5)
```

本例在手动暂停后收信并保存，重建后只需 `resume()`。若在收信前保存，重建后仍须向原实例 ID 投递；恢复等待不会重发暂停事件。只从可信文件恢复，提供相同的节点源码和运行期依赖。

## 一次任务怎么跑

下图和五种后继选择描述默认 `AutoNode`。树形模式使用父子消息，不调用 `next_node`，也不开放任务面板。

```text
        Agent.initialize()                      # 建 Task、装载目录、接线编排
             │
        Agent.async_run(inputs) ──► TASK_STARTED ──► AutoNode.run(task_id)
             │
             ├─ 首节点入队 ──► NODE_STARTED ──► Node.run()
             │                       ├─ 模型请求（LLM_STARTED → 推理/正文分片 → 可选 LLM_USAGE → LLM_FINISHED）
             │                       ├─ 工具调用（TOOL_CALLED → 执行 → TOOL_FINISHED）
             │                       └─ 交付检查：必需工具回执 + 非空交付物
             │
             ├─ 正常完成或到限 → 交接报告（独立只读请求，不占业务轮次）
             ├─ 编排询问模型 → next_node 选择 → 派发/唤醒/合并/续租/拆分
             └─ 最后一次询问不再派发 → TASK_FINISHED → 保存检查点
```

1. 节点结束不是「模型说完了」，而是 `Node.check_result` 验过 `required_tools` 的成功回执与非空交付物。
2. 正常完成或到限时生成**交接报告**（`completed` / `changes` / `verification` / `unresolved`），提前分叉待审不生成报告。
3. 编排看交接报告、节点状态和本轮有效建议，不看原始全文；需要原文时用 `{"$result": "<node_id>"}` 让编排按字段注入原结果。
4. 队列空不等于结束：必须再问一次模型，模型不再调用 `next_node` 才收尾。

## 核心概念

### 节点契约

```python
NodeContract(
    objective="改什么/查什么",            # 本节点只负责一件事
    inputs=("source", "goal"),            # 允许接收的输入字段
    output="交付物形状",
    allowed_tools=("read_file",),         # 工具白名单，超出的根本不进模型视图
    completion="完成条件",
    required_tools=("read_file",),        # 必须取得成功回执的工具
)
```

没有 `contract` 的节点在登记、实例化、`Agent.initialize` 时都会报错。契约同时决定三件事：
输入超界直接拒绝、工具视图只暴露白名单、交付时检查必需回执。**节点职责是执行边界，不只是提示词。**

### 同任务节点交流与提前分叉

在需要协作的节点上把相应名字加入 `NodeContract.allowed_tools`，例如 `allowed_tools=("board_read", "board_post", "board_suggest")`。
`AutoNode` 为实例绑定工具，不必注册到公共工具表。只想旁听的节点可只声明 `board_read`。

1. `board_read()` 返回自己的 `node_id`、所有节点的目录 `nodes` 和首批 `messages`。按完整 UUID 区分同类节点，用 `after` 传回上一页末尾的 `seq`。
2. `board_post(text="我来核对接口")` 发布任务内消息。要回复序号 1，传 `reply_to=1`。发送者由运行时填写。
3. 用 `board_suggest(kind="split", parent=目标ID, reason="按接口和实现分别检查")` 建议拆分自己或其他运行中、已到限的节点。建议合并用 `kind="join"`、`sources=[来源A, 来源B]` 和 `reason`，不传 `parent`。

普通发言不调度任务。默认节点在整批工具回执写回后才会为分叉建议交回编排，真正到限仍走 `limited`。
只有编排器可通过 `next_node` 采纳。未采纳提前分叉时，原节点按剩余轮次继续；合并建议须等两个来源都完成。
面板只共享目录和主动发布的内容，不公开业务对话。详见[编排规则](docs/arrange-design.md)和[恢复规则](docs/task-design.md)。

### 默认编排选择

| 选择 | 含义 | 约束 |
| --- | --- | --- |
| `create_node` | 启动一个新节点 | 输入必须在目标节点 `inputs` 内 |
| `wake` | 唤醒暂停的节点 | 不能绕过外部等待或分叉待审 |
| `join` | 合并两个已完成节点 | 两个来源都必须 `finished` |
| `renew` | 给达到轮次上限的节点追加轮次 | 只能续租 `limited`，保留上下文 |
| `split` | 拆分 `limited` 或带 `split_review` 标记的 `paused` 节点 | 至少两个子节点和一个汇总节点，工具范围不得超出父节点 |

不合法的选择不会被执行，而是记入 `rejected` 回传给模型；模型只能选已注册的节点名，字符串不会当导入路径执行。

### 状态

| 任务 | 节点 |
| --- | --- |
| `created` → `running` ⇄ `paused` → `completed` / `terminated` | `pending` → `running` ⇄ `paused`，另有 `limited` → `renew` 或 `forked`，`finished` / `aborted` 为终态 |

`limited` 表示本轮授权用完、等待续租或拆分，**不是完成**；`aborted` 表示没拿到合格交付。

### 暂停与恢复

- `agent.pause(immediate=False)` 在安全边界停（当前工具执行完），`immediate=True` 取消在途任务。
- 已完成或结果未知的调用不重放。`AutoNode` 恢复面板和未决分叉，`TreeArrange` 恢复父边、角色权限、收件箱、待触发项和就绪顺序。
- `Agent.from_file(path, ...)` 按节点源码 hash 校验后重建，不自动运行；`resume()` 从暂停处继续。

## 代码地图

| 目录 | 职责 |
| --- | --- |
| [`agent/agent.py`](agent/agent.py) | 任务入口：装配、运行、暂停/恢复、终止、保存、从检查点重建 |
| [`agent/arrange/`](agent/arrange/) | `Arrangement` 接口、共享节点运行资源、门控条件 |
| [`agent/arrange/tree/`](agent/arrange/tree/) | 显式选择的 `TreeArrange`：父子消息、实例授权、多路复核与存档校验 |
| [`agent/arrange/auto_node/`](agent/arrange/auto_node/) | 选择解析、节点状态机、`next_node` 工具、门控加载 |
| [`agent/nodes/`](agent/nodes/) | `Node` 基类、`NodeContract`、交接报告、注册表与加载器 |
| [`agent/plugin/`](agent/plugin/) | `Plugin` 基类、注册表、挂载与压缩回调绑定 |
| [`agent/role/`](agent/role/) · [`agent/skills/`](agent/skills/) | 角色声明插件与提示词；SKILL.md 解析与只读挂载 |
| [`agent/context/`](agent/context/) | 上下文分段、Token 计量、摘要与压缩 |
| [`llm/`](llm/) | 模型客户端、回复、重试、用量 |
| [`llm/tools/`](llm/tools/) | 工具注册、IO 拦截器、`bind`、`python_script` |
| [`events/`](events/) | 事件对象、契约、总线 |
| [`container/`](container/) | 专用用户、只读工具环境、bwrap 执行、常驻进程 |
| [`container/agent/`](container/agent/) | 插件 RPC 的宿主机服务端与容器内客户端/代理 |
| [`task_mgr/`](task_mgr/) | 任务状态、检查点校验、pickle 存储 |
| [`config.py`](config.py) | 显式加载的配置 |
| [`toolbox/`](toolbox/) | 容器工具环境的确定性构建与校验 |
| [`tests/`](tests/) | 黑盒测试与长任务夹具 |
| [`docs/`](docs/) | 设计文档 |
| [`../ext/`](../ext/) | 证据与审查扩展库（离线数据、审查角色、数据门控） |

## 安装与运行

要求 Python 3.12、Linux。容器功能需要 `bwrap`；以 root 运行时每任务一个系统用户，非 root 运行时使用用户命名空间（需要内核允许非特权 user namespace），都不需要 sudo。运行时依赖 `openai`、`Pyro5`、`serpent`、`PyYAML`；
仓库根的 `.venv` 已装齐，因此**直接以 `PYTHONPATH=new` 使用即可，不必安装本目录**：

```bash
cd /maidea/sdc1/webstorm/agent-core
PYTHONPATH=new .venv/bin/python your_script.py
```

注意：根级 `pyproject.toml` 仍是上一代的打包清单（`src/pentest_agent`），其中没有声明 `openai` 与 `serpent`；
如果你要把 `new/` 作为发行包发布，需要单独补一份打包配置。

## 测试

```bash
cd /maidea/sdc1/webstorm/agent-core
PYTHONPATH=new PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -m pytest -q -p no:cacheprovider new/tests
PYTHONPATH=new:ext .venv/bin/python -m pytest -q -p no:cacheprovider ext/tests
PATH="$PWD/.venv/bin:$PATH" .venv/bin/pyright -p ext/pyrightconfig.json
```

当前基线：`new/tests` 290 passed / 16 skipped，`ext/tests` 35 passed，pyright 0 error。

| 跳过条件 | 用例 |
| --- | --- |
| `AGENT_CONTAINER_ROOTFS` | 容器集成、失败回收、插件 RPC 隔离、容器恢复（root 与非 root 均可；非 root 另有 `test_blackbox_container_nonroot.py`，需 root 时会跳过） |
| `AGENT_LIVE_LLM=1` + `AGENT_LLM_NAME/BASE_URL/API_KEY` | 真实模型闭环与长任务 |
| `AGENT_TOOLBOX_REPRODUCE=1` | 工具环境的可复现构建 |
| 发布产物缺失 | 工具环境清单与版本用例 |

## 配置

`Config` 构造不读任何外部内容，只有 `Config.load()` 才按优先级合并：显式参数 → `AGENT_*` 环境变量 → TOML → 默认值。

| 节 | 关键项 |
| --- | --- |
| `llm` | `name`、`base_url`、`api_key`、`timeout`、`max_tokens`（上下文容量，不是输出上限） |
| `container` | `rootfs_archive`、`network`、`max_processes` |
| `compression` | `trigger`（正整数或 `80%`）、`count_mode`（`estimate` / `exact`） |
| `arrange` | `max_concurrent` |

```bash
export AGENT_LLM_NAME=deepseek-chat
export AGENT_LLM_BASE_URL=https://api.example.com/v1
export AGENT_LLM_API_KEY=***
export AGENT_CONTAINER_ROOTFS=/path/to/agent-rootfs.tar.gz
```

## 容器与插件调用

- 只有传入 `container_config` 才会启动容器；容器内命令以任务独立的 uid/gid 运行（root：系统用户；非 root：用户命名空间）。启动前可调用 `Container.probe()` 做一次无网真实检查。
- 工具环境的归档由 `toolbox/build_rootfs.py` 生成，发布前用 `toolbox/verify_rootfs.py --reproducible` 校验。

例如，先在 `Agent` 登记插件类，再由节点或角色声明。下面的查询无需容器，`llm` 由调用方提供：

```python
from agent.agent import Agent
from agent.nodes.nodes import Node, NodeContract
from agent.plugin import Plugin, plugin_method
from llm.tools.registry import ToolRegistry

class Notes(Plugin):
    @plugin_method("native")
    def query(self) -> str:
        """读取当前记录。"""
        return "已核对"

class Reader(Node):
    plugins = [Notes]
    contract = NodeContract("查询", (), "记录", ("Notes__query",), "返回记录", ("Notes__query",))

agent = Agent(llm=llm, tools=ToolRegistry(), first_node=Reader, save_dir="runs", plugins=[Notes])
```

`Notes__query` 必须在 `allowed_tools` 中；这里也列入 `required_tools`，因此完成前必须有成功回执。原生方法不开放 RPC。
配置容器后即使只有原生方法也会启动隔离环境，但不启动插件服务端。显式 `container` 和未标注的公开业务方法通过容器内 `client.plugin("类名").方法(...)` 调用，模型执行脚本需允许并提供 `python_script`。无容器时混合插件仍可使用原生方法，脚本不会回退到宿主机。

RPC 服务端按任务登记，套接字权限 600，`CallerCheck` 核对进程号与用户号，不按节点鉴权。脚本成功不产生插件方法的原生回执。

## 已知限制

- 没有全局预算（墙钟、请求数、token 总量）：这类控制目前由调用方或测试夹具承担，见 [长任务编排可行性](docs/orchestration-feasibility.md)。
- 强行停止与调用方主动终止共用 `terminated`，检查点里没有独立的停止原因字段。
- 插件状态不进快照，需要插件自行持久化。
- `python_script` 与插件 RPC 需要功能完整的容器；既非 root 又不允许非特权 user namespace 的环境只能跑节点、工具与编排的离线部分。

## 文档

| 主题 | 文档 |
| --- | --- |
| 接口总索引与实现状态 | [docs/foundation-interfaces.md](docs/foundation-interfaces.md) |
| 入口与运行控制 | [docs/agent-design.md](docs/agent-design.md) |
| 编排与状态机 | [docs/arrange-design.md](docs/arrange-design.md) |
| 节点加载与契约 | [docs/node-loader-design.md](docs/node-loader-design.md) |
| 上下文、暂停与恢复 | [docs/context-design.md](docs/context-design.md) |
| 压缩与摘要 | [docs/compression-design.md](docs/compression-design.md) |
| 模型客户端 | [docs/llm-design.md](docs/llm-design.md) |
| 工具与 IO 链 | [docs/tool-decorator-design.md](docs/tool-decorator-design.md) |
| 门控 | [docs/gate-design.md](docs/gate-design.md) |
| 事件 | [docs/event-design.md](docs/event-design.md) |
| 任务、快照与恢复 | [docs/task-design.md](docs/task-design.md) |
| 配置 | [docs/config-design.md](docs/config-design.md) |
| 角色与插件挂载 | [docs/role-design.md](docs/role-design.md) · [docs/plugin-mount.md](docs/plugin-mount.md) |
| 技能 | [docs/skill-design.md](docs/skill-design.md) |
| 容器 | [docs/container-design.md](docs/container-design.md) |
| 扩展库 | [docs/extension-design.md](docs/extension-design.md) · [../ext/README.md](../ext/README.md) |
| 长任务可行性 | [docs/orchestration-feasibility.md](docs/orchestration-feasibility.md) |

## 约定

工程级约定（代码地图、契约表、架构不变量、编码约定、验证命令、完成前自检）在仓库根 [AGENTS.md](../AGENTS.md)；
本文件只负责回答「这是什么、怎么跑起来」。两者冲突时以源码为准，并把两边一起改。
