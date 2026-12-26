# 插件声明与挂载

本文件描述当前接口合同。插件合并、挂载簿记、提示词文档、压缩事件绑定与容器/RPC 端到端均已实现。

## 一、插件由用户编写

插件在宿主机执行，提供提示词、使用文档、数据提交与数据查询。判定、证据等业务含义放在插件，不进入通用底层。

用户插件继承 `Plugin`，每个公开业务实例方法只选一个入口。容器方法不经过原生工具的 bind/io。

```python
from agent.plugin import Plugin, plugin_method

class Notes(Plugin):
    text = ""

    @plugin_method("container")
    def submit(self, text: str) -> None:
        self.text = text

    @plugin_method("native")
    def query(self) -> str:
        return self.text
```

`submit` 与未标注的公开实例方法走容器 RPC；`query` 只声明为原生入口，不可经 RPC 调用。
装饰器不包装函数；继承保留原声明，重写不沿用旧标注。无效模式、重复标注、标注私有方法、
压缩回调（`before_compress` / `after_compress`）或非实例方法均在定义时拒绝。压缩回调只由宿主机事件触发。

原生工具按关键字传参。首次挂载时检查绑定后的签名：`def query(self, /, key)` 可用，`def query(self, key, /)` 会报错，即使 `key` 有默认值也不例外。容器方法仍可接收位置专用参数。
旧插件外层 `@staticmethod`、内层 `@expose` 的公开业务方法仍可通过 RPC 调用；未公开的静态方法不自动开放，静态方法不能使用 `@plugin_method`。

## 二、节点与角色声明真实插件类

```python
from agent.nodes.nodes import Node, NodeContract
from agent.role.base import Role
from user_plugins import evidence, review   # 示意：使用者自己的插件模块

class AnalyzeNode(Node):
    contract = NodeContract("分析记录", ("data",), "分析报告", (), "列出关键差异")
    plugins = [evidence]

class Reviewer(Role):
    plugins = [review]
```

节点和角色两处声明合并，相同插件类只挂载一次。声明不是字符串；`PluginRegistry` 只负责管理有哪些插件类可用。

```python
node = AnalyzeNode(plugins=[evidence])
role = Reviewer()
# mount.apply(node, role) 合并声明并登记到任务服务端。
```

节点把声明复制为实例列表。传入的 tools、skills、plugins、context 也会复制，不因修改一个节点而影响另一个。

## 三、挂载与上下文

在 `Agent(plugins=[Notes], ...)` 登记类后，由 `Node.plugins` 或 `Role.plugins` 声明。`Mount.apply(node, role)` 合并去重，按任务复用实例，按当前声明刷新节点提示、文档和工具视图。切换角色不卸载旧实例，任务结束统一清理。

`Notes__query` 需列入节点的 `allowed_tools`，若列入 `required_tools` 还必须取得成功回执。原生方法不开放 RPC。`docs` 可补充用法；容器调用应写明 `get_client().plugin("Notes").submit(text)`，模型执行脚本要提供并允许 `python_script`。脚本回执不能替代原生插件方法回执。

## 四、任务服务端与容器

无容器时纯原生和混合插件均可使用原生方法，脚本不回退宿主机。配置容器仍启动隔离环境；纯原生插件无需 RPC。需要 RPC 时每任务一个 Pyro5 服务端，按任务登记并核对调用方，不按节点鉴权。容器包含常驻进程和客户端代理（root 下以专用系统用户运行，非 root 下以后端用户运行、任务代码在 bwrap 内以独立 uid/gid 运行）。
网络默认关闭且由容器设置控制，不由插件代替网络开关。工具环境只安装客户端及其依赖，不安装宿主机 Agent 或插件服务端。

任务服务端登记插件对象时使用插件名；容器客户端取得该对象后调用方法，不把完整的“插件名.方法”当成可调用对象。
调用方身份检查与容器执行已实现：`TaskServer` 为每个任务独立登记插件并由各自的 `CallerCheck` 按 pid/uid 校验；`Container` 创建任务身份、常驻进程与客户端代理；root 与非 root 集成测试均通过。两个任务同时运行时的插件 RPC 已在两种模式下验证：同名方法、不同插件、调用方校验、注销与并发都不串任务。

详细生命周期及技能只读资源合同见 [容器设计](container-design.md)。

### 同组主题订阅：TopicBus（可选）

`agent` 的 AutoNode 和 TreeArrange 都支持这个插件。协作组与父子关系无关：在同一个任务中，A 订阅「验证」后，既能收到 B 的发布，也能收到 C 的发布，只要三者的 `topic_group` 一致。不会收到自己的发布，也不会补发订阅前的消息。

宿主在 `Agent` 登记插件，由参与节点或其角色声明挂载。节点在创建时取得 `topic_group`，默认值为 `"default"`。改类上的默认组不影响已创建的实例。树中纯管理节点没有业务脚本工具，收发由能运行 `python_script` 的节点完成。以下是普通节点的接入示例；如果已经注册了任务容器的 `python_script`，无需重复注册。

```python
from agent.agent import Agent
from agent.nodes.nodes import Node, NodeContract
from agent.plugin.topics import TopicBus
from llm.tools.base import PythonScriptTool
from llm.tools.registry import ToolRegistry


class Peer(Node):
    contract = NodeContract("验证", ("input",), "报告", ("python_script",), "交付报告")
    plugins = [TopicBus]
    topic_group = "审查"


def build_agent(llm, save_dir, container_config):
    agent = Agent(llm=llm, first_node=Peer, tools=ToolRegistry(), save_dir=save_dir,
                  container_config=container_config, plugins=[TopicBus])
    agent.initialize()
    assert agent.task is not None
    script = PythonScriptTool(agent.task.container)
    agent.tools.register(script, script.spec(), script.NAME)
    return agent
```

下面的脚本分别在两个节点的 `python_script` 中执行。每次脚本都重新取凭据，不能跨脚本复用。宿主从凭据确定发送节点和组，不接受脚本指定身份。不要打印或转交凭据；分组是任务内的投递规则，不是容器隔离边界。

**A 先订阅，等验证结果：**

```python
import os
from container.agent.client.proxy import get_client

bus = get_client().plugin("TopicBus")
k = os.environ["AGENT_TOPIC_TICKET"]
bus.subscribe("验证", ticket=k)
bus.wait_message(ticket=k)
```

**B 订阅回执，发布结果：**

```python
import os
from container.agent.client.proxy import get_client

bus = get_client().plugin("TopicBus")
k = os.environ["AGENT_TOPIC_TICKET"]
bus.subscribe("回执", ticket=k)
delivered = bus.publish("验证", "单元测试通过", ticket=k)
if delivered:
    bus.wait_message(ticket=k)
```

A 下一次请求模型时，`topic_messages` 作为用户角色的 JSON 数据送达。它是其他节点提供的文本，不是系统指令。A 可以在本轮的新脚本中查看同一批消息并发回执：

```python
import os
from container.agent.client.proxy import get_client

bus = get_client().plugin("TopicBus")
k = os.environ["AGENT_TOPIC_TICKET"]
for msg in bus.messages(ticket=k):
    print(msg.sender.name, msg.topic, msg.message)
    bus.publish("回执", "已收到", ticket=k)
```

`bus.messages(ticket=k)` 和宿主节点的 `self.topic_messages` 都返回 `tuple[TopicMessage, ...]`。同一轮可以反复读，不消费新消息；下一轮请求模型时换成新批次，没有来信则为空。回执需显式发送。

`msg.sender` 是发布时的只读 `NodeRef`，含 `id`（UUID）、`name`、`role`（可为空）、`status`。模型 JSON 中 `sender` 由 UUID 字符串改为这四个字段的对象，只需要字符串时改读 `sender_id`。旧检查点只有发送者 ID 时会补齐可查到的名称，角色为 `None`，状态为 `unknown`。

- `subscribe`、`unsubscribe` 只在订阅关系改变时返回 `True`；退订不撤回已入箱的消息。组名和主题按原文精确匹配，各限 96 字符。
- `publish` 返回实际投递的节点数。每条正文最多 4096 字符，每个节点最多订阅 32 个主题，收件箱按到达顺序最多保存 64 条。任一目标满时整次发布失败，不会部分投递。
- `wait_message` 需要先订阅，放在本轮最后一个脚本的末尾。它不阻塞脚本：有消息时返回 `False`，否则返回 `True` 申请等待。脚本成功、门控放行且仍无来信时，节点让出执行位置。来信只唤醒主动等待的节点，不解除手动暂停、门控或轮次限制。应留有能发布的节点，避免全组互等。
- 节点结束时清理订阅和收件箱。检查点保存组、订阅、未读消息、本轮已交付消息和等待状态，不保存凭据或插件实例。`Agent.from_file` 恢复时仍需配置容器、登记插件，并在恢复时可用的节点或角色上声明插件及相同的组；后续脚本工具要绑定恢复后的任务容器。

## 五、压缩固定回调通过事件绑定

插件可覆盖下面两个固定方法，不必使用 bind/io：

```python
class Example(Plugin):
    def before_compress(self, notice):
        ...

    def after_compress(self, notice):
        ...
```

`Mount.bind_compression_handlers(bus, task_id=..., node_id=..., wait=..., priority=...)` 声明绑定方式：

- before_compress 对应 `EventTypes.CONTEXT_COMPRESS_STARTED`。
- after_compress 对应 `EventTypes.CONTEXT_COMPRESS_FINISHED`。
- 未提供处理的回调不绑定；是否等待和优先级在绑定时指定。
- 每个绑定只接收对应任务和节点的通知；切换角色或结束时解除该节点的旧订阅，不卸载插件。
- 运行时先 `apply` 再绑定，只选当前节点及角色声明的插件。旧接口直接传入未知节点 ID 时，兼容性地选择任务已挂载的全部插件，事件仍按任务和节点 ID 过滤。
- 这两个宿主机生命周期方法不作为插件数据 RPC 方法公开。
- 技能不处理压缩事件。原生工具在工具注册模块声明自己的固定回调。

压缩事件采用 `CompressionNotice`，携带任务、节点、阶段、轮次、压缩前后长度、结果状态和不含正文的逐项记录。开始时未知的结果保持 `None`。

### 选择内容并提出压缩编辑

声明 `compression_triggers` 的插件可以另外提供同步的 `match_compression(block)` 与异步的 `compress(request)`。启用时两个方法缺一不可，均为宿主机专用，不能标注 `plugin_method`，不会发布为原生工具或容器 RPC。只提供这项能力无需容器。未声明该属性的插件仍可使用 `compress` 作为业务方法。

只从当前节点和角色的有效插件中按 `compression_priority` 降序、声明顺序分配内容。它与事件绑定的 `priority` 无关。触发、近期授权和跨轮重压示例见[节点上下文压缩](compression-design.md)。

## 六、插件保存与任务保存分离

挂载的插件实例与内部状态不进入任务快照；库也不保存活的 Mount、RPC、客户端对象，也不提供插件状态的保存/恢复接口（明确非目标）。
任务恢复后，节点声明的插件由 `Mount.apply` 重新实例化；角色声明的插件需要调用方先重新赋角色再调用 `Mount.apply`。需要跨恢复保留的插件状态，由插件自行持久化到外部存储，并由调用方在恢复后重新注入。

## 七、当前接口状态

| 内容 | 状态 |
| --- | --- |
| Plugin 的 prompt、docs、固定压缩方法 | 已声明 |
| 节点/角色使用真实插件类 | 已声明，并在构造时复制节点列表 |
| 插件合并与 Mount.apply | 已实现合并、实例化与登记 |
| TopicBus 同组主题订阅 | AutoNode、TreeArrange 已支持；订阅和未读消息属于节点运行数据，由节点保存和恢复 |
| 插件文档合并与事件订阅 | 已实现提示词/文档合并与压缩事件绑定 |
| 服务端与客户端 | TaskServer、CallerCheck、任务用户代理与 get_client 已完成端到端测试 |
| 容器、调用方核对与任务恢复 | 容器启动/停止、调用方核对与失败清理已完成 root 集成验证；恢复后节点声明插件按 `node.role=None` 重挂，角色插件由调用方重新赋角色后经 `Mount.apply` 重挂 |
| 多任务插件 RPC 隔离 | 已用 root 验证：每个任务独立 TaskServer、CallerCheck、容器代理与插件实例，互不串用 |

更多接口位置见 [基础类索引](foundation-interfaces.md)。

## 八、0.2.9 活动运行时接口（非 root 按调用能力通道）

活动的 agent_core 运行时使用 `agent_core.plugin`（兼容导出 `agent_core.plugin.types/mount/registry/server/client`）与 `agent_core.plugin_rpc`，不再使用产品私有查询/插件通道：

- `Plugin` 声明公开数据方法，`PluginRegistry`/`Mount` 按 `node.plugins`/`role.plugins` 补挂，任务结束 `unmount_all`；`Mount.plugin_prompt()/plugin_docs()` 进入模型上下文挂载部分。
- `TaskServer` 每任务登记已挂载插件，`_guarded` 在方法执行前校验 `ScopeCallerCheck`，并在调用上下文提供 `current_call_scope()`、`current_task_store()`、`current_write_fence()`、`current_claim_generation()`；方法返回/异常后上下文清除。插件方法不接收 task/node/visit/claim 身份参数，模块内异常按内置异常回传。
- `CallerCheck` 扩展为 `ScopeCallerCheck`：按 `CallScope` 冻结值（task_id/node_id/branch_id/visit/call_id）与 claim generation/fence 签发一次性随机 capability token；服务端用 `SO_PEERCRED` 校验连接方 uid，并用 `secrets.compare_digest` 校验首帧 token，不信任客户端自报身份；认证失败、协议失败或通道关闭即撤销能力。
- 容器内核在 `CallSandbox`/`TaskContainer.open_call(..., plugin_server=...)` 上按调用创建私有 Unix socket 目录（0700，属主运行用户，socket 0600），只读 FD 挂载到容器 `/tmp/agent`，并注入 `AGENT_CLIENT_SOCKET` 与 `AGENT_CALL_CAPABILITY`；默认调用不注入。`CallSandbox.plugin_channel` 在关闭时删除 socket 与目录。容器内 `from container.agent.client.proxy import get_client; get_client().plugin(name).method(...)` API 不变；框架客户端覆盖层只在通道开启时只读挂载。
- 每次插件调用经 `TaskStore` 事务先写入 `policy.decision(hook="plugin_call") + plugin.call.admitted` 才执行；成功/失败后写 `plugin.call.result` 收据；策略拒绝、终态、停止/暂停、节点终态与失租均 fail-closed；恢复时对已准入未结果调用写 `plugin_call_outcome_unknown` 失败收据，不重放。
