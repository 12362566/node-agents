# 配置的设计

本文说明配置的数据与加载合同。`Config.load()` 已实现独立加载与校验，不创建模型客户端或容器。

## 一、配置的职责

配置是库运行时需要的一些参数，例如用哪个模型、访问模型的密钥、工具环境放在哪里。

## 二、配置的来源

按配置项分别取值，优先级编号越小越优先。即：**代码显式参数或注入的客户端 > 环境变量 > TOML > 默认值**。

| 优先级 | 来源 | 说明 |
| --- | --- | --- |
| 1 | 显式参数或注入的客户端 | 使用者在代码中明确提供的值 |
| 2 | 环境变量 | 启动程序时设置的环境变量 |
| 3 | 配置文件 | 一个 TOML 格式的文件 |

只取第一个已设置的值。没有提供的项继续向下查找，三个来源都没设置时才使用默认值。构造函数的隐式默认值不算显式参数。

例如，代码注入的客户端指定模型 A、环境变量指定 B、TOML 指定 C 时，使用 A。若环境变量指定超时 30 秒，代码未传 `timeout`，则用 30 秒；显式传入 `timeout=60` 时，即使 60 也是默认值，仍用 60 秒。

## 三、配置文件

已经确定：配置文件用 TOML 格式。

```toml
[llm]
name = "deepseek-chat"
base_url = "https://api.example.com/v1"
api_key = "sk-..."
max_concurrent = 2

[arrange]
max_concurrent = 4

[container]
rootfs_archive = "/opt/toolbox/rootfs.tar.gz"
network = false

[compression]
trigger = "80%"
```

`compression.trigger` 只设置一次。上例按容量的 80% 触发；要改为固定数量，将同一行替换成 `trigger = 60000`，不要同时填写两行。

Python 自带读取 TOML 的功能，不需要额外的依赖。

通过 `Config.load(path=...)` 指定文件位置。未传入时不查找文件；显式指定的文件不存在时直接报错。

## 四、环境变量

环境变量的名称由配置项的名称转换而来，规则是：把配置项的路径用下划线连接，并改成大写，
前面加上前缀 `AGENT_`。

| 配置项 | 对应的环境变量 |
| --- | --- |
| `llm.name` | `AGENT_LLM_NAME` |
| `llm.api_key` | `AGENT_LLM_API_KEY` |
| `llm.parallel_tool_calls` | `AGENT_LLM_PARALLEL_TOOL_CALLS` |
| `llm.max_concurrent` | `AGENT_LLM_MAX_CONCURRENT` |
| `arrange.max_concurrent` | `AGENT_ARRANGE_MAX_CONCURRENT` |
| `container.network` | `AGENT_CONTAINER_NETWORK` |
| `compression.trigger` | `AGENT_COMPRESSION_TRIGGER` |

前缀用 `AGENT_`，是为了和旧代码区分。旧代码的环境变量用 `PENTEST_` 前缀。
布尔环境变量接受 `true`/`false` 或 `1`/`0`，其他已定义的配置项按对应类型读取。不读取旧的 `PENTEST_` 变量。

## 五、配置项

| 配置项 | 含义 |
| --- | --- |
| `llm.name` | 模型的名称，加载时必填 |
| `llm.base_url` | 模型服务的地址，加载时必填 |
| `llm.api_key` | 访问模型服务用的密钥；本地免认证服务可留空 |
| `llm.timeout` | 单次请求模型最长等待的时间 |
| `llm.max_concurrent` | 同一客户端同时执行的模型请求数上限，正整数，默认 2。工具执行不占这个额度 |
| `llm.max_tokens` | 此处表示上下文容量，不是输出 token 上限；未知时为 None，需在压缩前配置 |
| `llm.parallel_tool_calls` | 是否让模型一轮内发出多条工具调用。默认 None 表示不向模型服务下发这个字段，交给服务端默认；`true`/`false` 时带工具的请求会显式下发，见[模型客户端设计](llm-design.md) |
| `container.rootfs_archive` | 工具环境压缩包的路径 |
| `container.network` | 容器是否允许访问网络 |
| `container.max_processes` | 容器内最多能同时运行的进程数 |
| `container.require_system_user` | 为 `true` 时只允许 root 的系统用户模式；非 root 进程创建容器即拒绝（默认 `false`，按进程权限自动选择） |
| `compression.trigger` | 完整请求的压缩触发点。百分数字符串（默认 `"80%"`）或正整数 token 数（如 `60000`），二选一，见[压缩设计](compression-design.md) |
| `compression.count_mode` | estimate 或 exact，分词器由调用方提供 |
| `arrange.max_concurrent` | 同时运行的节点数量上限，默认 4，独立于模型请求数 |

要用环境变量或 TOML 调整并发，请把 `Config.load(...)` 的返回值传给 `Agent(config=..., ...)`。多个任务复用同一客户端时，必须设置相同的 `llm.max_concurrent`。

## 六、密钥

已经确定：密钥可以放在三个来源的任何一个里。

密钥属于配置项 `llm.api_key`，和其他配置项的读取方式相同。

三种来源均可提供密钥，不对调用方限制来源。`LLMConfig` 和 `Model` 的 `repr` 不回显密钥；调用方仍可显式读取密钥属性。

## 七、读取的过程

1. 使用者传入配置文件的位置时，读取配置文件。
2. 读取相关的环境变量。
3. 逐项按第二节的优先级选择显式值。读取顺序不影响优先级，同一项不合并多个来源的值。
4. 检查必需的配置项是否都有值。缺少时报错，并说明缺少哪一项。

上述行为只通过显式 `Config.load()`/`validate()` 发生；`Config()` 本身不读取任何外部内容。容器设置复用现有 `ContainerConfig`，网络默认关闭且仅由容器控制。

`parameters` 使用与 TOML 相同的嵌套结构，例如 `Config.load(path="settings.toml", parameters={"llm": {"timeout": 60}})`。
`environ={}` 表示不使用进程环境。显式提供的值按字段覆盖其他来源；`None` 仅用于允许为空的字段（如 `llm.max_tokens`）。
TOML 和 `parameters` 中未声明的字段会报错，包括旧的 `trigger_ratio` 与 `trigger_tokens`。
`[container]` 只接受第五节列出的字段；任务 uid/gid 不从外部配置加载。`require_system_user` 对应环境变量 `AGENT_CONTAINER_REQUIRE_SYSTEM_USER`。

## 八、组成

| 文件 | 内容 |
| --- | --- |
| `config.py` | `Config`：保存配置项的值，并负责从三个来源读取 |

## 九、目前的状态

配置数据与加载层已实现；调用方显式 Config.load() 后把 Config 传入 Agent，Agent 不隐式读取文件或环境。

| 内容 | 状态 |
| --- | --- |
| `LLMConfig`、`CompressionConfig`、`ArrangeConfig` | 已定义数据结构；压缩使用单一 `trigger` 字段 |
| `Config` | 已按第二节实现显式参数、环境变量、TOML 与默认值的逐项合并与校验 |
| 容器配置 | 复用 `ContainerConfig`，网络默认关闭，不由插件决定 |
| 构造与读取 | 构造不读文件或环境；只有显式调用 `Config.load()` 才读取 |
| 客户端注入 | `Config.load()` 接收调用方显式提供的配置值，不从客户端实例提取默认值，也不改动客户端 |
