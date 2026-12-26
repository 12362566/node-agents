# 证据与审查扩展库的设计

本文说明核心之外的扩展库 `ext/agent_ext`。它只处理已经提供的数据：证据记录的元数据、
人工审查记录、审查角色，以及只返回结论的数据门控。它不产生节点、不调用模型、不访问网络或文件，
不驱动执行。

相关设计：[基础接口索引](foundation-interfaces.md)、[角色](role-design.md)、[门控](gate-design.md)、
[插件挂载](plugin-mount.md)。

## 一、范围与边界

包含：

- 证据记录与来源的构造校验、离线检查和摘要核对。
- 人工审查记录与跨记录检查。
- 两个审查角色，只有提示词，不挂插件。
- 四个数据门控，只读 `GateSource.payload`，只返回 `GateNotice`。

不含：

- 阶段节点：不把旧版阶段做成可运行节点，也不提供任何节点类、编排或执行入口。
- 执行角色：不提供执行、采集或目标交互的角色、工具与技能。
- 自动判定：不迁移旧版的 OWASP 分类、影响判定或模型审查队列。
- 运行控制：不发布事件、不订阅事件、不产生 Verdict，因此不能覆盖硬性门控。
- 持久化：不写文件、不建库，也不保存台账。

扩展的结论只是数据。是否暂停、终止或继续由核心与调用方决定；硬性门控仍由核心负责。

## 二、依赖方向

| 方向 | 内容 |
| --- | --- |
| 扩展到核心 | `agent.role.base`、`agent.arrange.gates`、`agent.arrange.gate_conditions`、`events` |
| 核心到扩展 | 无；`new/**/*.py` 不出现 `agent_ext` |
| 扩展禁用的执行模块 | `agent.nodes`、`agent.arrange.base`、`agent.arrange.auto_node`、`agent.agent`、`container`、`task_mgr`、`llm`、`pentest_agent` |
| 扩展禁用的系统能力 | `subprocess`、`socket`、`httpx`、`requests`、`importlib`、`shutil`、`multiprocessing`、`ctypes` |

边界由 [边界测试](../../ext/tests/test_blackbox_extension_boundary.py) 的 AST 检查固定。

## 三、证据契约

[证据类型](../../ext/agent_ext/evidence/types.py) 只检查字段的类型与格式，不做业务判定。

| 类型 | 字段 |
| --- | --- |
| `Provenance` | `kind`、`locator`（1 到 512 字符）、`captured_at`（必须带时区）、`observer`（1 到 128 字符） |
| `EvidenceRecord` | `evidence_id`、`task_id`、`title`（1 到 200 字符）、`summary`（0 到 2000 字符）、`provenance`、`sensitivity`、`stage_label`（0 到 64 字符）、`contains_personal_data`、`content_digest` |

`stage_label` 只是人工标注，用于归档排序，不参与节点或执行选择。`content_digest` 是 64 位小写十六进制，
由 `compute_digest(bytes)` 按 SHA-256 计算；`digest_matches(record, bytes)` 在记录没有摘要或字节不匹配时返回 `False`。

[离线检查](../../ext/agent_ext/evidence/validate.py) 的 `validate_evidence(record)` 按固定顺序返回问题：

| 代码 | 含义 |
| --- | --- |
| `summary_empty` | 摘要为空。 |
| `personal_data_unmarked` | 含个人数据，但敏感级别不是 `restricted`。 |
| `digest_required` | 来源是提供的文件或导入记录，却没有登记内容摘要。 |

构造错误只报告字段键，不打印字段值。证据记录不可变，检查函数不修改、不保存记录。

## 四、审查契约

[审查类型](../../ext/agent_ext/review/types.py) 只描述人工或规则检查的结论：

| 类型 | 字段 |
| --- | --- |
| `ReviewRecord` | `review_id`、`evidence_id`、`reviewer`（1 到 128 字符）、`reviewer_kind`、`decision`、`decided_at`（必须带时区）、`rationale`（0 到 2000 字符）、`finding_refs` |
| `decision` 取值 | `accepted`、`changes_requested`、`rejected` |
| `reviewer_kind` 取值 | `human`、`rule_check` |

[审查台账](../../ext/agent_ext/review/ledger.py) 的规则：

- `validate_review` 报告 `rationale_missing` 与 `finding_refs_missing`；`accepted` 不要求问题依据。
- `latest` 只在最新时间唯一时返回记录；同一时间并列或没有记录时返回 `None`。
- `issues` 只报告跨记录问题：`review_missing`、`review_before_capture`、`latest_ambiguous`。

[审查角色](../../ext/agent_ext/review/roles.py) 是 `reviewer` 与 `data_quality_reviewer`，只声明提示词；
两者都不挂插件、不声明技能，不产生工具能力。

## 五、事件与门控

扩展自己声明两个事件并在调用方登记：[扩展事件](../../ext/agent_ext/events.py)。

| 事件 | 必需字段 |
| --- | --- |
| `evidence.recorded` | `task_id`、`evidence_id`、`record`、`digest_status` |
| `evidence.reviewed` | `task_id`、`evidence_id`、`review` |

[数据门控](../../ext/agent_ext/gates/data_gates.py) 有四个条件：

| 条件 | 触发条件 |
| --- | --- |
| `ProvenanceMissing` | 记录或来源映射缺少定位、时间或记录人。 |
| `PersonalDataUnmarked` | 含个人数据但没有标为 `restricted`。 |
| `DigestMismatch` | `digest_status` 为 `mismatch`。 |
| `ReviewFindingsMissing` | 需要修改或拒绝的结论没有问题依据。 |

[求值](../../ext/agent_ext/gates/evaluate.py) 的 `evaluate(registry, source)` 只做匹配、判断和组装，
返回 `GateNotice` 元组；它不发布事件、不返回 Verdict、不暂停或终止任何东西。
门控无法覆盖硬性门控，因为硬性门控由核心在不经过扩展的情况下执行。

## 六、接入方式

扩展不在导入时登记任何东西，也不扫描目录。调用方显式登记：

```python
from events import EventContracts
from agent.role.registry import RoleRegistry
from agent.arrange.gate_conditions import GateRegistry
from agent.plugin.registry import PluginRegistry
from agent_ext.registration import register_contracts, register_gates, register_roles

contracts = EventContracts()
register_contracts(contracts)

plugins = PluginRegistry()
roles = RoleRegistry(plugins.is_registered)
register_roles(roles)

gates = GateRegistry()
register_gates(gates)
```

重复登记沿用核心的报错，不做静默去重。`RoleLoader` 与 `GateLoader` 已实现，扩展仍使用显式注册，不依赖目录扫描。

## 七、文件表

| 文件 | 内容 |
| --- | --- |
| [ext/agent_ext/events.py](../../ext/agent_ext/events.py) | 扩展事件类型与契约登记 |
| [ext/agent_ext/evidence/types.py](../../ext/agent_ext/evidence/types.py) | 来源、证据记录与问题类型 |
| [ext/agent_ext/evidence/validate.py](../../ext/agent_ext/evidence/validate.py) | 离线检查与摘要核对 |
| [ext/agent_ext/review/types.py](../../ext/agent_ext/review/types.py) | 审查记录与问题类型 |
| [ext/agent_ext/review/ledger.py](../../ext/agent_ext/review/ledger.py) | 审查台账与跨记录检查 |
| [ext/agent_ext/review/roles.py](../../ext/agent_ext/review/roles.py) | 两个只有提示词的审查角色 |
| [ext/agent_ext/gates/data_gates.py](../../ext/agent_ext/gates/data_gates.py) | 四个数据门控条件 |
| [ext/agent_ext/gates/evaluate.py](../../ext/agent_ext/gates/evaluate.py) | 只返回 GateNotice 的求值 |
| [ext/agent_ext/registration.py](../../ext/agent_ext/registration.py) | 显式注册入口 |
| [ext/tests](../../ext/tests) | 离线测试，包含反向依赖与导入白名单检查 |

## 八、状态表

| 内容 | 状态 |
| --- | --- |
| 证据记录、来源校验、摘要核对 | 已实现，可离线使用 |
| 审查记录、台账、两个审查角色 | 已实现，可离线使用 |
| 扩展事件契约与显式注册 | 已实现 |
| 四个数据门控与 `evaluate` | 已实现；只返回结论，未接入事件派发 |
| 阶段节点、执行角色、自动判定 | 不在本扩展范围，未实现 |
| `GateManager`、`RoleLoader`、`GateLoader` | 已实现；扩展门控仍不自动派发 |

本扩展只提供离线的数据与审查辅助，不驱动执行；旧 src/ 保持原位置，new/ 的通用运行时按各自设计实现。

## 九、验证命令

```bash
PYTHONPATH=new:ext PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -m pytest -q -p no:cacheprovider new/tests ext/tests
PATH="$PWD/.venv/bin:$PATH" .venv/bin/pyright new/agent/role new/agent/arrange/gate_conditions.py new/tests
PATH="$PWD/.venv/bin:$PATH" .venv/bin/pyright --project ext/pyrightconfig.json
```

离线检查验证数据行为与接口边界，不验证网络、容器、持久化或模型集成。
