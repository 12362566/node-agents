# 节点与挂载插件的自定义状态

组件只保存自己声明的字段。没有声明状态接口的组件不需要改动。下面的插件只恢复计数，不恢复本地缓存：

```python
from dataclasses import dataclass
from agent_core import Plugin


@dataclass
class CounterState:
    count: int


class Counter(Plugin):
    state_type = CounterState
    state_restore_policy = "raise"

    def __init__(self):
        self.count = 0
        self.cache = {}

    def export_state(self) -> CounterState:
        return CounterState(self.count)

    def restore_state(self, state: CounterState) -> None:
        self.count = state.count

    def step(self):
        self.count += 1
        return self.count
```

用 `server.register(Counter(), "counter")` 登记，按原方式通过带任务栅栏的 RPC 调用 `step`。状态声明和两个同步方法不是 RPC 方法。确定性节点和模型会话也可以直接在各自的类中声明同样的 `state_type`、`export_state` 和 `restore_state`，不需要继承 `Plugin`。

## 何时生效

- 有状态组件需要任务存储和有效的租约栅栏。第三方存储须有可写的实例字典（`__dict__`）以缓存活实例，只有槽位且无实例字典的存储不能接入。未声明状态的组件不受此限制。
- 挂载插件按任务和登记名区分，有状态插件首次调用时绑定当前租约和登记名。同名新实例成功接替后，旧对象不能再挂回执行。跨任务、换租约或换名复用同一对象会在业务执行前抛出 `ComponentStateError`，请创建新实例。不同任务的同名插件状态互不影响；同一任务换租约后，新实例从最近成功快照恢复。确定性节点和普通、义务模型会话按任务和 `node_id` 区分，不按类型或访问次数区分。`DeterministicPluginRunner` 在跳过已完成访问后才接入状态；`ArrangementLoop` 在调用工厂返回的会话的 `run` 前接入。直接调用组件的业务方法不经过这些入口。
- 首次执行前，框架读取匹配的已保存记录；无记录使用初值，不告警。同一活实例在同一键下继续执行，不重复套用旧快照。更换实例时优先使用内存中的最新状态。复用节点实例切键时，框架先冻结前一键的字段，再恢复目标键的字段或首次使用前的初值。节点和挂载插件实例（包括不继承 `Plugin` 的对象）都须支持弱引用（使用 `@dataclass(slots=True)` 时可加 `weakref_slot=True`）。
- 恢复只覆盖已声明并由回调写入的字段。重建实例时，示例中的 `cache` 保留构造初值；复用同一对象时框架不会清理未声明属性。需要隔离的可变数据应显式声明，或为各节点使用独立实例。
- 调用 `await runtime.save_snapshot()` 或由驱动保存时，框架合并活实例、暂存字段和未重新装配的旧记录。切键本身不写盘。释放租约后不再保留该租约的活绑定；**重建后自定义字段只恢复到最近成功提交的快照**。编排进度仍由事件重建，快照之后的业务事件不会推算这些字段，也不会因保存失败而回滚。
- 保存活状态前和每次异步写入内容后都会核验租约，提交仍受事务栅栏保护。若两次读取之间新增事件，快照器拒绝将旧编排状态与新序号一起提交，请重新读取并保存。同一 `TransactionalTaskStore` 领取更高代次后清理该任务旧代次的缓存。
- 不要在恢复或执行期间切换同一节点实例。并发切换、执行中保存或保存期间开始有状态调用会被拒绝；请在调用结束后保存。

## 类型和错误

状态使用标准库 dataclass。字段支持 `str`、`bool`、`int`、有限 `float`、可空类型、带类型的列表、字符串键字典及嵌套数据类。旧记录缺少新增字段时可以使用声明的默认值。不要导出循环引用、连接或客户端。框架在保存时也会试构造 dataclass 以验证可恢复性，构造函数和 `__post_init__` 不应有副作用。导出和恢复方法也不应执行外部写入或重放业务。两者必须同步完成，不可使用生成器、异步生成器或返回可等待对象；`restore_state` 在正常恢复和重置时都必须返回 `None`。

默认策略 `"raise"` 在恢复失败时停止该组件的业务。允许丢弃旧状态时，可设置 `state_restore_policy = "reset"`：单项内容损坏、类型不兼容或恢复回调失败时发出 `RuntimeWarning` 并使用初值。回调部分写入后若无法还原初值，仍会报错，请更换实例。策略不跳过声明、任务栅栏、快照指纹或编排一致性校验。保存失败不会替换旧恢复点。
