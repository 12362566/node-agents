"""组件快照只保存显式声明的数据，生命周期方法不参与 RPC。"""
import asyncio
import gc
import warnings
import weakref
from dataclasses import dataclass, field, replace
from pathlib import Path

import pytest

from agent_core import (
    ArrangementState, ComponentStateError, EventDraft, FileTaskStoreBackend, Plugin, ScopeCallerCheck, Snapshotter,
    SnapshotValidationError, StaleClaimError, StaticNodeCatalog, TaskDriver, TaskServer, TransactionalTaskStore,
    WriteFence, content_ref_to_dict, make_snapshot,
    ArrangementLoop, Decision, DeterministicPluginRunner, HostNodeCatalog, NodeContract, NodeOutcome,
    NodeRef, NodeTypeRegistration, ObligationRequest, PluginNodeContract, PluginNodeOutcome, PolicyResult,
    StaticHostPlugin, TaskRuntime, TreeArrange,
)
from agent_core.container import CallScope, DirectoryWorkspaceHandle, NetworkPolicy, ResourceLimits


@dataclass
class CounterState:
    count: int


class Counter(Plugin):
    state_type = CounterState

    def __init__(self):
        self.count = 0
        self.local = 0

    def export_state(self):
        return CounterState(self.count)

    def restore_state(self, state):
        assert isinstance(state, CounterState)
        self.count = state.count

    def step(self):
        previous = [self.count, self.local]
        self.count += 1
        self.local += 1
        return previous


async def _open(root: Path, *, create=False, backend=None, task_id="task"):
    store = TransactionalTaskStore(backend or FileTaskStoreBackend(root))
    if create:
        ref = await store.put_content(b"input", encoding="utf-8", media_type="text/plain")
        await store.create_task(task_id, input_ref=ref, events=[EventDraft(
            event_id=f"ev:{task_id}:created", type="task.created", actor={"kind": "operator", "id": "test"},
            payload={"task_id": task_id, "input_ref": content_ref_to_dict(ref), "input_digest": ref.digest,
                     "initial_stage": "recon", "target_urls": [], "contract_manifest": {},
                     "plugin_refs": [], "host_plugin_version": "1"},
        )])
        (root / "ws").mkdir(exist_ok=True)
    lease = await store.acquire_claim(task_id, "runner", ttl_seconds=60)
    fence = WriteFence(kind="claim", task_id=task_id, generation=lease.generation, claim_token=lease.token)
    scope = CallScope(task_id=task_id, call_id="call", node_id="node", branch_id="branch", visit=1,
                      workspace=DirectoryWorkspaceHandle(root, "ws", handle_id="ws"), readonly_layers=(),
                      network=NetworkPolicy.NONE, limits=ResourceLimits(), env_allowlist=())
    return store, lease, TaskServer(task_id, store=store), ScopeCallerCheck(scope, fence=fence)


async def test_plugin_roundtrip(tmp_path):
    """未保存的第三次调用不改变恢复点，未导出字段不恢复。"""
    store, lease, server, checker = await _open(tmp_path, create=True)
    server.register(Counter(), "counter")
    assert await server.invoke("counter", "step", checker=checker) == [0, 0]
    assert await server.invoke("counter", "step", checker=checker) == [1, 1]
    await Snapshotter(store, "task").save(checker.fence)
    assert await server.invoke("counter", "step", checker=checker) == [2, 2]
    await store.release_claim(lease)
    store, _, server, checker = await _open(tmp_path)
    ArrangementState.from_view(await store.load("task"))
    server.register(Counter(), "counter")
    assert await server.invoke("counter", "step", checker=checker) == [2, 0]
    assert await server.invoke("counter", "step", checker=checker) == [3, 1]


async def test_lifecycle_private(tmp_path):
    """生命周期不是插件方法，显式指定方法名也不能调用。"""
    _, _, server, checker = await _open(tmp_path, create=True)
    server.register(Counter())
    for name in ("export_state", "restore_state", "state_type"):
        assert name not in Counter.__agent_core_plugin_methods__
        with pytest.raises(AttributeError):
            await server.invoke("Counter", name, checker=checker)


async def test_bad_field(tmp_path):
    """错误指出字段，不泄漏原文。"""
    store, _, server, checker = await _open(tmp_path, create=True)
    plugin = Counter()
    server.register(plugin)
    await server.invoke("Counter", "step", checker=checker)
    plugin.count = "私密原文"
    with pytest.raises(SnapshotValidationError, match="Counter.*count") as error:
        await Snapshotter(store, "task").save(checker.fence)
    assert "私密原文" not in str(error.value)


@dataclass
class GroupState:
    groups: dict[str, list[CounterState | None]]
    enabled: bool = True
    weight: float = 1.5


class Group(Counter):
    state_type = GroupState

    def export_state(self):
        return GroupState({"分组": [CounterState(self.count), None]})

    def restore_state(self, state):
        assert isinstance(state, GroupState) and state.enabled and state.weight == 1.5
        item, empty = state.groups["分组"]
        assert empty is None and isinstance(item, CounterState)
        self.count = item.count


async def test_keep_unloaded(tmp_path):
    """同类型按登记名区分，二次快照保留尚未挂载的嵌套状态。"""
    store, lease, server, checker = await _open(tmp_path, create=True)
    for name in ("second", "first"):
        server.register(Group(), name)
        await server.invoke(name, "step", checker=checker)
    await Snapshotter(store, "task").save(checker.fence)
    await store.release_claim(lease)
    store, lease, server, checker = await _open(tmp_path)
    server.register(Group(), "first")
    assert await server.invoke("first", "step", checker=checker) == [1, 0]
    await Snapshotter(store, "task").save(checker.fence)
    await store.release_claim(lease)
    store, _, server, checker = await _open(tmp_path)
    for name, count in (("first", 2), ("second", 1)):
        server.register(Group(), name)
        assert await server.invoke(name, "step", checker=checker) == [count, 0]


async def test_empty_container_does_not_hide_invalid_type(tmp_path):
    """空列表不能让运行对象类型成为合法声明。"""
    @dataclass
    class InvalidState:
        handles: list[object]

    class Invalid(Counter):
        state_type = InvalidState

        def export_state(self):
            return InvalidState([])

    store, _, server, checker = await _open(tmp_path, create=True)
    server.register(Invalid())
    with pytest.raises(SnapshotValidationError, match="Invalid.*handles"):
        await server.invoke("Invalid", "step", checker=checker)
        await Snapshotter(store, "task").save(checker.fence)


def test_duplicate_registration():
    """仅有状态插件禁止同对象双名。"""
    server = TaskServer("task")
    plain = Plugin()
    server.register(plain, "plain_a")
    server.register(plain, "plain_b")
    counter = Counter()
    server.register(counter, "a")
    with pytest.raises(ValueError):
        server.register(counter, "b")
    server.register(Counter(), "b")


async def _restart(root, plugin):
    store, lease, server, checker = await _open(root, create=True)
    server.register(plugin, "counter")
    await server.invoke("counter", "step", checker=checker)
    await Snapshotter(store, "task").save(checker.fence)
    await store.release_claim(lease)
    return await _open(root)


async def test_non_init_roundtrip(tmp_path):
    """非构造字段按快照值还原。"""
    @dataclass
    class DeferredState:
        count: int = field(init=False, default=0)

    class Deferred(Counter):
        state_type = DeferredState

        def export_state(self):
            state = DeferredState()
            state.count = self.count
            return state

        def restore_state(self, state):
            self.count = state.count

    _, _, server, checker = await _restart(tmp_path, Deferred())
    server.register(Deferred(), "counter")
    assert await server.invoke("counter", "step", checker=checker) == [1, 0]


@pytest.mark.parametrize("init", [True, False])
async def test_incompatible_constructor(tmp_path, init):
    """不可还原的状态在提交前被拒绝。"""
    @dataclass
    class CustomState:
        count: int = field(init=init)

        def __init__(self, number):
            self.count = number

    class Custom(Counter):
        state_type = CustomState

        def export_state(self):
            return CustomState(self.count)

    store, _, server, checker = await _open(tmp_path, create=True)
    server.register(Custom())
    await server.invoke("Custom", "step", checker=checker)
    with pytest.raises(ComponentStateError, match="Custom.*count"):
        await Snapshotter(store, "task").save(checker.fence)
    assert (await store.load("task")).snapshot is None


async def test_invalid_new_default(tmp_path):
    """旧档新增字段默认值也须符合类型。"""
    @dataclass
    class BadDefault(CounterState):
        extra: int = False

    class Updated(Counter):
        state_type = BadDefault

    _, _, server, checker = await _restart(tmp_path, Counter())
    server.register(Updated(), "counter")
    with pytest.raises(ComponentStateError, match="counter.*extra"):
        await server.invoke("counter", "step", checker=checker)


@pytest.mark.parametrize("phase", ["导出", "恢复"])
async def test_callback_error_private(tmp_path, phase):
    """主动抛框架异常也不能将状态值暴露给调用者和收据。"""
    class Broken(Counter):
        def export_state(self):
            raise ComponentStateError("私有状态值")

        def restore_state(self, state):
            raise ComponentStateError("私有状态值")

    if phase == "恢复":
        store, _, server, checker = await _restart(tmp_path, Counter())
    else:
        store, _, server, checker = await _open(tmp_path, create=True)
    server.register(Broken(), "counter")
    if phase == "导出":
        await server.invoke("counter", "step", checker=checker)
    with pytest.raises(ComponentStateError) as error:
        if phase == "导出":
            await Snapshotter(store, "task").save(checker.fence)
        else:
            await server.invoke("counter", "step", checker=checker)
    assert "私有状态值" not in str(error.value)
    assert "counter" in str(error.value)
    assert "私有状态值" not in str((await store.load("task")).history)


async def test_reregister_after_unmount(tmp_path):
    """卸载后，先前登记名的待保存状态也不能被同对象的新名字篡改。"""
    _, _, server, checker = await _open(tmp_path, create=True)
    plugin = Counter()
    server.register(plugin, "a")
    await server.invoke("a", "step", checker=checker)
    server.unregister("a")
    server.register(plugin, "b")
    with pytest.raises(ComponentStateError):
        await server.invoke("b", "step", checker=checker)
    assert plugin.count == 1


@pytest.mark.parametrize("fault", ["嵌套错型", "循环"])
async def test_typed_fields(tmp_path, fault):
    class Invalid(Group):
        def export_state(self):
            items = [CounterState("私有值")]
            if fault == "循环":
                items[0] = items
            return GroupState({"私有键": items})

    store, _, server, checker = await _open(tmp_path, create=True)
    server.register(Invalid())
    await server.invoke("Invalid", "step", checker=checker)
    with pytest.raises(ComponentStateError, match="Invalid.*groups") as err:
        await Snapshotter(store, "task").save(checker.fence)
    assert "私有" not in str(err.value)


@dataclass
class Required(CounterState):
    extra: int


@dataclass
class Extended(CounterState):
    extra: int = 17


async def test_restore_policy(tmp_path):
    """同一个快照：缺字段默认拒绝、显式重置、兼容默认值、未知字段拒绝。"""
    store, lease, server, checker = await _open(tmp_path, create=True)
    for name in ("strict", "reset", "default", "unknown"):
        server.register(Counter(), name)
        await server.invoke(name, "step", checker=checker)
    await Snapshotter(store, "task").save(checker.fence)
    await store.release_claim(lease)
    _, _, server, checker = await _open(tmp_path)

    class Updated(Counter):
        state_type = Required

    class Compatible(Counter):
        state_type = Extended

        def restore_state(self, state):
            self.count = state.count + state.extra

    @dataclass
    class Empty:
        pass

    class Removed(Counter):
        state_type = Empty

        def restore_state(self, state):
            self.count = 0

    strict, reset, unknown = Updated(), Updated(), Removed()
    reset.state_restore_policy = "reset"
    for name, plugin in (("strict", strict), ("reset", reset), ("unknown", unknown), ("default", Compatible())):
        server.register(plugin, name)
    for name in ("strict", "unknown"):
        with pytest.raises(ComponentStateError, match=name):
            await server.invoke(name, "step", checker=checker)
    assert strict.local == unknown.local == 0
    with pytest.warns(RuntimeWarning, match="reset"):
        assert await server.invoke("reset", "step", checker=checker) == [0, 0]
    assert await server.invoke("default", "step", checker=checker) == [18, 0]


@pytest.mark.parametrize("rollback", ["成功", "报错", "无效"])
async def test_partial_restore(tmp_path, rollback):
    class Partial(Counter):
        state_restore_policy = "reset"

        def restore_state(self, state):
            if state.count == 1:
                self.count = 99
                raise ValueError("私有值")
            if rollback == "报错":
                raise ValueError("私有值")
            if rollback == "成功":
                self.count = state.count

    store, _, server, checker = await _restart(tmp_path, Counter())
    plugin = Partial()
    plugin.count = 7
    server.register(plugin, "counter")
    if rollback == "成功":
        with pytest.warns(RuntimeWarning, match="counter") as warnings:
            assert await server.invoke("counter", "step", checker=checker) == [7, 0]
        assert "私有值" not in str(warnings[0].message)
    else:
        for _ in range(2):
            with pytest.raises(ComponentStateError) as err:
                await server.invoke("counter", "step", checker=checker)
            assert "私有值" not in str(err.value)
        assert plugin.local == 0
    assert "私有值" not in str((await store.load("task")).history)


async def test_raise_then_reset_rejects_tainted_instance(tmp_path):
    """默认恢复部分失败后，切换策略不能把残留值当成初值。"""
    class Partial(Counter):
        def restore_state(self, state):
            if state.count == 1:
                self.count = 99
                raise ValueError("私有值")
            self.count = state.count

    _, _, server, checker = await _restart(tmp_path, Counter())
    plugin = Partial()
    plugin.count = 7
    server.register(plugin, "counter")
    with pytest.raises(ComponentStateError):
        await server.invoke("counter", "step", checker=checker)
    plugin.state_restore_policy = "reset"
    with pytest.raises(ComponentStateError):
        await server.invoke("counter", "step", checker=checker)
    assert plugin.local == 0
    server.unregister("counter")
    server.register(Counter(), "counter")
    assert await server.invoke("counter", "step", checker=checker) == [1, 0]


async def test_old_snapshot_and_invalid_policy(tmp_path):
    store, lease, _, checker = await _open(tmp_path, create=True)
    old = await Snapshotter(store, "task").save(checker.fence)
    assert "component_states" not in old.state
    await store.release_claim(lease)
    _, _, server, checker = await _open(tmp_path)
    for policy in ("reset", "非法策略"):
        plugin = Counter()
        plugin.state_restore_policy = policy
        server.register(plugin, policy)
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        assert await server.invoke("reset", "step", checker=checker) == [0, 0]
    with pytest.raises(ComponentStateError):
        await server.invoke("非法策略", "step", checker=checker)


@pytest.mark.parametrize("fault", ["指纹", "索引", "编排", "内容"])
async def test_snapshot_validation(tmp_path, fault):
    """通过后端事务写入坏档，只有单项内容损坏可重置。"""
    store, _, server, checker = await _restart(tmp_path, Counter())
    tx = await FileTaskStoreBackend(tmp_path).begin("task")
    snap = await tx.read_snapshot()
    state = dict(snap.state)
    if fault == "索引":
        state["component_states"]["version"] = 2
    elif fault == "编排":
        state["task_terminal"] = True
    elif fault == "内容":
        ref = await store.put_content(b"invalid", encoding="utf-8", media_type="application/json")
        state["component_states"]["items"][0]["state_ref"] = content_ref_to_dict(ref)
    bad = make_snapshot(task_id="task", snapshot_seq=snap.snapshot_seq, version=snap.version,
                        status=snap.status, state=state)
    if fault == "指纹":
        object.__setattr__(bad, "fingerprint", "sha256:" + "0" * 64)
    await tx.write_snapshot(bad, snap.version)
    await tx.commit()
    plugin = Counter()
    plugin.state_restore_policy = "reset"
    server.register(plugin, "counter")
    if fault == "内容":
        with pytest.warns(RuntimeWarning, match="counter"):
            assert await server.invoke("counter", "step", checker=checker) == [0, 0]
    else:
        with pytest.raises(SnapshotValidationError):
            await server.invoke("counter", "step", checker=checker)
        assert plugin.local == 0


async def test_failed_snapshot(tmp_path):
    entered, release = asyncio.Event(), asyncio.Event()

    class Busy(Counter):
        async def work(self):
            self.count += 1
            entered.set()
            await release.wait()

    store, lease, server, checker = await _open(tmp_path, create=True)
    plugin = Busy()
    server.register(plugin)
    await server.invoke("Busy", "step", checker=checker)
    saver = Snapshotter(store, "task")
    old = await saver.save(checker.fence)
    task = asyncio.create_task(server.invoke("Busy", "work", checker=checker))
    try:
        await asyncio.wait_for(entered.wait(), 3)
        with pytest.raises(ComponentStateError, match="plugin:Busy"):
            await saver.save(checker.fence)
    finally:
        release.set()
        await task
    plugin.count = False
    with pytest.raises(ComponentStateError):
        await saver.save(checker.fence)
    await store.release_claim(lease)
    with pytest.raises(StaleClaimError):
        await saver.save(checker.fence)
    store, _, server, checker = await _open(tmp_path)
    view = await store.load("task")
    assert view.snapshot == old and view.last_seq > old.snapshot_seq
    server.register(Counter(), "Busy")
    assert await server.invoke("Busy", "step", checker=checker) == [1, 0]


async def test_call_during_snapshot(tmp_path):
    """在真实后端暂停写入，保存期间不得执行有状态组件。"""
    entered, release = asyncio.Event(), asyncio.Event()

    class SlowBackend(FileTaskStoreBackend):
        async def put_content(self, ref, data):
            if data == b'{"count":1}':
                entered.set()
                await release.wait()
            await super().put_content(ref, data)

    store, _, server, checker = await _open(tmp_path, create=True, backend=SlowBackend(tmp_path))
    plugin = Counter()
    server.register(plugin)
    await server.invoke("Counter", "step", checker=checker)
    saving = asyncio.create_task(Snapshotter(store, "task").save(checker.fence))
    try:
        await asyncio.wait_for(entered.wait(), 3)
        with pytest.raises(ComponentStateError):
            await server.invoke("Counter", "step", checker=checker)
        assert plugin.count == 1
    finally:
        release.set()
        # 被拒的调用仍提交失败收据，旧版本快照不得覆盖新增事件。
        with pytest.raises(SnapshotValidationError):
            await saving
    assert await server.invoke("Counter", "step", checker=checker) == [1, 1]


@pytest.mark.parametrize("fault", ["字段", "写入"])
async def test_driver_reports_failed_snapshot(tmp_path, fault):
    store, lease, server, checker = await _open(tmp_path, create=True)
    plugin = Counter()
    server.register(plugin)
    await server.invoke("Counter", "step", checker=checker)
    if fault == "字段":
        plugin.count = False
    driver = TaskDriver(store, "task", policy=object(), catalog=StaticNodeCatalog())
    driver.adopt_claim(lease)
    if fault == "写入":
        class BrokenSnapshotter(Snapshotter):
            async def save(self, *args, **kwargs):
                raise OSError("快照不可写")

        driver.runtime.snapshotter = BrokenSnapshotter(store, "task")
    with pytest.raises(ComponentStateError if fault == "字段" else OSError):
        await driver.run_until_terminal(timeout=0)
    assert (await store.load("task")).snapshot is None


async def test_preserve_dormant(tmp_path):
    """重启后完全未装配时也要保留旧项；过期租约不得推进恢复点。"""
    store, lease, _, checker = await _restart(tmp_path, Counter())
    old = await Snapshotter(store, "task").save(checker.fence)
    await store.renew_claim(lease, ttl_seconds=0)
    with pytest.raises(StaleClaimError):
        await Snapshotter(store, "task").save(checker.fence)
    store, _, server, checker = await _open(tmp_path)
    assert (await store.load("task")).snapshot == old
    server.register(Counter(), "counter")
    assert await server.invoke("counter", "step", checker=checker) == [1, 0]


async def test_rejected_alias_does_not_restore_over_live_state(tmp_path):
    """被拒绝的换名调用不能先把目标存档写进原实例。"""
    _, _, server, checker = await _restart(tmp_path, Counter())
    plugin = Counter()
    plugin.count = 7
    server.register(plugin, "other")
    await server.invoke("other", "step", checker=checker)
    server.unregister("other")
    server.register(plugin, "counter")
    with pytest.raises(ComponentStateError):
        await server.invoke("counter", "step", checker=checker)
    assert plugin.count == 8


class _Policy:
    async def dispatch(self, request):
        return PolicyResult(Decision.ALLOW)

    async def node_result(self, request):
        if request.node_type == "worker_node":
            return PolicyResult(Decision.ALLOW, obligations=(ObligationRequest(
                kind="cleanup", dedup_key="cleanup:1", node_type="cleanup_node", role="worker",
                stage="cleanup", owner_scope="target", target_url=request.target_url,
                proof_kind="cleanup_proof", required_before="task_complete",
            ),))
        return PolicyResult(Decision.ALLOW)


class _Node:
    state_type = CounterState
    node_type = "counter"
    contract = PluginNodeContract(objective="计数")

    def __init__(self):
        self.count = 0
        self.seen = []

    def export_state(self):
        return CounterState(self.count)

    def restore_state(self, state):
        assert isinstance(state, CounterState)
        self.count = state.count

    async def execute(self, ctx, host):
        self.seen.append(self.count)
        self.count += 1
        if ctx.visit > 1:
            raise InterruptedError("未提交完成事件")
        return PluginNodeOutcome(outcome="no_model_completed", result_ref=ctx.inputs_ref)

    async def run(self, ref, fence):
        self.seen.append(self.count)
        self.count += 1
        return NodeOutcome(ref.task_id, ref.node_id, ref.visit, "completed")


def _runtime(store, fence, node):
    policy = _Policy()
    plugin = StaticHostPlugin(policy=policy, deterministic_nodes=(node,), node_types=(
        NodeTypeRegistration("counter", node.contract, execution_mode="deterministic"),
        NodeTypeRegistration("worker_node", NodeContract(objective="处理")),
        NodeTypeRegistration("cleanup_node", NodeContract(objective="清理")),
    ))
    runtime = TaskRuntime(fence.task_id, store, policy=policy, catalog=HostNodeCatalog(plugin), fence=fence)
    return runtime, DeterministicPluginRunner(store, runtime.committer, plugin)


async def _visit(store, fence, node, key, visit):
    runtime, runner = _runtime(store, fence, node)
    ref = NodeRef(fence.task_id, key, "branch", visit, "counter", "worker", "recon", "task",
                  inputs_ref=runtime.task_input_ref(await store.load(fence.task_id)))
    if visit > 1:
        with pytest.raises(InterruptedError):
            await runner.run(node, ref, fence)
    else:
        await runner.run(node, ref, fence)


async def test_node_isolation(tmp_path):
    """同一实例切换节点时保留各自进度，已完成访问只回放结果。"""
    store, lease, _, checker = await _open(tmp_path, create=True)
    node = _Node()
    for key, visit in [("A", 1), ("B", 1), ("A", 2), ("B", 1)]:
        await _visit(store, checker.fence, node, key, visit)
    assert node.seen == [0, 0, 1]
    await Snapshotter(store, "task").save(checker.fence)
    await store.release_claim(lease)
    store, _, _, checker = await _open(tmp_path)
    node = _Node()
    await _visit(store, checker.fence, node, "A", 3)
    await _visit(store, checker.fence, node, "B", 2)
    assert node.seen == [2, 1]


async def test_task_isolation(tmp_path):
    """两个任务交替复用一个实例，切回首任务仍接续之前的值。"""
    store, _, _, checker = await _open(tmp_path, create=True)
    view = await store.load("task")
    payload = dict(view.history[0].payload, task_id="other")
    await store.create_task("other", input_ref=TaskRuntime.task_input_ref(view), events=[EventDraft(
        event_id="ev:other:created", type="task.created", actor={"kind": "operator", "id": "test"}, payload=payload,
    )])
    lease = await store.acquire_claim("other", "runner", ttl_seconds=60)
    other = WriteFence(kind="claim", task_id="other", generation=lease.generation, claim_token=lease.token)
    node = _Node()
    await _visit(store, checker.fence, node, "A", 1)
    await _visit(store, other, node, "A", 1)
    await _visit(store, checker.fence, node, "A", 2)
    assert node.seen == [0, 0, 1]


@pytest.mark.parametrize("obligation", [False, True], ids=["普通", "义务"])
async def test_model_sessions(tmp_path, obligation):
    """仅会话属性持久化；未提交完成事件的节点重建后继续运行。"""
    for create in (True, False):
        store, lease, _, checker = await _open(tmp_path, create=create)
        session = _Node()
        runtime, _ = _runtime(store, checker.fence, session)
        tree = TreeArrange(runtime, cleanup_node_type="cleanup_node", cleanup_role="worker")
        if create:
            ref = runtime.task_input_ref(await store.load("task"))
            branch = await tree.spawn_target_branch("https://example.test", "recon", ref, operation_id="op1")
            if obligation:
                result = await tree.auto_node.record_node_result(branch, branch.node_id, outcome="completed", result_ref=ref)
                await tree.materialize_obligation(result.obligation_ids[0])
        loop = ArrangementLoop(runtime, tree, node_session_factory=lambda port: session)
        assert await loop.step()
        await asyncio.gather(*loop.pending_tasks())
        loop.harvest_completed_tasks()
        assert session.seen == ([0] if create else [1])
        await runtime.save_snapshot()
        await store.release_claim(lease)


async def test_busy_node(tmp_path):
    """首次恢复等待读取和实际执行期间均不能切键或快照。"""
    store, lease, _, checker = await _open(tmp_path, create=True)
    await _visit(store, checker.fence, _Node(), "A", 1)
    await Snapshotter(store, "task").save(checker.fence)
    await store.release_claim(lease)
    reading, executing, proceed, finish = (asyncio.Event() for _ in range(4))

    class SlowBackend(FileTaskStoreBackend):
        async def get_content(self, ref):
            data = await super().get_content(ref)
            if data == b'{"count":1}':
                reading.set()
                await proceed.wait()
            return data

    class Busy(_Node):
        async def execute(self, ctx, host):
            if ctx.node_id == "A":
                executing.set()
                await finish.wait()
            return await super().execute(ctx, host)

    store, _, _, checker = await _open(tmp_path, backend=SlowBackend(tmp_path))
    node = Busy()
    running = asyncio.create_task(_visit(store, checker.fence, node, "A", 2))
    try:
        for phase in (reading, executing):
            await asyncio.wait_for(phase.wait(), 2)
            with pytest.raises(ComponentStateError):
                await _visit(store, checker.fence, node, "B", 1)
            with pytest.raises(ComponentStateError):
                await Snapshotter(store, "task").save(checker.fence)
            proceed.set()
    finally:
        proceed.set()
        finish.set()
        await running
    assert node.seen == [1]


async def test_node_switch_reset(tmp_path):
    """切回冻结键时部分恢复失败，回滚到初值而非上一节点的值。"""
    class Partial(_Node):
        state_restore_policy = "reset"

        def restore_state(self, state):
            super().restore_state(state)
            if state.count == 1:
                self.count = 99
                raise ValueError

    store, _, _, checker = await _open(tmp_path, create=True)
    node = Partial()
    await _visit(store, checker.fence, node, "A", 1)
    await _visit(store, checker.fence, node, "B", 1)
    with pytest.warns(RuntimeWarning, match="node:A"):
        await _visit(store, checker.fence, node, "A", 2)
    assert node.seen == [0, 0, 0]


async def test_node_missing_initial_restore(tmp_path):
    """无记录的新键必须真的恢复初值，不能沿用前一键的字段。"""
    class Ignored(_Node):
        def restore_state(self, state):
            pass

    store, _, _, checker = await _open(tmp_path, create=True)
    node = Ignored()
    await _visit(store, checker.fence, node, "A", 1)
    with pytest.raises(ComponentStateError, match="node:B"):
        await _visit(store, checker.fence, node, "B", 1)
    assert node.seen == [0]


@pytest.mark.parametrize("other_task", [True, False], ids=["跨任务", "换租约"])
async def test_plugin_instance_lease(tmp_path, other_task):
    """旧实例不能跨任务或租约执行；同名新实例仅恢复目标任务快照。"""
    store, lease, server, checker = await _open(tmp_path, create=True)
    shared = Counter()
    server.register(shared, "counter")
    assert await server.invoke("counter", "step", checker=checker) == [0, 0]
    if other_task:
        _, _, target, caller = await _open(tmp_path, create=True, task_id="other")
    else:
        await Snapshotter(store, "task").save(checker.fence)
        await store.release_claim(lease)
        _, _, target, caller = await _open(tmp_path)
    target.register(shared, "counter")
    with pytest.raises(ComponentStateError, match="新实例"):
        await target.invoke("counter", "step", checker=caller)
    assert shared.local == 1
    target.unregister("counter")
    target.register(Counter(), "counter")
    assert await target.invoke("counter", "step", checker=caller) == ([0, 0] if other_task else [1, 0])


class _ObservedNode(_Node):
    state_restore_policy = "reset"

    def __init__(self):
        super().__init__()
        self.restored = []

    def restore_state(self, state):
        self.restored.append(state.count)
        super().restore_state(state)


async def test_wrong_task_node(tmp_path):
    """另一任务的节点引用不能借当前栅栏恢复、执行业务或覆盖活状态。"""
    store, _, _, checker = await _open(tmp_path, create=True)
    await _open(tmp_path, create=True, task_id="other")
    original = _Node()
    await _visit(store, checker.fence, original, "A", 1)
    node = _ObservedNode()
    _, runner = _runtime(store, checker.fence, node)
    ref = NodeRef("other", "A", "branch", 1, "counter", "worker", "recon", "task")
    with pytest.raises(StaleClaimError):
        await runner.run(node, ref, checker.fence)
    assert node.restored == node.seen == []
    await _visit(store, checker.fence, original, "A", 2)
    assert original.seen == [0, 1]


@pytest.mark.parametrize("changes,error", [
    ({"task_id": "other"}, StaleClaimError),
    ({"task_id": None}, StaleClaimError),
    ({"node_id": None}, ComponentStateError),
    ({"node_id": ""}, ComponentStateError),
    ({"node_id": 1}, ComponentStateError),
], ids=["异任务", "缺失任务", "缺失节点", "空节点", "非字符串节点"])
async def test_wrong_task_session(tmp_path, changes, error):
    """端口返回无效引用时不得将原会话状态交给替换会话。"""
    class InvalidRef:
        async def prepare_node_ref(self, ref, view):
            return replace(ref, **changes)

    store, _, _, checker = await _open(tmp_path, create=True)
    original = _Node()
    runtime, _ = _runtime(store, checker.fence, original)
    tree = TreeArrange(runtime)
    ref = runtime.task_input_ref(await store.load("task"))
    await tree.spawn_target_branch("https://example.test", "recon", ref, operation_id="op1")

    async def step(session, ports=None):
        loop = ArrangementLoop(runtime, tree, ports=ports, node_session_factory=lambda port: session)
        assert await loop.step()
        await asyncio.gather(*loop.pending_tasks())
        loop.harvest_completed_tasks()

    await step(original)
    session = _ObservedNode()
    with pytest.raises(error):
        await step(session, InvalidRef())
    assert session.restored == session.seen == []
    await step(original)
    assert original.seen == [0, 1]


@pytest.mark.parametrize("fault", ["释放", "代次", "令牌"])
async def test_stale_node_claim(tmp_path, fault):
    """旧栅栏不能从快照重建状态，即使组件允许重置。"""
    store, lease, _, checker = await _open(tmp_path, create=True)
    fence = checker.fence
    await _visit(store, fence, _Node(), "A", 1)
    await Snapshotter(store, "task").save(fence)
    if fault == "释放":
        await store.release_claim(lease)
    elif fault == "代次":
        fence = replace(fence, generation=lease.generation + 1)
    else:
        fence = replace(fence, claim_token="错误令牌")
    node = _ObservedNode()
    with pytest.raises(StaleClaimError):
        await _visit(store, fence, node, "A", 2)
    assert node.restored == node.seen == []


@pytest.mark.parametrize("damaged", [False, True], ids=["正常内容", "损坏内容"])
async def test_claim_changed_during_read(tmp_path, damaged):
    """读取期间换租约后，恢复回调和重置后的业务均不得开始。"""
    entered, proceed = asyncio.Event(), asyncio.Event()

    class SlowBackend(FileTaskStoreBackend):
        async def get_content(self, ref):
            data = await super().get_content(ref)
            if data == b'{"count":1}':
                entered.set()
                await proceed.wait()
                if damaged:
                    raise OSError("内容不可用")
            return data

    store, lease, _, checker = await _open(tmp_path, create=True)
    await _visit(store, checker.fence, _Node(), "A", 1)
    await Snapshotter(store, "task").save(checker.fence)
    await store.release_claim(lease)
    store, lease, _, checker = await _open(tmp_path, backend=SlowBackend(tmp_path))
    node = _ObservedNode()
    running = asyncio.create_task(_visit(store, checker.fence, node, "A", 2))
    try:
        await asyncio.wait_for(entered.wait(), 3)
        await store.release_claim(lease)
        await store.acquire_claim("task", "next", ttl_seconds=60)
    finally:
        proceed.set()
    with pytest.raises(StaleClaimError):
        await running
    assert node.restored == node.seen == []


@pytest.mark.parametrize("stored_first", [True, False])
@pytest.mark.parametrize("with_fence", [True, False])
async def test_no_store_shared_plugin(tmp_path, stored_first, with_fence):
    """无存储的服务不能先行修改或绕开已有绑定。"""
    _, _, server, checker = await _open(tmp_path, create=True)
    other = TaskServer("other")
    fence = replace(checker.fence, task_id="other") if with_fence else None
    caller = ScopeCallerCheck(task_id="other", call_id="call", branch_id="b", node_id="n", visit=1, fence=fence)
    shared = Counter()
    server.register(shared)
    other.register(shared)
    if stored_first:
        await server.invoke("Counter", "step", checker=checker)
    with pytest.raises(ComponentStateError, match="plugin:Counter"):
        await other.invoke("Counter", "step", checker=caller)
    assert await server.invoke("Counter", "step", checker=checker) == [int(stored_first)] * 2


async def test_replaced_plugin_cannot_return(tmp_path):
    """接替成功后，旧实例不得把残留的 1 当成重置初值。"""
    class Partial(Counter):
        state_restore_policy = "reset"

        def restore_state(self, state):
            self.count = state.count
            if self.count == 2:
                raise ValueError

    _, _, server, checker = await _open(tmp_path, create=True)
    first = Partial()
    for count, plugin in enumerate((first, Counter())):
        server.register(plugin, "counter")
        assert await server.invoke("counter", "step", checker=checker) == [count, 0]
        server.unregister("counter")
    server.register(first, "counter")
    with pytest.raises(ComponentStateError, match="新实例"):
        await server.invoke("counter", "step", checker=checker)
    assert first.local == 1


@pytest.mark.parametrize("mode", ["生成器", "异步生成器", "协程", "重置返回值"])
async def test_sync_restore_only(tmp_path, mode):
    """未执行的恢复正文和不符合协议的重置不能视为恢复成功。"""
    def generate(self, state):
        yield state

    async def stream(self, state):
        yield state

    async def deferred():
        return None

    def restore(self, state):
        if mode == "协程":
            return deferred()
        if state.count:
            raise ValueError
        return False

    class Invalid(Counter):
        state_restore_policy = "reset" if mode == "重置返回值" else "raise"
        restore_state = {"生成器": generate, "异步生成器": stream}.get(mode, restore)

    _, _, server, checker = await _restart(tmp_path, Counter())
    plugin = Invalid()
    server.register(plugin, "counter")
    with pytest.raises(ComponentStateError, match="plugin:counter"):
        await server.invoke("counter", "step", checker=checker)
    assert plugin.local == 0


async def test_wrapped_export(tmp_path):
    """同步包装的协程也须关闭，不能遗留未等待告警。"""
    async def deferred():
        return CounterState(1)

    class Wrapped(Counter):
        def export_state(self):
            return deferred()

    store, _, server, checker = await _open(tmp_path, create=True)
    server.register(Wrapped())
    await server.invoke("Wrapped", "step", checker=checker)
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        with pytest.raises(ComponentStateError, match="plugin:Wrapped"):
            await Snapshotter(store, "task").save(checker.fence)
        gc.collect()
    assert not caught


class _ClockBackend(FileTaskStoreBackend):
    expired = False

    async def now(self):
        return "2030-01-01T00:02:00Z" if self.expired else "2030-01-01T00:00:00Z"


@pytest.mark.parametrize("fault", ["已过期", "任务不符", "写入中过期"])
async def test_live_snapshot_fence(tmp_path, fault):
    """过期后不再导出活实例，也不继续写入内容。"""
    exports, writes = [], []

    class Backend(_ClockBackend):
        async def put_content(self, ref, data):
            await super().put_content(ref, data)
            if data == b'{"count":1}':
                writes.append(data)
                if fault == "写入中过期":
                    self.expired = True

    class Observed(Counter):
        def export_state(self):
            exports.append(self)
            return super().export_state()

    backend = Backend(tmp_path)
    store, _, server, checker = await _open(tmp_path, create=True, backend=backend)
    for key in ("a", "b"):
        server.register(Observed(), key)
        await server.invoke(key, "step", checker=checker)
    target = "task"
    if fault == "任务不符":
        target = "other"
        await _open(tmp_path, create=True, task_id=target)
    backend.expired = fault == "已过期"
    with pytest.raises(StaleClaimError):
        await Snapshotter(store, target).save(checker.fence)
    assert len(exports) == len(writes) == int(fault == "写入中过期")


@pytest.mark.parametrize("queued", [True, False])
async def test_takeover_drops_old_instances(tmp_path, queued):
    """未释放的旧代次在同一存储接管后不再持有插件。"""
    backend = _ClockBackend(tmp_path)
    store, _, server, checker = await _open(tmp_path, create=True, backend=backend)
    plugin = Counter()
    ref = weakref.ref(plugin)
    server.register(plugin)
    await server.invoke("Counter", "step", checker=checker)
    server.unregister("Counter")
    del plugin, server
    assert ref() is not None
    backend.expired = True
    if queued:
        assert await store.claim_next_task("next", ttl_seconds=60) is not None
    else:
        await store.acquire_claim("task", "next", ttl_seconds=60)
    gc.collect()
    assert ref() is None


async def test_snapshot_concurrent_event(tmp_path):
    """读取状态后追加事件，禁止将旧状态作为新序号的恢复点。"""
    store, _, server, checker = await _open(tmp_path, create=True)
    server.register(Counter())
    await server.invoke("Counter", "step", checker=checker)
    runtime, _ = _runtime(store, checker.fence, _Node())
    old = await runtime.save_snapshot()

    async def load_then_append():
        view = await store.load("task")
        await runtime.append_events([EventDraft(
            event_id="ev:pause", type="task.state_changed", actor=runtime.actor,
            payload={"status": "paused", "previous_status": "pending", "reasons": [],
                     "decision_id": "pause", "terminal": False},
        )])
        return view

    runtime.load_view = load_then_append
    with pytest.raises(SnapshotValidationError):
        await runtime.save_snapshot()
    view = await store.load("task")
    assert view.snapshot == old
    assert ArrangementState.from_view(view).task_status == "paused"


async def test_slots_store_error(tmp_path):
    """无实例字典的存储应报告组件位置。"""
    store, _, _, checker = await _open(tmp_path, create=True)

    class SlotsStore:
        __slots__ = ()

        def __getattr__(self, name):
            if name == "__dict__":
                raise AttributeError(name)
            return getattr(store, name)

    server = TaskServer("task", store=SlotsStore())
    server.register(Counter())
    with pytest.raises(ComponentStateError, match="plugin:Counter.*存储"):
        await server.invoke("Counter", "step", checker=checker)
