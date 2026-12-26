"""t25：TaskStore 队列状态/调度/通知/锁、控制状态同事务、框架 TaskDriver/ArrangementLoop 与节点契约。"""
from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from agent_core import (
    AllowedNodeSpec, ArrangementLoop, ContextFrame, ContextRequest, Decision, DecisionDraft,
    EventDraft, HostNodeCatalog, InMemoryTaskStoreBackend, ModelRequest, ModelResponse,
    NodeContract, NodeRef, NodeTypeRegistration, PluginContractError, PluginNodeContract,
    PluginNodeOutcome, PolicyResult, ProjectedMessage,
    StaticHostPlugin, StaticNodeCatalog, TaskDriver, TaskDriverPorts, TaskRuntime, ToolSpec,
    TransactionalTaskStore, TreeArrange, WriteFence, canonical_json_bytes, content_ref_to_dict,
    digest_bytes, digest_json, make_snapshot, derive_task_queue_state,
)
from agent_core import ClaimNotification, NON_CLAIMABLE_TASK_STATUSES

TARGET = "https://example.test/app?q=1#frag"
SYSTEM = "SYS: t25"
ACTOR = {"kind": "runtime", "id": "t25-tester"}


class FrozenClockBackend(InMemoryTaskStoreBackend):
    def __init__(self, start: datetime) -> None:
        super().__init__()
        self._clock = start

    async def now(self) -> str:
        return self._clock.astimezone(UTC).isoformat().replace("+00:00", "Z")

    def advance(self, seconds: int) -> None:
        self._clock = self._clock + timedelta(seconds=seconds)


class ClaimNotifier:
    def __init__(self) -> None:
        self.notifications: list[ClaimNotification] = []
        self.events: list[Any] = []

    async def notify(self, events: Any) -> None:
        self.events.extend(events)

    async def notify_claim(self, notification: ClaimNotification) -> None:
        self.notifications.append(notification)


class AllowPolicy:
    async def dispatch(self, req: Any) -> PolicyResult:
        return PolicyResult(Decision.ALLOW)

    async def next_node(self, req: Any) -> PolicyResult:
        return PolicyResult(Decision.ALLOW)

    async def control(self, req: Any) -> PolicyResult:
        return PolicyResult(Decision.ALLOW)

    async def context(self, req: Any) -> PolicyResult:
        return PolicyResult(Decision.ALLOW)

    async def tool_final_args(self, req: Any) -> PolicyResult:
        return PolicyResult(Decision.ALLOW)

    async def node_result(self, req: Any) -> PolicyResult:
        return PolicyResult(Decision.ALLOW)

    async def completion(self, req: Any) -> PolicyResult:
        return PolicyResult(Decision.ALLOW)


async def _create_task(store: TransactionalTaskStore, task_id: str) -> Any:
    input_ref = await store.put_content(canonical_json_bytes({"task_id": task_id}), encoding="utf-8",
                                        media_type="application/json")
    event = EventDraft(
        event_id=f"ev:task.created:{task_id}", type="task.created",
        payload={"task_id": task_id, "input_ref": content_ref_to_dict(input_ref),
                 "input_digest": input_ref.digest, "initial_stage": "recon",
                 "target_urls": [TARGET], "contract_manifest": {"engine": "agent-core", "contract": "t25"},
                 "plugin_refs": [], "host_plugin_version": "0.2.4"},
        actor={"kind": "operator", "id": "op"},
    )
    await store.create_task(task_id, input_ref=input_ref, events=[event])
    return input_ref


def _fence(lease: Any) -> WriteFence:
    return WriteFence(kind="claim", task_id=lease.task_id, generation=lease.generation,
                      claim_token=lease.token)


async def _append_state(store: TransactionalTaskStore, task_id: str, *, event_id: str,
                        payload: dict[str, Any]) -> None:
    lease = await store.acquire_claim(task_id, "state-writer", ttl_seconds=300)
    tx = await store.begin(task_id, _fence(lease))
    await tx.append([EventDraft(event_id=event_id, type="task.state_changed", payload=payload,
                                actor={"kind": "runtime", "id": "test"})])
    await tx.commit()
    await store.release_claim(lease)


async def test_task_store_queue_status_next_run_retry_notifications_and_locks() -> None:
    clock = FrozenClockBackend(datetime(2026, 12, 21, 9, 0, 0, tzinfo=UTC))
    notifier = ClaimNotifier()
    store = TransactionalTaskStore(clock, notifier=notifier)
    for task_id in ("task-ready-a", "task-paused", "task-blocked", "task-ext", "task-future",
                    "task-retry"):
        await _create_task(store, task_id)
    base = {"previous_status": "running", "reasons": [], "decision_id": "dec:state", "terminal": False}
    await _append_state(store, "task-paused", event_id="ev-state-paused",
                        payload={**base, "status": "paused"})
    await _append_state(store, "task-blocked", event_id="ev-state-blocked",
                        payload={**base, "status": "blocked"})
    await _append_state(store, "task-ext", event_id="ev-state-ext",
                        payload={**base, "status": "external_wait"})
    future = (datetime(2026, 12, 21, 9, 5, 0, tzinfo=UTC)).isoformat().replace("+00:00", "Z")
    await _append_state(store, "task-future", event_id="ev-state-future",
                        payload={**base, "status": "running", "next_run_at": future,
                                 "retry_count": 2})
    # paused/blocked/external_wait/future 均不可领取；retry_count/next_run_at 从规范事件派生
    view = await store.task_queue_view()
    assert set(NON_CLAIMABLE_TASK_STATUSES) >= {"paused", "blocked", "external_wait", "stopped"}
    assert [entry.task_id for entry in view.claimable] == ["task-ready-a", "task-retry"]
    assert all(entry.task_id not in {"task-paused", "task-blocked", "task-ext", "task-future"}
               for entry in view.claimable)
    # 不可领取且未活跃的任务不出现在 claimable/active/terminal；queue 记录字段由后端记录验证
    records = await clock.list_queue_records()
    rec_future = next(record for record in records if record.task_id == "task-future")
    status_f, terminal_f, next_run_f, retry_f = derive_task_queue_state(None, ())
    assert status_f == "pending" and terminal_f is False and next_run_f is None and retry_f == 0
    assert rec_future.next_run_at == future and rec_future.retry_count == 2
    # 后端时钟推进 5 分钟后 task-future 到期
    clock.advance(300)
    view2 = await store.task_queue_view()
    assert "task-future" in [entry.task_id for entry in view2.claimable]
    # claim/release 通知：领取只更新 claim，不追加事件；通知经 notify_claim
    notified_before = len(notifier.events)
    lease = await store.claim_next_task("owner-1", ttl_seconds=60)
    assert lease is not None and lease.task_id in {"task-ready-a", "task-retry", "task-future"}
    assert notifier.notifications and notifier.notifications[-1].action == "claimed"
    assert len(notifier.events) == notified_before
    await store.release_claim(lease)
    assert notifier.notifications[-1].action == "released"
    # 同一 Store 并发事务在锁内串行提交，两个写者都能成功（不会 BackendRevisionConflict）
    task_id = "task-ready-a"
    fence = _fence(await store.acquire_claim(task_id, "concurrent-owner", ttl_seconds=300))

    async def writer(index: int) -> None:
        tx = await store.begin(task_id, fence)
        await asyncio.sleep(0.01)
        await tx.append([EventDraft(
            event_id=f"ev-concurrent-{index}", type="task.state_changed",
            payload={"status": "running", "previous_status": "pending", "reasons": [],
                     "decision_id": f"dec:concurrent:{index}", "terminal": False},
            actor={"kind": "runtime", "id": "test"},
        )])
        await tx.commit()

    await asyncio.gather(writer(1), writer(2))
    events = (await store.load(task_id)).history
    assert sum(1 for event in events if event.event_id in ("ev-concurrent-1", "ev-concurrent-2")) == 2


async def test_control_apply_writes_task_state_same_transaction_and_queue_gates() -> None:
    task_id = "task-control-state"
    store = TransactionalTaskStore(InMemoryTaskStoreBackend())
    input_ref = await _create_task(store, task_id)
    lease = await store.acquire_claim(task_id, "runner", ttl_seconds=60)
    fence = _fence(lease)
    runtime = TaskRuntime(task_id, store, policy=AllowPolicy(), catalog=StaticNodeCatalog({
        "worker_node": AllowedNodeSpec(roles=("worker",), stages=("recon",), owner_scopes=("target",)),
    }), fence=fence)
    await runtime.request_control("pause", scope="task", request_id="t25-pause")
    paused = await runtime.apply_control("t25-pause")
    assert paused.result == "applied"
    view = await store.load(task_id)
    control_event = next(event for event in view.history if event.type == "control.applied"
                         and event.payload.get("request_id") == "t25-pause")
    state_event = next(event for event in view.history if event.type == "task.state_changed")
    assert state_event.payload["status"] == "paused" and state_event.payload["terminal"] is False
    assert state_event.commit_id == control_event.commit_id
    queue = await store.task_queue_view()
    assert task_id not in [entry.task_id for entry in queue.claimable]
    await runtime.request_control("resume", scope="task", request_id="t25-resume")
    resumed = await runtime.apply_control("t25-resume")
    assert resumed.result == "applied"
    await store.release_claim(lease)
    queue2 = await store.task_queue_view()
    assert task_id in [entry.task_id for entry in queue2.claimable]
    lease2 = await store.acquire_claim(task_id, "runner-2", ttl_seconds=60)
    runtime.set_fence(_fence(lease2))
    await runtime.request_control("stop", scope="task", request_id="t25-stop")
    stopped = await runtime.apply_control("t25-stop")
    assert stopped.result == "applied"
    await store.release_claim(lease2)
    queue3 = await store.task_queue_view()
    assert task_id not in [entry.task_id for entry in queue3.claimable]
    final_state = [event for event in (await store.load(task_id)).history
                   if event.type == "task.state_changed"][-1]
    assert final_state.payload["status"] == "stopped"


class DeterministicReportNode:
    node_type = "report_node"
    contract = PluginNodeContract(
        objective="t25 确定性收尾", inputs=("inputs_ref",), output="result",
        allowed_tools=(), completion="完成结果", roles=("worker",), stages=("recon",),
        owner_scopes=("target",), execution_mode="deterministic",
    )

    async def execute(self, ctx: Any, host: Any) -> PluginNodeOutcome:
        result_ref = host.require("result_ref")
        return PluginNodeOutcome(outcome="no_model_completed", result_ref=result_ref,
                                  result_digest=result_ref.digest, completion_ref=result_ref,
                                  open_items=())


class DriverTestPorts(TaskDriverPorts):
    async def targets(self, view: Any) -> tuple[str, ...]:
        return (TARGET,)

    async def target_spec(self, view: Any, *, target_url: str, stage: str,
                          inputs_ref: Any) -> dict[str, Any]:
        return {"node_type": "report_node", "role": "worker", "stage": "recon",
                "owner_scope": "target", "subject": {"operation": "investigate"},
                "operation_id": "op-target-t25"}

    async def finish_request(self, view: Any, state: Any, *, branch: Any) -> str | None:
        if state.active_materialized_nodes(branch.branch_id):
            return None
        finished = [node for node in state.branch_nodes(branch.branch_id)
                    if node.status == "finished"]
        return branch.node_id if finished else None


async def test_task_driver_and_arrangement_loop_complete_deterministic_task_and_adopt_claim() -> None:
    task_id = "task-t25-driver"
    store = TransactionalTaskStore(InMemoryTaskStoreBackend())
    input_ref = await _create_task(store, task_id)
    result_ref = await store.put_content(b"result bytes", encoding="utf-8", media_type="text/plain")
    node = DeterministicReportNode()
    registration = NodeTypeRegistration(
        node_type="report_node", contract=node.contract, roles=("worker",), stages=("recon",),
        owner_scopes=("target",), execution_mode="deterministic",
    )
    plugin = StaticHostPlugin(policy=AllowPolicy(), node_types=(registration,),
                              deterministic_nodes=(node,))
    driver = TaskDriver(store, task_id, plugin=plugin, ports=DriverTestPorts(),
                        services={"result_ref": result_ref}, owner="t25-runner",
                        ttl_seconds=60, wait_timeout=0.05)
    result = await driver.run_until_terminal(max_idle_cycles=4, timeout=10.0)
    assert result["terminal"] is True and result["status"] == "completed", result
    view = await store.load(task_id)
    assert any(event.type == "node.finished" for event in view.history)
    assert any(event.type == "branch.finished" for event in view.history)
    assert any(event.type == "task.finished" for event in view.history)
    assert driver.fence is None and driver.lease is None
    # adopt_claim 复用 claim_next_task 已领取租约，不二次 acquire 抬高 generation
    task2 = "task-t25-adopt"
    await _create_task(store, task2)
    lease = await store.claim_next_task("t25-adopt", ttl_seconds=60)
    assert lease is not None and lease.task_id == task2 and lease.generation == 1
    driver2 = TaskDriver(store, task2, plugin=plugin, ports=DriverTestPorts(),
                         services={"result_ref": result_ref}, owner="other-owner", ttl_seconds=60)
    fence = driver2.adopt_claim(lease)
    assert fence.generation == lease.generation and fence.claim_token == lease.token
    same = await driver2.claim()
    assert same is fence
    observed = await store.observe_claim(task2)
    assert observed is not None and observed.generation == 1 and observed.owner == "t25-adopt"
    await driver2._release()  # pyright: ignore[reportPrivateUsage]
    assert await store.observe_claim(task2) is None


def _call_contract(**kwargs: Any) -> NodeContract:
    return NodeContract(**kwargs)  # type: ignore[arg-type]


async def test_node_contract_tool_fields_enforced_and_catalog_single_source() -> None:
    with pytest.raises(ValueError, match="required_tools"):
        NodeContract("x", (), "out", ("echo",), "done", required_tools=("write",))
    contract = NodeContract("x", (), "out", ("echo", "write"), "done",
                            required_tools=("write",), roles=("worker",), stages=("recon",),
                            owner_scopes=("target",))
    registration = NodeTypeRegistration(node_type="worker_node", contract=contract,
                                        roles=("worker",), stages=("recon",),
                                        owner_scopes=("target",), execution_mode="model")
    plugin = StaticHostPlugin(policy=AllowPolicy(), node_types=(registration,),
                              tools=())
    catalog = HostNodeCatalog(plugin)
    assert catalog.allowed_tools("worker_node") == ("echo", "write")
    assert catalog.required_tools("worker_node") == ("write",)
    assert catalog.effective_tools(node_type="worker_node", requested=None) == ("echo", "write")
    assert catalog.effective_tools(node_type="worker_node", requested=("echo", "write", "extra")) == ("echo", "write")
    with pytest.raises(PluginContractError, match="必需工具"):
        catalog.effective_tools(node_type="worker_node", requested=("echo",))
    # 未注册节点类型 fail-closed
    with pytest.raises(PluginContractError, match="未注册"):
        catalog.effective_tools(node_type="unknown_node", requested=())
    # 单一来源目录拒绝重复注册
    duplicate_plugin = StaticHostPlugin(policy=AllowPolicy(), node_types=(registration, registration))
    with pytest.raises(PluginContractError, match="重复"):
        HostNodeCatalog(duplicate_plugin)
