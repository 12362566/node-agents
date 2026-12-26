"""宿主插件 DI + 无模型确定性节点：无 LLM/容器/RPC，业务写/事件/投影原子提交。"""
from __future__ import annotations

from dataclasses import replace
from typing import Any

import pytest

from agent_core import (
    CompletionRequest, ContextRequest, ControlRequest, Decision, DeterministicPluginRunner,
    DispatchRequest, EventDraft, EventPublicProjector, HostNodeCatalog, HostServices, InMemoryTaskStoreBackend,
    NextNodeRequest, NodeRef, NodeResultRequest, NodeTypeRegistration, PluginContractError, PluginMutation,
    PluginNodeContext, PluginNodeContract, PluginNodeOutcome, PolicyCommitter, PolicyResult,
    StaticHostPlugin, ToolEffectRequest, TransactionalTaskStore, WriteFence, build_default_event_registry,
    content_ref_to_dict, digest_json,
)

TARGET = "https://example.test/app?q=1#frag"
TARGET2 = "https://example.test/app?q=1#frag-2"


class AllowPolicy:
    def __init__(self, *, deny_node_result: bool = False) -> None:
        self.deny_node_result = deny_node_result
        self.calls: list[str] = []

    async def dispatch(self, req: DispatchRequest) -> PolicyResult:
        self.calls.append("dispatch")
        return PolicyResult(Decision.ALLOW)

    async def next_node(self, req: NextNodeRequest) -> PolicyResult:
        self.calls.append("next_node")
        return PolicyResult(Decision.ALLOW)

    async def control(self, req: ControlRequest) -> PolicyResult:
        self.calls.append("control")
        return PolicyResult(Decision.ALLOW)

    async def context(self, req: ContextRequest) -> PolicyResult:
        self.calls.append("context")
        return PolicyResult(Decision.ALLOW)

    async def tool_final_args(self, req: ToolEffectRequest) -> PolicyResult:
        self.calls.append("tool_final_args")
        return PolicyResult(Decision.ALLOW)

    async def node_result(self, req: NodeResultRequest) -> PolicyResult:
        self.calls.append("node_result")
        if self.deny_node_result:
            return PolicyResult(Decision.DENY, reason_code="plugin_denied", message="node result rejected")
        return PolicyResult(Decision.ALLOW)

    async def completion(self, req: CompletionRequest) -> PolicyResult:
        self.calls.append("completion")
        return PolicyResult(Decision.ALLOW)


class BuilderService:
    """进程内注入的产品服务替身；证明无模型节点通过 HostServices DI 取依赖。"""

    def __init__(self, payload_ref: Any) -> None:
        self.payload_ref = payload_ref
        self.calls = 0

    def build_record(self, ctx: PluginNodeContext) -> dict[str, Any]:
        self.calls += 1
        assert ctx.node_type == "report_node" and ctx.task_id and ctx.node_id
        return {"table": "findings", "key": "f1", "value": 42, "payload_ref": content_ref_to_dict(self.payload_ref)}


class ReportNode:
    node_type = "report_node"
    contract = PluginNodeContract(
        objective="确定性登记报告", inputs=("finding",), output="业务行与投影",
        allowed_tools=(), completion="业务写与事件同事务", roles=("worker",), stages=("recon",),
        owner_scopes=("target",), execution_mode="deterministic",
    )

    def __init__(self) -> None:
        self.executions = 0

    async def execute(self, ctx: PluginNodeContext, host: HostServices) -> PluginNodeOutcome:
        self.executions += 1
        builder = host.require("builder")
        assert isinstance(builder, BuilderService)
        record = builder.build_record(ctx)
        payload_ref = builder.payload_ref
        projection = {
            "event_type": "demo_updated", "payload_ref": content_ref_to_dict(payload_ref),
            "level": "info", "message": "updated by deterministic plugin", "agent": "report_node",
        }
        mutation = PluginMutation(
            plugin="report_plugin", plugin_version="1", kind="finding.upsert",
            operation_id="op-report-1", mutation_id="mut-report-1",
            mutation={"row": {"table": "findings", "key": "f1", "value": 42}},
            aggregate_refs=(({"table": "findings", "key": "f1"}),),
            data_refs=(payload_ref,), projections=(projection,), receipt_refs=(),
        )
        return PluginNodeOutcome(outcome="no_model_completed", plugin_writes=(mutation,))


def _fence(lease: Any) -> WriteFence:
    return WriteFence(kind="claim", task_id=lease.task_id, generation=lease.generation, claim_token=lease.token)


async def _setup(task_id: str) -> tuple[TransactionalTaskStore, InMemoryTaskStoreBackend, Any, Any, Any]:
    backend = InMemoryTaskStoreBackend()
    store = TransactionalTaskStore(backend, registry=build_default_event_registry())
    input_ref = await store.put_content(b"plugin input", encoding="utf-8", media_type="text/plain")
    created = EventDraft(
        event_id=f"ev-{task_id}-created", type="task.created",
        payload={"task_id": task_id, "input_ref": content_ref_to_dict(input_ref), "input_digest": input_ref.digest,
                 "initial_stage": "recon", "target_urls": [TARGET], "contract_manifest": {"v": "1"},
                 "plugin_refs": [], "host_plugin_version": "0.2.0"},
        actor={"kind": "operator", "id": "op"},
    )
    await store.create_task(task_id, input_ref=input_ref, events=[created])
    lease = await store.acquire_claim(task_id, "runner", ttl_seconds=60)
    payload_ref = await store.put_content(b'{"finding":"f1","value":42}', encoding="utf-8", media_type="application/json")
    return store, backend, lease, input_ref, payload_ref


def _make_plugin(policy: AllowPolicy, node: ReportNode, *, execution_mode: str = "deterministic") -> StaticHostPlugin:
    contract = replace(node.contract, execution_mode=execution_mode)
    registration = NodeTypeRegistration(
        node_type="report_node", contract=contract, roles=("worker",), stages=("recon",),
        owner_scopes=("target",), execution_mode=execution_mode,
    )
    return StaticHostPlugin(policy=policy, node_types=(registration,), deterministic_nodes=(node,))


def _node_ref(task_id: str, input_ref: Any, *, node_id: str = "n1", visit: int = 1) -> NodeRef:
    return NodeRef(
        task_id=task_id, node_id=node_id, branch_id="b1", visit=visit, node_type="report_node",
        role="worker", stage="recon", owner_scope="target", target_url=TARGET,
        subject={"operation": "report"}, inputs_ref=input_ref, source_refs=(), allowed_tools=None,
        max_model_rounds=0,
    )


async def test_deterministic_plugin_node_without_llm_container_or_rpc_writes_atomically() -> None:
    task_id = "task-plugin"
    store, backend, lease, input_ref, payload_ref = await _setup(task_id)
    fence = _fence(lease)
    policy = AllowPolicy()
    node = ReportNode()
    plugin = _make_plugin(policy, node)
    committer = PolicyCommitter(store, policy, catalog=HostNodeCatalog(plugin), timeout=2.0)
    builder = BuilderService(payload_ref)
    runner = DeterministicPluginRunner(store, committer, plugin, services={"builder": builder})
    ref = _node_ref(task_id, input_ref)

    outcome = await runner.run(node, ref, fence)
    assert outcome.status == "completed" and outcome.model_rounds == 0 and outcome.obligation_ids == ()
    assert node.executions == 1 and builder.calls == 1
    assert policy.calls == ["node_result"]
    view = await store.load(task_id)
    new_events = [event for event in view.history if event.type in ("policy.decision", "business.write", "node.finished")]
    assert [event.type for event in new_events] == ["policy.decision", "business.write", "node.finished"]
    decision_event, write_event, finished_event = new_events
    assert decision_event.payload["decision"] == "allow" and decision_event.payload["hook"] == "node_result"
    assert decision_event.commit_id == write_event.commit_id == finished_event.commit_id
    assert decision_event.payload["decision_id"] == outcome.decision_id
    assert finished_event.payload["outcome"] == "no_model_completed"
    assert finished_event.payload["node_id"] == "n1" and finished_event.payload["visit"] == 1
    assert finished_event.payload["obligation_ids"] == []
    assert write_event.payload["plugin"] == "report_plugin" and write_event.payload["plugin_version"] == "1"
    assert write_event.payload["kind"] == "finding.upsert"
    assert write_event.payload["mutation_id"] == "mut-report-1" and write_event.payload["operation_id"] == "op-report-1"
    assert write_event.payload["aggregate_refs"] == [{"table": "findings", "key": "f1"}]
    assert write_event.payload["receipt_refs"] and write_event.payload["mutation_digest"]
    projections = write_event.payload["projections"]
    assert isinstance(projections, list) and projections[0]["event_type"] == "demo_updated"
    assert projections[0]["payload_ref"] == content_ref_to_dict(payload_ref)
    # 无模型节点不产生伪造的模型/工具事件，不依赖 LLM/容器/RPC
    assert not any(event.type.startswith(("model.", "tool.", "context.")) for event in view.history)
    # 业务行（后端插件写记录）与 business.write/投影/节点完成同事务落地
    writes = await backend.read_plugin_writes(task_id)
    assert len(writes) == 1
    receipt_id = list(writes)[0]
    record = writes[receipt_id]
    assert record["plugin"] == "report_plugin"
    assert record["mutation"]["mutation"]["row"]["key"] == "f1"
    assert receipt_id in write_event.payload["receipt_refs"]
    # 公开投影可直接读取有效应 payload 引用
    public_page = EventPublicProjector().project(view, after_cursor=None)
    updated = next(item for item in public_page.items if item.type == "demo_updated")
    assert updated.parent_event_id == write_event.event_id
    assert updated.payload_ref is not None
    assert await view.content.get_content(updated.payload_ref) == b'{"finding":"f1","value":42}'

    # 重复运行同 node/visit 不重复执行插件/业务写
    replay = await runner.run(node, ref, fence)
    assert replay.status == "completed" and replay.reason_code == "already_finished"
    assert node.executions == 1 and builder.calls == 1
    view = await store.load(task_id)
    assert len([event for event in view.history if event.type == "node.finished"]) == 1
    assert len([event for event in view.history if event.type == "business.write"]) == 1

    # 不同 node/visit 重复同一 operation/mutation：业务写/投影幂等复用，不重复行/事件
    ref2 = _node_ref(task_id, input_ref, node_id="n2", visit=1)
    second = await runner.run(node, ref2, fence)
    assert second.status == "completed" and second.decision_id != outcome.decision_id
    assert node.executions == 2
    view = await store.load(task_id)
    assert len([event for event in view.history if event.type == "node.finished"]) == 2
    assert len([event for event in view.history if event.type == "business.write"]) == 1
    assert len(await backend.read_plugin_writes(task_id)) == 1


async def test_plugin_policy_deny_and_failure_injection_leave_no_partial_write() -> None:
    # 1) policy deny：插件执行不产业务写/节点完成，只落 policy.decision(deny)
    task_id = "task-plugin-deny"
    store, backend, lease, input_ref, payload_ref = await _setup(task_id)
    fence = _fence(lease)
    deny_policy = AllowPolicy(deny_node_result=True)
    deny_node = ReportNode()
    deny_plugin = _make_plugin(deny_policy, deny_node)
    deny_runner = DeterministicPluginRunner(
        store, PolicyCommitter(store, deny_policy, catalog=HostNodeCatalog(deny_plugin)), deny_plugin,
        services={"builder": BuilderService(payload_ref)},
    )
    denied = await deny_runner.run(deny_node, _node_ref(task_id, input_ref), fence)
    assert denied.status == "denied" and denied.reason_code == "plugin_denied"
    view = await store.load(task_id)
    assert [event.type for event in view.history[1:]] == ["policy.decision", "node.paused"]
    decision_event = view.history[1]
    assert decision_event.payload["decision"] == "deny"
    frontier_event = view.history[2]
    assert frontier_event.payload["frontier"] == "node_result_deny"
    assert frontier_event.payload["reason_code"] == "plugin_denied"
    assert frontier_event.payload["resume_policy"] == "operator_only"
    assert frontier_event.commit_id == decision_event.commit_id
    assert await backend.read_plugin_writes(task_id) == {}

    # 2) 提交前注入失败：整体回滚，无 policy 事件/业务行/节点完成
    task_fail = "task-plugin-fail"
    store2, backend2, lease2, input_ref2, payload_ref2 = await _setup(task_fail)
    fence2 = _fence(lease2)
    policy2 = AllowPolicy()
    node2 = ReportNode()
    plugin2 = _make_plugin(policy2, node2)
    runner2 = DeterministicPluginRunner(
        store2, PolicyCommitter(store2, policy2, catalog=HostNodeCatalog(plugin2)), plugin2,
        services={"builder": BuilderService(payload_ref2)},
    )
    before = await store2.load(task_fail)
    backend2.fail_next_commit = RuntimeError("injected commit failure")
    with pytest.raises(RuntimeError, match="injected commit failure"):
        await runner2.run(node2, _node_ref(task_fail, input_ref2), fence2)
    after = await store2.load(task_fail)
    assert after.last_seq == before.last_seq and after.history[-1].type == "task.created"
    assert await backend2.read_plugin_writes(task_fail) == {}
    assert node2.executions == 1  # 执行是内存内确定性纯计算，未提交任何事实

    # 3) 未注册节点类型 / 非确定性执行模式 / 缺失注入服务：提交前失败，无副作用
    task_bad = "task-plugin-bad"
    store3, backend3, lease3, input_ref3, payload_ref3 = await _setup(task_bad)
    fence3 = _fence(lease3)
    bad_policy = AllowPolicy()
    bad_node = ReportNode()
    bad_plugin = _make_plugin(bad_policy, bad_node, execution_mode="model")
    bad_runner = DeterministicPluginRunner(
        store3, PolicyCommitter(store3, bad_policy, catalog=HostNodeCatalog(bad_plugin)), bad_plugin,
        services={"builder": BuilderService(payload_ref3)},
    )
    with pytest.raises(PluginContractError, match="无模型/确定性"):
        await bad_runner.run(bad_node, _node_ref(task_bad, input_ref3), fence3)
    assert bad_node.executions == 0 and bad_policy.calls == []
    view3 = await store3.load(task_bad)
    assert view3.last_seq == 1 and await backend3.read_plugin_writes(task_bad) == {}

    good_node = ReportNode()
    good_plugin = _make_plugin(AllowPolicy(), good_node)
    missing_service_runner = DeterministicPluginRunner(
        store3, PolicyCommitter(store3, good_plugin.policy(), catalog=HostNodeCatalog(good_plugin)), good_plugin,
        services={},
    )
    with pytest.raises(PluginContractError, match="宿主服务未注入"):
        await missing_service_runner.run(good_node, _node_ref(task_bad, input_ref3), fence3)
    assert good_node.executions == 1
    view3 = await store3.load(task_bad)
    assert view3.last_seq == 1 and await backend3.read_plugin_writes(task_bad) == {}

    unregistered_node = ReportNode()
    unregistered_node.node_type = "unregistered_node"  # type: ignore[misc]
    empty_plugin = StaticHostPlugin(policy=bad_policy)
    empty_runner = DeterministicPluginRunner(
        store3, PolicyCommitter(store3, bad_policy, catalog=HostNodeCatalog(empty_plugin)), empty_plugin,
        services={},
    )
    with pytest.raises(PluginContractError, match="节点类型未注册"):
        await empty_runner.run(unregistered_node, replace(_node_ref(task_bad, input_ref3), node_type="unregistered_node"), fence3)
    assert unregistered_node.executions == 0

