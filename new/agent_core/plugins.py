"""宿主插件依赖注入与无模型确定性节点：进程内调用，不经容器 RPC/真实 UID。"""
from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Protocol

from .contracts import (
    ClaimLease, ContentRef, EventDraft, JsonValue, NodeOutcome, NodeRef, TaskView, WriteFence,
    content_ref_from_dict, content_ref_to_dict, digest_json, normalize_json,
)
from .context_sources import ContextSourceProvider
from .component_state import component_call
from .errors import PluginContractError
from .guard import PolicyCommitResult, PolicyCommitter
from .node_result import commit_node_result, existing_node_frontier, outcome_from_frontier
from .policy import Decision, HostPolicy, NodeResultRequest, ObligationProofBinding, ObligationRequest, PolicyResult
from .task_store import TaskStore
from .plugin_rpc import (
    CallerCheck, ClientProxy, ClientProxyHandle, Mount, Plugin, PluginCallRequest, PluginRegistry,
    ScopeCallerCheck, TaskServer, current_call_scope, current_claim_generation, current_task_store,
    current_write_fence, diff_plugins, get_client, missing_plugins, read_peer_credentials,
    recover_plugin_calls, resolve_plugins,
)


@dataclass(frozen=True)
class NodeContract:
    objective: str = ""
    inputs: tuple[str, ...] = ()
    output: str = ""
    allowed_tools: tuple[str, ...] = ()
    completion: str = ""
    required_tools: tuple[str, ...] = ()
    roles: tuple[str, ...] = ()
    stages: tuple[str, ...] = ()
    owner_scopes: tuple[str, ...] = ("target", "task")

    def __post_init__(self) -> None:
        allowed = tuple(self.allowed_tools)
        required = tuple(self.required_tools)
        for name, values in (("allowed_tools", allowed), ("required_tools", required)):
            if any(type(item) is not str or not item for item in values):
                raise ValueError(f"{name} 项必须是非空字符串")
        if any(item not in allowed for item in required):
            raise ValueError("required_tools 必须是 allowed_tools 的子集")
        object.__setattr__(self, "allowed_tools", allowed)
        object.__setattr__(self, "required_tools", required)


@dataclass(frozen=True)
class PluginNodeContract(NodeContract):
    execution_mode: str = "deterministic"


@dataclass(frozen=True)
class NodeTypeRegistration:
    node_type: str
    contract: NodeContract
    roles: tuple[str, ...] = ()
    stages: tuple[str, ...] = ()
    owner_scopes: tuple[str, ...] = ("target", "task")
    execution_mode: str = "model"


@dataclass(frozen=True)
class ToolRegistration:
    name: str
    description: str = ""
    parameters: Mapping[str, JsonValue] = field(default_factory=dict)


@dataclass(frozen=True)
class ProjectionRegistration:
    name: str = ""


@dataclass(frozen=True)
class PluginTableRegistration:
    name: str = ""


@dataclass(frozen=True)
class ModelBindingContext:
    task_id: str
    node_id: str | None = None
    purpose: str = "node_round"


@dataclass(frozen=True)
class ModelBinding:
    binding: Mapping[str, JsonValue] = field(default_factory=dict)
    bind_digest: str = ""


class HostPlugin(Protocol):
    def node_types(self) -> Sequence[NodeTypeRegistration]: ...
    def policy(self) -> HostPolicy: ...
    def tools(self) -> Sequence[ToolRegistration]: ...
    def context_sources(self) -> ContextSourceProvider: ...
    def projections(self) -> ProjectionRegistration: ...
    def business_tables(self) -> PluginTableRegistration: ...
    def deterministic_nodes(self) -> Sequence["PluginNode"]: ...
    def model_binding(self, ctx: ModelBindingContext) -> ModelBinding: ...


def tool_specs_from_plugin(plugin: HostPlugin, *, allowed_tools: Sequence[str] | None = None) -> tuple[Any, ...]:
    """HostPlugin.tools() 作为唯一工具声明来源，生成模型可见 ToolSpec（白名单只能收窄不能扩权）。"""
    from .session import ToolSpec
    registrations = plugin.tools()
    if isinstance(registrations, (str, bytes, bytearray)) or not isinstance(registrations, Sequence):
        raise PluginContractError("HostPlugin.tools() 必须返回 ToolRegistration 序列")
    by_name: dict[str, ToolSpec] = {}
    order: list[str] = []
    for registration in registrations:
        if not isinstance(registration, ToolRegistration):
            raise PluginContractError("HostPlugin.tools() 项必须是 ToolRegistration")
        if type(registration.name) is not str or not registration.name:
            raise PluginContractError("工具声明缺少 name")
        if registration.name in by_name:
            raise PluginContractError(f"工具声明重复: {registration.name!r}")
        if type(registration.description) is not str:
            raise PluginContractError(f"工具 {registration.name!r} description 必须是字符串")
        if not isinstance(registration.parameters, Mapping):
            raise PluginContractError(f"工具 {registration.name!r} parameters 必须是 JSON Schema 映射")
        raw_parameters = dict(registration.parameters) if registration.parameters else {
            "type": "object", "properties": {},
        }
        normalized = normalize_json(raw_parameters)
        if not isinstance(normalized, dict):
            raise PluginContractError(f"工具 {registration.name!r} parameters 必须是 JSON 对象")
        by_name[registration.name] = ToolSpec(
            name=registration.name, description=registration.description, parameters=normalized,
        )
        order.append(registration.name)
    if allowed_tools is None:
        return tuple(by_name[name] for name in order)
    if isinstance(allowed_tools, (str, bytes, bytearray)):
        raise PluginContractError("allowed_tools 必须是字符串序列")
    allowed: list[str] = []
    for item in allowed_tools:
        if type(item) is not str or not item:
            raise PluginContractError("allowed_tools 项必须是非空字符串")
        if item not in allowed:
            allowed.append(item)
    unknown = [name for name in allowed if name not in by_name]
    if unknown:
        raise PluginContractError(f"节点声明了插件未注册工具: {unknown}")
    return tuple(by_name[name] for name in order if name in set(allowed))


def tool_schema_digest_from_plugin(plugin: HostPlugin, *, allowed_tools: Sequence[str] | None = None) -> str:
    specs = tool_specs_from_plugin(plugin, allowed_tools=allowed_tools)
    return digest_json([
        {"name": spec.name, "description": spec.description, "parameters": dict(spec.parameters)}
        for spec in specs
    ])


class PluginToolCatalog:
    """HostPlugin.tools() 的唯一目录门面；工具 Schema 与摘要都从该来源生成。"""

    def __init__(self, plugin: HostPlugin) -> None:
        self.plugin = plugin

    def specs(self, *, allowed_tools: Sequence[str] | None = None) -> tuple[Any, ...]:
        return tool_specs_from_plugin(self.plugin, allowed_tools=allowed_tools)

    def schema_digest(self, *, allowed_tools: Sequence[str] | None = None) -> str:
        return tool_schema_digest_from_plugin(self.plugin, allowed_tools=allowed_tools)


def enforce_node_contract_tools(
    catalog: Any, *, node_type: str, requested: Sequence[str] | None,
) -> tuple[str, ...] | None:
    """按节点注册契约收窄 allowed_tools 并强制 required_tools（无契约目录时原样返回）。"""
    checker = getattr(catalog, "effective_tools", None)
    if callable(checker):
        return checker(node_type=node_type, requested=requested)
    return None if requested is None else tuple(requested)


class HostNodeCatalog:
    """从 HostPlugin.node_types() 单一目录生成硬策略义务与节点工具契约合法性目录。"""

    def __init__(self, plugin: HostPlugin) -> None:
        self.plugin = plugin
        registrations = tuple(plugin.node_types())
        by_type: dict[str, NodeTypeRegistration] = {}
        for registration in registrations:
            if not isinstance(registration, NodeTypeRegistration):
                raise PluginContractError("HostPlugin.node_types() 项必须是 NodeTypeRegistration")
            if type(registration.node_type) is not str or not registration.node_type:
                raise PluginContractError("节点类型注册缺少 node_type")
            if registration.node_type in by_type:
                raise PluginContractError(f"节点类型注册重复: {registration.node_type}")
            if not isinstance(registration.contract, NodeContract):
                raise PluginContractError(f"节点类型缺少 NodeContract: {registration.node_type}")
            by_type[registration.node_type] = registration
        self._registrations = by_type
        deterministic_provider = getattr(plugin, "deterministic_nodes", None)
        if callable(deterministic_provider):
            deterministic_nodes = tuple(deterministic_provider())
            seen_nodes: set[str] = set()
            for node in deterministic_nodes:
                node_type = getattr(node, "node_type", "")
                if type(node_type) is not str or not node_type:
                    raise PluginContractError("确定性插件节点缺少 node_type")
                if node_type in seen_nodes:
                    raise PluginContractError(f"确定性节点重复: {node_type}")
                seen_nodes.add(node_type)
                registration = by_type.get(node_type)
                if registration is None:
                    raise PluginContractError(f"确定性节点类型未在 HostPlugin.node_types() 注册: {node_type}")

    def registration(self, node_type: str) -> NodeTypeRegistration | None:
        return self._registrations.get(node_type)

    def contract(self, node_type: str) -> NodeContract | None:
        registration = self._registrations.get(node_type)
        return registration.contract if registration is not None else None

    def allowed_tools(self, node_type: str) -> tuple[str, ...] | None:
        contract = self.contract(node_type)
        return contract.allowed_tools if contract is not None else None

    def required_tools(self, node_type: str) -> tuple[str, ...]:
        contract = self.contract(node_type)
        return contract.required_tools if contract is not None else ()

    def execution_mode(self, node_type: str) -> str:
        registration = self._registrations.get(node_type)
        return registration.execution_mode if registration is not None else ""

    def effective_tools(self, *, node_type: str, requested: Sequence[str] | None) -> tuple[str, ...] | None:
        registration = self._registrations.get(node_type)
        if registration is None:
            raise PluginContractError(f"节点类型未注册: {node_type}")
        contract = registration.contract
        requested_tuple: tuple[str, ...] | None
        if requested is None:
            requested_tuple = None
        elif isinstance(requested, (str, bytes, bytearray)) or not isinstance(requested, Sequence):
            raise PluginContractError("allowed_tools 必须是字符串序列")
        else:
            requested_tuple = tuple(requested)
            if any(type(item) is not str or not item for item in requested_tuple):
                raise PluginContractError("allowed_tools 项必须是非空字符串")
        if contract.allowed_tools:
            if requested_tuple is None:
                effective = contract.allowed_tools
            else:
                allowed_set = set(contract.allowed_tools)
                effective = tuple(item for item in requested_tuple if item in allowed_set)
        else:
            effective = requested_tuple
        if contract.required_tools:
            if effective is None:
                effective = contract.required_tools
            missing = [item for item in contract.required_tools if item not in set(effective)]
            if missing:
                raise PluginContractError(f"节点缺少必需工具: {', '.join(missing)}")
        return effective

    def allows_node(self, *, node_type: str, role: str, stage: str, owner_scope: str,
                    target_url: str | None) -> bool:
        return self.allows_obligation(node_type=node_type, role=role, stage=stage,
                                      owner_scope=owner_scope, target_url=target_url)

    def allows_obligation(self, *, node_type: str, role: str, stage: str, owner_scope: str,
                          target_url: str | None) -> bool:
        registration = self._registrations.get(node_type)
        if registration is None:
            return False
        if registration.roles and role not in registration.roles:
            return False
        if registration.stages and stage not in registration.stages:
            return False
        if owner_scope not in registration.owner_scopes:
            return False
        if owner_scope == "target" and (type(target_url) is not str or not target_url):
            return False
        if owner_scope == "task" and target_url is not None:
            return False
        return True


class TaskStoreReader(Protocol):
    async def load(self, task_id: str, *, snapshot: bool = True) -> TaskView: ...
    async def get_content(self, ref: ContentRef) -> bytes: ...
    async def observe_claim(self, task_id: str) -> ClaimLease | None: ...


class _ReadOnlyStore:
    """给插件 execute 的只读存储视图；业务写只能经 outcome.plugin_writes 走事务。"""

    def __init__(self, store: TaskStore) -> None:
        self._store = store

    async def load(self, task_id: str, *, snapshot: bool = True) -> TaskView:
        return await self._store.load(task_id, snapshot=snapshot)

    async def get_content(self, ref: ContentRef) -> bytes:
        return await self._store.get_content(ref)

    async def observe_claim(self, task_id: str) -> ClaimLease | None:
        return await self._store.observe_claim(task_id)


@dataclass(frozen=True)
class HostServices:
    """进程内注入的宿主服务：只读任务存储 + 产品服务字典；无 LLM/容器/RPC 依赖。"""

    task_store: TaskStoreReader
    plugin: HostPlugin
    services: Mapping[str, object] = field(default_factory=dict)

    def require(self, name: str) -> object:
        if name not in self.services:
            raise PluginContractError(f"宿主服务未注入: {name}")
        return self.services[name]


@dataclass(frozen=True)
class PluginNodeContext:
    node_ref: NodeRef
    claim_generation: int | None = None
    task_id: str = ""
    node_id: str = ""
    branch_id: str | None = None
    visit: int = 1
    node_type: str = ""
    role: str = ""
    stage: str = ""
    owner_scope: str = ""
    target_url: str | None = None
    subject: Mapping[str, JsonValue] = field(default_factory=dict)
    inputs_ref: ContentRef | None = None
    source_refs: tuple[str, ...] = ()


@dataclass(frozen=True)
class PluginMutation:
    plugin: str
    plugin_version: str
    kind: str
    operation_id: str
    mutation_id: str
    mutation: Mapping[str, JsonValue] = field(default_factory=dict)
    aggregate_refs: tuple[Mapping[str, str], ...] = ()
    data_refs: tuple[ContentRef, ...] = ()
    projections: tuple[Mapping[str, JsonValue], ...] = ()
    receipt_refs: tuple[str, ...] = ()


@dataclass(frozen=True)
class PluginNodeOutcome:
    outcome: str = "no_model_completed"
    result_ref: ContentRef | None = None
    result_digest: str | None = None
    completion_ref: ContentRef | None = None
    open_items: tuple[str, ...] = ()
    proof_refs: tuple[str, ...] = ()
    obligation_proofs: tuple[ObligationProofBinding, ...] = ()
    events: tuple[EventDraft, ...] = ()
    plugin_writes: tuple[PluginMutation, ...] = ()


class PluginNode(Protocol):
    node_type: str
    contract: PluginNodeContract
    async def execute(self, ctx: PluginNodeContext, host: HostServices) -> PluginNodeOutcome: ...


class StaticHostPlugin:
    """测试/产品可用静态宿主插件装配容器（仍为进程内对象）。"""

    def __init__(self, *, policy: HostPolicy, node_types: Sequence[NodeTypeRegistration] = (),
                 tools: Sequence[ToolRegistration] = (), deterministic_nodes: Sequence[PluginNode] = (),
                 context_sources: ContextSourceProvider | None = None,
                 projections: ProjectionRegistration | None = None,
                 business_tables: PluginTableRegistration | None = None) -> None:
        self._policy = policy
        self._node_types = tuple(node_types)
        self._tools = tuple(tools)
        self._deterministic_nodes = tuple(deterministic_nodes)
        self._context_sources = context_sources or ContextSourceProvider()
        self._projections = projections or ProjectionRegistration()
        self._business_tables = business_tables or PluginTableRegistration()

    def node_types(self) -> Sequence[NodeTypeRegistration]:
        return self._node_types

    def policy(self) -> HostPolicy:
        return self._policy

    def tools(self) -> Sequence[ToolRegistration]:
        return self._tools

    def context_sources(self) -> ContextSourceProvider:
        return self._context_sources

    def projections(self) -> ProjectionRegistration:
        return self._projections

    def business_tables(self) -> PluginTableRegistration:
        return self._business_tables

    def deterministic_nodes(self) -> Sequence[PluginNode]:
        return self._deterministic_nodes

    def model_binding(self, ctx: ModelBindingContext) -> ModelBinding:
        return ModelBinding(binding={"channel": "none", "model": "deterministic",
                                     "tokenizer_digest": "sha256:" + "0" * 64},
                            bind_digest="sha256:" + "0" * 64)


def _mutation_payload(mutation: PluginMutation, *, task_id: str) -> dict[str, JsonValue]:
    return {
        "operation_id": mutation.operation_id,
        "mutation_id": mutation.mutation_id,
        "kind": mutation.kind,
        "plugin_version": mutation.plugin_version,
        "task_id": task_id,
        "mutation": normalize_json(mutation.mutation),
    }


def _business_write_draft(*, mutation: PluginMutation, receipt: Mapping[str, JsonValue],
                          node_ref: NodeRef, mutation_digest: str) -> EventDraft:
    def _projection_item(item: Mapping[str, JsonValue]) -> dict[str, JsonValue]:
        raw = dict(item) if isinstance(item, Mapping) else {}
        payload_ref = raw.get("payload_ref")
        if isinstance(payload_ref, ContentRef):
            raw["payload_ref"] = content_ref_to_dict(payload_ref)
        normalized = normalize_json(raw)
        return normalized if isinstance(normalized, dict) else {}

    projection_items = [_projection_item(item) for item in mutation.projections]
    receipt_refs = list(mutation.receipt_refs) + [str(receipt["receipt_id"])]
    payload: dict[str, JsonValue] = {
        "mutation_id": mutation.mutation_id,
        "operation_id": mutation.operation_id,
        "plugin": mutation.plugin,
        "plugin_version": mutation.plugin_version,
        "kind": mutation.kind,
        "aggregate_refs": [dict(item) for item in mutation.aggregate_refs],
        "receipt_refs": receipt_refs,
        "data_refs": [content_ref_to_dict(ref) for ref in mutation.data_refs],
        "projections": projection_items,
        "mutation_digest": mutation_digest,
    }
    return EventDraft(
        event_id=f"bw:{mutation.mutation_id}",
        type="business.write",
        payload=payload,
        actor={"kind": "plugin", "id": mutation.plugin},
    )


class DeterministicPluginRunner:
    """运行进程内无模型插件节点：H-RESULT 门控 + 业务写/事件/投影原子提交。"""

    def __init__(self, store: TaskStore, committer: PolicyCommitter, plugin: HostPlugin, *,
                 services: Mapping[str, object] | None = None) -> None:
        self.store = store
        self.committer = committer
        self.plugin = plugin
        self.services = dict(services or {})

    def _registration(self, node: PluginNode) -> NodeTypeRegistration:
        registration = next((item for item in self.plugin.node_types() if item.node_type == node.node_type), None)
        if registration is None:
            raise PluginContractError(f"节点类型未注册: {node.node_type}")
        if registration.execution_mode not in ("deterministic", "no_model"):
            raise PluginContractError(f"节点类型 {node.node_type} 不是无模型/确定性执行模式")
        contract = getattr(node, "contract", None)
        if not isinstance(contract, PluginNodeContract) or contract.execution_mode not in ("deterministic", "no_model"):
            raise PluginContractError(f"节点 {node.node_type} 缺少确定性 PluginNodeContract")
        if not any(item.node_type == node.node_type for item in self.plugin.deterministic_nodes()):
            raise PluginContractError(f"确定性节点未注册: {node.node_type}")
        return registration

    def _check_identity(self, node: PluginNode, node_ref: NodeRef) -> None:
        registration = self._registration(node)
        if node_ref.node_type != node.node_type:
            raise PluginContractError("NodeRef.node_type 与插件节点不一致")
        if registration.roles and node_ref.role not in registration.roles:
            raise PluginContractError("角色不在节点类型允许目录")
        if registration.stages and node_ref.stage not in registration.stages:
            raise PluginContractError("阶段不在节点类型允许目录")
        if node_ref.owner_scope not in registration.owner_scopes:
            raise PluginContractError("owner_scope 不在节点类型允许目录")
        if node_ref.owner_scope == "target" and (type(node_ref.target_url) is not str or not node_ref.target_url):
            raise PluginContractError("target 域节点需要精确 target_url")
        if node_ref.owner_scope == "task" and node_ref.target_url is not None:
            raise PluginContractError("task 域节点 target_url 必须为空")

    async def run(self, node: PluginNode, node_ref: NodeRef, fence: WriteFence, *,
                  services: Mapping[str, object] | None = None) -> NodeOutcome:
        self._check_identity(node, node_ref)
        view = await self.store.load(node_ref.task_id)
        existing_finished = next(
            (event for event in view.history
             if event.type == "node.finished"
             and event.payload.get("node_id") == node_ref.node_id
             and event.payload.get("visit") == node_ref.visit),
            None,
        )
        if existing_finished is not None:
            payload = existing_finished.payload
            result_ref_value = payload.get("result_ref")
            completion_ref_value = payload.get("completion_ref")
            replay_outcome = str(payload.get("outcome"))
            return NodeOutcome(
                task_id=node_ref.task_id, node_id=node_ref.node_id, visit=node_ref.visit,
                status=("completed" if replay_outcome == "no_model_completed" else replay_outcome),
                reason_code=("node_stopped" if replay_outcome == "stopped" else "already_finished"),
                result_ref=content_ref_from_dict(result_ref_value) if result_ref_value is not None else None,
                result_digest=payload.get("result_digest") if isinstance(payload.get("result_digest"), str) else None,
                completion_ref=content_ref_from_dict(completion_ref_value) if completion_ref_value is not None else None,
                open_items=tuple(str(item) for item in payload.get("open_items") or []),
                obligation_ids=tuple(str(item) for item in payload.get("obligation_ids") or []),
                decision_id=str(payload.get("decision_id")), model_rounds=0,
            )
        frontier = existing_node_frontier(view, node_id=node_ref.node_id, visit=node_ref.visit)
        if frontier is not None:
            return outcome_from_frontier(frontier, task_id=node_ref.task_id)
        host = HostServices(task_store=_ReadOnlyStore(self.store), plugin=self.plugin,
                            services=dict(self.services if services is None else services))
        context = PluginNodeContext(
            node_ref=node_ref, claim_generation=fence.generation if fence.kind == "claim" else None,
            task_id=node_ref.task_id, node_id=node_ref.node_id, branch_id=node_ref.branch_id,
            visit=node_ref.visit, node_type=node_ref.node_type, role=node_ref.role,
            stage=node_ref.stage, owner_scope=node_ref.owner_scope, target_url=node_ref.target_url,
            subject=dict(node_ref.subject), inputs_ref=node_ref.inputs_ref,
            source_refs=tuple(node_ref.source_refs),
        )
        async with component_call(self.store, fence, "node", node_ref.node_id, node, task_id=node_ref.task_id):
            outcome = await node.execute(context, host)
        if not isinstance(outcome, PluginNodeOutcome):
            raise PluginContractError("PluginNode.execute 必须返回 PluginNodeOutcome")
        if outcome.outcome not in ("completed", "aborted", "limited", "stopped", "no_model_completed"):
            raise PluginContractError(f"非法 node.finished outcome: {outcome.outcome}")
        view_after_execute = await self.store.load(node_ref.task_id)
        for event in reversed(view_after_execute.history):
            if (event.type == "node.finished" and event.payload.get("node_id") == node_ref.node_id
                    and event.payload.get("visit") == node_ref.visit):
                existing_outcome = str(event.payload.get("outcome") or "")
                return NodeOutcome(
                    task_id=node_ref.task_id, node_id=node_ref.node_id, visit=node_ref.visit,
                    status=existing_outcome,
                    reason_code=("node_stopped" if existing_outcome == "stopped" else "already_finished"),
                    decision_id=str(event.payload.get("decision_id") or ""), model_rounds=0,
                )
        request = NodeResultRequest(
            task_id=node_ref.task_id, branch_id=node_ref.branch_id, node_id=node_ref.node_id,
            visit=node_ref.visit, node_type=node_ref.node_type, role=node_ref.role,
            stage=node_ref.stage, owner_scope=node_ref.owner_scope, outcome=outcome.outcome,
            target_url=node_ref.target_url, result_ref=outcome.result_ref,
            result_digest=outcome.result_digest or (outcome.result_ref.digest if outcome.result_ref is not None else None),
            completion_ref=outcome.completion_ref, open_items=outcome.open_items,
            proof_refs=outcome.proof_refs, subject=dict(node_ref.subject),
            facts={"execution_mode": "no_model"},
            claim_generation=fence.generation if fence.kind == "claim" else None,
            obligation_proofs=tuple(outcome.obligation_proofs),
        )
        input_digest = digest_json({"node_id": node_ref.node_id, "visit": node_ref.visit,
                                    "outcome": outcome.outcome, "result_digest": request.result_digest})
        holder: dict[str, PolicyCommitResult] = {}

        async def on_allow(tx: Any, decision_id: str, result: PolicyResult,
                           obligation_ids: tuple[str, ...]) -> None:
            for mutation in outcome.plugin_writes:
                if not isinstance(mutation, PluginMutation):
                    raise PluginContractError("plugin_writes 项必须是 PluginMutation")
                payload = _mutation_payload(mutation, task_id=node_ref.task_id)
                mutation_digest = digest_json(payload)
                receipt = await tx.plugin_write(mutation.plugin, payload)
                await tx.append([_business_write_draft(mutation=mutation, receipt=receipt,
                                                       node_ref=node_ref, mutation_digest=mutation_digest)])
            if outcome.events:
                await tx.append(outcome.events)

        frontier_extra: dict[str, JsonValue] = {"requested_outcome": outcome.outcome}
        if request.result_digest:
            frontier_extra["result_digest"] = request.result_digest
        commit_result = await commit_node_result(
            self.committer, self.store, fence=fence, request=request,
            subject_ref=f"node_result:{node_ref.node_id}:{node_ref.visit}", input_digest=input_digest,
            actor={"kind": "plugin", "id": node_ref.node_type}, view=view,
            extra_on_allow=on_allow, frontier_kind="node_result_deny", frontier_status="denied",
            frontier_extra=frontier_extra,
            completion_scope="node" if outcome.outcome in ("completed", "no_model_completed") else None,
        )
        holder["result"] = commit_result
        if commit_result.decision is Decision.ALLOW:
            status = "completed" if outcome.outcome == "no_model_completed" else outcome.outcome
            return NodeOutcome(
                task_id=node_ref.task_id, node_id=node_ref.node_id, visit=node_ref.visit,
                status=status, result_ref=outcome.result_ref,
                result_digest=request.result_digest, completion_ref=outcome.completion_ref,
                open_items=tuple(outcome.open_items), obligation_ids=commit_result.obligation_ids,
                satisfied_obligation_ids=commit_result.satisfied_obligation_ids,
                decision_id=commit_result.decision_id, model_rounds=0,
            )
        return NodeOutcome(
            task_id=node_ref.task_id, node_id=node_ref.node_id, visit=node_ref.visit,
            status="denied", reason_code=commit_result.result.reason_code or "policy_denied",
            open_items=tuple(outcome.open_items), obligation_ids=commit_result.obligation_ids,
            decision_id=commit_result.decision_id, model_rounds=0,
        )


__all__ = [
    "CallerCheck", "ClientProxy", "ClientProxyHandle", "ContextSourceProvider",
    "DeterministicPluginRunner", "HostNodeCatalog", "HostPlugin", "HostServices", "ModelBinding",
    "ModelBindingContext", "Mount", "NodeContract", "NodeTypeRegistration", "Plugin",
    "PluginCallRequest", "PluginMutation", "PluginNode", "PluginNodeContext", "PluginNodeContract",
    "PluginNodeOutcome", "PluginRegistry", "PluginTableRegistration", "PluginToolCatalog",
    "ProjectionRegistration", "ScopeCallerCheck", "StaticHostPlugin", "TaskServer",
    "TaskStoreReader", "ToolRegistration", "current_call_scope", "current_claim_generation",
    "current_task_store", "current_write_fence", "diff_plugins", "get_client",
    "missing_plugins", "read_peer_credentials", "recover_plugin_calls", "resolve_plugins",
    "tool_schema_digest_from_plugin", "tool_specs_from_plugin",
]
