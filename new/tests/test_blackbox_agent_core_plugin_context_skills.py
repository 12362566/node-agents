"""插件上下文/工具/技能真实端口：ContextSourceProvider 消费、HostPlugin.tools 唯一来源、技能目录按需加载。"""
from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from agent_core import (
    BoundToolCall, ContextInstruction, ContextRequest, ContextSourceConsumer, ContextSourceContribution,
    ContextSourceProvider, ContextSourceRequest, Decision, EventDraft, EventMessageProjector,
    GuardedToolPort, HostNodeCatalog, InMemoryTaskStoreBackend, ModelResponse, NodeRef, PluginContextPort,
    PluginContractError, PolicyCommitter, PolicyResult, ProjectedMessage, RuntimeNodeSession, Skill,
    SkillIndexEntry, SkillKind, SkillLoader, SkillRegistry, SkillValidationError, StaticHostPlugin,
    SystemSkillProtectedError, ToolRegistration, ToolSpec, ToolTransportResult, TransactionalTaskStore,
    WriteFence, build_default_event_registry, content_ref_to_dict, digest_bytes, digest_json,
    parse_skill_markdown, skill_catalog_contribution, skill_instruction_contribution,
    tool_schema_digest_from_plugin, tool_specs_from_plugin,
)

TARGET = "https://example.test/app?q=1#frag"


class AllowPolicy:
    def __init__(self) -> None:
        self.calls: list[tuple[str, Any]] = []

    async def _invoke(self, name: str, request: Any) -> PolicyResult:
        self.calls.append((name, request))
        return PolicyResult(Decision.ALLOW)

    async def dispatch(self, req: Any) -> PolicyResult:
        return await self._invoke("dispatch", req)

    async def next_node(self, req: Any) -> PolicyResult:
        return await self._invoke("next_node", req)

    async def control(self, req: Any) -> PolicyResult:
        return await self._invoke("control", req)

    async def context(self, req: Any) -> PolicyResult:
        return await self._invoke("context", req)

    async def tool_final_args(self, req: Any) -> PolicyResult:
        return await self._invoke("tool_final_args", req)

    async def node_result(self, req: Any) -> PolicyResult:
        return await self._invoke("node_result", req)

    async def completion(self, req: Any) -> PolicyResult:
        return await self._invoke("completion", req)


class FakeModel:
    def __init__(self, responses: list[Any]) -> None:
        self.responses = list(responses)
        self.calls: list[Any] = []

    async def complete(self, request: Any) -> Any:
        self.calls.append(request)
        item = self.responses.pop(0)
        return item


class NoopBinder:
    async def bind(self, call: Any, ctx: Any) -> BoundToolCall:
        raise AssertionError("没有工具调用时不应 bind")


class NoopExecutor:
    async def execute(self, call: Any, final_args: Any, ctx: Any) -> ToolTransportResult:
        raise AssertionError("没有工具调用时不应执行")


def _fence(lease: Any) -> WriteFence:
    return WriteFence(kind="claim", task_id=lease.task_id, generation=lease.generation, claim_token=lease.token)


async def _setup(task_id: str) -> tuple[TransactionalTaskStore, Any, Any, Any]:
    backend = InMemoryTaskStoreBackend()
    store = TransactionalTaskStore(backend, registry=build_default_event_registry())
    input_ref = await store.put_content(b"context task input", encoding="utf-8", media_type="text/plain")
    created = EventDraft(
        event_id=f"ev:{task_id}:created", type="task.created",
        payload={"task_id": task_id, "input_ref": content_ref_to_dict(input_ref),
                 "input_digest": input_ref.digest, "initial_stage": "recon",
                 "target_urls": [TARGET], "contract_manifest": {"v": "1"},
                 "plugin_refs": [], "host_plugin_version": "test"},
        actor={"kind": "operator", "id": "test"},
    )
    await store.create_task(task_id, input_ref=input_ref, events=[created])
    lease = await store.acquire_claim(task_id, "runner", ttl_seconds=60)
    return store, backend, lease, input_ref


def _node_ref(task_id: str, input_ref: Any, *, allowed_tools: tuple[str, ...] | None = ("echo",)) -> NodeRef:
    return NodeRef(
        task_id=task_id, node_id="n1", branch_id="b1", visit=1, node_type="worker_node",
        role="worker", stage="recon", owner_scope="target", target_url=TARGET,
        subject={"operation": "investigate"}, inputs_ref=input_ref, source_refs=(),
        allowed_tools=allowed_tools, max_model_rounds=3,
    )


def _write_skill(directory: Path, text: str) -> None:
    directory.mkdir(parents=True, exist_ok=True)
    (directory / "SKILL.md").write_text(text, encoding="utf-8")


async def test_context_source_provider_consumer_validates_and_generates_reference_drafts() -> None:
    task_id = "task-context-source"
    store, _backend, lease, input_ref = await _setup(task_id)
    node_ref = _node_ref(task_id, input_ref)
    facts_ref = await store.put_content(b"plugin supplied facts", encoding="utf-8", media_type="text/plain")
    view = await store.load(task_id)
    projected = (ProjectedMessage(role="user", message_id="m-existing",
                                   content_ref=await store.put_content(b"existing", encoding="utf-8",
                                                                      media_type="text/plain")),)
    contribution = ContextSourceContribution(
        message_id="m-plugin-facts", kind="plugin_context", content_ref=facts_ref,
        source_refs=("src:1",), policy_decision_id="dec:dispatch-1",
    )
    contributions: list[ContextSourceContribution] = [contribution]
    async def provider_callback(request: ContextSourceRequest) -> list[ContextSourceContribution]:
        assert request.task_id == task_id and request.node_ref.node_id == "n1"
        return list(contributions)

    provider = ContextSourceProvider(name="test-context", provider=provider_callback)
    consumer = ContextSourceConsumer(store)
    request = ContextSourceRequest(
        task_id=task_id, node_ref=node_ref, view=view, projected_messages=projected,
        purpose="node_round", policy_decision_id="dec:fallback", facts={"k": "v"},
    )
    enrichment = await consumer.collect(request, provider=provider)
    assert len(enrichment.contributions) == 1
    assert [message.message_id for message in enrichment.messages] == ["m-existing", "m-plugin-facts"]
    added = enrichment.messages[1]
    assert added.role == "assistant" and added.runtime_reference is True and added.is_model_reply is False
    assert added.kind == "plugin_context" and added.content_ref == facts_ref
    assert len(enrichment.new_messages) == 1
    draft = enrichment.new_messages[0]
    assert draft.type == "message.reference"
    assert draft.payload["purpose"] == "node_round" and draft.payload["kind"] == "plugin_context"
    assert draft.payload["policy_decision_id"] == "dec:dispatch-1"
    assert draft.payload["source_refs"] == ["src:1"]
    assert draft.payload["runtime_reference"] is True and draft.payload["role"] == "assistant"
    assert draft.payload["content_ref"] == content_ref_to_dict(facts_ref)
    assert draft.event_id == added.source_event_id
    # provider via contributors list 与空 provider 也能消费
    class Contributor:
        async def provide(self, request: ContextSourceRequest) -> tuple[ContextSourceContribution, ...]:
            return (contribution,)
    provider2 = ContextSourceProvider(name="list", contributors=(Contributor(),))
    enrichment2 = await consumer.collect(request, provider=provider2)
    assert len(enrichment2.new_messages) == 1
    empty = await consumer.collect(request, provider=ContextSourceProvider())
    assert empty.new_messages == () and empty.messages == projected

    async def expect_error(contribution_item: ContextSourceContribution) -> None:
        async def bad(request: ContextSourceRequest) -> list[ContextSourceContribution]:
            return [contribution_item]
        with pytest.raises(PluginContractError):
            await consumer.collect(request, provider=ContextSourceProvider(provider=bad))

    await expect_error(ContextSourceContribution(
        message_id="m-bad-kind", kind="not_a_kind", content_ref=facts_ref, policy_decision_id="dec:1"))
    await expect_error(ContextSourceContribution(
        message_id="m-existing", kind="plugin_context", content_ref=facts_ref, policy_decision_id="dec:1"))
    missing_ref = ContextSourceContribution(
        message_id="m-missing-ref", kind="plugin_context", content_ref=facts_ref, policy_decision_id="")
    request_no_fallback = ContextSourceRequest(task_id=task_id, node_ref=node_ref, view=view,
                                               projected_messages=projected, purpose="node_round")
    async def bad_no_decision(request: ContextSourceRequest) -> list[ContextSourceContribution]:
        return [missing_ref]
    with pytest.raises(PluginContractError, match="policy_decision_id"):
        await consumer.collect(request_no_fallback, provider=ContextSourceProvider(provider=bad_no_decision))
    fake_ref = await store.put_content(b"temporary", encoding="utf-8", media_type="text/plain")
    from dataclasses import replace
    missing_blob = ContextSourceContribution(
        message_id="m-missing-blob", kind="plugin_context",
        content_ref=replace(fake_ref, digest="sha256:" + "9" * 64), policy_decision_id="dec:1")
    async def bad_missing(request: ContextSourceRequest) -> list[ContextSourceContribution]:
        return [missing_blob]
    with pytest.raises(PluginContractError, match="不可读"):
        await consumer.collect(request, provider=ContextSourceProvider(provider=bad_missing))


async def test_skill_loader_index_lazy_loading_validation_and_context_contributions(tmp_path: Path) -> None:
    sys_dir = tmp_path / "system"
    user_dir = tmp_path / "user"
    _write_skill(sys_dir / "auth-discovery", "---\nname: auth-discovery\ndescription: \"Auth discovery: forms, tokens\"\nowner: system\n---\n# Auth\nstep one\nstep two\n")
    _write_skill(user_dir / "custom-skill", "---\nname: custom-skill\ndescription: >\n  folded description\n  continues here\n---\nbody text\n")
    _write_skill(user_dir / "bad-dir-name", "---\nname: other-name\ndescription: mismatch\n---\nbody\n")
    _write_skill(user_dir / "no-frontmatter", "# missing\nbody\n")
    metadata, instructions = parse_skill_markdown(
        "---\nname: demo\ndescription: 'single quoted: value'\n---\n# Body\ntext\n")
    assert metadata["name"] == "demo" and metadata["description"] == "single quoted: value"
    assert instructions == "# Body\ntext"
    with pytest.raises(SkillValidationError):
        parse_skill_markdown("no frontmatter")

    registry = SkillRegistry()
    loader = SkillLoader(registry, sys_dir, user_dir)
    assert registry.names() == []  # 仅建索引时不加载正文
    index = loader.scan()
    assert [entry.name for entry in index.entries] == ["auth-discovery", "custom-skill"]
    by_name = {entry.name: entry for entry in index.entries}
    assert isinstance(by_name["auth-discovery"], SkillIndexEntry)
    assert by_name["auth-discovery"].kind is SkillKind.SYSTEM
    assert by_name["auth-discovery"].description == "Auth discovery: forms, tokens"
    assert by_name["auth-discovery"].metadata == {"owner": "system"}
    assert by_name["custom-skill"].kind is SkillKind.USER
    assert by_name["custom-skill"].description == "folded description continues here"
    assert not hasattr(index, "instructions")
    assert len(loader.errors) == 2  # 目录名不符与缺少 frontmatter 记录错误但整次扫描可用
    assert registry.names() == []

    # 按需加载：只加载请求的技能，不加载其他技能正文
    skill = loader.load_skill("custom-skill")
    assert isinstance(skill, Skill) and skill.instructions == "body text" and skill.kind is SkillKind.USER
    assert registry.names() == ["custom-skill"]
    assert registry.load_instructions("custom-skill") == "body text"
    system_skill = loader.load_skill("auth-discovery")
    assert system_skill.instructions == "# Auth\nstep one\nstep two"
    assert registry.names() == ["auth-discovery", "custom-skill"]
    assert loader.load_skill("custom-skill") is skill  # 已加载返回缓存登记项
    with pytest.raises(KeyError):
        loader.load_skill("missing")
    resolved = registry.resolve(["custom-skill"])
    assert [item.name for item in resolved] == ["custom-skill", "auth-discovery"]
    registry.disable("custom-skill")
    assert [item.name for item in registry.resolve(["custom-skill"])] == ["auth-discovery"]
    with pytest.raises(SystemSkillProtectedError):
        registry.disable("auth-discovery")
    with pytest.raises(SystemSkillProtectedError):
        registry.remove("auth-discovery")
    registry.enable("custom-skill")
    assert [item.name for item in registry.resolve(["custom-skill"])] == ["custom-skill", "auth-discovery"]
    assert [entry.name for entry in registry.index().entries] == ["auth-discovery", "custom-skill"]
    registry_errors = SkillRegistry()
    loader_errors = SkillLoader(registry_errors, tmp_path / "empty", tmp_path / "empty-user")
    assert loader_errors.load_all() == [] and loader_errors.errors == []

    # 技能文本作为 ContextSourceContribution 进入上下文，不授予工具/权限
    store, _backend, lease, input_ref = await _setup("task-skill-context")
    catalog = await skill_catalog_contribution(store, index.entries, policy_decision_id="dec:skill-ctx")
    instruction_contrib = await skill_instruction_contribution(store, system_skill,
                                                               policy_decision_id="dec:skill-ctx")
    assert catalog.kind == "skill_catalog" and catalog.message_id == "skill-catalog"
    assert catalog.source_refs == () and catalog.policy_decision_id == "dec:skill-ctx"
    catalog_text = (await store.get_content(catalog.content_ref)).decode("utf-8")
    assert "auth-discovery: Auth discovery: forms, tokens" in catalog_text
    assert "custom-skill: folded description continues here" in catalog_text
    assert instruction_contrib.kind == "skill_instructions"
    assert instruction_contrib.message_id == "skill-instructions:auth-discovery"
    assert await store.get_content(instruction_contrib.content_ref) == b"# Auth\nstep one\nstep two"
    provider = ContextSourceProvider(provider=lambda request: _async_return((catalog, instruction_contrib)))
    port = PluginContextPort(store, context_sources=provider, system_provider=lambda ctx: _async_return("SYS"),
                             binding_provider=lambda ctx: _async_return({"model": "m"}))
    node_ref = _node_ref("task-skill-context", input_ref)
    view = await store.load("task-skill-context")
    frame = await port.build(ContextRequest(
        task_id="task-skill-context", node_id="n1", branch_id="b1", visit=1, role="worker",
        stage="recon", owner_scope="target", target_url=TARGET, claim_generation=1,
        node_ref=node_ref, view=view, purpose="node_round", request_id="req-skill-1",
        facts={"policy_decision_id": "dec:fallback"},
    ))
    assert frame.tool_schema_digest == ""  # 未提供 plugin/tool_specs_provider
    kinds = [message.kind for message in frame.messages]
    assert "skill_catalog" in kinds and "skill_instructions" in kinds
    assert len(frame.new_messages) == 2
    assert [draft.payload["kind"] for draft in frame.new_messages] == ["skill_catalog", "skill_instructions"]


async def _async_return(value: Any) -> Any:
    return value


async def test_plugin_context_port_consumes_skills_as_context_without_granting_tools() -> None:
    task_id = "task-plugin-context"
    store, _backend, lease, input_ref = await _setup(task_id)
    fence = _fence(lease)
    node_ref = _node_ref(task_id, input_ref, allowed_tools=("echo",))
    policy = AllowPolicy()
    committer = PolicyCommitter(store, policy, timeout=2.0)
    catalog_ref = await store.put_content(b"- echo: ECHO ONLY", encoding="utf-8", media_type="text/plain")
    skill_ref = await store.put_content(b"Skill text mentions shell but grants nothing", encoding="utf-8",
                                        media_type="text/plain")
    async def source_provider(request: ContextSourceRequest) -> tuple[ContextSourceContribution, ...]:
        return (
            ContextSourceContribution("skill-catalog", "skill_catalog", catalog_ref,
                                      policy_decision_id="dec:ctx-source"),
            ContextSourceContribution("skill-instructions:demo", "skill_instructions", skill_ref,
                                      policy_decision_id="dec:ctx-source"),
        )
    sources = ContextSourceProvider(name="skills", provider=source_provider)
    echo_decl = ToolRegistration("echo", "Echo tool", {"type": "object", "properties": {"text": {"type": "string"}}})
    secret_decl = ToolRegistration("submit_node_intent", "Submit route intent", {"type": "object", "properties": {}})
    plugin = StaticHostPlugin(policy=policy, tools=(echo_decl, secret_decl), context_sources=sources)
    binding = {"model": "fake-model", "channel": "test", "tokenizer_digest": "sha256:" + "c" * 64,
               "max_output_tokens": 64}
    instruction_ref = await store.put_content(b"do the node task", encoding="utf-8", media_type="text/plain")
    context_port = PluginContextPort(
        store, plugin=plugin,
        system_provider=lambda ctx: _async_return("SYS: plugin context"),
        binding_provider=lambda ctx: _async_return(binding),
        instruction_provider=lambda ctx: _async_return(ContextInstruction("m-instruction-1", instruction_ref)),
    )
    # HostPlugin.tools() 是唯一声明来源：白名单只能收窄；与 specs 混用或未知工具 fail-closed
    assert [spec.name for spec in tool_specs_from_plugin(plugin)] == ["echo", "submit_node_intent"]
    assert [spec.name for spec in tool_specs_from_plugin(plugin, allowed_tools=("echo",))] == ["echo"]
    assert tool_schema_digest_from_plugin(plugin, allowed_tools=("echo",)) == digest_json([
        {"name": "echo", "description": "Echo tool",
         "parameters": {"type": "object", "properties": {"text": {"type": "string"}}}}
    ])
    with pytest.raises(PluginContractError):
        tool_specs_from_plugin(plugin, allowed_tools=("shell",))
    duplicate_plugin = StaticHostPlugin(policy=policy, tools=(echo_decl, echo_decl))
    with pytest.raises(PluginContractError):
        tool_specs_from_plugin(duplicate_plugin)
    tool_port = GuardedToolPort(store, committer, binder=NoopBinder(), executor=NoopExecutor(), plugin=plugin)
    assert [spec.name for spec in tool_port.tool_specs(node_ref)] == ["echo"]
    unrestricted = NodeRef(task_id=task_id, node_id="n2", branch_id="b1", visit=1, node_type="worker_node",
                           role="worker", stage="recon", owner_scope="target", target_url=TARGET,
                           allowed_tools=None)
    assert [spec.name for spec in tool_port.tool_specs(unrestricted)] == ["echo", "submit_node_intent"]
    with pytest.raises(PluginContractError):
        tool_port.tool_specs(NodeRef(task_id=task_id, node_id="n2", branch_id="b1", visit=1,
                                     node_type="worker_node", role="worker", stage="recon",
                                     owner_scope="target", target_url=TARGET, allowed_tools=("shell",)))
    with pytest.raises(ValueError):
        GuardedToolPort(store, committer, [ToolSpec("echo")], binder=NoopBinder(), executor=NoopExecutor(),
                        plugin=plugin)

    model = FakeModel([ModelResponse(content="skill-aware final answer", finish_reason="stop",
                                     usage={"prompt_tokens": 20, "completion_tokens": 5, "total_tokens": 25,
                                            "model": "fake-model"})])
    session = RuntimeNodeSession(store, model, tool_port, context_port, committer, timeout=2.0)
    outcome = await session.run(node_ref, fence)
    assert outcome.status == "completed" and outcome.model_rounds == 1
    assert len(model.calls) == 1
    request = model.calls[0]
    assert [spec.name for spec in request.tools] == ["echo"]
    assert request.tool_schema_digest == tool_schema_digest_from_plugin(plugin, allowed_tools=("echo",))
    assert request.system_prompt == "SYS: plugin context"
    assert request.binding == binding and request.bind_digest == digest_json(binding)
    assert [message.role for message in request.messages] == ["system", "assistant", "assistant", "user"]
    assert [message.kind for message in request.messages[1:3]] == ["skill_catalog", "skill_instructions"]
    assert request.messages[1].runtime_reference is True and request.messages[2].runtime_reference is True
    assert request.messages[3].message_id == "m-instruction-1"
    view = await store.load(task_id)
    reference_events = [event for event in view.history if event.type == "message.reference"]
    assert [event.payload["kind"] for event in reference_events] == ["skill_catalog", "skill_instructions"]
    assert all(event.payload["policy_decision_id"] == "dec:ctx-source" for event in reference_events)
    assert all(event.payload["purpose"] == "node_round" for event in reference_events)
    instruction_events = [event for event in view.history if event.type == "message.instruction"]
    assert len(instruction_events) == 1 and instruction_events[0].payload["source"] == "runtime_instruction"
    # 即使技能正文提及 shell，节点工具视图与模型请求仍只有 HostPlugin.tools() ∩ allowed_tools 的 echo
    assert [spec.name for spec in tool_port.tool_specs(node_ref)] == ["echo"]
    projected = EventMessageProjector(system_prompt="SYS: plugin context").project(view, node_id="n1", visit=1)
    assert [message.role for message in projected] == ["system", "assistant", "assistant", "user", "assistant"]
    assert any(message.kind == "skill_instructions" for message in projected)
    assert [name for name, _ in policy.calls if name == "context"] == ["context"]

