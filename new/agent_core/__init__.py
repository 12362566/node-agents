"""agent_core：独立于产品的可注入事务任务运行时内核。"""
from __future__ import annotations

__version__ = "0.2.10"

from .arrange import (
    ArrangementError, ArrangementPolicy, ArrangementRecovery, ArrangementState, AutoNode, BranchOutcome,
    BranchRef, ControlOutcome, ControlRequestRecord, DecisionDraft, DecisionError, DeliveryRef,
    EventSequencer, HookEvaluation, NextOutcome, NodeResultOutcome, ObligationSatisfaction,
    PolicyRejectedError, RejectedDecision, RuntimeConcurrency, Snapshotter, TaskOutcome, TaskRuntime,
    TreeArrange, WaitOutcome, arrangement_snapshot_state, normalize_decision,
)
from .contracts import (
    ClaimLease, CommittedEvent, ContentReader, ContentRef, EventDraft, IssuedClaimLease, JsonValue,
    NodeContext, NodeFrontierReport, NodeOutcome, NodeRef, ProjectedMessage, PublicEvent, PublicEventPage, RecoveryReport,
    TaskSnapshot, TaskView, WriteFence, canonical_json_bytes, content_ref_from_dict, content_ref_to_dict,
    digest_bytes, digest_json, ensure_json, is_content_ref_shape, make_snapshot, normalize_json,
    require_digest, sha256_hex, snapshot_fingerprint, utc_now_iso, validate_snapshot_state,
)
from .auxiliary import (
    AUXILIARY_MODEL_PURPOSES, AuxiliaryModelCaller, AuxiliaryModelFailure, AuxiliaryModelOutcome,
    ModelCallSite,
)
from .compression import (
    BudgetReservation, CompressionCommitResult, CompressionError, CompressionKernel, CompressionPlan,
    CompressionProtection, CompressionProtectionRequest, CompressionWorkflowResult, ContextBudget,
    TokenCounter, default_token_counter,
)
from .context import (
    BindingProvider, ContextInstruction, InstructionProvider, PluginContextPort, SystemProvider,
    ToolSchemaDigestProvider,
)
from .context_sources import (
    ContextEnrichment, ContextSourceConsumer, ContextSourceContribution, ContextSourceContributor,
    ContextSourceProvider, ContextSourceRequest,
)
from .errors import (
    AgentCoreError, BackendRevisionConflict, ClaimBindingError, ContentIntegrityError, ContextIntegrityError,
    EventConflictError, EventValidationError, IdempotencyConflictError, InvalidObligationError,
    ObligationConflictError, PluginContractError, PolicyError, ProjectionError, RecoveryError,
    ComponentStateError, SecretLeakError, SeqConflictError, SnapshotValidationError, StaleClaimError, TaskAlreadyExistsError,
    TaskNotFoundError, TaskStoreConflictError, ToolConflictError, UnknownCursorError, VersionConflictError,
)
from .events import (
    BUILTIN_EVENT_CONTRACTS, MESSAGE_INSTRUCTION_SOURCES, MESSAGE_REFERENCE_KINDS, MODEL_PURPOSES,
    EventContract, EventRegistry, NotificationBus, PublicEventContract, build_default_event_registry,
)
from .cursors import OpaqueCursorCodec, decode_opaque_cursor, encode_opaque_cursor
from .guard import PolicyCommitResult, PolicyCommitter
from .obligations import ObligationLedger, ObligationRecord, build_satisfaction_draft, obligation_id_for
from .plugins import (
    ContextSourceProvider, DeterministicPluginRunner, HostNodeCatalog, HostPlugin, HostServices,
    ModelBinding, ModelBindingContext, NodeContract, NodeTypeRegistration, PluginMutation, PluginNode,
    PluginNodeContext, PluginNodeContract, PluginNodeOutcome, PluginTableRegistration, PluginToolCatalog,
    ProjectionRegistration, StaticHostPlugin, TaskStoreReader, ToolRegistration,
    enforce_node_contract_tools, tool_schema_digest_from_plugin, tool_specs_from_plugin,
    CallerCheck, ClientProxy, ClientProxyHandle, Mount, Plugin, PluginCallRequest, PluginRegistry,
    ScopeCallerCheck, TaskServer, current_call_scope, current_claim_generation, current_task_store,
    current_write_fence, diff_plugins, get_client, missing_plugins, read_peer_credentials,
    recover_plugin_calls, resolve_plugins,
)
from .driver import ArrangementLoop, ControlTurnResult, TaskDriver, TaskDriverError, TaskDriverPorts
from .node_protocol import (
    NodeMessageRecord, build_node_stopped_draft, build_operator_message_draft,
    find_message_event, operator_message_event_id, operator_message_sequence,
    project_node_conversation,
)
from .node_read import (
    NODE_RECORD_KINDS, NODE_RECORD_PAGE_DEFAULT_CHARS, NODE_RECORD_PAGE_MAX_CHARS, ClaimBinding,
    NodeClaimBinding, ResolvedNodeClaim, bind_node_claim, canonical_record_json,
    current_node_claim_binding, node_claim_scope, obligations_record, page_canonical_record,
    read_bound_canonical_page, read_node_record, read_node_record_page, reference_hash,
    match_current_node_claim, require_current_node_claim, reset_node_claim, resolve_node_claim,
)
from .node_result import (
    commit_node_result, existing_node_frontier, make_node_finished_draft,
    make_node_frontier_draft, make_node_limited_draft, node_frontiers_from_view,
    outcome_from_frontier,
)
from .policy import (
    AllowedNodeSpec, CompletionRequest, ContextRequest, ControlRequest, Decision, DispatchRequest,
    HOOK_METHODS, HostPolicy, NextNodeRequest, NodeCatalog, NodeResultRequest, ObligationProof,
    ObligationProofBinding, ObligationRequest, PolicyEngine, PolicyResult, StaticNodeCatalog,
    ToolEffectRequest, sanitize_error_message,
)
from .projections import CompressionOverlay, EventMessageProjector, EventPublicProjector, MessageProjection
from .public_projection import (
    DEFAULT_PUBLIC_EVENT_MAPPINGS, INTERNAL_ONLY, PublicEventDraft, PublicEventFilter, PublicEventHandler,
    PublicProjectionContext, default_business_write_mapper, default_canonical_public_mapper,
)
from .session import (
    BoundToolCall, ContextFrame, ContextPort, GuardedToolPort, ModelPort, ModelRequest, ModelResponse,
    ModelToolCall, NodeSession, RuntimeNodeSession, ToolBinder, ToolCall, ToolExecutionResult,
    ToolExecutor, ToolInvocationContext, ToolObservation, ToolObservationContext, ToolPort, ToolSpec,
    ToolTransportResult, recover_task,
)
from .skills import (
    Skill, SkillIndex, SkillIndexEntry, SkillKind, SkillLoader, SkillRegistry, SkillValidationError,
    SystemSkillProtectedError, parse_skill_markdown, skill_catalog_contribution,
    skill_instruction_contribution, validate_skill_metadata,
)
from .task_store import (
    TERMINAL_TASK_STATUSES, BackendTransaction, ClaimNextResult, ClaimNotification, FileTaskStoreBackend,
    InMemoryTaskStoreBackend, NON_CLAIMABLE_TASK_STATUSES, PluginWriteRecord, StoredClaim,
    TaskQueueEntry, TaskQueueRecord, TaskQueueView, TaskRecord, TaskStore, TaskStoreBackend,
    TaskTransaction, TransactionalTaskStore, derive_task_queue_state, derive_task_status,
)
from .timeline import (
    ModelRequestDetail, ModelRequestDetailPage, ModelRequestEventRecord, ModelTimelineItem,
    ModelTimelinePage, ResolvedModelMessage, load_model_request_details, load_model_timeline,
    project_model_request_detail, project_model_request_details, project_model_timeline,
)

__all__ = [
    "__version__", "TaskDriverPorts", "TaskDriverError", "TaskDriver", "ControlTurnResult", "enforce_node_contract_tools", "derive_task_queue_state", "NON_CLAIMABLE_TASK_STATUSES", "ClaimNotification",
    "CallerCheck", "ClientProxy", "ClientProxyHandle", "Mount", "Plugin", "PluginCallRequest",
    "PluginRegistry", "ScopeCallerCheck", "TaskServer", "current_call_scope",
    "current_claim_generation", "current_task_store", "current_write_fence", "diff_plugins",
    "get_client", "missing_plugins", "read_peer_credentials", "recover_plugin_calls",
    "resolve_plugins",
    "AgentCoreError", "BackendRevisionConflict", "BUILTIN_EVENT_CONTRACTS", "BackendTransaction",
    "ClaimLease", "CommittedEvent", "ContentIntegrityError", "ContentReader", "ContentRef",
    "ContextIntegrityError", "EventConflictError", "EventContract", "EventDraft", "EventMessageProjector", "EventPublicProjector", "EventRegistry",
    "EventValidationError", "FileTaskStoreBackend", "IdempotencyConflictError",
    "OpaqueCursorCodec", "decode_opaque_cursor", "encode_opaque_cursor",
    "CompressionOverlay", "MessageProjection", "PublicEventContract",
    "DEFAULT_PUBLIC_EVENT_MAPPINGS", "INTERNAL_ONLY", "PublicEventDraft", "PublicEventFilter",
    "PublicEventHandler", "PublicProjectionContext", "default_business_write_mapper",
    "default_canonical_public_mapper",
    "ModelRequestDetail", "ModelRequestDetailPage", "ModelRequestEventRecord", "ModelTimelineItem",
    "ModelTimelinePage", "ResolvedModelMessage", "load_model_request_details", "load_model_timeline",
    "project_model_request_detail", "project_model_request_details", "project_model_timeline",
    "InMemoryTaskStoreBackend", "InvalidObligationError", "IssuedClaimLease", "JsonValue",
    "NodeContext", "NodeFrontierReport", "NodeOutcome", "NodeRef", "NotificationBus", "ObligationConflictError",
    "PluginContractError", "PluginWriteRecord", "PolicyError", "ProjectedMessage", "ProjectionError", "EventMessageProjector", "EventPublicProjector",
    "PublicEvent", "PublicEventPage", "RecoveryError", "RecoveryReport", "SecretLeakError",
    "ComponentStateError", "SeqConflictError", "SnapshotValidationError", "StaleClaimError", "StoredClaim",
    "TaskAlreadyExistsError", "TaskNotFoundError", "TaskRecord", "TaskSnapshot", "TaskStore",
    "TaskStoreBackend", "TaskStoreConflictError", "TaskTransaction", "TaskView", "ToolConflictError",
    "TransactionalTaskStore", "UnknownCursorError", "VersionConflictError", "WriteFence",
    "TERMINAL_TASK_STATUSES", "ClaimNextResult", "TaskQueueEntry", "TaskQueueRecord", "TaskQueueView",
    "derive_task_status",
    "AUXILIARY_MODEL_PURPOSES", "AuxiliaryModelCaller", "AuxiliaryModelFailure", "AuxiliaryModelOutcome",
    "ModelCallSite", "BudgetReservation", "CompressionCommitResult", "CompressionError",
    "CompressionKernel", "CompressionPlan", "CompressionProtection", "CompressionProtectionRequest",
    "CompressionWorkflowResult", "ContextBudget", "TokenCounter", "default_token_counter",
    "BindingProvider", "ContextInstruction", "InstructionProvider", "PluginContextPort", "SystemProvider",
    "ToolSchemaDigestProvider", "ContextEnrichment", "ContextSourceConsumer",
    "ContextSourceContribution", "ContextSourceContributor", "ContextSourceProvider", "ContextSourceRequest",
    "MESSAGE_INSTRUCTION_SOURCES", "MESSAGE_REFERENCE_KINDS", "MODEL_PURPOSES",
    "PluginToolCatalog", "tool_schema_digest_from_plugin", "tool_specs_from_plugin",
    "Skill", "SkillIndex", "SkillIndexEntry", "SkillKind", "SkillLoader", "SkillRegistry",
    "SkillValidationError", "SystemSkillProtectedError", "parse_skill_markdown",
    "skill_catalog_contribution", "skill_instruction_contribution", "validate_skill_metadata",
    "ArrangementError", "ArrangementLoop", "ArrangementPolicy", "ArrangementRecovery", "ArrangementState", "AutoNode",
    "BranchOutcome", "BranchRef", "ControlOutcome", "ControlRequestRecord", "DecisionDraft",
    "DecisionError", "DeliveryRef", "EventSequencer", "HookEvaluation", "NextOutcome",
    "NodeResultOutcome", "ObligationSatisfaction", "PolicyRejectedError", "RejectedDecision",
    "RuntimeConcurrency", "Snapshotter", "TaskOutcome", "TaskRuntime", "TreeArrange", "WaitOutcome",
    "arrangement_snapshot_state", "normalize_decision",
    "build_default_event_registry", "canonical_json_bytes", "content_ref_from_dict",
    "content_ref_to_dict", "digest_bytes", "digest_json", "ensure_json", "is_content_ref_shape",
    "make_snapshot", "normalize_json", "require_digest", "sha256_hex", "snapshot_fingerprint",
    "utc_now_iso", "validate_snapshot_state",
    "AllowedNodeSpec", "CompletionRequest", "ContextRequest", "ContextSourceProvider", "ControlRequest", "Decision", "DeterministicPluginRunner", "DispatchRequest", "HOOK_METHODS", "HostNodeCatalog", "HostPolicy", "HostPlugin", "HostServices", "ModelBinding", "ModelBindingContext", "NextNodeRequest", "NodeCatalog", "NodeContract", "NodeResultRequest", "NodeTypeRegistration", "ObligationLedger", "ObligationProof", "ObligationProofBinding", "ObligationRecord", "ObligationRequest", "PluginMutation", "PluginNode", "PluginNodeContext", "PluginNodeContract", "PluginNodeOutcome", "PluginTableRegistration", "PolicyCommitResult", "PolicyCommitter", "PolicyEngine", "PolicyResult", "ProjectionRegistration", "StaticHostPlugin", "StaticNodeCatalog", "TaskStoreReader", "ToolEffectRequest", "ToolObservation", "ToolObservationContext", "ToolRegistration", "build_satisfaction_draft", "commit_node_result", "existing_node_frontier", "make_node_finished_draft", "make_node_frontier_draft", "make_node_limited_draft", "node_frontiers_from_view", "obligation_id_for", "outcome_from_frontier", "sanitize_error_message",
    "ClaimBindingError", "ClaimBinding", "NodeClaimBinding", "ResolvedNodeClaim", "NODE_RECORD_KINDS",
    "NODE_RECORD_PAGE_DEFAULT_CHARS", "NODE_RECORD_PAGE_MAX_CHARS", "bind_node_claim",
    "canonical_record_json", "current_node_claim_binding", "node_claim_scope", "obligations_record",
    "page_canonical_record", "read_bound_canonical_page", "read_node_record", "read_node_record_page",
    "reference_hash", "match_current_node_claim", "require_current_node_claim",
    "reset_node_claim", "resolve_node_claim",
    "NodeMessageRecord", "build_node_stopped_draft", "build_operator_message_draft",
    "find_message_event", "operator_message_event_id", "operator_message_sequence",
    "project_node_conversation",
]
