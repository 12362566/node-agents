"""agent_core.arrange：TreeArrange 内嵌 AutoNode 的共享运行时编排与硬性策略扩展点。"""
from __future__ import annotations

from .auto_node import AutoNode, catalog_allows, decision_payload
from .contracts import (
    ALLOWED_OWNER_SCOPES, ALLOWED_STAGES, ARRANGE_SNAPSHOT_SCHEMA, ArrangementError,
    ArrangementRecovery, BRANCH_KINDS, BranchOutcome, BranchRef, CONTROL_KINDS, CONTROL_SCOPES,
    ControlOutcome, ControlRequestRecord, DECISION_KINDS, DecisionDraft, DecisionError, DeliveryRef,
    NextOutcome, NodeResultOutcome, ObligationSatisfaction, PolicyRejectedError, ROOT_BRANCH_ID,
    ROOT_NODE_ID, RejectedDecision, TaskOutcome, WaitOutcome, normalize_decision,
)
from .policy_batch import ArrangementPolicy, HookEvaluation, denied_evaluation, plan_obligations
from .runtime import EventSequencer, RuntimeConcurrency, Snapshotter, TaskRuntime
from .state import (
    ACTIVE_NODE_STATUSES, ArrangementState, BranchRecord, ControlRequestInfo, ControlState,
    DeliveryRecord, NodeRecord, arrangement_snapshot_state,
)
from .tree import ROOT_ACTIONS, TreeArrange

__all__ = [
    "ALLOWED_OWNER_SCOPES", "ALLOWED_STAGES", "ARRANGE_SNAPSHOT_SCHEMA", "ACTIVE_NODE_STATUSES",
    "ArrangementError", "ArrangementPolicy", "ArrangementRecovery", "ArrangementState",
    "AutoNode", "BRANCH_KINDS", "BranchOutcome", "BranchRecord", "BranchRef", "CONTROL_KINDS",
    "CONTROL_SCOPES", "ControlOutcome", "ControlRequestInfo", "ControlRequestRecord", "ControlState",
    "DECISION_KINDS", "DecisionDraft", "DecisionError", "DeliveryRecord", "DeliveryRef",
    "EventSequencer", "HookEvaluation", "NextOutcome", "NodeRecord", "NodeResultOutcome",
    "ObligationSatisfaction", "PolicyRejectedError", "ROOT_ACTIONS", "ROOT_BRANCH_ID",
    "ROOT_NODE_ID", "RejectedDecision", "RuntimeConcurrency", "Snapshotter", "TaskOutcome",
    "TaskRuntime", "TreeArrange", "WaitOutcome", "arrangement_snapshot_state", "catalog_allows",
    "decision_payload", "denied_evaluation", "normalize_decision", "plan_obligations",
]
