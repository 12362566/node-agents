"""树存档仅持久化策略数据。先恢复授权，后核对游标、交付和就绪状态。"""
from __future__ import annotations

from copy import deepcopy
from typing import TYPE_CHECKING, Any
from uuid import UUID

from agent.arrange.auto_node.node_state import NodeState
from agent.arrange.tree.policy import TreePolicy, check_grant, selected_result, source_ids
from agent.arrange.tree.state import REPORTS, Branch, NodeMode, TreeRoot
from agent.arrange.tree.trigger import TRIGGER_KINDS
from agent.nodes.contract import require_contract
from agent.nodes.nodes import NodeOutcome, NodeResult
from task_mgr.checkpoint import TaskCheckpoint, _validate_checkpoint_value
from task_mgr.status import TaskStatus

if TYPE_CHECKING:
    from agent.arrange.tree.main import TreeArrange


def export_tree(tree: TreeArrange) -> dict[str, Any]:
    branches = {}
    for key, b in tree.branches.items():
        r = tree.records[key]
        branches[str(key)] = {
            "parent": str(b.parent) if b.parent else None, "mode": b.mode.value,
            "inbox": deepcopy(b.inbox), "sequence": b.sequence, "waiting": b.waiting, "held": b.held,
            "progress": b.progress, "partial": b.partial, "selected": list(map(str, b.selected)),
            "sources": list(map(str, r.join_sources)), "field": b.source_field,
            "pending_outcome": r.pending_outcome, "limit_proposal": r.limit_proposal,
        }
    triggers = {str(t.trigger_id): {"creator": str(t.creator_id), "target": str(t.target_id), "mode": t.mode}
                for t in tree.pending_triggers()}
    return {"mode": "tree", "version": 1, "objective": tree.initial_inputs,
            "first_node": tree.first_node.__name__, "ready": list(map(str, tree.ready)),
            "branches": branches, "triggers": triggers,
            "consumed_triggers": sorted(map(str, tree.consumed_trigger_ids))}


def check_header(state: dict[str, Any], first_node: type) -> None:
    if state.get("mode") != "tree":
        raise ValueError("编排模式不匹配：需要 TreeArrange 存档")
    if type(state.get("version")) is not int or state["version"] != 1:
        raise ValueError("未知的 TreeArrange 存档版本")
    if state.get("first_node") != first_node.__name__:
        raise ValueError("首个业务节点类型与树存档不匹配")


def _branch(data: dict[str, Any]) -> Branch:
    if (type(data["held"]) is not bool or type(data["partial"]) is not bool
            or not isinstance(data["progress"], str) or not isinstance(data["inbox"], list)
            or type(data["sequence"]) is not int or data["sequence"] < 0
            or data["waiting"] not in (None, "event", "children", "topic")):
        raise ValueError("无效的树控制状态")
    return Branch(parent=UUID(data["parent"]) if data["parent"] is not None else None,
                  mode=NodeMode(data["mode"]), held=data["held"], waiting=data["waiting"],
                  progress=data["progress"], partial=data["partial"], source_field=data["field"],
                  sequence=data["sequence"], inbox=deepcopy(data["inbox"]))


def prepare_tree(tree: TreeArrange, checkpoint: TaskCheckpoint) -> None:
    """Task.restore 会按实例契约校验工具回执；只授予该角色原本拥有的能力。"""
    state: dict[str, Any] = checkpoint.arrange_state
    check_header(state, tree.first_node)
    data = state.get("branches")
    if (not isinstance(data, dict) or set(data) != set(map(str, tree.records))
            or len(data) != len(checkpoint.nodes)):
        raise ValueError("树记录与节点集合不匹配")
    tree.initial_inputs = state.get("objective")
    running = []
    try:
        for entry in checkpoint.nodes:
            key = entry.node_id
            item = data[str(key)]
            b = _branch(item)
            record = tree.records[key]
            record.create_parent = b.parent
            if b.parent is None:
                if tree.branches or record.node_cls is not TreeRoot or b.mode is not NodeMode.MANAGER:
                    raise ValueError("树必须有唯一内置管理根")
                tree.root_id = key
            else:
                # Task 按创建顺序写入。父节点必须已出现，同时排除环、自指和孤儿。
                if b.parent not in tree.branches:
                    raise ValueError("树的父边无效")
                check_grant(tree, b.parent, record.node_cls, b.mode)
                tree.branches[b.parent].children.append(key)
            tree.branches[key] = b
            require_contract(record.node_cls).check_inputs(entry.inputs)
            record.pending_outcome = item["pending_outcome"]
            record.limit_proposal = item["limit_proposal"]
            if entry.state is NodeState.RUNNING and not b.held and not b.waiting:
                running.append(key)
            TreePolicy(tree, tree.nodes[key], b).bind()
        ready = state["ready"]
        if not isinstance(ready, list):
            raise ValueError("就绪列表格式错误")
        for key in [*running, *(UUID(k) for k in ready)]:
            if key not in tree.branches or key in tree.ready:
                raise ValueError("就绪节点重复或不存在")
            tree.ready[key] = None
    except (KeyError, TypeError, AttributeError) as exc:
        raise ValueError("树检查点结构不完整") from exc


def _check_inbox(tree: TreeArrange, key: UUID, unread: set[UUID]) -> None:
    b = tree.branches[key]
    last = 0
    for message in b.inbox:
        seq, kind, sender = message["seq"], message["kind"], message["sender"]
        if type(seq) is not int or not last < seq <= b.sequence or "data" not in message:
            raise ValueError("收件箱序号无效")
        last = seq
        if kind in ("external.trigger", "external.goal"):
            allowed = sender is None
        elif kind in TRIGGER_KINDS.values():
            data = message["data"]
            if not isinstance(data, dict) or set(data) != {"trigger_id", "payload"}:
                raise ValueError("触发器消息格式无效")
            _validate_checkpoint_value(data["payload"], path="trigger.payload")
            trigger_id = UUID(data["trigger_id"])
            allowed = sender in (str(key), str(tree.root_id)) and trigger_id not in unread
            unread.add(trigger_id)
        elif kind in ("parent.message", "parent.update_goal", "parent.request_report"):
            allowed = b.parent is not None and sender == str(b.parent)
        elif isinstance(kind, str) and kind.startswith("child.") and kind[6:] in (
                *REPORTS, "started", "finished", "limited", "paused", "partial", "failed", "terminated"):
            allowed = UUID(sender) in b.children
        else:
            allowed = False
        if not allowed:
            raise ValueError("树收件箱事件越界")


def _check_record(tree: TreeArrange, key: UUID, data: dict[str, Any]) -> None:
    record, b = tree.records[key], tree.branches[key]
    if record.state is NodeState.FORKED or (b.partial and (record.state is not NodeState.ABORTED
            or not isinstance(record.result, dict) or record.result.get("partial") is not True)):
        raise ValueError("树节点终态错误")
    if not record.active and (b.held or b.waiting or not tree.settled(key)):
        raise ValueError("已结束的分支仍有等待或未完成子节点")
    if b.waiting and (record.state is not NodeState.PAUSED or (b.waiting == "children" and not b.children)):
        raise ValueError("树等待条件无效")
    if b.waiting == "topic":
        box = tree.nodes[key].mailbox
        if not box or not box.topics or b.mode is NodeMode.MANAGER:
            raise ValueError("树节点缺少主题订阅或无权等待")
    queued = key in tree.ready
    if (queued and (not record.active or b.held or b.waiting)) or (
            record.state in (NodeState.PENDING, NodeState.PAUSED) and not (queued or b.held or b.waiting)):
        raise ValueError("树就绪与暂停状态不一致")
    pending = record.pending_outcome
    if record.active:
        # 丢失待交接标记会让已返回的业务再次运行。到限续租后旧提案已清空。
        limited = record.state is NodeState.LIMITED and not queued
        if ((record.result is not None) != (pending == "finished")
                or (record.limit_proposal is not None) != (pending == "limited" or limited)):
            raise ValueError("交付或到限提案与待交接状态不一致")
    if pending is not None and (pending not in ("finished", "limited") or record.state is not NodeState.PAUSED
                                or not queued):
        raise ValueError("无效的待交接状态")
    if not isinstance(data["sources"], list) or not isinstance(data["selected"], list):
        raise ValueError("无效的来源列表")
    if data["sources"] or b.source_field is not None:
        if b.parent is None or not isinstance(b.source_field, str) or not isinstance(record.inputs, dict):
            raise ValueError("无效的复核来源")
        refs = source_ids(tree, b.parent, data["sources"], 2)
        siblings = tree.branches[b.parent].children
        if (not set(refs).issubset(siblings[:siblings.index(key)])
                or record.inputs.get(b.source_field) != selected_result(tree, refs)):
            raise ValueError("复核输入与已完成来源不一致")
        record.join_sources = refs
    if data["selected"]:
        b.selected = source_ids(tree, key, data["selected"], 1)
        if b.mode is NodeMode.WORKER or not tree.settled(key) or b.waiting:
            raise ValueError("当前分支不能选择交付")
    if record.finished or pending == "finished":
        result = tree.nodes[key].check_result(NodeResult(NodeOutcome.FINISHED, record.result))
        if result.outcome is not NodeOutcome.FINISHED or not tree.settled(key):
            raise ValueError("无效的树节点交付")
        if b.mode is NodeMode.MANAGER and not b.selected:
            raise ValueError("管理者缺少交付来源")
        if b.selected and record.result != selected_result(tree, b.selected):
            raise ValueError("交付与选定来源不一致")


def _restore_triggers(tree: TreeArrange, state: dict[str, Any], unread: set[UUID]) -> None:
    # 早期 v1 存档没有这两个字段。新版不能单独缺失消费记录。
    triggers = state.get("triggers", {})
    consumed = state.get("consumed_triggers", [])
    if (not isinstance(triggers, dict) or not isinstance(consumed, list)
            or ("triggers" in state) != ("consumed_triggers" in state)):
        raise ValueError("触发器登记或消费记录格式无效")
    used = {UUID(address) for address in consumed}
    if len(used) != len(consumed) or not used.isdisjoint(tree.records) or not unread.issubset(used):
        raise ValueError("触发器消费记录与节点或未读消息不一致")
    tree.consumed_trigger_ids = used
    for address, item in triggers.items():
        if not isinstance(item, dict) or set(item) != {"creator", "target", "mode"}:
            raise ValueError("触发器记录格式无效")
        tree.register_trigger(UUID(address), UUID(item["creator"]), UUID(item["target"]), item["mode"])


def validate_tree(tree: TreeArrange, state: dict[str, Any]) -> None:
    if tree.task is not None and tree.task.status is TaskStatus.TERMINATED:
        tree.stopped = True
    unread: set[UUID] = set()
    try:
        for key in tree.records:
            _check_record(tree, key, state["branches"][str(key)])
            _check_inbox(tree, key, unread)
            tree._wake_if_ready(key)
        # 全部节点的交接状态和未读回执确定后，才能核对待触发项。
        _restore_triggers(tree, state, unread)
    except (KeyError, TypeError, AttributeError) as exc:
        raise ValueError("树状态无效") from exc
    if tree.task is not None and tree.task.status is TaskStatus.COMPLETED and not tree.is_done():
        raise ValueError("已完成任务缺少合格根交付")
