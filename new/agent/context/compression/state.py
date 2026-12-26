"""节点的持久压缩账本。每次写入与业务消息共用 checkpoint_lock。"""
from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import asdict, dataclass, field, fields, replace
from typing import TYPE_CHECKING, Any
from uuid import uuid4

from agent.context.types import Message
from .counter import TokenCounter
from .policy import BlockState, Owner, Targets
from .view import incomplete_groups

if TYPE_CHECKING:
    from agent.nodes.nodes import Node, NodeCursor
    from task_mgr.checkpoint import CheckpointValue


def legacy(message: Message, counter: TokenCounter) -> BlockState:
    return BlockState(source="legacy", original_tokens=counter.message_cost(message), pins=("legacy",))


@dataclass
class BlockLedger:
    blocks: list[BlockState] = field(default_factory=list)
    revision: int = 0
    post_round_through: int = 0

    def sync(self, node: Node, counter: TokenCounter) -> None:
        """构造参数或兼容入口传入的裸历史没有可信来源，不按正文猜归属。"""
        if len(self.blocks) > len(node.context):
            raise ValueError("conversation 与压缩块数量不一致")
        if len(self.blocks) < len(node.context):
            self.blocks.extend(legacy(msg, counter) for msg in node.context[len(self.blocks):])
            self.revision += 1

    def tool_state(self, message: Message, name: str, pins: tuple[str, ...], counter: TokenCounter) -> BlockState:
        if not self.blocks or not self.blocks[-1].group_id:
            return legacy(message, counter)
        parent = self.blocks[-1]
        return BlockState(source="tool", group_id=parent.group_id, tool_name=name, pins=pins,
                          round_start=parent.round_end, round_end=parent.round_end,
                          original_tokens=counter.message_cost(message))

    def append(self, node: Node, counter: TokenCounter, message: Message, source: str, *,
               name: str = "", pins: tuple[str, ...] = ()) -> None:
        with node.checkpoint_lock:
            self.sync(node, counter)
            if source == "tool":
                state = self.tool_state(message, name, pins, counter)
            elif source == "assistant":
                r = node.cursor.model_round
                group = uuid4().hex if message.get("tool_calls") else None
                state = BlockState(source=source, original_tokens=counter.message_cost(message), group_id=group,
                                   round_start=r, round_end=r, pins=() if group else ("delivery",))
                for i in range(len(self.blocks) - 1, -1, -1):
                    row = self.blocks[i]
                    if "unconsumed" not in row.pins:
                        break
                    self.blocks[i] = replace(row, round_start=r, round_end=r,
                                             pins=tuple(p for p in row.pins if p != "unconsumed"))
            else:
                if source == "input" and not node.cursor.inputs_delivered and node.cursor.model_round == 0:
                    pins += ("task",)
                state = BlockState(source=source, original_tokens=counter.message_cost(message),
                                   pins=pins + ("unconsumed",))
            node.context.append(message)
            self.blocks.append(state)
            self.revision += 1

    def reserve(self, revision: int, targets: Targets, model_round: int) -> bool:
        if self.revision != revision or not targets:
            return False
        wanted = set(targets)
        indices = [i for i, b in enumerate(self.blocks) if (b.id, b.version) in wanted]
        if len(indices) != len(targets) or any(self.blocks[i].last_attempt_round == model_round for i in indices):
            return False
        for i in indices:
            self.blocks[i] = replace(self.blocks[i], last_attempt_round=model_round)
        return True

    def export(self, extra: BlockState | None = None) -> dict[str, CheckpointValue]:
        rows: list[CheckpointValue] = []
        for row in self.blocks if extra is None else [*self.blocks, extra]:
            data = asdict(row)
            data["pins"] = list(row.pins)
            rows.append(data)
        return {"schema_version": 1, "revision": self.revision,
                "post_round_through": self.post_round_through, "blocks": rows}

    @classmethod
    def restore(cls, state: Mapping[str, CheckpointValue], messages: list[Message],
                cursor: NodeCursor, counter: TokenCounter) -> BlockLedger:
        r = cursor.model_round
        last = max(0, r - bool(cursor.pending_tool_calls))
        if "compression" not in state:
            return cls([legacy(m, counter) for m in messages], post_round_through=last)
        data, rows = compression_envelope(state["compression"], len(messages))
        revision = _int(data.get("revision"), "compression.revision")
        through = _int(data.get("post_round_through"), "compression.post_round_through")
        if r < 0 or through > last:
            raise ValueError("compression.post_round_through: 水位超过已完成回合")
        blocks: list[BlockState] = []
        seen: set[str] = set()
        for i, (row, msg) in enumerate(zip(rows, messages)):
            path = f"compression.blocks[{i}]"
            block = _read_block(row, msg, r, path)
            if block.id in seen:
                raise ValueError(f"{path}.id: 标识重复")
            seen.add(block.id)
            blocks.append(block)
        try:
            waiting = incomplete_groups(messages, blocks)
        except ValueError as exc:
            raise ValueError(f"compression.blocks.group_id: {exc}") from exc
        pending = cursor.pending_tool_calls
        if waiting or any(b.source != "legacy" for b in blocks):
            if list(waiting.items()) != [(c.id, c.name) for c in pending]:
                raise ValueError("compression.blocks: 工具组与 pending_tool_calls 不匹配")
            if waiting and (not blocks or blocks[-1].round_end != r):
                raise ValueError("compression.blocks: 待执行组不属于当前回合")
            if waiting:
                head = next(i for i in range(len(blocks) - 1, -1, -1) if blocks[i].source == "assistant")
                calls = messages[head]["tool_calls"]
                offset = len(calls) - len(pending)
                if cursor.next_tool_index != offset:
                    raise ValueError("next_tool_index: 与待执行工具组不匹配")
                for i, (call, queued) in enumerate(zip(calls[offset:], pending, strict=True)):
                    try:
                        args = json.loads(call["function"]["arguments"])
                    except (KeyError, TypeError, ValueError) as exc:
                        raise ValueError(f"conversation[{head}].tool_calls[{offset + i}].arguments: 参数无效") from exc
                    if call["id"] != queued.id or args != queued.arguments:
                        raise ValueError(f"pending_tool_calls[{i}]: 顺序或参数不匹配")
            elif cursor.next_tool_index != 0:
                raise ValueError("next_tool_index: 无待执行工具时应为零")
        return cls(blocks, revision, through)


def compression_envelope(data: object, size: int) -> tuple[dict[str, Any], list[Any]]:
    """检查点写入和节点恢复共同检查版本与行对应关系。"""
    if not isinstance(data, dict) or type(data.get("schema_version")) is not int or data["schema_version"] != 1:
        raise ValueError("runtime_data.compression.schema_version: 无法识别存档格式")
    rows = data.get("blocks")
    if not isinstance(rows, list) or len(rows) != size:
        raise ValueError("runtime_data.compression.blocks: 与 conversation 数量不一致")
    return data, rows


def _int(value: object, path: str, minimum: int = 0) -> int:
    if type(value) is not int or value < minimum:
        raise ValueError(f"{path}: 必须为不小于 {minimum} 的整数")
    return value


def _text(value: object, path: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{path}: 必须为非空字符串")
    return value


_ROLES = {"input": "user", "topic": "user", "tree": "user", "assistant": "assistant",
          "tool": "tool", "summary": "assistant"}
_FIELDS = {f.name for f in fields(BlockState)}


def _valid_pins(source: str, pins: tuple[str, ...], group: str | None, start: int | None, r: int) -> bool:
    """只接受写入端实际生成的组合，尤其不能让回执伪装成待交付的回复。"""
    if source == "legacy":
        return start is None and pins == ("legacy",)
    if source == "assistant":
        return pins == (() if group else ("delivery",))
    if source == "tool":
        return pins in ((), ("error",), ("gate",), ("error", "gate"), ("unknown",),
                        ("io_summary",), ("io_summary", "gate"))
    if source == "summary":
        return not pins
    expected = ("unconsumed",) if start is None else ()
    if source == "input" and (start == 1 or r == 0):
        return pins in (expected, ("task",) + expected)
    return pins == expected


def _read_block(raw: Any, message: Message, r: int, path: str) -> BlockState:
    if not isinstance(raw, dict) or set(raw) != _FIELDS:
        raise ValueError(f"{path}: 无效的块字段")
    row = dict(raw)
    _text(row["id"], path + ".id")
    version = _int(row["version"], path + ".version", 1)
    _int(row["original_tokens"], path + ".original_tokens")
    source = _text(row["source"], path + ".source")
    if source != "legacy" and (source not in _ROLES or _ROLES[source] != message.get("role")):
        raise ValueError(f"{path}.source: 来源与消息角色不匹配")
    pins = row["pins"]
    if not isinstance(pins, (list, tuple)) or not all(isinstance(p, str) and p for p in pins):
        raise ValueError(f"{path}.pins: 无效的保护原因")
    row["pins"] = tuple(pins)
    for name in ("tool_name", "group_id"):
        if row[name] is not None:
            _text(row[name], path + "." + name)
    if ((source == "tool") != (row["tool_name"] is not None) or
            (source in ("tool", "assistant") and (source == "tool" or bool(message.get("tool_calls"))))
            != (row["group_id"] is not None)):
        raise ValueError(f"{path}.group_id: 工具组或名称无效")
    start, end = row["round_start"], row["round_end"]
    if start is None or end is None:
        if start is not end or not (source == "legacy" or (
                source in ("input", "tree", "topic") and "unconsumed" in pins)):
            raise ValueError(f"{path}.round_start: 轮次缺失")
    elif not (1 <= _int(start, path + ".round_start") <= _int(end, path + ".round_end") <= r
              and (source == "summary" or start == end)):
        raise ValueError(f"{path}.round_end: 无效的来源轮次")
    if not _valid_pins(source, row["pins"], row["group_id"], start, r):
        raise ValueError(f"{path}.pins: 保护原因与块来源或轮次不匹配")
    owner = row["compressed_by"]
    attempt, success = row["last_attempt_round"], row["last_compressed_round"]
    if attempt is not None and (end is None or not end <= _int(attempt, path + ".last_attempt_round") <= r):
        raise ValueError(f"{path}.last_attempt_round: 无效的尝试轮次")
    if owner is None:
        if success is not None or version != 1 or source == "summary":
            raise ValueError(f"{path}.compressed_by: 缺少归属")
    else:
        if (not isinstance(owner, dict) or set(owner) != {"kind", "key", "version"}
                or owner["kind"] not in ("node", "plugin") or source == "legacy" or pins
                or (source != "summary" and (owner["kind"] != "plugin" or version < 2))
                or (source == "assistant" and row["group_id"])):
            raise ValueError(f"{path}.compressed_by: 无效的归属")
        if end is None or attempt is None or not end <= _int(success, path + ".last_compressed_round") <= attempt:
            raise ValueError(f"{path}.last_compressed_round: 无效的成功轮次")
        row["compressed_by"] = Owner(owner["kind"], _text(owner["key"], path + ".compressed_by.key"),
                                     _text(owner["version"], path + ".compressed_by.version"))
    return BlockState(**row)
