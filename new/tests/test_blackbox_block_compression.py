"""分块压缩：触发、隔离、只读视图和实际输入计量。"""
from dataclasses import replace
from uuid import uuid4

import pytest

from agent.context.compression import (
    BlockThreshold, CompressionPolicy, ContextThreshold, NoCompression, RoundFinished,
    SlidingWindowCompression, SummaryCompression, TokenCounter,
)
from agent.context.types import ContextParts
from agent.plugin.types import Plugin, plugin_method
from llm.reply import Usage


def test_thresholds_are_values_and_invalid_declarations_fail_early():
    triggers = [ContextThreshold("80%"), BlockThreshold(20)]
    policy = CompressionPolicy(SummaryCompression(), triggers)
    triggers.clear()
    assert len(policy.triggers) == 2
    assert ContextThreshold("80%").resolve(101) == 81
    for bad in (0, True, -1, "0%", "101%", "NaN%", "abc"):
        with pytest.raises(ValueError):
            ContextThreshold(bad)
    with pytest.raises(ValueError):
        SlidingWindowCompression(-1)
    with pytest.raises(ValueError):
        CompressionPolicy(NoCompression(), [], protect_tail_ratio=1.01)


def test_plugin_host_hooks_do_not_become_tools_or_rpc():
    class Old(Plugin):
        def compress(self, request): ...

    class New(Plugin):
        compression_triggers = [RoundFinished()]

        def match_compression(self, block): return True

        async def compress(self, request): return None

    assert Old._plugin_method_names("container") == ("compress",)
    assert not New._plugin_method_names("container")
    assert not getattr(New.compress, "_pyroExposed", False)
    with pytest.raises((TypeError, ValueError), match="compress"):
        class Bad(New):
            @plugin_method("native")
            async def compress(self, request): return None

    with pytest.raises((TypeError, ValueError), match="compress"):
        class Incomplete(Plugin):
            compression_triggers = [BlockThreshold(10)]


def test_layout_covers_single_system_tool_schema_and_temporary_messages():
    c = TokenCounter("exact", tokenizer=len)
    p = ContextParts("node", "role", tools=({"name": "f"},),
                     conversation=({"role": "user", "content": "hello"},))
    local = ({"role": "system", "content": "tree"},)
    before = c.layout(p, local)
    assert [s.section for s in before.blocks] == ["node_prompt", "role_prompt", "tools", "conversation", "local"]
    assert [s.message_range for s in before.blocks] == [(0, 1), (0, 1), None, (1, 2), (2, 3)]
    c.observe(p, Usage(prompt_tokens=17, completion_tokens=10, total_tokens=27), local)
    layout = c.layout(p, local)
    assert layout.total_tokens == 17
    assert layout.blocks[-1].token_range[1] == 17
    for raw, calibrated in zip(before.blocks, layout.blocks):
        assert calibrated.token_range[0] == raw.token_range[0] * 17 // before.total_tokens
    assert c.layout(p).total_tokens != 17
    assert c.layout(replace(p, tools=()), local).total_tokens != 17
    assert c.layout(p, ({**local[0], "role": "user"},)).total_tokens != 17


def _snapshot(texts, policy=None, *, model_round=20):
    from agent.context.compression import BlockState, CompressionSnapshot
    messages = tuple({"role": "assistant", "content": text} for text in texts)
    blocks = tuple(BlockState(source="assistant", round_start=i, round_end=i, original_tokens=len(t))
                   for i, t in enumerate(texts, 1))
    return CompressionSnapshot(uuid4(), uuid4(), 4, model_round, ContextParts(conversation=messages), (), blocks,
                               policy or CompressionPolicy(NoCompression(), [], 0, 0), 10000)


def _evaluate(snapshot, *plugins, phase="post_round", **kwargs):
    import asyncio
    from agent.context.compression import CompressionManager
    manager = CompressionManager(TokenCounter(), plugins=plugins, **kwargs)
    return asyncio.run(manager.evaluate(snapshot, phase=phase, reserve=lambda *_: True))


class Short(Plugin):
    compression_triggers = [ContextThreshold(1), RoundFinished(), BlockThreshold(50)]
    compression_priority = 10

    def __init__(self):
        self.calls = []

    def match_compression(self, block):
        return block.messages[0]["content"].startswith("A")

    async def compress(self, request):
        from agent.context.compression import CompressionEdit
        self.calls.append(request)
        with pytest.raises(TypeError):
            request.blocks[0].messages[0]["content"] = "changed"
        return CompressionEdit(request.targets, "replace", "A-short")


class Other(Short):
    compression_priority = 0

    def match_compression(self, block):
        return block.messages[0]["content"][0] in "AB"


def test_winner_is_per_content_and_cannot_be_trimmed_or_claimed_twice():
    policy = CompressionPolicy(SlidingWindowCompression(0), [RoundFinished()], 0, 0)
    snap = _snapshot([c * 80 for c in "ACB"], policy)
    a, b = Short(), Other()
    first = _evaluate(snap, b, a)
    assert [m["content"] for m in first.messages] == ["A-short", "A-short"]
    assert [s.compressed_by.key for s in first.block_states] == ["Short", "Other"]
    assert len(a.calls) == len(b.calls) == 1 and len(a.calls[0].reasons[0]) == 3
    assert first.notice.trimmed_range == (1, 2)
    assert snap.parts.conversation[0]["content"] == "A" * 80
    for r in (20, 21):
        later = replace(snap, parts=replace(snap.parts, conversation=first.messages), blocks=first.block_states, model_round=r)
        assert _evaluate(later, a, b, phase="pre_send").messages == first.messages
    assert len(a.calls) == len(b.calls) == 1


@pytest.mark.parametrize("mode", ["match", "raise", "none", "oversize", "wrong", "empty", "timeout"])
def test_failed_target_is_never_handed_to_another_plugin_or_node(mode):
    from agent.context.compression import CompressionEdit

    class Broken(Short):
        def match_compression(self, block):
            if mode == "match": raise RuntimeError("private")
            return True

        async def compress(self, request):
            if mode == "timeout":
                import asyncio
                await asyncio.sleep(1)
            if mode == "raise": raise RuntimeError("private")
            if mode == "none": return None
            return CompressionEdit(() if mode == "wrong" else request.targets, "replace",
                                   "" if mode == "empty" else "X" * 200)

    other = Other()
    snap = _snapshot(["A" * 100], CompressionPolicy(SlidingWindowCompression(0), [RoundFinished()], 0, 0))
    result = _evaluate(snap, other, Broken(), timeout=0.01)
    assert not other.calls and result.messages == snap.parts.conversation
    assert result.block_states[0].last_attempt_round == 20
    assert result.block_states[0].compressed_by is None and result.status == "unchanged"
    assert "private" not in repr(result.notice)


def test_tail_intersection_and_block_trigger_restrict_eligibility():
    class Big(Short):
        compression_triggers = [BlockThreshold(100)]

    p = CompressionPolicy(NoCompression(), [], 3, 0.2)
    snap = _snapshot(["a", "A" * 1000, "A"], p)
    handler = Big()
    assert not _evaluate(snap, handler, phase="pre_send").edits
    snap = replace(snap, policy=replace(p, allow_recent_plugins=[Big]))
    result = _evaluate(snap, handler, phase="pre_send")
    block, = handler.calls[0].blocks
    assert block.protection.recent_by_position and block.rounds_ago == 18
    assert block.position_ratio < 0.8 and block.protected
    assert result.messages[1]["content"] == "A-short" and result.messages[2]["content"] == "A"


def test_plugin_reduces_total_before_node_trigger_and_summary_skips_owned_holes():
    class Recorder:
        def __init__(self): self.inputs = []

        async def __call__(self, messages):
            self.inputs.append([m["content"] for m in messages])
            return "短"

    recorder = Recorder()
    policy = CompressionPolicy(SummaryCompression(), [ContextThreshold(500)], 0, 0)
    snap = _snapshot(["C" * 100, "A" * 1000, "D" * 100], policy)
    assert _evaluate(snap, Short(), summarize=recorder).status == "applied"
    assert not recorder.inputs
    result = _evaluate(replace(snap, policy=replace(policy, triggers=[RoundFinished()])), Short(), summarize=recorder)
    assert recorder.inputs == [["C" * 100], ["D" * 100]]
    assert result.notice.summarized_range is None
    assert result.messages[0] == {"role": "assistant", "content": "先前对话摘要：短"}
    assert [s.round_end for s in result.block_states] == [1, 2, 3]


def test_target_version_must_be_an_integer_even_if_equality_would_pass():
    from agent.context.compression import CompressionEdit

    class Malformed(Short):
        async def compress(self, request):
            return CompressionEdit(((request.blocks[0].id, True),), "replace", "short")

    snap = _snapshot(["A" * 60])
    result = _evaluate(snap, Malformed())
    assert result.messages == snap.parts.conversation
    assert result.edits[0].code == "invalid_edit"


def test_window_preserves_the_last_two_complete_rounds():
    snap = _snapshot([c * 100 for c in "ABCD"],
                     CompressionPolicy(SlidingWindowCompression(2), [RoundFinished()], 0, 0), model_round=4)
    result = _evaluate(snap)
    assert result.messages == snap.parts.conversation[2:]
    assert result.notice.trimmed_range == (0, 2)
