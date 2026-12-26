"""摘要器：调用模型生成摘要，不递归触发压缩。"""
from __future__ import annotations

from typing import Any, cast
from uuid import uuid4

import pytest

from agent.context.summary.summarizer import Summarizer, _SYSTEM_PROMPT
from llm.llm import LLMClient, LLMError
from llm.reply import Reply


class FakeLLM:
    def __init__(self, content: str = "摘要") -> None:
        self.content = content
        self.calls: list[dict[str, Any]] = []

    def chat(self, messages: Any, tools: Any = (), task_id: Any = None, node_id: Any = None) -> Reply:
        self.calls.append({"messages": list(messages), "tools": tools, "task_id": task_id, "node_id": node_id})
        return Reply(content=self.content)


def test_summarizer_calls_model_with_system_prompt_and_conversation() -> None:
    fake = FakeLLM("结果摘要")
    task_id, node_id = uuid4(), uuid4()
    summarizer = Summarizer(cast(LLMClient, fake))
    summary = summarizer.summarize(
        [{"role": "user", "content": "继续"}, {"role": "assistant", "content": "完成"}],
        task_id=task_id,
        node_id=node_id,
        previous_summary="先前摘要",
    )
    assert summary == "结果摘要"
    call = fake.calls[0]
    assert call["messages"][0] == {"role": "system", "content": _SYSTEM_PROMPT + chr(10) * 2 + "已有摘要：" + chr(10) + "先前摘要"}
    assert call["messages"][1:] == [{"role": "user", "content": "继续"}, {"role": "assistant", "content": "完成"}]
    assert call["tools"] == () and call["task_id"] == task_id and call["node_id"] == node_id


def test_summarizer_rejects_an_empty_summary() -> None:
    summarizer = Summarizer(cast(LLMClient, FakeLLM("  ")))
    with pytest.raises(LLMError, match="摘要"):
        summarizer.summarize([], task_id=uuid4(), node_id=uuid4())

