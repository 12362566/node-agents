"""摘要接口：使用模型把较早的对话压缩成摘要。"""
from collections.abc import Sequence
from uuid import UUID

from agent.context.types import Message
from llm.llm import LLMClient, LLMError

_SYSTEM_PROMPT = (
    "把下面这段对话压缩成摘要。摘要必须保留已经做过的事、得到的结果和还没有完成的事项；"
    "不要调用工具，不要编造没有出现的内容。"
)


class Summarizer:
    def __init__(self, llm: LLMClient):
        self.llm = llm

    @staticmethod
    def prompt(messages: Sequence[Message], previous_summary: str = "") -> list[Message]:
        """计量和实际摘要共用同一份请求布局。"""
        system = _SYSTEM_PROMPT
        if previous_summary.strip():
            system = system + chr(10) * 2 + "已有摘要：" + chr(10) + previous_summary
        return [{"role": "system", "content": system}, *[dict(message) for message in messages]]

    def summarize(self, messages: Sequence[Message], *, task_id: UUID, node_id: UUID, previous_summary: str = "") -> str:
        """保留已做事项、结果与未完成事项；摘要请求不递归触发自身压缩。"""
        prompt = self.prompt(messages, previous_summary)
        reply = self.llm.chat(prompt, tools=(), task_id=task_id, node_id=node_id)
        summary = reply.content.strip()
        if not summary:
            raise LLMError("模型没有返回摘要")
        return summary
