"""通用运行时测试所用的最小节点与独立交接回复。"""
from agent.nodes.nodes import Node, NodeContract
from llm.reply import Reply


class TextNode(Node):
    contract = NodeContract("处理输入", ("input", "goal"), "回复", (), "返回答复")


class ToolNode(Node):
    contract = NodeContract(
        "调用本地测试工具", ("input",), "回执",
        ("echo", "pause_after", "stop_after", "broken", "lookup"), "返回执行结果",
    )


class ViewNode(Node):
    contract = NodeContract("验证节点视图", (), "视图", ("lookup", "shared_tool", "node_tool", "same"), "返回视图")


def report_reply() -> Reply:
    return Reply(content='{"completed":"已处理","changes":[],"verification":"未验证","unresolved":[]}')
