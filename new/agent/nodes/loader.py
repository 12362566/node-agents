"""节点加载接口：启动时统一读取单文件节点与目录节点。"""
from __future__ import annotations

import hashlib
from dataclasses import dataclass
from pathlib import Path
from typing import cast

from agent.loader_utils import import_from_path
from agent.nodes.nodes import Node
from agent.nodes.registry import NodeDefinition, NodeRegistry


@dataclass(frozen=True)
class NodeLoadFailure:
    path: Path
    reason: str


class NodeLoader:
    """支持 name.py 和 name/nodes.py；prompt 以节点类声明为准。"""

    def __init__(self, registry: NodeRegistry, nodes_dir: str | Path):
        self.registry = registry
        self.nodes_dir = Path(nodes_dir)
        self.errors: list[NodeLoadFailure] = []

    def discover(self) -> list[Path]:
        """发现两种节点组织方式，不在构造时扫描。"""
        if not self.nodes_dir.is_dir():
            return []
        found: list[Path] = []
        for entry in sorted(self.nodes_dir.iterdir()):
            if entry.name == "__pycache__" or entry.name.startswith("_"):
                continue
            if entry.is_file() and entry.suffix == ".py":
                found.append(entry)
            elif entry.is_dir() and (entry / "nodes.py").is_file():
                found.append(entry)
        return found

    def load_all(self) -> list[NodeDefinition]:
        """统一导入并登记；单项失败记入 errors，不隐藏失败原因。"""
        self.errors = []
        definitions: list[NodeDefinition] = []
        for path in self.discover():
            try:
                definitions.append(self.load(path))
            except Exception as error:
                self.errors.append(NodeLoadFailure(path, str(error)))
        return definitions

    def load(self, path: str | Path) -> NodeDefinition:
        """导入显式来源、选定节点类并计算来源 hash。"""
        path = Path(path)
        directory = path.is_dir()
        source = path / "nodes.py" if directory else path
        name = path.name if directory else path.stem
        module = import_from_path(source)
        classes = [
            value
            for value in vars(module).values()
            if isinstance(value, type) and issubclass(value, Node) and value.__module__ == module.__name__
        ]
        node_cls = next((value for value in classes if value.__name__ == name), None)
        if node_cls is None:
            raise ValueError(f"{source}: 没有名为 {name!r} 的节点类")
        node_cls = cast(type[Node], node_cls)
        prompt = str(getattr(node_cls, "prompt", "") or "")
        if not prompt.strip():
            markdown = path / "nodes.md" if directory else path.with_suffix(".md")
            if not markdown.is_file():
                raise ValueError(f"{source}: 节点缺少 prompt 与 {markdown.name}")
            node_cls.prompt = markdown.read_text(encoding="utf-8")
        definition = NodeDefinition(name, node_cls, source, self.source_hash(source))
        self.registry.register(definition)
        return definition

    def source_hash(self, path: str | Path) -> str:
        """计算节点代码 hash；任务恢复时据此拒绝不匹配的实现。"""
        source = Path(path)
        if source.is_dir():
            source = source / "nodes.py"
        if not source.is_file():
            raise FileNotFoundError(f"节点代码不存在: {source}")
        return hashlib.sha256(source.read_bytes()).hexdigest()
