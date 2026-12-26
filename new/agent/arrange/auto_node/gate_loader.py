"""加载 gates 目录下用户编写的门控条件，只有接口没有导入逻辑。"""
from pathlib import Path

from agent.arrange.gate_conditions import GateRegistry
from agent.arrange.gates import GateCondition
from agent.loader_utils import import_from_path


class GateLoader:
    def __init__(self, registry: GateRegistry, gates_dir: str | Path):
        self.registry = registry
        self.gates_dir = Path(gates_dir)
        self.errors: list[tuple[Path, str]] = []

    def load_all(self) -> list[GateCondition]:
        """统一读取并登记条件；单项失败报告原因，不提供内置业务条件。"""
        self.errors = []
        if not self.gates_dir.is_dir():
            return []
        conditions: list[GateCondition] = []
        for path in sorted(self.gates_dir.glob("*.py")):
            if path.name == "__init__.py":
                continue
            try:
                module = import_from_path(path)
                found = [
                    value
                    for value in vars(module).values()
                    if isinstance(value, type) and issubclass(value, GateCondition) and value.__module__ == module.__name__
                ]
                if not found:
                    raise ValueError(f"{path}: 没有门控条件类")
                for condition_cls in found:
                    instance = condition_cls()
                    self.registry.register(instance)
                    conditions.append(instance)
            except Exception as error:
                self.errors.append((path, str(error)))
        return conditions

