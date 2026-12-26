"""角色加载器：扫描 roles 目录，把找到的角色类登记到角色注册表"""
import pathlib

from agent.loader_utils import import_from_path
from agent.role.base import Role
from agent.role.registry import RoleRegistry


class RoleLoader:
    """扫描存放角色的目录，导入其中的角色类。

    一个角色类对应一个文件，文件名就是角色名，文件里定义一个继承 Role 的类。
    """

    def __init__(self, registry: RoleRegistry, roles_dir: str | pathlib.Path):
        self.registry = registry
        self.roles_dir = pathlib.Path(roles_dir)
        self.errors: list[tuple[pathlib.Path, str]] = []

    def load_all(self) -> list[str]:
        """导入目录下全部角色，返回成功登记的角色名。

        目录不存在时返回空列表。某个角色文件导入失败时记入 errors，不中断其他角色。
        """
        self.errors = []
        if not self.roles_dir.is_dir():
            return []
        names: list[str] = []
        for path in sorted(self.roles_dir.glob("*.py")):
            if path.name == "__init__.py":
                continue
            try:
                names.append(self.load(path.stem).__name__)
            except Exception as error:
                self.errors.append((path, str(error)))
        return names

    def load(self, name: str) -> type:
        """导入并登记一个角色，返回角色类。找不到或导入失败时报错。"""
        path = self.roles_dir / f"{name}.py"
        if not path.is_file():
            raise FileNotFoundError(f"角色文件不存在: {path}")
        module = import_from_path(path)
        role_cls = next(
            (
                value
                for value in vars(module).values()
                if isinstance(value, type) and issubclass(value, Role) and value.__name__ == name
            ),
            None,
        )
        if role_cls is None:
            raise ValueError(f"{path}: 没有名为 {name!r} 的角色类")
        self.registry.register(role_cls)
        return role_cls
