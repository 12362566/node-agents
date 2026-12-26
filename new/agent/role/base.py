"""角色基类：用户编写角色时继承它，类名就是角色名"""
from collections.abc import Sequence


class Role:
    """角色的基类。

    一个角色可以提供两类内容，都是可选的：

    - prompt：以这个角色运行时提供给 AI 的提示词，拼在节点提示词的后面。
    - plugins：以这个角色运行时挂载的插件，里面写插件类。

    示例：

        class reviewer(Role):
            prompt = "你负责审查证据是否充分，不负责执行操作。"
            plugins = [evidence, review]
    """

    #: 提示词，拼在节点提示词的后面。没有提示词时为 None。
    prompt: str | None = None

    #: 这个角色挂载的插件类。没有插件时为 None，表示不挂载任何插件。
    plugins: Sequence[type] | None = None

    #: 技能按标准目录的名称声明，排在角色提示词之后。
    skills: Sequence[str] = ()

    @property
    def name(self) -> str:
        """角色名，即类名。"""
        return type(self).__name__

    def plugin_classes(self) -> list[type]:
        """这个角色声明的插件类，顺序与声明的一致。没有声明时返回空列表。"""
        return list(self.plugins or ())
