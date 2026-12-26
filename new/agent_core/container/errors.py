"""异常：容器模块使用的异常类型"""


class ContainerError(Exception):
    """容器模块所有异常的基类。"""


class ContainerUnavailableError(ContainerError):
    """容器不可用。

    创建容器所需的条件不满足时抛出，例如 bwrap 不存在、没有 root 权限、工具环境缺失。
    遇到这种情况直接报错，不在宿主机上直接运行。
    """


class ContainerPolicyError(ContainerUnavailableError, ValueError):
    """调用策略无效或越过冻结边界。

    策略问题一律 fail-closed：既可按 ContainerUnavailableError 捕获，也可按
    无效参数 ValueError 捕获；不会进入宿主机执行。
    """


class ContainerStartError(ContainerError):
    """容器启动失败。"""


class ContainerNotStartedError(ContainerError):
    """容器还没有启动就使用了它的功能。"""


class ContainerTimeoutError(ContainerError):
    """容器内执行的命令超时。"""


class ContainerOutputTooLargeError(ContainerError):
    """容器内执行的命令输出超过了大小上限。"""


class ResidentProcessError(ContainerError):
    """常驻进程出错，例如启动失败、意外退出或无法通讯。"""
