"""agent_core 错误类型：全部为显式失败，不吞错或降级。"""
from __future__ import annotations


class AgentCoreError(Exception):
    """框架错误基类。"""


class EventValidationError(AgentCoreError):
    """事件类型未登记、必填字段缺失、信封/载荷非法。"""


class SecretLeakError(EventValidationError):
    """模型绑定/事件中出现疑似框架密钥字段。"""


class SnapshotValidationError(AgentCoreError):
    """快照内容越界、指纹/序号/版本不符或恢复校验失败。"""


class ComponentStateError(SnapshotValidationError):
    """组件状态声明、存取或恢复失败。"""


class ContentIntegrityError(AgentCoreError):
    """内容寻址原文缺失、长度或摘要不符。"""


class TaskNotFoundError(AgentCoreError):
    """任务不存在。"""


class TaskAlreadyExistsError(AgentCoreError):
    """任务已存在，不能重复创建。"""


class StaleClaimError(AgentCoreError):
    """领取代次/令牌已失效（被接管、过期或释放）。"""


class VersionConflictError(AgentCoreError):
    """expected_version CAS 不符。"""


class SeqConflictError(AgentCoreError):
    """expected_seq 前沿不符。"""


class IdempotencyConflictError(AgentCoreError):
    """稳定 operation/mutation/event 身份重复但内容冲突。"""


class EventConflictError(IdempotencyConflictError):
    """唯一事件键（如 call_id）已存在不同终态/载荷。"""


class ProjectionError(AgentCoreError):
    """事件投影/公开事件游标失败（fail-closed）。"""


class UnknownCursorError(ProjectionError):
    """公开事件游标未知或损坏。"""


class ContextIntegrityError(AgentCoreError):
    """上下文帧摘要不符或内容越界。"""


class PolicyError(AgentCoreError):
    """硬性策略钩子失败（异常/超时/非法结果/非法义务）。"""


class InvalidObligationError(AgentCoreError):
    """义务声明字段或节点类型/角色/阶段不合法。"""


class ObligationConflictError(AgentCoreError):
    """同一 dedup_key 义务语义冲突。"""


class ToolConflictError(AgentCoreError):
    """同一 call_id/效果身份的终态参数或收据冲突。"""


class CompressionError(AgentCoreError):
    """上下文压缩计划/覆盖/摘要校验失败（fail-closed）。"""


class SkillValidationError(ValueError):
    """技能目录/SKILL.md 元数据或正文校验失败。"""


class RecoveryError(AgentCoreError):
    """无法证明工具前沿，拒绝恢复（fail-closed）。"""


class PluginContractError(AgentCoreError):
    """宿主插件/无模型节点注册或契约不合法。"""


class ClaimBindingError(AgentCoreError):
    """claim 绑定只读页/原生查询的节点、目标和执行 claim 校验失败（fail-closed）。"""

    def __init__(self, message: str = "", *, reason_code: str = "claim_binding_invalid") -> None:
        super().__init__(message)
        self.reason_code = reason_code


class TaskStoreConflictError(AgentCoreError):
    """底层乐观并发冲突且不属于失租/CAS 语义。"""


class BackendRevisionConflict(AgentCoreError):
    """测试后端内部乐观版本冲突。"""
