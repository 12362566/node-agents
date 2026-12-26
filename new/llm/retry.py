"""重试：请求失败时重新发送

网络连接失败、模型服务返回限流或临时性错误时会重试。
密钥错误、请求内容不合法时不重试，直接报错。
"""
import contextlib
import time
from collections.abc import Iterator

#: 沿 __cause__ / __context__ 向下查原始传输异常时最多看几层。包装链很短，设上限只为防御。
_MAX_CAUSE_DEPTH = 8

#: 模型客户端库的传输层异常基类；它的超时子类也在其下。导入失败时为空元组，分类退化为只认内置类型与状态码。
_TRANSPORT_BASES: tuple[type[BaseException], ...] = ()
with contextlib.suppress(ImportError):
    from openai import APIConnectionError as _OpenAIConnectionError

    _TRANSPORT_BASES = (_OpenAIConnectionError,)


class RetryExhaustedError(Exception):
    """重试次数用完，请求仍然失败。"""


class RetryPolicy:
    """重试的规则。

    每次重试之间的等待时间逐次加长：第一次等 backoff 秒，之后每次乘以 multiplier，
    最长不超过 max_backoff 秒。
    """

    def __init__(self, max_attempts: int = 3, backoff: float = 1.0, multiplier: float = 2.0,
                 max_backoff: float = 30.0):
        #: 最多尝试的次数，包含第一次。
        self.max_attempts = max_attempts
        #: 第一次重试前等待的时间，单位是秒。
        self.backoff = backoff
        #: 每次重试后，等待时间乘以这个数。
        self.multiplier = multiplier
        #: 等待时间的上限，单位是秒。
        self.max_backoff = max_backoff

    def delay_for(self, attempt: int) -> float:
        """第 attempt 次重试之前应该等待的时间，单位是秒。attempt 从 1 开始。"""
        if type(attempt) is not int or attempt < 1:
            raise ValueError("重试序号必须是从 1 开始的整数")
        return min(self.backoff * self.multiplier ** (attempt - 1), self.max_backoff)

    def should_retry(self, error: BaseException) -> bool:
        """一次失败是否值得重试。"""
        if isinstance(error, (ValueError, TypeError, KeyError, PermissionError)):
            return False
        if self._is_transport_failure(error):
            return True
        status = getattr(error, "status_code", None)
        if type(status) is int:
            return status in {408, 409, 425, 429, 500, 502, 503, 504}
        return False

    @staticmethod
    def _is_transport_failure(error: BaseException) -> bool:
        """这次失败是不是网络传输层面的：请求没送到、没等到回复，或回复在中途断掉。

        传输失败和模型给出的结论无关，重发同一个请求是安全的。客户端库自己的异常体系
        （例如 openai 的 APIConnectionError 及其超时子类）不在内置 TimeoutError /
        ConnectionError 之下，只认内置类型会漏掉它们；因此先按客户端库的基类识别，
        再沿包装链找被包起来的原始异常。不按异常类名匹配，也不硬依赖某个 httpx 变体。
        """
        seen: set[int] = set()
        current: BaseException | None = error
        for _ in range(_MAX_CAUSE_DEPTH):
            if current is None or id(current) in seen:
                break
            seen.add(id(current))
            if _TRANSPORT_BASES and isinstance(current, _TRANSPORT_BASES):
                return True
            if isinstance(current, (ConnectionError, TimeoutError)):
                return True
            current = current.__cause__ or current.__context__
        return False

    def attempts(self) -> Iterator[float]:
        """依次给出每次尝试前的等待时间，用来在循环中遍历。"""
        for attempt in range(1, self.max_attempts + 1):
            yield 0.0 if attempt == 1 else self.delay_for(attempt - 1)


def sleep(seconds: float) -> None:
    """等待一段时间。单独写成一个函数，测试时可以替换掉。"""
    if seconds < 0:
        raise ValueError("等待时间不能为负数")
    time.sleep(seconds)
