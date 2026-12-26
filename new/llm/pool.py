"""按客户端实例共享同步模型请求的并发额度，不占用工具的执行器。"""
from __future__ import annotations

import asyncio
from collections.abc import Callable
from concurrent.futures import Future, ThreadPoolExecutor
from contextvars import copy_context
from threading import Lock
from typing import Any, TypeVar

from config import LLMConfig

_T = TypeVar("_T")
_creation_lock = Lock()


class RequestPool:
    def __init__(self, limit: int):
        self.limit = limit
        self._executor = ThreadPoolExecutor(max_workers=limit, thread_name_prefix="llm")

    def submit(self, func: Callable[..., _T], /, *args: Any, **kwargs: Any) -> Future[_T]:
        return self._executor.submit(copy_context().run, func, *args, **kwargs)

    async def run(self, func: Callable[..., _T], /, *args: Any, **kwargs: Any) -> _T:
        """取消等待者只撤销排队工作；已开始的请求仍占用工作线程直到退出。"""
        return await asyncio.wrap_future(self.submit(func, *args, **kwargs))


def pool_for(client: object, max_concurrent: int | None = None) -> RequestPool:
    """多个节点或任务复用同一客户端时共享上限，不能运行中换池绕过在途额度。"""
    if max_concurrent is not None and (type(max_concurrent) is not int or max_concurrent <= 0):
        raise ValueError("llm.max_concurrent: 必须是正整数")
    with _creation_lock:
        pool = getattr(client, "_agent_request_pool", None)
        if not isinstance(pool, RequestPool):
            pool = RequestPool(LLMConfig.max_concurrent if max_concurrent is None else max_concurrent)
            setattr(client, "_agent_request_pool", pool)
        elif max_concurrent is not None and max_concurrent != pool.limit:
            raise ValueError("同一客户端的 llm.max_concurrent 必须一致")
        return pool
