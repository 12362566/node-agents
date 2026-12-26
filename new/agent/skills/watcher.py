"""原生事件监听。超时只用于确认订阅就绪及退出，不在超时后扫描文件。"""
from __future__ import annotations

from collections.abc import Callable, Generator
from contextlib import closing
from pathlib import Path
from threading import Event, Thread


class SkillWatcher:
    def __init__(self, roots: tuple[Path, ...], refresh: Callable[[set[str] | None], None]):
        self.roots = roots
        self.refresh = refresh
        self.done = Event()
        self.ready = Event()
        self.error: Exception | None = None
        self.thread = Thread(target=self._serve, name=f"skill-watch-{id(self)}", daemon=True)

    def start(self) -> None:
        self.thread.start()
        self.ready.wait()
        self.check()

    def check(self) -> None:
        if self.error is not None:
            raise RuntimeError(f"技能目录监听失败 {self.roots}: {self.error}") from self.error

    def stop(self) -> None:
        self.done.set()
        if self.thread.ident is not None:
            self.thread.join()

    def _events(self, paths: set[Path], recursive: bool) -> Generator[set[Path]]:
        from watchfiles import watch

        source = watch(*paths, watch_filter=None, stop_event=self.done, force_polling=False,
                       recursive=recursive, step=100, debounce=500, rust_timeout=100,
                       yield_on_timeout=True, ignore_permission_denied=False)
        with closing(source):
            for changes in source:
                yield {Path(p) for _, p in changes}

    def _serve(self) -> None:
        try:
            for attempt in range(2):
                try:
                    self._listen()
                    return
                except Exception:
                    if attempt or self.done.is_set():
                        raise
        except Exception as error:
            if not self.done.is_set():
                self.error = error
        finally:
            self.ready.set()

    def _listen(self) -> None:
        parents = {root.parent for root in self.roots}
        for parent in parents:
            if not parent.is_dir():
                raise NotADirectoryError(parent)
        with closing(self._events(parents, False)) as outer:
            next(outer, None)  # watch 是惰性生成器，首次返回后订阅才已建立
            while not self.done.is_set():
                roots = {r for r in self.roots if not r.is_symlink() and r.is_dir()}
                inner = self._events(roots, True) if roots else None
                try:
                    if inner is not None:
                        next(inner, None)
                    self.refresh(None)
                    self.ready.set()
                    for updates in outer:
                        if updates.intersection(self.roots):
                            break  # 原子更换根时，先订阅新目录，随后重新对账
                        if inner is None:
                            continue
                        paths = next(inner, set())
                        dirty = {p.relative_to(root).parts[0] for p in paths for root in roots if root in p.parents}
                        if dirty:
                            self.refresh(dirty)
                finally:
                    if inner is not None:
                        inner.close()
