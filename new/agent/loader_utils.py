"""加载器共用的模块导入：按文件路径导入，使用稳定的内部模块名。"""
from __future__ import annotations

import hashlib
import importlib.util
import sys
from pathlib import Path
from types import ModuleType


def import_from_path(path: Path) -> ModuleType:
    """导入一个 Python 文件；失败时从 sys.modules 移除半成品。"""
    digest = hashlib.sha1(str(path).encode("utf-8")).hexdigest()[:12]
    name = f"_agent_loaded_{digest}"
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise ImportError(f"无法按路径导入 {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    try:
        spec.loader.exec_module(module)
    except BaseException:
        sys.modules.pop(name, None)
        raise
    return module
