# 证据与审查扩展库

只处理已经提供的数据：证据元数据、人工审查记录、审查角色和只返回结论的数据门控。
不包含阶段节点，不调用模型，不驱动执行，也不能覆盖硬性门控。

- 包：`ext/agent_ext`
- 测试：`ext/tests`
- 设计：[new/docs/extension-design.md](../new/docs/extension-design.md)

## 运行

```bash
PYTHONPATH=new:ext PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -m pytest -q -p no:cacheprovider ext/tests
PATH="$PWD/.venv/bin:$PATH" .venv/bin/pyright --project ext/pyrightconfig.json
```

扩展单向依赖核心，核心不导入扩展；接入方式是显式注册，不依赖目录扫描。
