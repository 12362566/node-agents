# agent-core

独立、自包含的多 Agent 任务运行时库。**运行时本体在 [new/](new/)**，扩展库在 [ext/](ext/)。

- 工程约定与索引：[AGENTS.md](AGENTS.md)
- 它是什么、怎么跑起来、最小示例：[new/README.md](new/README.md)
- 运行时依赖直接来自仓库根 `.venv`，用 `PYTHONPATH=new` 导入；本地命令见 AGENTS.md §6

上一代运行时（`src/pentest_agent`、LangGraph/PostgreSQL/FastAPI）已于 2026-12-25 删除。
