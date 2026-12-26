# 公开事件映射钩子、模型时间轴与编排查询（t27，agent_core 0.2.6）

> 框架自身行为与公开接口；产品适配（t28）只需注入产品公开事件契约与映射钩子，不再保留第二套事件/消息/时间轴投影。

## 1. EventPublicProjector：分页前映射/过滤/内容读取与最终游标

- 构造：`EventPublicProjector(page_size=100, *, registry=None, type_mapping=None, internal_only=(), filter_hook=None, content_reader=None, public_event_contracts=None)`。
  - `DEFAULT_PUBLIC_EVENT_MAPPINGS` 显式列出每个内置规范事件类型（`business.write` 展开 projections，其余默认保持原公开类型/载荷/level/agent/message 语义）。
  - **每个规范事件类型必须有显式映射或 `INTERNAL_ONLY` 声明**：`registry.types()` 中任何类型未覆盖即构造失败；运行时未声明的事件类型也显式 `ProjectionError`，禁止静默丢弃。`type_mapping` 可用 `INTERNAL_ONLY` 或映射函数覆盖/扩展；`internal_only` 是等价声明。
  - 映射器签名 `callable(PublicProjectionContext) -> PublicEventDraft | PublicEvent | Sequence[...] | awaitable`；返回 `None` 显式报错（禁止静默），如确需按内容丢弃某项可用 `filter_hook(context, draft) -> bool`（False 显式过滤）。
  - `PublicProjectionContext` 暴露只读 `view`、`event`、`registry`、`content_reader` 与 `read_content(ref)` / `read_content_sync(ref)`、`read_json(ref)` / `read_json_sync(ref)`。内容读取校验 `ContentRef.size` 与 `digest_bytes`；异步读取器/映射器使用 `await projector.project_async(view, after_cursor=..., content_reader=...)`，同步 `project()` 对异步对象显式报错并提示使用异步入口。
  - `PublicEventDraft(type, event_id='', payload=None, payload_ref=None, parent_event_id=None, message='', level='info', agent='', time='', source_event_id='', source_seq=0)`：cursor 由投影器按**最终可公开项顺序**统一生成（`OpaqueCursorCodec(kind='public_event')`，payload 含 task_id/order/event_id/source_event_id/source_seq）；分页、`next_cursor` 与 `after_cursor` 查找都基于最终列表，过滤/丢弃的项不占游标。
  - 若配置 `public_event_contracts`（或 registry 通过 `build_default_event_registry(public_event_contracts=...)` 启用严格公开契约）：映射输出的 `type` 必须登记；`PublicEventContract.validator(payload)` 对已内联的 JSON payload 执行校验，失败 fail-closed。

## 2. 公开事件契约与 business.write 提交前校验

- `PublicEventContract(name, validator=None)` 与 `EventRegistry(..., public_event_contracts=[...])` / `build_default_event_registry(public_event_contracts=[...])`。
- 当 registry 启用公开事件契约（传入 `public_event_contracts`，包括空列表的严格模式）：`business.write.projections[*].event_type` 在提交前必须属于已登记公开事件契约，否则 `EventRegistry.validate` 在 `append` 阶段以 `EventValidationError` 拒绝，事务无半成品；未启用时保持框架默认向后兼容（仅结构校验）。产品适配应在构造 TaskStore registry 时传入产品 `EventType`/公开事件契约清单。
- `EventRegistry.public_event_contract(name)` / `public_event_contracts()` / `public_event_types()` / `enforces_public_event_contracts` 供投影器和产品适配读取同一份契约声明。

## 3. EventMessageProjector.project_with_overlays

- `project_with_overlays(view, *, node_id, visit) -> MessageProjection(raw_messages, messages, overlays)`：一次 `_build` 并应用/校验全部压缩 overlay，**原始消息与原文 ContentRef 保留在 `raw_messages`**，`messages` 为应用 overlay 后的有效消息，`overlays` 为 `CompressionOverlay` 列表（包含 compression_id/event_id/source_seq/method/summary_ref/summary_digest/covered_message_ids/covered_digests/covered_seq_range/preserved_message_ids/tokens_before/tokens_after/policy_decision_id 与对应 `compressed:<id>` summary `ProjectedMessage`）。
- `project()` 与 `project_raw()` 行为保持；压缩覆盖校验增强（重复/空覆盖、保留冲突、摘要/来源序号/覆盖摘要不一致、缺少来源 seq、非法 tokens 等均 `ProjectionError`）。
- purpose 隔离：`model.requested/responded`、`tool.call/result`、`message.instruction/reference` 仅 `purpose=node_round`（或省略 purpose 的既有消息）进入节点对话；辅助 purpose 不污染原始/有效消息，`system_digest` 仅对 node_round 请求校验。

## 4. 只读模型时间轴与请求明细（仅 TaskStore/事件日志）

- `project_model_timeline(view, *, limit=100, after_cursor=None) -> ModelTimelinePage(items, next_cursor, has_more, completeness, task_id)`；`load_model_timeline(store, task_id, ...)` 直接从 TaskStore 加载视图。
  - `ModelTimelineItem`：request_id/purpose(started_at 等)/state(`pending|succeeded|failed`)/attempts/failure_count/model/target_url/node_id/visit/phase/error；**未知耗时 `duration_ms=None`**（仅 terminal 且 start/end 可解析且 end>=start 才计算），pending 的 `ended_at`/`duration_ms` 为 None，不伪造完成；completeness 为 `unavailable|partial|complete`（存在 pending 即 partial）。
  - 游标用 `OpaqueCursorCodec(kind='model_timeline')` 绑定 task_id 与排序键 `[started_at, recorder_id, request_id]`；未知/损坏/跨任务游标 `UnknownCursorError`。
- `project_model_request_detail(view, *, reader, request_id, recorder_id='event_log') -> ModelRequestDetail` / `project_model_request_details(...)` / `load_model_request_details(store, task_id, request_ids=...)`：
  - 仅从规范 `model.requested/responded/failed` 事件构造记录并保留原 payload；`model.responded.content_ref`、`model.failed.error_ref` 与请求消息内容通过 `ContentReader.get_content` 读取并校验 ContentRef 摘要/长度（不读磁盘旧索引）。
  - `model.requested` 按 `message_ids` 或 `seq_range` 解析当时可见消息（支持 instruction/reference/model.responded/tool.result）；记录序列化 JSON 原文与 sha256 `content_hash`；`detail.page(offset=0, max_chars=...) -> ModelRequestDetailPage` 提供字符分页与 `next_offset/truncated/content_hash`。未知请求/非 `event_log` 来源返回 `availability='unavailable'` 而非伪造内容。

## 5. 通用不透明游标 helper

- `OpaqueCursorCodec(version=1, kind='', max_length=4096)` / `encode_opaque_cursor(payload, *, version=1, kind='')` / `decode_opaque_cursor(cursor, *, version=1, kind='')`：base64url(JSON envelope `{v,k,p}`)，payload 经 JSON 规范化；空/超长/损坏/base64/JSON/版本/种类不符统一 `UnknownCursorError`。产品其它只读分页（节点消息、任务消息等）复用该 helper 并自带 task_id/位置 payload，不读磁盘索引。

## 6. ArrangementState 节点 visit/祖先/元数据查询

- `node_visits(node_id) -> tuple[int,...]`（升序去重）、`node_visit_set(node_id) -> frozenset[int]`；扫描该节点全部规范事件（payload node/visit 优先，回退 envelope）。
- `node_ancestors(node_id) -> tuple[str,...]`（直接父 -> 根，已知元数据内、无环）；`node_parent_id(node_id)`。
- `choose_next` 的普通 `create_node` 将发起节点写入 `node.created.parent_node_id`，可直接从 `state.nodes[node_id].parent_node_id` 读取。显式父节点优先；否则使用本分支已创建的编排节点（未传 `orchestrator_node_id` 时为分支入口节点）。控制请求、占位节点、其他分支节点不作为隐式父节点。自动记录的连线不追加 `source_refs`，不授予读取历史的权限。
- `node_metadata(node_id)` / `node_metadata_map()`：`node.created/branch.spawned/node.started/node.paused/node.limited/node.finished/node.forked/join.committed` 派生节点元数据（branch/node_type/role/stage/owner_scope/target_url/subject/inputs_ref/source_refs/parent_node_id/created_seq/visits/ancestors），`fork` 子节点与 join 节点父来源可直接查询，调用方不再手扫事件；返回值为副本，未知节点显式 `ArrangementError`（`node_visits` 对未知节点返回空元组）。

## 7. 测试

- `new/tests/test_blackbox_agent_core_t27.py`（默认映射全覆盖/显式覆盖校验、映射过滤与异步内容读取、最终游标、business.write 提交前契约校验、project_with_overlays 原文保留、模型时间轴未知耗时/游标、请求明细 ContentRef/分页、ArrangementState visits/ancestors/metadata）；既有 `test_blackbox_agent_core_projection.py` 同步显式注册测试自定义 canonical 类型映射。
