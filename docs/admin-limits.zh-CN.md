# 管理服务运行限制

通过 `graphlake-admin --runtime-config FILE` 指定进程级 YAML 文件。未提供文件或省略字段时沿用原有默认值，见[完整默认配置](../deploy/runtime.example.yaml)。文件最大 64 KiB，支持顶层整数和分组设置。未知字段、超出范围的值或不合法的分区上下限会让启动失败。修改后重启服务并刷新控制台。

例如，在已初始化认证的实例中，将表格预览增加到最多 1000 行、2 MiB，来源列表收窄到 500 项。把以下内容保存到模型目录之外的 `/etc/graphlake/runtime.yml`。

```yaml
preview_rows: 1000
preview_bytes: 2097152
browse_items: 500
```

```sh
graphlake-admin --catalog-dir /var/lib/graphlake/catalog \
  --assets-dir web/dist --runtime-config /etc/graphlake/runtime.yml
```

| 字段 | 默认值 | 允许范围 | 作用 |
| --- | ---: | --- | --- |
| `preview_rows` | 500 | 1–100000 | 单次查询的表格预览行数 |
| `preview_bytes` | 1048576 | 1024–16777216 | JSON 预览字节预算，包含列、来源、行及随附的图预览 |
| `browse_items` | 2000 | 1–100000 | 每次浏览返回的命名空间、表或对象列表条数 |
| `canvas_elements` | 3000 | 3–100000 | 查询结果画布容纳的节点和边总数 |
| `force_vertices` | 400 | 1–3000 | 力导向布局的节点数上限，超过后改用径向布局 |
| `distributed_min_partitions` | 2 | 2 至 `distributed_max_partitions` | 启用分布式执行时允许的最少分区数 |
| `distributed_max_partitions` | 8 | 2–64 | 允许的最多分区数 |
| `distributed_max_workers` | 32 | 1–256 | Coordinator 可配置的 Worker 数量上限 |

## 预览和浏览

表格行数和字节预算同时生效。若下一行无法完整放入，返回已容纳的行并标记 `truncated: true`，此时空预览仍可能有查询结果。若仅列和来源元数据就超出预算，或最终的 CSR 统计使预览超出预算，查询返回 `result_limit`。新鲜度信息在生成预览后附加，因此整个 HTTP 响应可能更大。完整结果捕获和重新执行导出仍有各自的内存、磁盘与超时限制。MCP 的 `query` 工具取 MCP 设置 `max_rows` 与 `preview_rows` 的较小值，并受同一预览字节预算约束。

来源浏览在能够继续读取时多取一项来判断截断，恰好达到上限时仍会返回 `truncated: false`。提高条数上限后，数据源自身的权限、分页和超时限制仍然有效。查询画布按节点和边的唯一标识合并结果。默认每个图页最多 240 个元素，画布更小时按画布容量切页。默认每次最多捕获 12000 个图元素。

控制台从 `GET /api/v1/options` 的 `runtime_limits` 读取预览、浏览、画布、搜索和同步历史设置。旧版服务省略该字段时，控制台沿用默认值。同步并发和历史条数见[本地表与数据同步](local-tables.zh-CN.md)，遍历和低内存策略见[引擎运行限制](engine-limits.zh-CN.md)。

## 查询、图页和下载

以下三个表的字段都放在 `query` 下。只写需要修改的项即可。例如，希望每页最多展示 120 个元素，每次搜索返回 40 个匹配项，结果保留一小时，可使用以下配置。

```yaml
query:
  graph_page_elements: 120
  search_page_size: 40
  snapshot_ttl_seconds: 3600
```

### 图结果和路径

| 字段 | 默认值 | 允许范围 | 作用 |
| --- | ---: | --- | --- |
| `queue_wait_ms` | 500 | 1–3600000 | 查询、导出、下载等等待空闲槽的最长毫秒数，仍受请求超时约束 |
| `graph_hydrate_timeout_ms` | 750 | 1–3600000 | 普通预览补齐返回边的端点信息时的等待毫秒数 |
| `graph_elements` | 12000 | 3–1000000 | 启用图捕获时收集的节点和边总数上限 |
| `graph_bytes` | 8388608 | 1024–268435456 | 图捕获时的序列化内容字节预算 |
| `graph_memory_divisor` | 8 | 1–1024 | 查询内存预算除以该值后，与 `graph_bytes` 取较小值 |
| `graph_page_elements` | 240 | 3–100000 | 图预览、图分页和邻居页的元素上限，与 `canvas_elements` 取较小值 |
| `graph_page_bytes` | 120000 | 1024–245760 | 每页元素和路径连接的字节预算，另预留空间给集群图页的 JSON 封装 |
| `graph_properties` | 40 | 1–4096 | 每个元素的属性预览个数 |
| `graph_property_bytes` | 1024 | 1–65536 | 单个属性值的文本字节预算，截断标记另计 |
| `graph_properties_bytes` | 8192 | 1–1048576 | 每个元素的属性总预算，含名称和估算的结构开销 |
| `graph_list_items` | 513 | 1–100000 | 图结果中普通列表的最大展开长度 |
| `path_previews` | 30 | 0–10000 | 可视路径预览条数，0 关闭 |
| `path_preview_bytes` | 4096 | 1–16777216 | 每条路径预览的 JSON 字节预算 |
| `path_preview_reserve_bytes` | 65536 | 0–16777216 | 添加路径预览后为表格等内容预留的字节数 |
| `path_value_bytes` | 256 | 1–65536 | 从路径中读取的单个键或标签的文本字节预算 |

表格、可视路径和图页分别受限。路径预览放不下时，仍可查看表格并按页读取已捕获的图。调小 `preview_bytes` 后，如果预算不大于 `path_preview_reserve_bytes`，将不附加可视路径。路径解码支持随 `max_traversal_hops` 扩大的节点和边序列，普通列表上限不影响路径解码。图页必须能同时放下边及其端点。单组内容过大时，图快照会标记不完整，邻居展开可能失败。

### 邻居、游标和搜索

| 字段 | 默认值 | 允许范围 | 作用 |
| --- | ---: | --- | --- |
| `neighbor_page_size` | 50 | 1–10000 | 每页邻居边数，仍受图页元素数和字节预算约束 |
| `neighbor_sessions` | 8 | 1–1024 | 活跃的邻居会话缓存数 |
| `neighbor_session_bytes` | 67108864 | 1024–4294967296 | 单次邻居展开的图页文件字节预算，取本值和查询溢写预算中的较小值 |
| `neighbor_session_ttl_seconds` | 900 | 1–604800 | 活跃缓存自创建起保留的秒数 |
| `neighbor_checkpoints` | 32 | 1–4096 | 从活跃缓存移出的已完成会话保留数 |
| `neighbor_checkpoint_bytes` | 268435456 | 1024–17179869184 | 已完成会话检查点的合计字节预算 |
| `neighbor_checkpoint_ttl_seconds` | 3600 | 1–604800 | 自会话创建起的检查点有效期，也用于搜索索引自创建起的有效期 |
| `cursor_history` | 8 | 0–64 | 游标携带的历史页锚点数，仍受游标编码长度限制 |
| `search_page_size` | 100 | 1–1000 | 每次邻居属性搜索返回的最大匹配数，`total` 仍为全部匹配数 |
| `search_indexes` | 8 | 1–1024 | 缓存的邻居搜索索引数 |
| `search_index_bytes` | 8388608 | 1024–268435456 | 搜索索引合计字节预算，单个索引超过预算时只返回本次搜索结果 |

默认分页策略保留原游标格式。集群节点切换或重启后，若有效页容量、图页字节预算、邻居边数上限或属性预览预算发生变化，请重新展开邻居。继续使用旧游标翻页或搜索时会返回 `invalid_neighbor_cursor`，防止分页错位。仅调整搜索返回条数不会改变邻居页边界。

### 快照和导出

| 字段 | 默认值 | 允许范围 | 作用 |
| --- | ---: | --- | --- |
| `preview_arrow_bytes` | 16777216 | 1024–268435456 | 自动附带的 Arrow 预览快照字节预算，超出时仍返回 JSON 预览 |
| `preview_inline_bytes` | 1048576 | 0–268435456 | Arrow 预览在内存中暂存的字节数，超过后转入临时文件，0 直接写文件 |
| `snapshots_per_owner` | 4 | 1–1024 | 单机模式每位用户保留的快照数 |
| `snapshots_total` | 32 | 1–4096 | 单机模式保留的快照总数 |
| `snapshot_bytes` | 1073741824 | 1024–1099511627776 | 单次快照预算，也是单机模式下保留快照及待下载导出文件各自的合计字节预算 |
| `snapshot_ttl_seconds` | 1800 | 1–604800 | 结果快照有效秒数 |
| `tickets_total` | 4 | 1–1024 | 单机模式等待下载的导出票据总数 |
| `ticket_ttl_seconds` | 60 | 1–604800 | 导出票据有效秒数 |
| `downloads_per_owner` | 1 | 1–64 | 同一用户同时等待和执行的下载数，执行时还受 `service.download_slots` 约束 |
| `download_idle_seconds` | 60 | 1–86400 | 下载无进度时释放下载槽前等待的秒数 |
| `cleanup_interval_seconds` | 15 | 1–3600 | 单机过期快照和票据的后台清理间隔，到期后立即拒绝读取 |

Arrow 数据优先占用快照预算，其余预算按图页估算占用分配。重复出现的端点也计入各页。预算用尽时仍返回能放入预览的首批元素，并标记图已截断。完整 Arrow 捕获和重新导出还受查询溢写预算限制。

## 服务调度和任务预算

`service` 组控制管理服务。以下数字为默认值，各字段的允许范围见[示例](../deploy/runtime.example.yaml)。传入 `--query-slots` 可在 `max_query_slots`（默认 8）以内指定实际并发，省略时仍为 1。`max_timeout_ms` 默认 60000，省略 `--timeout-ms` 时取 60000 与此上限中的较小值。显式指定的启动参数超过上限时启动失败。

- `query_memory_mib` 默认为 2048，限制本地查询的总内存预算。查询、导出和下载各有等待名额 `query_waiters`、`export_waiters`、`download_waiters`，默认分别为 16、4、4，设为 0 时只接受能立即取得执行槽的请求。导出、下载、元数据、模式探测、模型探测、校验和探索都有独立的并发控制。
- 原生来源预览由 `native_preview_rows` 和 `native_preview_bytes` 控制，默认 50 行、1 MiB。MCP 的请求行数、超时与响应预算见 [MCP 服务](mcp.md)。降低限制后已有 MCP 设置仍可读取，执行时取有效上限。
- `tasks` 组控制任务和回归用例规模、证据、报告、校验内存与溢写预算。业务字段、调查步骤、时间窗口和判定规则跟随模型版本，详见[业务调查任务](security-tasks.md)。收紧限制前先检查当前模型和套件是否符合新限制。
- 修改运行配置后重启各进程。管理命令可通过 `GRAPHLAKE_RUNTIME_CONFIG` 指定文件，显式命令行参数优先。运行配置读取失败会中止启动。控制台首次无法取回配置时会提示重试，重新登录期间会保留已加载的页面状态。

## 集群调整

`cluster` 组的 `max_stages` 默认 48，`remote_stage_slots` 默认 4，派发并发及排队上限分别为 256 和 128。可用内存和实际 Worker 数仍限制并发。分布式低内存阈值默认 64 MiB，独立于本地引擎。心跳周期默认 2000 毫秒，超时默认 6000 毫秒，超时至少覆盖两个周期。OpenDAL 访问默认尝试 4 次，退避从 50 毫秒开始，最大 800 毫秒，最大值不得小于初始值。

为所有 Coordinator 和 Worker 使用一致的运行配置。Worker 命令的 `--runtime-config` 放在 `worker` 子命令前。集群配置仍通过 `--cluster-config` 指定，实际分区数取其中的 `distributed_partitions`，值为 0 时保持关闭。Coordinator 至少需要一个 Worker。提高上限不会自动扩容，也不会改变进程的查询槽或内存预算。

Worker 保存预览和 Coordinator 读取、恢复预览时使用相同的限制。降低 `preview_rows`、`preview_bytes`、`canvas_elements` 或 `query.graph_page_elements` 前，先让需要恢复的大预览完成使用或到期。已保存预览或图页超出新限制时，返回 `result_expired`，需重新执行查询。`query.graph_page_bytes` 约束新生成的图页，已保存的图页沿用 256 KiB 的文件格式限制。配置的分区上下限用于新建任务和代次。已有 CSR 代次按清单格式允许的 2–64 个分区读取。
