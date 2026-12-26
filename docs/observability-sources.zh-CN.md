# 用观测云和 ScopeDB 排查服务发布

模型把发布记录、服务负责人和日志错误窗口关联起来。示例查询回答“哪些版本在发布窗口内出现了同服务、同环境的错误，由谁负责”。窗口内同一环境有多次发布时，每个匹配版本都会显示，错误数属于整个服务窗口。[模型 YAML](../examples/service-release.yaml) · [排障 Cypher](../examples/service-release.cypher)

| 来源 | GraphLake 关系 | 数据 |
| --- | --- | --- |
| 观测云 OpenAPI | `guance.services`、`guance.monitors`、`guance.measurements` | 服务目录与团队、监控器清单、指标集清单。选择指标集可查看字段和标签 |
| 观测云 DQL | `guance.service_errors` | 在固定窗口内按服务、环境分组的日志错误数 |
| ScopeDB | `scopedb.tables.deployments`、`scopedb.views.recent` | 连接所配置数据库与 schema 中的物理表、视图 |
| ScopeQL | `scopedb.deployments` | 选定工作空间与时间窗口的发布 ID、环境、版本和时间 |

## 配置连接

模型 YAML 只引用连接名。运行 CLI、管理服务或执行查询的 Worker 时，通过环境变量提供 JSON 配置。变量名为 `GRAPHLAKE_GUANCE_<连接名>` 或 `GRAPHLAKE_SCOPEDB_<连接名>`，连接名接受大写 ASCII 字母、数字和下划线，最多 64 字节。以下为占位示例，端点和只读凭据由部署者提供。端点支持 HTTPS，本机模拟服务可使用回环 HTTP。

```sh
export GRAPHLAKE_GUANCE_RELEASE='{"uri":"https://openapi.example.com","workspace":"wksp-demo","api_key":"<workspace-read-key>","preview_models":["releases"]}'
export GRAPHLAKE_SCOPEDB_RELEASE='{"uri":"https://scopedb.example.com","database":"scopedb","schema":"public","api_key":"<read-key>","preview_models":["releases"]}'
```

观测云使用 `DF-API-KEY`。请让密钥所属工作空间与 `workspace` 一致，资源列表使用密钥的工作空间，DQL 请求显式传入工作空间。ScopeDB 使用 Bearer 认证。兼容 guancedb 对接的租户模式时，可在配置中设置 `tenant`，GraphLake 将发送 `X-ScopeDB-Tenant-Id` 并使用 `exec_timeout`。物理表按照连接的 `database` 和 `schema` 寻址，命名查询中建议使用完整表名。ScopeQL 可读取的实际范围由服务端凭据权限决定。

## 建模和查询

1. 管理员在「数据源」中添加观测云或 ScopeDB，填写服务端连接名。浏览内建资源或物理表可检查字段并预览前 50 行。
2. 在「表映射」添加具有稳定名字的 DQL 或 ScopeQL 查询，声明结果列的 Arrow 类型和可空性。DQL 还需指定 Unix 毫秒的起止时间。DQL 接受单来源选择、过滤、分组和常用聚合，工作空间和时间由连接和查询配置提供。ScopeQL 接受以 `FROM`、`SELECT` 或 `VALUES` 开头的单条只读查询。两者的命名查询均限制为 64 KiB，语句应省略注释、反斜杠转义和分号。
3. 将关系映射到节点和边。示例以工作空间和服务名标识服务，以工作空间和发布 ID 标识发布。DQL 的分组标签和返回列均可映射，并可声明 `workspace`、`window_start_ms`、`window_end_ms`。服务缺少团队时会保留该服务，并跳过其归属边。
4. 校验数据、保存并发布，在「查询」运行示例 Cypher。示例把工作空间、服务、环境和发布时刻都纳入匹配。在模拟数据中应得到一行。

| service | env | version | team | errors |
| --- | --- | --- | --- | ---: |
| checkout | prod | v2.3 | payments | 7 |

管理 API 的 `POST /api/v1/models/{id}/native-preview` 接受 `{"source":{"type":"guance","connection":"RELEASE"},"table":"services"}`。预览命名查询时在 `source.tables` 传入定义，查询指标字段时指定 `measurement`。行预览返回 `columns`、`rows`、`partial` 和 `version`，单元格为字符串或 null。管理员可预览连接。建模成员需要该模型的建模权限和连接配置中明确的 `preview_models` 授权。带模型行分区的成员通过发布后的图查询访问其授权数据。

## 完整性和复验

- OpenAPI 按资源分页并检查重复标识及总数变化。DQL 明细透传游标和 token，聚合要求在一个完整窗口内返回。权限警告、采样、截断或缺少完成标志可产生部分预览，完整图读取会报错。预览的 50 行限制仅作用于预览。
- ScopeDB 支持轮询、内联 Arrow IPC 和有序分块读取，并核对列类型与行数。关闭正在轮询的查询会尝试用 statement ID 取消上游任务。HTTP 响应每页上限为 32 MiB。物理表含不支持的复合类型时，可用命名 ScopeQL 选取所需标量列。
- 每次查询重新读取来源。观测云记录实时读取标识，ScopeDB 记录 statement ID。跨源结果受各自读取时刻影响，要求统一快照的查询会被拒绝。

在 OrbStack 的 Linux 项目目录中运行下列命令。脚本启动临时协议服务和启用认证的 GraphLake 后台，生成 Arrow 数据，执行模型校验、发布及查询。模拟数据覆盖同名服务的预发布版本、其他工作空间和窗口外的发布。整个流程使用临时凭据。

```sh
cargo build --locked --features admin
python3 tests/observability_sources.py "${CARGO_TARGET_DIR:-target}/debug"
```

协议参考见[观测云服务目录](https://docs.guance.com/open-api/service-manage__list/)、[观测云 DQL](https://docs.guance.com/open-api/query-data__query-data-v1/)、[ScopeDB Catalog](https://www.scopedb.io/docs/api-reference/catalog) 和 [ScopeDB Statements](https://www.scopedb.io/docs/api-reference/statements)。
