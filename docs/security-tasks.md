# 模型业务任务与发布检查

GraphLake 支持内置安全分析任务和模型自定义的只读路径任务。身份归属来自外部身份库，GraphLake 根据映射、业务时点与来源证据计算结果。任务配置随模型草稿、发布和回退记录管理。已有模型可继续只用 `tasks` 启用以下模板。

| 任务 | 参数 | 结果 |
| --- | --- | --- |
| `offboarded_account_exposure` | `namespace`、`person_id`、`as_of`、`window_start`、`window_end` | 截至指定时点的直接授权与一层角色授权，以及窗口内离职后的成功、失败和未知结果的访问事件。历史访问按事件时点关联账号归属。 |
| `alert_identity_device_context` | `alert_id`、`window_start`、`window_end` | 告警直接记录的账号和设备、告警时点的身份归属、窗口内的设备使用与共享 IP 线索。多个身份候选保留各自证据。 |

参数中的时间采用 RFC3339，精度至毫秒。事件窗口为 `[window_start, window_end)`，默认最长 31 天。离职任务要求窗口结束不晚于 `as_of`。告警窗口须包含告警时点。所有任务都继承调用者的查询权限和租户范围。若当前范围内有多个同标识的主体，任务返回歧义错误。租户由服务端确定。

授权结果是来源中的授权事实。默认只有结果为 `success` 的访问事件产生“成功访问”的发现。拒绝、条件策略、账号停用和实时有效访问范围需要额外证据。共享 IP 和设备共用保留为关联线索。空结果表示在当前输入与范围内未找到记录。

## 配置模型和证据

在图模型工具栏打开「更多工具 → 业务任务」，在「内置任务」中勾选任务并保存草稿。也可以在模型 YAML 根配置 `tasks`。按[示例模型](../examples/security-tasks/model.yaml)映射任务使用的逻辑标签和字段。缺省使用完整内置模板。按需用 `task_options` 选择步骤并映射逻辑名称，或用输入映射将物理字段转换成模板所需的逻辑字段。模型中的关系方向、租户键和业务类型均参与校验。

- 主体 ID、业务键、证据系统和记录标识为字符串。账号 ID 应在同一租户内含来源命名空间并保持稳定。人以 `tenant_id`、`namespace`、`person_id` 标识。
- 时间列采用 `Int64` UTC epoch 毫秒。`IDENTIFIED_AS` 必须保留全量归属区间。授权和角色关系允许配置 SCD2，须使用 `valid_from_ms` 和 `valid_to_ms`，结束值使用空值。任务按半开区间匹配。
- 每条关系证据按路径顺序包含关系标签、租户、来源系统、记录键、观测时间及可选的来源版本。人员和告警锚点以相同方式提供证据。各路径的证据都来自声明的逻辑字段。
- 证据时间列需声明 `semantics.properties.observed_at_ms.unit: ms`，并按示例配置 `semantics.evidence`。其他任务时间列如果声明单位，同样使用 `ms`。语义文本、记录键和证据版本仍是模型和来源声明。

### 调整模型规则

在模型 YAML 顶层添加所需字段。下例适用于已将 `Person` 映射和关系端点改名为 `Employee` 的模型。

```yaml
task_options:
  labels: {Person: Employee}
  success_values: [success, SUCCESS]
  failure_values: [failure, DENIED]
  max_window_days: 45
  source_retention: "90 days"
  source_freshness: "hourly import"
```

- `labels` 以模板中的原始节点或边标签为键。省略时保留原名，替换后的标签须互不重复。在画布重命名时，编辑器会更新内置任务的标签映射和自定义任务的引用。场景中的预期证据保留原值。例如，`Alert` 改成 `Signal` 后，核对影响预览中的记录键、来源和时间，再按需要把预期锚点的 `label` 改成 `Signal` 并重新验证。
- `fields` 以模板使用的原始字段名为键，全模型统一指向实际逻辑字段。省略的字段保留原名，替换后的字段须互不重复。字段别名只改变读取的列，MCP 的参数与结果名、固定场景的 `tenant_id` 和证据 JSON 字段名不变。把 `tenant_id` 改成 `org_id` 时，相关节点、边、端点、证据记录键和成员分区条件也要改用 `org_id`。自定义任务使用实际字段名，租户字段沿用同一设置。
- `steps` 按内置任务标识指定非空的步骤集合。执行顺序仍按模板排列，未指定的任务执行全部步骤。只校验所选步骤涉及的标签。告警任务只有在同时执行直接账号与身份归属步骤时，才会报告没有身份归属的账号。可从 `GET /api/v1/options` 的 `builtin_tasks` 获取各模板的锚点、步骤依赖标签和可映射字段。
- 离职任务按区分大小写的字符串精确匹配访问结果。两个集合分别默认为 `[success]` 和 `[failure]`，显式提供时整组替换，两组不得相交。空值或未匹配值归为未知，证据保留原始结果。
- `max_window_days` 对本模型所有需要窗口的任务生效，范围为 1 至 36500 天。每一天按 24 小时计算。
- `source_retention` 和 `source_freshness` 只补充返回的 `coverage` 声明，缺省分别显示 `unknown`。任一项有值时标记 `source_coverage_basis: model_declaration`。这些文本未经实时测量，不改变来源保留策略或新鲜度检查。

例如，一个只关注告警直接关联设备的模型可以使用以下设置。模型需映射 `Alert`、`ALERT_DEVICE` 和 `Device`，并在相应位置使用这些别名。若需全新的关联路径，请使用下节的自定义任务。

```yaml
tasks: [alert_identity_device_context]
task_options:
  fields: {tenant_id: org_id, alert_id: incident_key, device_id: hardware_key}
  steps:
    alert_identity_device_context: [direct_device]
```

| 模板 | 可选步骤 |
| --- | --- |
| 离职账号 | `residual_grant`、`residual_role_grant`、`access_after_departure` |
| 告警调查 | `direct_account`、`direct_device`、`identity_assignment`、`device_correlation`、`account_device_correlation`、`shared_ip_correlation` |

### 定义只读路径任务

在顶层 `task_definitions` 下声明即可启用，无需再加入 `tasks`。下面的[完整示例](../examples/security-tasks/custom.yaml)从告警沿设备关系正向查询，再反向查找使用过该设备的账号。控制台会在「业务任务」中展示定义，并根据参数生成固定场景表单。

```yaml
task_definitions:
  device_users:
    description: 查询窗口内使用告警设备的账号
    anchor: Alert
    parameters: {incident: alert_id}
    steps:
      - kind: device_activity
        path: [{edge: ALERT_DEVICE}, {edge: USED_DEVICE, reverse: true}]
        event_time: r2.happened_at_ms
        fields: {account: n2.account_id, device: n1.device_id, time_ms: r2.happened_at_ms}
        classify:
          field: device
          values: {laptop: laptop_activity}
```

1. `anchor` 和 `path` 使用模型中的实际标签。锚点键、关系键、关系两端列和路径上的节点键均以租户列开头，默认是 `tenant_id`。锚点及各条边按上文配置证据，`record_key` 为 `[租户列, 记录标识列]`。任务不能使用取消租户分区的映射。
2. `parameters` 将调用参数逐一绑定到锚点除租户外的全部键列，这些列须为字符串。调用者只提交非空标识和所需时间参数。任务 ID 不能与内置任务重名。标签、参数名和字段引用使用简单标识符，不能嵌入查询语句。
3. 默认每个任务可声明 1 至 16 个步骤，每步从 `n0` 重新出发，经过 1 至 16 条边。第一个关系和到达的节点分别记作 `r1` 和 `n1`，依此类推。每步的 `kind` 唯一。`fields` 默认可投影 1 至 64 个已映射的键或属性，结果为文本或空值。
4. 任一步声明 `event_time` 时，任务要求 `window_start` 和 `window_end`。仅声明该字段的步骤按窗口过滤，该列必须为 `Int64` 并在属性语义中声明 `unit: ms`。省略全部时间字段时只需提交锚点参数。
5. 可选的 `classify.field` 指向 `fields` 的输出名。按输出文本精确查找 `values`，命中时使用映射后的类别，空值或未命中时保留步骤的 `kind`。发布预览按类别和有序证据记录识别同一条发现，投影内容的变化列入修改。

## 在 MCP 中运行

在查询服务先调用 `list_tasks({"model":"security"})`，取得任务参数和当前 `model_revision`，再调用 `run_task`。例如：

```json
{
  "model": "security",
  "model_revision": "<list_tasks returned revision>",
  "task": "alert_identity_device_context",
  "parameters": {
    "alert_id": "a1",
    "window_start": "1970-01-01T00:00:10Z",
    "window_end": "1970-01-01T00:00:20Z"
  }
}
```

查看 `findings[].kind`、`values` 和 `evidence` 确认结论及其依据。`scope` 记录实际时点和租户，`sources` 按查询步骤返回来源版本，`coverage` 包含找到的各类证据数量、缺少归属和多个归属的情况。来源保留期或新鲜度未知时标为 `unknown`。各步骤可能读取不同来源快照。托管本地表在同一次任务内使用固定代次；启用了严格新鲜度策略的模型也对任务结果执行该策略。要求使用当前 CSR 的模型会拒绝当前任务执行路径。

`execution_status: complete` 表示已完成本次查询；截断或证据缺失时返回 `partial`。失败的查询返回 MCP 工具错误。`validation_report_id` 关联发布时的固定场景检查，适用范围是该套件中的场景。任务只接受准确的生效版本，版本冲突后需重新调用 `list_tasks`。

## 配置固定数据并检查发布

管理员可在「业务任务 → 固定场景」从左侧列表选择或新增场景，窄屏下通过下拉列表切换。在「参数」填写标识、租户和任务参数，在「预期结果」设置主体状态并展开每条发现和证据，在「JSON」精确编辑预期发现或证据。「套件操作」中可载入合成示例、导入 JSON 或编辑固定表数据。完成后点击「保存固定场景」。套件独立于模型草稿保存，大小上限默认为 1 MiB。请使用合成数据。[示例固定数据](../examples/security-tasks/fixture.json)

- `tables` 以物理输入引用 `source.table` 为键，每项包含有序类型列 `columns` 和合成数据 `rows`。为旧版和候选版任务使用的输入都提供固定数据。回放保留节点、边、过滤、类型转换、键与时态定义，并从同一份本地副本读取。
- `cases` 默认最多 16 项，每项指定唯一 ID、任务、验证租户、参数、预期主体状态、锚点及默认最多 50 条预期发现。每个启用任务至少有一个带发现的正向用例，并建议包含错误边界的负向用例。比较保留重复结果及证据，忽略结果行顺序。同类、同证据的发现先逐条抵消完全相同的项，再比较剩余项。
- 套件的任务集合是发布要求。删除草稿中的任务无法降低要求。曾通过任务检查的模型在套件缺失时也会拒绝发布。

保存候选草稿后，可打开「更多工具 → 校验业务场景」。首次发布点「预览并发布」，已上线模型可从「更多工具」预览。选「保存并发布」或「发布草稿」直接提交时，服务端同样执行固定场景检查。回退从「版本历史 → 预览回退」打开，比较当前生效版本与选中的归档。展开场景可查看主体状态、发现数量、锚点证据、增删改和预期结果。界面分别显示草稿业务预览、生效版本的业务校验状态，以及结构和数据校验。套件更新后，生效版本可能需要重新预览并发布。

建模 MCP 的 `validate_model_impact` 和 HTTP `POST /api/v1/models/{id}/impact` 可预览草稿，发布者也可用 `POST /api/v1/models/{id}/impact/rollback` 预览归档。HTTP 请求发送目标 `revision` 和 `active_revision`（首次发布时为 `null`），MCP 还需发送 `model`。报告列出映射变化和逐场景结果，候选结果不符时附上预期。超时、截断、证据不完整或缺少固定数据会使场景不可判定并阻止发布。

HTTP 确认可带 `preview: { "report_id": "…" }` 绑定报告。报告标识对应发布或回退操作、目标版本、生效版本、套件及本次校验结果，`not_required` 也返回报告标识。报告不再适用时返回 `impact_preview_changed`。套件变化后重新预览，草稿或生效版本变化后先重新加载模型，再选择是否发布或回退。

放宽事件窗口后，可以添加覆盖新增时段的场景。如果该场景仅因超过旧版本的窗口上限而无法在旧版执行，报告以 `baseline_inapplicable` 标明原因，保留空的基线结果，不把无法比较的记录计为新增。候选版仍须完整执行并符合全部预期。建议同时保留新旧版本都可执行的短窗口场景。其他基线错误仍会阻止发布。对于名为 `model` 的节点或边，其变更记录键为 `nodes.model` 或 `edges.model`，与模型级的 `model` 分开。

同一次检查内，同一版本的各场景复用已绑定固定数据的任务模型。若两个版本相同，或任务绑定后的映射和标签元数据完全一致，该场景执行一次并用于两边的比较。比较保留过滤字面量的表示，例如用于文本过滤的 `-0.0` 和 `0.0`。过滤字面量或证据字段选择变化时，两边分别执行。物理来源连接配置的变化列在映射差异里，场景仍读取运维提供的固定数据。

单机和 HA 的发布及回退都会按当前套件重新执行检查，随后核对版本、权限和套件摘要。历史上通过的版本也须满足当前的证据预期。发布记录持久保存报告标识、套件摘要和任务实现摘要。套件更新或任务实现变化后需要重新校验并发布，过期报告对应的任务无法继续执行。

控制台管理的套件保存在 `.graphlake-<模型标识>.tasks.json`，随 HA 模型状态复制和备份。未在控制台保存时，仍从模型配置目录读取部署提供的 `.tasks-<模型标识>.json`，HA 各 Coordinator 需部署同一份文件。保存后控制台套件优先。管理员也可用 `GET/PUT /api/v1/models/{id}/task-suite`，保存时提交当前套件 `revision`（无套件为 `null`）和 JSON 文本 `content`。并发修改时，已变化的版本会拒绝覆盖。模型版本回退使用当前套件。

回退时，如果当前草稿已更改自定义任务名或参数，管理员可在保存套件的 PUT 请求中另传 `target_revision`，按指定归档版本校验参数。省略时使用当前草稿。该字段只选择校验目标，保存后仍更新模型共用的套件。内置和自定义任务合计默认最多 16 个。新旧版本同名任务会共用场景参数进行比较，若要不兼容地更改参数，请使用新任务 ID 并同步更新套件。

本次升级可沿用已核对的 1.1.12 原始构建的内置任务报告。前提是原归档仍为默认规则，仅使用内置任务，套件摘要没变，服务使用默认运行配置，原执行器与当前执行器的实现摘要均符合兼容清单。自定义构建、任务运行限制或实现发生变化时，请留出重新校验和发布的时间。

## 调整运行限制

在 `--runtime-config FILE` 指定的[运行配置](../deploy/runtime.example.yaml)中使用下列 `tasks` 子项，例如 `tasks: {max_tasks: 20, max_cases: 40}`。模型 YAML 的同名 `tasks` 字段仍是启用的内置任务列表。集群中的所有节点须使用相同配置，修改后重启。下调上限前请先检查现有模型和套件。

| 配置项 | 默认值 | 允许范围 | 含义 |
| --- | ---: | --- | --- |
| `max_tasks` | 16 | 1–256 | 每模型的任务总数。每个任务至少需要一个场景，因此实际值不超过 `max_cases` |
| `max_cases` | 16 | 1–256 | 每套固定场景数 |
| `max_steps` | 16 | 1–128 | 每个自定义任务的步骤数 |
| `max_hops` | 16 | 1–64 | 自定义步骤的路径边数 |
| `max_fields` | 64 | 1–256 | 自定义步骤的输出字段数 |
| `max_case_rows` | 50 | 1–10000 | 每场景的发现条数，含预期与执行结果 |
| `max_parameter_bytes` | 256 | 1–4096 | 单个标识参数及固定场景租户标识的 UTF-8 字节数 |
| `max_description_bytes` | 1024 | 1–65536 | 自定义任务描述字节数 |
| `max_coverage_bytes` | 256 | 1–4096 | 每项来源覆盖声明的字节数 |
| `max_value_bytes` | 1024 | 7–65536 | 内置成功或失败分类中每个字符串的字节数 |
| `max_cell_bytes` | 1024 | 1–1048576 | 每个返回值的字节数 |
| `max_result_bytes` | 786432 | 1024–16777216 | 每步读取预算和合计发现内容的字节预算 |
| `max_suite_bytes` | 1048576 | 1024–8388608 | 固定场景 JSON 文件字节数 |
| `max_report_bytes` | 2097152 | 1024–16777216 | 生成报告标识前的报告字节数 |
| `validation_memory_mib` | 64 | 1–4096 | 固定场景校验的单查询内存预算，单位 MiB |
| `validation_spill_mib` | 64 | 0–4096 | 同一校验的溢写预算，单位 MiB，0 禁止溢写 |
| `ha_validation_timeout_ms` | 8000 | 1–60000 | 高可用环境的业务校验超时上限，单位毫秒 |

引擎的查询复杂度、内存、溢写和超时限制仍然生效。MCP 工具调用还受 MCP 设置中的行数、超时和响应大小限制。提高单项上限前应一并核对相关预算。

## 运行示例

```sh
fixture_dir=$(mktemp -d)
python3 examples/security-tasks/prepare.py "$fixture_dir/catalog"
# 在另一个新目录中生成带 device_users 和配套场景的版本
python3 examples/security-tasks/prepare.py --custom "$fixture_dir/custom-catalog"
```

按 [工作台快速开始](quickstart.md#open-the-workbench) 启动服务，将生成的 `catalog` 目录传给 `--catalog-dir`。示例包含两个租户和重复标识。发布 `security` 后，给查询身份配置 `tenant_id = "t1"`，用 MCP 查询服务运行参数化任务。随示例提供的固定场景覆盖有效期结束边界、账号转交、撤销前成功访问、失败与未知结果、多个身份候选以及共享 IP。

改用 `custom-catalog` 时，可按[自定义场景](../examples/security-tasks/custom-case.json)用 `incident: a1` 和 14 至 15 秒的时间窗运行 `device_users`。预期发现为 `laptop_activity`，账号为 `okta:bob`，证据依次来自 `ALERT_DEVICE` 和 `USED_DEVICE`。
