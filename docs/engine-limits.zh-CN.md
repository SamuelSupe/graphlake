# 图遍历与低内存执行配置

`graphlake` 和 `graphlake-admin` 可通过 `--runtime-config FILE` 读取同一份 YAML。Rust 应用可在首次使用引擎前调用一次 `graphlake::configure_runtime(path)?`。配置在进程启动时生效，集群中的 Coordinator 和各 Worker 应使用相同配置。省略文件或其中任一项时沿用对应默认值。

| 配置项 | 默认值 | 范围 | 作用 |
| --- | ---: | ---: | --- |
| `max_traversal_hops` | 256 | 1–1024 | 限定单次遍历的跳数、有界 Cypher 关系的显式上界和每个 Gremlin 循环的轮数 |
| `low_memory_mib` | 32 | 0–65536 | 查询内存预算不超过该值且允许落盘时启用低内存策略，0 关闭 |
| `low_memory_partitions` | 2 | 2–64 | 低内存 Cypher 相关表达式使用的目标分区数 |
| `low_memory_batch_size` | 128 | 1–65536 | 上述分支的批次行数上限，保留请求中更小的值 |

## 引擎参数与 Rust 接口

`engine.partition_memory_mib` 默认 16，范围 1–65536，用于按查询内存预算估算目标分区数。Gremlin 的步骤数、扫描数和展开后计划大小上限分别由 `engine.gremlin_max_steps`（256）、`engine.gremlin_max_scans`（512）和 `engine.gremlin_max_plan_kib`（256 KiB）控制。增大循环上限后，展开的计划仍受这些上限约束。

原有 Rust 调用继续使用 `Catalog`、`Engine::new` 和 `Engine::new_with_limits`。加载含任务规则的模型时使用 `ModelCatalog::load` 和 `Engine::from_model`，图映射位于 `model.mapping`。直接用 `Catalog::load` 读取带自定义任务或非默认规则的文件会报错，避免丢失规则。原有 `QueryMetrics` 字段保持不变。

## 遍历边界

`max_traversal_hops` 同时约束 `traverse --max-hops`、Rust 的 `Traversal.max_hops`、Cypher 中的 `*N`、`*MIN..MAX` 和 Gremlin 的 `repeat()`。显式上界过大时请求会失败。Gremlin 的循环运行到上限后仍需继续时也会报错。举例来说，设置为 1 时，`[:Transfer*1..2]` 会被拒绝，`[:Transfer*0..1]` 可以执行。

未显式设置上界的 Cypher 最短路继续按原先的最短路语义执行。分区 CSR 的有界遍历由 `cluster.csr_max_hops` 单独控制，默认 1024，范围 1–4096。查询超时、内存、溢写和计划复杂度仍各自生效。

## 检查请求参数和会话参数

使用仓库中的 [CSV 和 JSON Lines 模型](../examples/text/graph.yaml) 即可运行以下示例。

```sh
cat > runtime.yaml <<'YAML'
max_traversal_hops: 12
low_memory_mib: 64
low_memory_partitions: 3
low_memory_batch_size: 96
YAML

graphlake --runtime-config runtime.yaml --catalog examples/text/graph.yaml \
  --memory-mib 64 --partitions 1 --batch-size 1024 --diagnostics query \
  'MATCH (a:Account) WHERE EXISTS { MATCH (a)-[:Transfer]->(:Account) }
   RETURN a.id AS id ORDER BY id'
```

从标准错误输出的 `metrics` 查看 `requested_partitions` 和 `requested_batch_size`，示例中分别为 1 和 1024。执行会话实际采用的 `target_partitions` 和 `batch_size` 分别为 3 和 96。单个算子的并行度和每批实际输出的行数仍会随执行计划与数据变化。Rust 的 `QueryResult::execution_settings()` 提供相同字段。

低内存时，图查询会话会关闭 DISTINCT 聚合的软限制优化。对不走分区 CSR 且含 `EXISTS { … }`、`COUNT { … }` 或模式推导式的 Cypher，执行器还会采用表中的目标分区数与批次上限，以便使用可溢写的归并连接。归并连接需要至少两个目标分区。设置 `low_memory_mib: 0` 或禁止溢写会关闭上述调整，图查询仍按内存预算限制常规并行度。提高分区数或批次上限前，请用实际负载核对内存与磁盘预算。
