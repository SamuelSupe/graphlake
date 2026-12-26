use std::{collections::BTreeMap, fs::File, path::Path, sync::Arc};

use ahash::AHashSet;
use anyhow::{Context, Result, ensure};
use datafusion::{
    arrow::{
        array::{Array, AsArray},
        compute,
        datatypes::{
            DataType, Date32Type, Date64Type, Int8Type, Int16Type, Int32Type, Int64Type,
            TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
            TimestampSecondType, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
        },
        row::{RowConverter, SortField},
    },
    common::{DataFusionError, ScalarValue},
    dataframe::DataFrame,
    execution::{
        memory_pool::{FairSpillPool, MemoryConsumer, MemoryReservation},
        runtime_env::RuntimeEnv,
        session_state::SessionStateBuilder,
    },
    prelude::{ParquetReadOptions, SessionContext, col, lit},
};
use futures::TryStreamExt;
use parquet::{arrow::ArrowWriter, file::properties::WriterProperties};
use rustc_hash::FxHashSet;

use super::{
    key_index, overlay, row_groups,
    store::{Mode, Table},
};
use crate::{
    Catalog, QueryOptions,
    catalog::ident,
    engine::{Admission, QueryScope},
    source::{parquet::ParquetTable, parquet_snapshot::Snapshot},
};

pub(super) async fn run(
    table: &Table,
    path: &Path,
    mode: Mode,
    options: QueryOptions,
    admission: &Arc<Admission>,
) -> Result<(u64, u64, crate::source::ReadMetrics, Option<uuid::Uuid>)> {
    let scope = Arc::new(QueryScope::new(options, admission).await?);
    let (loaded, total) = scope.run(load(table, path, mode, &scope)).await?;
    let generation = Snapshot::read(path)?
        .filter(|snapshot| {
            snapshot
                .indexed
                .as_ref()
                .is_some_and(|index| index.run_id == table.history[0].id)
        })
        .map(|snapshot| snapshot.generation);
    Ok((loaded, total, scope.reads.metrics(), generation))
}

async fn load(
    table: &Table,
    path: &Path,
    mode: Mode,
    scope: &Arc<QueryScope>,
) -> Result<(u64, u64)> {
    let config = &table.config;
    let run_id = table.history[0].id;
    let context = scope.session();
    let snapshot = Snapshot::read(path)?;
    // A full refresh can repair missing parts using the committed logical
    // schema. Incremental refresh still needs the previous generation intact.
    let full_schema = if mode == Mode::Full {
        snapshot.as_ref().and_then(Snapshot::committed_schema)
    } else {
        None
    };
    let previous = if full_schema.is_some() {
        None
    } else if let Some(snapshot) = &snapshot {
        let table = ParquetTable::open_snapshot(
            path,
            snapshot.clone(),
            Arc::clone(&scope.runtime.memory_pool),
            Arc::clone(&scope.reads),
        )
        .await?;
        Some(context.read_table(Arc::new(table))?)
    } else if path.is_file() {
        Some(
            context
                .read_parquet(
                    path.to_str().context("invalid local path")?,
                    ParquetReadOptions::default(),
                )
                .await?,
        )
    } else {
        None
    };
    let checkpoint = match (&previous, mode) {
        (Some(previous), Mode::Incremental) => {
            context.register_table("previous", previous.clone().into_view())?;
            let name = config
                .watermark_column
                .as_deref()
                .context("missing watermark column")?;
            if let Some(snapshot) = &snapshot
                && let Some(index) = &snapshot.indexed
            {
                ensure!(
                    index.keys == config.key_columns && index.watermark_column == name,
                    "local snapshot key or watermark does not match its definition"
                );
                for part in &snapshot.parts {
                    ensure!(
                        part.path(path).metadata()?.is_file(),
                        "missing local snapshot part"
                    );
                }
                Some((key_index::checkpoint(index)?, snapshot.rows()))
            } else if let Some(snapshot) = &snapshot {
                // The newest delta was filtered at the previous watermark. It
                // therefore contains the maximum of the committed snapshot.
                let latest = snapshot
                    .parts
                    .last()
                    .expect("manifest has parts")
                    .path(path);
                context
                    .register_parquet(
                        "checkpoint",
                        latest.to_str().context("invalid local path")?,
                        ParquetReadOptions::default(),
                    )
                    .await?;
                let batches = context
                    .sql(&format!("SELECT MAX({}) FROM checkpoint", ident(name)))
                    .await?
                    .collect()
                    .await?;
                let watermark = ScalarValue::try_from_array(batches[0].column(0), 0)?;
                Some((watermark, snapshot.rows()))
            } else {
                let batches = context
                    .sql(&format!(
                        "SELECT MAX({}), COUNT(*) FROM previous",
                        ident(name)
                    ))
                    .await?
                    .collect()
                    .await?;
                let watermark = ScalarValue::try_from_array(batches[0].column(0), 0)?;
                let rows = ScalarValue::try_from_array(batches[0].column(1), 0)?;
                let ScalarValue::Int64(Some(rows)) = rows else {
                    anyhow::bail!("invalid local row count")
                };
                Some((watermark, u64::try_from(rows)?))
            }
        }
        _ => None,
    };
    let watermark = checkpoint
        .as_ref()
        .map(|(value, _)| value)
        .filter(|value| !value.is_null());
    let lower = watermark
        .map(|value| lookback(value, config.lookback))
        .transpose()?;
    let lower = lower.as_ref();
    let (source_name, _) = config
        .source_table
        .split_once('.')
        .context("invalid source table")?;
    let catalog = Catalog {
        graph: "local_table_load".into(),
        semantics: None,
        tasks: Default::default(),
        sources: BTreeMap::from([(source_name.into(), table.source.clone())]),
        nodes: BTreeMap::new(),
        edges: BTreeMap::new(),
        export_locations: BTreeMap::new(),
        freshness: Default::default(),
    };
    let predicates = lower
        .and_then(|value| {
            // Keep the existing integer path for connectors without typed watermarks.
            let value = match value {
                ScalarValue::Int16(Some(v)) => serde_json::json!(v),
                ScalarValue::Int32(Some(v)) => serde_json::json!(v),
                ScalarValue::Int64(Some(v)) => serde_json::json!(v),
                ScalarValue::UInt16(Some(v)) => serde_json::json!(v),
                ScalarValue::UInt32(Some(v)) => serde_json::json!(v),
                ScalarValue::UInt64(Some(v)) => serde_json::json!(v),
                _ => return None,
            };
            Some(crate::Predicate {
                column: config.watermark_column.clone().unwrap(),
                op: crate::Comparison::Ge,
                value,
            })
        })
        .into_iter()
        .collect();
    let (mut incoming, _prepared) = crate::engine::sources::table(
        &catalog,
        &config.source_table,
        &config.columns,
        predicates,
        config.watermark_column.as_deref().zip(lower),
        scope,
    )
    .await?;
    // Preserve the configured order even when a connector sorts its projection.
    incoming = incoming.select(
        config
            .columns
            .iter()
            .map(|name| col(ident(name)))
            .collect::<Vec<_>>(),
    )?;
    if let Some(name) = &config.watermark_column {
        let field = incoming.schema().field_with_unqualified_name(name)?;
        ensure!(
            matches!(
                field.data_type(),
                DataType::Int8
                    | DataType::Int16
                    | DataType::Int32
                    | DataType::Int64
                    | DataType::UInt8
                    | DataType::UInt16
                    | DataType::UInt32
                    | DataType::UInt64
                    | DataType::Date32
                    | DataType::Date64
                    | DataType::Timestamp(_, _)
            ),
            "增量字段必须是整数、日期或时间戳"
        );
        if let Some(value) = lower {
            ensure!(
                *field.data_type() == value.data_type(),
                "增量字段类型已变化，请新建本地表"
            );
            incoming = incoming.filter(col(ident(name)).gt_eq(lit(value.clone())))?;
        }
    }
    let root = path.parent().context("missing local table directory")?;
    let delta = staging_file(root)?;
    let write_stats = write_observed(
        incoming,
        delta.as_file().try_clone()?,
        scope,
        Some(ObserveSpec {
            key_columns: &config.key_columns,
            watermark_column: config.watermark_column.as_deref(),
            deleted_column: config.deleted_column.as_deref(),
        }),
    )
    .await?;
    let loaded = write_stats.rows;
    let delta_bytes = delta.as_file().metadata()?.len();
    scope.reads.local_parquet_write(delta_bytes);
    if snapshot.is_some() {
        let locations = [delta.path().to_string_lossy().into_owned()];
        let (table, _) = ParquetTable::open(
            &locations,
            &[],
            Arc::clone(&scope.runtime.memory_pool),
            Arc::clone(&scope.reads),
            false,
        )
        .await?;
        context.register_table("incoming", Arc::new(table))?;
    } else {
        context
            .register_parquet(
                "incoming",
                delta.path().to_str().context("non-UTF-8 staging path")?,
                ParquetReadOptions::default(),
            )
            .await?;
    }
    let incoming = context.table("incoming").await?;
    if let Some(expected) = full_schema
        .map(|schema| schema.fields())
        .or_else(|| previous.as_ref().map(|frame| frame.schema().fields()))
    {
        let same = expected
            .iter()
            .zip(incoming.schema().fields())
            .all(|(a, b)| a.name() == b.name() && a.data_type() == b.data_type());
        ensure!(
            same && expected.len() == incoming.schema().fields().len(),
            "来源字段类型已变化，请新建本地表"
        );
    }
    if !config.key_columns.is_empty() {
        ensure!(!write_stats.key_null, "主键不能包含空值");
        match write_stats.key_dups {
            KeyDupState::Unique => {}
            KeyDupState::Duplicate => {
                anyhow::bail!("来源包含重复主键；请修正来源后重试");
            }
            KeyDupState::Unchecked => {
                let keys = config
                    .key_columns
                    .iter()
                    .map(|name| ident(name))
                    .collect::<Vec<_>>()
                    .join(", ");
                ensure!(
                    !any(
                        &context,
                        &format!(
                            "SELECT 1 FROM incoming GROUP BY {keys} HAVING COUNT(*) > 1 LIMIT 1"
                        )
                    )
                    .await?,
                    "来源包含重复主键；请修正来源后重试"
                );
            }
        }
    }
    if config.watermark_column.is_some() {
        ensure!(!write_stats.watermark_null, "增量字段不能包含空值");
    }
    let deleted = if let Some(column) = &config.deleted_column {
        let field = incoming.schema().field_with_unqualified_name(column)?;
        let column = ident(column);
        let condition = match field.data_type() {
            DataType::Boolean => column.clone(),
            kind if kind.is_integer() => format!("{column} <> 0"),
            _ => anyhow::bail!("删除标记必须是布尔值或整数"),
        };
        ensure!(!write_stats.deleted_null, "删除标记不能包含空值");
        write_stats.has_deleted.then_some(condition)
    } else {
        None
    };
    let candidate = if let Some(column) = config.watermark_column.as_deref()
        && key_index::supports(
            incoming.schema().as_arrow(),
            &config.key_columns,
            config.deleted_column.is_some() || config.lookback != 0,
        ) {
        let highest = match write_stats.max_watermark {
            Some(value) => value,
            None => ScalarValue::try_from(
                incoming
                    .schema()
                    .field_with_unqualified_name(column)?
                    .data_type(),
            )?,
        };
        let highest = match watermark {
            Some(old) if highest.is_null() || highest < *old => old.clone(),
            _ => highest,
        };
        Some((column, highest))
    } else {
        ensure!(
            config.deleted_column.is_none() && config.lookback == 0,
            "重读窗口与删除标记需要字符串、整数或二进制主键"
        );
        None
    };
    if let Some((column, next)) = &candidate
        && checkpoint.is_some()
        && loaded > 0
        && delta_bytes <= overlay::MAX_DELTA_BYTES
    {
        let deleted_column = deleted.as_ref().and(config.deleted_column.as_deref());
        match tokio::task::block_in_place(|| {
            key_index::incremental(
                path,
                table.managed,
                snapshot.as_ref(),
                &delta,
                &config.key_columns,
                column,
                next,
                deleted_column,
                run_id,
                scope,
            )
        }) {
            Ok(Some(total)) => return Ok((loaded, total)),
            Ok(None) => {}
            Err(error) if out_of_memory(&error) => {}
            Err(error) => return Err(error),
        }
    }
    let (output, total) = if let Some((_, total)) = checkpoint {
        let same_boundary = if deleted.is_none()
            && config.lookback == 0
            && loaded > 0
            && loaded <= scope.options.batch_size as u64
            && let (Some(column), Some(watermark)) = (config.watermark_column.as_deref(), watermark)
        {
            unchanged(&context, &incoming, column, watermark, loaded as usize).await?
        } else {
            false
        };
        if loaded == 0 || same_boundary {
            scope.check()?;
            return Ok((loaded, total));
        }
        if let Some(mark) = &deleted
            && sql_comparable_schema(incoming.schema().as_arrow())
            && candidate
                .as_ref()
                .is_some_and(|(_, high)| Some(high) == watermark)
        {
            let keys = config
                .key_columns
                .iter()
                .map(|name| ident(name))
                .collect::<Vec<_>>()
                .join(", ");
            let changed = async {
                if any(&context, &format!("SELECT 1 FROM (SELECT {keys} FROM incoming WHERE {mark}) d JOIN previous p USING ({keys}) LIMIT 1")).await? {
                    return Ok(true);
                }
                any(&context, &format!("(SELECT * FROM incoming WHERE NOT ({mark}) EXCEPT SELECT * FROM previous) LIMIT 1")).await
            }
            .await;
            match changed {
                Ok(false) => return Ok((loaded, total)),
                Ok(true) => {}
                Err(error) if out_of_memory(&error) => {}
                Err(error) => return Err(error),
            }
        }
        let selective = if candidate.is_none()
            && delta_bytes <= overlay::MAX_DELTA_BYTES
            && let [key] = config.key_columns.as_slice()
            && incoming
                .schema()
                .field_with_unqualified_name(key)?
                .data_type()
                .is_signed_integer()
        {
            if delta.as_file().metadata()?.len() <= overlay::MAX_DELTA_BYTES {
                let anchor = path.to_owned();
                let previous = snapshot.clone();
                let staged = delta.reopen()?;
                let key = key.clone();
                let worker_scope = Arc::clone(scope);
                let prepared = match tokio::task::spawn_blocking(move || {
                    overlay::prepare(&anchor, previous, staged, &key, &worker_scope)
                })
                .await?
                {
                    Ok(prepared) => prepared,
                    Err(error) if out_of_memory(&error) => None,
                    Err(error) => return Err(error),
                };
                if let Some(next) = prepared
                    && crate::blocking(|| {
                        overlay::publish(path, Some(&delta), &next, scope, || Ok(()))
                    })?
                {
                    return Ok((loaded, next.snapshot.rows()));
                }
            }
            if snapshot.is_none() {
                let previous = File::open(path)?;
                let incoming = delta.reopen()?;
                let root = root.to_owned();
                let key = key.clone();
                let scope = Arc::clone(scope);
                match tokio::task::spawn_blocking(move || {
                    row_groups::merge(previous, incoming, &root, &key, &scope)
                })
                .await?
                {
                    Ok(merged) => merged,
                    Err(error) if out_of_memory(&error) => None,
                    Err(error) => return Err(error),
                }
            } else {
                None
            }
        } else {
            None
        };
        if let Some(result) = selective {
            result
        } else if key_index::supports(incoming.schema().as_arrow(), &config.key_columns, true) {
            let output = staging_file(root)?;
            let total = tokio::task::block_in_place(|| {
                key_index::compact(
                    path,
                    snapshot.as_ref(),
                    &delta,
                    output.reopen()?,
                    &config.key_columns,
                    config.deleted_column.as_deref(),
                    scope,
                )
            })?;
            scope
                .reads
                .local_parquet_write(output.as_file().metadata()?.len());
            (output, total)
        } else {
            let keys = config
                .key_columns
                .iter()
                .map(|name| format!("p.{} = i.{}", ident(name), ident(name)))
                .collect::<Vec<_>>()
                .join(" AND ");
            let (compaction, _sort_budget) = compaction_session(&context, scope)?;
            let visible = deleted
                .as_ref()
                .map_or(String::new(), |mark| format!(" WHERE NOT ({mark})"));
            let merged = compaction
                .sql(&format!(
                    "SELECT p.* FROM previous p LEFT ANTI JOIN incoming i ON {keys} UNION ALL SELECT * FROM incoming{visible}"
                ))
                .await?;
            let output = staging_file(root)?;
            let total = write(merged, output.as_file().try_clone()?, scope).await?;
            scope
                .reads
                .local_parquet_write(output.as_file().metadata()?.len());
            (output, total)
        }
    } else if let Some(mark) = &deleted {
        let output = staging_file(root)?;
        let frame = context
            .sql(&format!("SELECT * FROM incoming WHERE NOT ({mark})"))
            .await?;
        let rows = write(frame, output.as_file().try_clone()?, scope).await?;
        scope
            .reads
            .local_parquet_write(output.as_file().metadata()?.len());
        (output, rows)
    } else {
        (delta, loaded)
    };
    scope.check()?;
    if let Some((column, value)) = &candidate {
        tokio::task::block_in_place(|| {
            key_index::full(
                path,
                table.managed,
                &output,
                &config.key_columns,
                column,
                value,
                run_id,
                scope,
            )
        })?;
        return Ok((loaded, total));
    }
    crate::blocking(|| -> Result<()> {
        output.as_file().sync_all()?;
        scope.check()?;
        // The checkpoint is MAX(watermark) in this same file. A restart can never
        // advance a separate checkpoint past the data that was atomically installed.
        output.persist(path)?;
        File::open(root)?.sync_all()?;
        Ok(())
    })?;
    Ok((loaded, total))
}

fn compaction_session(
    context: &SessionContext,
    scope: &QueryScope,
) -> Result<(SessionContext, MemoryReservation)> {
    // Sorts can spill, but the Parquet readers cannot evict their input pages.
    // Cap the planner's pool while keeping both pools within the query budget.
    let sort_bytes = scope.options.memory_bytes / 2;
    let budget = MemoryConsumer::new("local table compaction").register(&scope.runtime.memory_pool);
    budget.try_grow(sort_bytes)?;
    let runtime = Arc::new(RuntimeEnv {
        memory_pool: Arc::new(FairSpillPool::new(sort_bytes)),
        disk_manager: scope.runtime.disk_manager.clone(),
        cache_manager: scope.runtime.cache_manager.clone(),
        object_store_registry: scope.runtime.object_store_registry.clone(),
    });
    let mut state = context.state();
    let options = state.config_mut().options_mut();
    options.optimizer.prefer_hash_join = false;
    options.execution.sort_spill_reservation_bytes = 256 * 1024;
    options.execution.target_partitions = options.execution.target_partitions.max(2);
    let state = SessionStateBuilder::new_from_existing(state)
        .with_runtime_env(runtime)
        .build();
    Ok((SessionContext::new_with_state(state), budget))
}

fn out_of_memory(error: &anyhow::Error) -> bool {
    error.chain().any(|error| {
        error
            .downcast_ref::<DataFusionError>()
            .is_some_and(|error| {
                matches!(error.find_root(), DataFusionError::ResourcesExhausted(_))
            })
    })
}

fn lookback(value: &ScalarValue, distance: u64) -> Result<ScalarValue> {
    if distance == 0 {
        return Ok(value.clone());
    }
    use ScalarValue::*;
    let signed = |n: i64| (i128::from(n) - i128::from(distance)).max(i128::from(i64::MIN)) as i64;
    Ok(match value {
        Int8(Some(v)) => Int8(Some(signed((*v).into()).max(i8::MIN.into()) as i8)),
        Int16(Some(v)) => Int16(Some(signed((*v).into()).max(i16::MIN.into()) as i16)),
        Int32(Some(v)) => Int32(Some(signed((*v).into()).max(i32::MIN.into()) as i32)),
        Int64(Some(v)) => Int64(Some(signed(*v))),
        UInt8(Some(v)) => UInt8(Some(u64::from(*v).saturating_sub(distance) as u8)),
        UInt16(Some(v)) => UInt16(Some(u64::from(*v).saturating_sub(distance) as u16)),
        UInt32(Some(v)) => UInt32(Some(u64::from(*v).saturating_sub(distance) as u32)),
        UInt64(Some(v)) => UInt64(Some(v.saturating_sub(distance))),
        Date32(Some(v)) => Date32(Some(signed((*v).into()).max(i32::MIN.into()) as i32)),
        Date64(Some(v)) => Date64(Some(signed(*v))),
        TimestampSecond(Some(v), tz) => TimestampSecond(Some(signed(*v)), tz.clone()),
        TimestampMillisecond(Some(v), tz) => TimestampMillisecond(Some(signed(*v)), tz.clone()),
        TimestampMicrosecond(Some(v), tz) => TimestampMicrosecond(Some(signed(*v)), tz.clone()),
        TimestampNanosecond(Some(v), tz) => TimestampNanosecond(Some(signed(*v)), tz.clone()),
        _ => anyhow::bail!("增量字段不支持重读窗口"),
    })
}

pub(super) fn clean_parts(path: &Path) {
    if let Err(error) = overlay::clean(path) {
        eprintln!("GraphLake local-table part cleanup failed: {error}");
    }
}

pub(super) fn staging_file(root: &Path) -> std::io::Result<tempfile::NamedTempFile> {
    tempfile::Builder::new()
        .prefix(".sync-")
        .suffix(".parquet")
        .tempfile_in(root)
}

fn sql_comparable_schema(schema: &datafusion::arrow::datatypes::Schema) -> bool {
    // Only use SQL equality for types whose equal values are interchangeable.
    // Other types (e.g. floats and nested values) use the normal merge path.
    schema.fields().iter().all(|field| {
        matches!(
            field.data_type(),
            DataType::Boolean
                | DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
                | DataType::Date32
                | DataType::Date64
                | DataType::Timestamp(_, _)
                | DataType::Utf8
                | DataType::LargeUtf8
                | DataType::Utf8View
                | DataType::Binary
                | DataType::LargeBinary
                | DataType::BinaryView
        )
    })
}

async fn unchanged(
    context: &SessionContext,
    incoming: &DataFrame,
    column: &str,
    watermark: &ScalarValue,
    loaded: usize,
) -> Result<bool> {
    if !sql_comparable_schema(incoming.schema().as_arrow()) {
        return Ok(false);
    }
    let boundary = context
        .table("previous")
        .await?
        .filter(col(ident(column)).eq(lit(watermark.clone())))?
        .limit(0, Some(loaded))?;
    let difference = incoming.clone().except(boundary)?.limit(0, Some(1))?;
    match difference.collect().await {
        Ok(batches) => Ok(batches.iter().all(|batch| batch.num_rows() == 0)),
        // Comparing every field can take more memory than the key-only merge.
        Err(error) if matches!(error.find_root(), DataFusionError::ResourcesExhausted(_)) => {
            Ok(false)
        }
        Err(error) => Err(error.into()),
    }
}

async fn any(context: &SessionContext, sql: &str) -> Result<bool> {
    Ok(context
        .sql(sql)
        .await?
        .collect()
        .await?
        .iter()
        .any(|b| b.num_rows() > 0))
}

struct ObserveSpec<'a> {
    key_columns: &'a [String],
    watermark_column: Option<&'a str>,
    deleted_column: Option<&'a str>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum KeyDupState {
    Unique,
    Duplicate,
    Unchecked,
}

struct WriteStats {
    rows: u64,
    key_null: bool,
    key_dups: KeyDupState,
    watermark_null: bool,
    deleted_null: bool,
    has_deleted: bool,
    max_watermark: Option<ScalarValue>,
}

enum KeyTracker {
    Int64(usize, FxHashSet<i64>),
    Bytes(Vec<usize>, RowConverter, AHashSet<Box<[u8]>>),
    Done(KeyDupState),
}

fn batch_has_deleted(col: &dyn Array) -> bool {
    if col.is_empty() || col.null_count() == col.len() {
        return false;
    }
    macro_rules! check_int {
        ($ty:ty) => {{
            let arr = col.as_primitive::<$ty>();
            if arr.null_count() == 0 {
                arr.values().iter().any(|&v| v != 0)
            } else {
                arr.iter().any(|v| matches!(v, Some(x) if x != 0))
            }
        }};
    }
    match col.data_type() {
        DataType::Boolean => col.as_boolean().true_count() > 0,
        DataType::Int8 => check_int!(Int8Type),
        DataType::Int16 => check_int!(Int16Type),
        DataType::Int32 => check_int!(Int32Type),
        DataType::Int64 => check_int!(Int64Type),
        DataType::UInt8 => check_int!(UInt8Type),
        DataType::UInt16 => check_int!(UInt16Type),
        DataType::UInt32 => check_int!(UInt32Type),
        DataType::UInt64 => check_int!(UInt64Type),
        _ => false,
    }
}

fn batch_max_watermark(col: &dyn Array) -> Option<ScalarValue> {
    if col.is_empty() || col.null_count() == col.len() {
        return None;
    }
    match col.data_type() {
        DataType::Int8 => {
            compute::max(col.as_primitive::<Int8Type>()).map(|v| ScalarValue::Int8(Some(v)))
        }
        DataType::Int16 => {
            compute::max(col.as_primitive::<Int16Type>()).map(|v| ScalarValue::Int16(Some(v)))
        }
        DataType::Int32 => {
            compute::max(col.as_primitive::<Int32Type>()).map(|v| ScalarValue::Int32(Some(v)))
        }
        DataType::Int64 => {
            compute::max(col.as_primitive::<Int64Type>()).map(|v| ScalarValue::Int64(Some(v)))
        }
        DataType::UInt8 => {
            compute::max(col.as_primitive::<UInt8Type>()).map(|v| ScalarValue::UInt8(Some(v)))
        }
        DataType::UInt16 => {
            compute::max(col.as_primitive::<UInt16Type>()).map(|v| ScalarValue::UInt16(Some(v)))
        }
        DataType::UInt32 => {
            compute::max(col.as_primitive::<UInt32Type>()).map(|v| ScalarValue::UInt32(Some(v)))
        }
        DataType::UInt64 => {
            compute::max(col.as_primitive::<UInt64Type>()).map(|v| ScalarValue::UInt64(Some(v)))
        }
        DataType::Date32 => {
            compute::max(col.as_primitive::<Date32Type>()).map(|v| ScalarValue::Date32(Some(v)))
        }
        DataType::Date64 => {
            compute::max(col.as_primitive::<Date64Type>()).map(|v| ScalarValue::Date64(Some(v)))
        }
        DataType::Timestamp(unit, tz) => match unit {
            datafusion::arrow::datatypes::TimeUnit::Second => {
                compute::max(col.as_primitive::<TimestampSecondType>())
                    .map(|v| ScalarValue::TimestampSecond(Some(v), tz.clone()))
            }
            datafusion::arrow::datatypes::TimeUnit::Millisecond => {
                compute::max(col.as_primitive::<TimestampMillisecondType>())
                    .map(|v| ScalarValue::TimestampMillisecond(Some(v), tz.clone()))
            }
            datafusion::arrow::datatypes::TimeUnit::Microsecond => {
                compute::max(col.as_primitive::<TimestampMicrosecondType>())
                    .map(|v| ScalarValue::TimestampMicrosecond(Some(v), tz.clone()))
            }
            datafusion::arrow::datatypes::TimeUnit::Nanosecond => {
                compute::max(col.as_primitive::<TimestampNanosecondType>())
                    .map(|v| ScalarValue::TimestampNanosecond(Some(v), tz.clone()))
            }
        },
        _ => None,
    }
}

async fn write(frame: DataFrame, file: File, scope: &QueryScope) -> Result<u64> {
    Ok(write_observed(frame, file, scope, None).await?.rows)
}

async fn write_observed(
    frame: DataFrame,
    file: File,
    scope: &QueryScope,
    observe: Option<ObserveSpec<'_>>,
) -> Result<WriteStats> {
    use std::sync::atomic::{AtomicBool, Ordering};
    struct AbortGuard(Arc<AtomicBool>, bool);
    impl Drop for AbortGuard {
        fn drop(&mut self) {
            if !self.1 {
                self.0.store(true, Ordering::Relaxed);
            }
        }
    }

    let mut stream = frame.execute_stream().await?;
    let schema = stream.schema();
    let flush_limit = scope.options.memory_bytes / 8;
    let key_indices: Vec<usize> = observe
        .as_ref()
        .map(|spec| {
            spec.key_columns
                .iter()
                .filter_map(|name| schema.index_of(name).ok())
                .collect()
        })
        .unwrap_or_default();
    let watermark_index = observe
        .as_ref()
        .and_then(|spec| spec.watermark_column)
        .and_then(|name| schema.index_of(name).ok());
    let deleted_index = observe
        .as_ref()
        .and_then(|spec| spec.deleted_column)
        .and_then(|name| schema.index_of(name).ok());
    let key_budget =
        MemoryConsumer::new("local table key validation").register(&scope.runtime.memory_pool);
    let key_cap = scope.options.memory_bytes / 8;
    let mut key_reserved = 0usize;
    let mut key_tracker = if let Some(spec) = &observe
        && !spec.key_columns.is_empty()
        && key_indices.len() == spec.key_columns.len()
    {
        if key_indices.len() == 1
            && matches!(schema.field(key_indices[0]).data_type(), DataType::Int64)
        {
            KeyTracker::Int64(key_indices[0], FxHashSet::default())
        } else {
            let fields = key_indices
                .iter()
                .map(|&i| SortField::new(schema.field(i).data_type().clone()))
                .collect();
            match RowConverter::new(fields) {
                Ok(converter) => KeyTracker::Bytes(key_indices.clone(), converter, AHashSet::new()),
                Err(_) => KeyTracker::Done(KeyDupState::Unchecked),
            }
        }
    } else {
        KeyTracker::Done(KeyDupState::Unchecked)
    };
    let mut key_null = false;
    let mut watermark_null = false;
    let mut deleted_null = false;
    let mut has_deleted = false;
    let mut max_watermark: Option<ScalarValue> = None;

    let (send, mut receive) = tokio::sync::mpsc::channel::<(
        datafusion::arrow::array::RecordBatch,
        datafusion::execution::memory_pool::MemoryReservation,
    )>(2);
    let cancelled = scope.options.cancellation.clone();
    let deadline = scope.deadline;
    let aborted = Arc::new(AtomicBool::new(false));
    let mut abort_guard = AbortGuard(Arc::clone(&aborted), false);
    let writer_aborted = Arc::clone(&aborted);
    let task = tokio::task::spawn_blocking(move || -> Result<u64> {
        let mut writer = ArrowWriter::try_new(file, schema, Some(writer_properties()))?;
        let mut count = 0;
        while let Some((batch, _budget)) = receive.blocking_recv() {
            if writer_aborted.load(Ordering::Relaxed) {
                return Ok(count);
            }
            ensure!(!cancelled.is_cancelled(), "query cancelled");
            ensure!(
                tokio::time::Instant::now() < deadline,
                "query deadline exceeded"
            );
            count += batch.num_rows() as u64;
            writer.write(&batch)?;
            if writer.memory_size() > flush_limit {
                writer.flush()?;
            }
        }
        if writer_aborted.load(Ordering::Relaxed) {
            return Ok(count);
        }
        ensure!(!cancelled.is_cancelled(), "query cancelled");
        ensure!(
            tokio::time::Instant::now() < deadline,
            "query deadline exceeded"
        );
        writer.close()?;
        Ok(count)
    });
    let mut stream_err: Option<anyhow::Error> = None;
    loop {
        match stream.try_next().await {
            Ok(Some(batch)) => {
                if let Err(error) = scope.check() {
                    stream_err = Some(error);
                    break;
                }
                if observe.is_some() && batch.num_rows() > 0 {
                    if !key_null
                        && key_indices
                            .iter()
                            .any(|&i| batch.column(i).null_count() > 0)
                    {
                        key_null = true;
                        key_tracker = KeyTracker::Done(KeyDupState::Unchecked);
                        key_budget.free();
                    }
                    if !key_null {
                        match &mut key_tracker {
                            KeyTracker::Int64(idx, set) => {
                                let vals = batch.column(*idx).as_primitive::<Int64Type>().values();
                                let need = vals.len().saturating_mul(16);
                                if key_reserved.saturating_add(need) <= key_cap
                                    && key_budget.try_grow(need).is_ok()
                                {
                                    key_reserved = key_reserved.saturating_add(need);
                                    set.reserve(vals.len());
                                    if vals.iter().any(|&v| !set.insert(v)) {
                                        key_tracker = KeyTracker::Done(KeyDupState::Duplicate);
                                        key_budget.free();
                                    }
                                } else {
                                    key_tracker = KeyTracker::Done(KeyDupState::Unchecked);
                                    key_budget.free();
                                }
                            }
                            KeyTracker::Bytes(indices, converter, set) => {
                                let cols: Vec<_> =
                                    indices.iter().map(|&i| batch.column(i).clone()).collect();
                                match converter.convert_columns(&cols) {
                                    Ok(encoded) => {
                                        let need = encoded
                                            .size()
                                            .saturating_add(batch.num_rows().saturating_mul(32));
                                        if key_reserved.saturating_add(need) <= key_cap
                                            && key_budget.try_grow(need).is_ok()
                                        {
                                            key_reserved = key_reserved.saturating_add(need);
                                            set.reserve(batch.num_rows());
                                            for row in encoded.iter() {
                                                if !set.insert(Box::from(row.as_ref())) {
                                                    key_tracker =
                                                        KeyTracker::Done(KeyDupState::Duplicate);
                                                    key_budget.free();
                                                    break;
                                                }
                                            }
                                        } else {
                                            key_tracker = KeyTracker::Done(KeyDupState::Unchecked);
                                            key_budget.free();
                                        }
                                    }
                                    Err(_) => {
                                        key_tracker = KeyTracker::Done(KeyDupState::Unchecked);
                                        key_budget.free();
                                    }
                                }
                            }
                            KeyTracker::Done(_) => {}
                        }
                    }
                    if let Some(idx) = watermark_index {
                        let col = batch.column(idx);
                        if col.null_count() > 0 {
                            watermark_null = true;
                        }
                        if let Some(candidate) = batch_max_watermark(col.as_ref())
                            && max_watermark
                                .as_ref()
                                .is_none_or(|current| candidate > *current)
                        {
                            max_watermark = Some(candidate);
                        }
                    }
                    if let Some(idx) = deleted_index {
                        let col = batch.column(idx);
                        if col.null_count() > 0 {
                            deleted_null = true;
                        }
                        if !has_deleted && batch_has_deleted(col.as_ref()) {
                            has_deleted = true;
                        }
                    }
                }
                let budget = datafusion::execution::memory_pool::MemoryConsumer::new(
                    "local table parquet write queue",
                )
                .register(&scope.runtime.memory_pool);
                if let Err(error) = budget.try_grow(batch.get_array_memory_size()) {
                    stream_err = Some(error.into());
                    break;
                }
                if send.send((batch, budget)).await.is_err() {
                    break;
                }
            }
            Ok(None) => break,
            Err(error) => {
                stream_err = Some(error.into());
                break;
            }
        }
    }
    key_budget.free();
    if stream_err.is_some() {
        aborted.store(true, Ordering::Relaxed);
    } else {
        abort_guard.1 = true;
    }
    drop(send);
    let written = task.await?;
    if let Some(error) = stream_err {
        return Err(error);
    }
    let key_dups = match key_tracker {
        KeyTracker::Int64(..) | KeyTracker::Bytes(..) => KeyDupState::Unique,
        KeyTracker::Done(state) => state,
    };
    Ok(WriteStats {
        rows: written?,
        key_null,
        key_dups,
        watermark_null,
        deleted_null,
        has_deleted,
        max_watermark,
    })
}

pub(super) fn writer_properties() -> WriterProperties {
    WriterProperties::builder()
        .set_max_row_group_row_count(Some(8192))
        .build()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(flavor = "multi_thread")]
    async fn large_delta_compaction_preserves_rows_and_tombstones_under_a_small_budget()
    -> Result<()> {
        let scratch = tempfile::tempdir()?;
        let source = scratch.path().join("input.db");
        {
            let db = rusqlite::Connection::open(&source)?;
            db.execute_batch(
                "CREATE TABLE items(id INTEGER PRIMARY KEY, ver INTEGER NOT NULL,
                                    removed INTEGER NOT NULL, body BLOB NOT NULL) STRICT;
                 WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<4800)
                 INSERT INTO items SELECT i, i=1, 0, randomblob(4096) FROM n;",
            )?;
        }
        let mut table: Table = serde_json::from_value(serde_json::json!({
            "model": "model", "data_id": uuid::Uuid::new_v4(), "revision": uuid::Uuid::new_v4(),
            "source": {"type":"sqlite", "path":source},
            "config": {"name":"items","source_table":"db.items","columns":["id","ver","removed","body"],
                "key_columns":["id"],"watermark_column":"ver","deleted_column":"removed","mode":"incremental"},
            "history":[]
        }))?;
        let path = scratch.path().join("items.parquet");
        let admission = Arc::new(Admission::new(crate::EngineLimits::default())?);
        super::super::prepare_run(&mut table, Some(Mode::Full), false, false)
            .map_err(|error| anyhow::anyhow!(error.message))?;
        let (_, before, _, _) = run(
            &table,
            &path,
            Mode::Full,
            QueryOptions::default(),
            &admission,
        )
        .await?;
        assert_eq!(before, 4800);
        rusqlite::Connection::open(source)?.execute_batch(
            "UPDATE items SET body=randomblob(4096), ver=2 WHERE id BETWEEN 101 AND 4400;
             UPDATE items SET removed=1, ver=2 WHERE id<=100;
             INSERT INTO items VALUES (5000, 2, 0, x'0102');",
        )?;
        // Simulate the next load with a fresh run identifier and the old watermark intact.
        table.history[0].id = uuid::Uuid::new_v4();
        let (_, total, _, committed) = run(
            &table,
            &path,
            Mode::Incremental,
            QueryOptions {
                memory_bytes: 24 * 1024 * 1024,
                batch_size: 128,
                ..QueryOptions::default()
            },
            &admission,
        )
        .await?;
        assert_eq!(total, 4701);
        assert!(committed.is_some());
        let next = Snapshot::read(&path)?.expect("indexed local snapshot");
        assert_eq!(
            key_index::checkpoint(next.indexed.as_ref().unwrap())?,
            ScalarValue::Int64(Some(2))
        );
        let part = next.parts.first().expect("compacted base");
        let batches = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
            File::open(part.path(&path))?,
        )?
        .build()?;
        let mut items = Vec::new();
        for batch in batches {
            use crate::arrow::array::Int64Array;
            let batch = batch?;
            let keys = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .context("id column")?;
            let versions = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .context("version column")?;
            items.extend(
                keys.values()
                    .iter()
                    .copied()
                    .zip(versions.values().iter().copied()),
            );
        }
        items.sort_unstable();
        assert_eq!(
            items,
            (101..=4800)
                .chain([5000])
                .map(|id| (id, if (4401..=4800).contains(&id) { 0 } else { 2 }))
                .collect::<Vec<_>>()
        );
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn pure_soft_delete_incremental_sync_updates_last_part_and_watermark() -> Result<()> {
        let scratch = tempfile::tempdir()?;
        let source = scratch.path().join("soft_delete.db");
        {
            let db = rusqlite::Connection::open(&source)?;
            db.execute_batch(
                "CREATE TABLE items(id INTEGER PRIMARY KEY, ver INTEGER NOT NULL, removed INTEGER NOT NULL) STRICT;
                 INSERT INTO items VALUES (1, 1, 0), (2, 1, 0), (3, 1, 0);",
            )?;
        }
        let mut table: Table = serde_json::from_value(serde_json::json!({
            "model": "model", "data_id": uuid::Uuid::new_v4(), "revision": uuid::Uuid::new_v4(),
            "source": {"type":"sqlite", "path":source},
            "config": {"name":"items","source_table":"db.items","columns":["id","ver","removed"],
                "key_columns":["id"],"watermark_column":"ver","deleted_column":"removed","mode":"incremental"},
            "history":[]
        }))?;
        let path = scratch.path().join("items.parquet");
        let admission = Arc::new(Admission::new(crate::EngineLimits::default())?);
        super::super::prepare_run(&mut table, Some(Mode::Full), false, false)
            .map_err(|error| anyhow::anyhow!(error.message))?;
        let (_, before, _, _) = run(
            &table,
            &path,
            Mode::Full,
            QueryOptions::default(),
            &admission,
        )
        .await?;
        assert_eq!(before, 3);

        // Pure soft-delete targeting the sole (last) part right after Mode::Full.
        rusqlite::Connection::open(&source)?
            .execute_batch("UPDATE items SET removed = 1, ver = 2 WHERE id = 3;")?;
        table.history[0].id = uuid::Uuid::new_v4();
        let (_, total, _, committed) = run(
            &table,
            &path,
            Mode::Incremental,
            QueryOptions::default(),
            &admission,
        )
        .await?;
        assert_eq!(total, 2);
        assert!(committed.is_some());
        let snapshot =
            Snapshot::read(&path)?.expect("indexed local snapshot after pure soft-delete");
        assert_eq!(snapshot.rows(), 2);
        assert_eq!(
            key_index::checkpoint(snapshot.indexed.as_ref().unwrap())?,
            ScalarValue::Int64(Some(2))
        );

        // Re-running with an unchanged watermark and only already-deleted tombstones is a no-op.
        table.history[0].id = uuid::Uuid::new_v4();
        let (_, total_noop, _, _) = run(
            &table,
            &path,
            Mode::Incremental,
            QueryOptions::default(),
            &admission,
        )
        .await?;
        assert_eq!(total_noop, 2);
        Ok(())
    }
}
