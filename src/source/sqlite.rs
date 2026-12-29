use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use anyhow::{Context, Result, bail, ensure};
use datafusion::{
    arrow::{
        array::{
            ArrayRef, BinaryBuilder, BooleanBuilder, Float64Builder, Int64Builder, RecordBatch,
            StringBuilder,
        },
        datatypes::{DataType, Field, Schema, SchemaRef},
    },
    catalog::TableProvider,
    common::DataFusionError,
    execution::{
        memory_pool::{MemoryConsumer, MemoryReservation},
        runtime_env::RuntimeEnv,
    },
    physical_plan::stream::RecordBatchStreamAdapter,
};
use rusqlite::{
    Connection, OpenFlags, OptionalExtension, StatementStatus, params_from_iter,
    types::{Value, ValueRef},
};
use tokio_util::sync::CancellationToken;

use super::{ReadStats, snapshot::Buffer};
use crate::{
    Comparison, Predicate,
    catalog::ident,
    engine::{
        read_filters,
        sql_read::{Native, Pushdown},
    },
};

pub(crate) struct Snapshot {
    connection: Arc<Mutex<Connection>>,
    cancelled: CancellationToken,
    stats: Arc<ReadStats>,
    pub(crate) version: String,
}

impl Drop for Snapshot {
    fn drop(&mut self) {
        self.cancelled.cancel();
    }
}

impl Snapshot {
    pub(crate) async fn open(path: &str, timeout: Duration, stats: Arc<ReadStats>) -> Result<Self> {
        let cancelled = CancellationToken::new();
        let guard = cancelled.clone().drop_guard();
        let stop = cancelled.clone();
        let path = path.to_owned();
        let started = std::time::Instant::now();
        stats.request();
        let connection = tokio::task::spawn_blocking(move || -> Result<Connection> {
            ensure!(!stop.is_cancelled(), "SQLite read cancelled");
            let mut connection = Connection::open_with_flags(
                path,
                OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
            )?;
            let busy = stop.clone();
            connection.busy_handler(Some(move |_| {
                let left = timeout.saturating_sub(started.elapsed());
                if left.is_zero() || busy.is_cancelled() {
                    return false;
                }
                std::thread::sleep(left.min(Duration::from_millis(10)));
                !busy.is_cancelled() && started.elapsed() < timeout
            }))?;
            connection.progress_handler(1000, Some(move || stop.is_cancelled()))?;
            connection.execute_batch("PRAGMA query_only=ON; PRAGMA trusted_schema=OFF; BEGIN")?;
            // BEGIN is deferred: reading sqlite_schema pins the snapshot before
            // any mapped table is described or scanned.
            connection.query_row("SELECT count(*) FROM sqlite_schema", [], |_| Ok(()))?;
            Ok(connection)
        })
        .await??;
        guard.disarm();
        Ok(Self {
            connection: Arc::new(Mutex::new(connection)),
            cancelled,
            stats,
            version: uuid::Uuid::new_v4().to_string(),
        })
    }

    async fn run<T: Send + 'static>(
        &self,
        work: impl FnOnce(&Connection) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let connection = Arc::clone(&self.connection);
        let stop = self.cancelled.clone();
        let guard = stop.clone().drop_guard();
        self.stats.request();
        let result = tokio::task::spawn_blocking(move || {
            ensure!(!stop.is_cancelled(), "SQLite read cancelled");
            let connection = connection
                .lock()
                .map_err(|_| anyhow::anyhow!("SQLite connection poisoned"))?;
            work(&connection)
        })
        .await?;
        guard.disarm();
        result
    }

    #[cfg(feature = "admin")]
    pub(crate) async fn browse(&self) -> Result<Vec<String>> {
        self.run(|connection| {
            Ok(connection.prepare("SELECT name FROM sqlite_schema WHERE type IN ('table','view') AND name NOT LIKE 'sqlite_%' ORDER BY name LIMIT ?")?
                .query_map([crate::source::browse_fetch_limit() as i64], |row| row.get(0))?.collect::<rusqlite::Result<Vec<_>>>()?)
        }).await
    }

    pub(crate) async fn table(
        self: &Arc<Self>,
        relation: &str,
        columns: &[String],
        filters: &[Predicate],
        native: Option<(&[String], &Pushdown)>,
        stream: bool,
        raw_table: bool,
        runtime: &Arc<RuntimeEnv>,
        batch_size: usize,
        explain_only: bool,
    ) -> Result<(Arc<dyn TableProvider>, MemoryReservation, bool)> {
        let name = relation.to_owned();
        let columns = columns.to_vec();
        let filters = filters.to_vec();
        let native = native.map(|(keys, plan)| (keys.to_vec(), plan.clone()));
        let snapshot = self.clone();
        let runtime = runtime.clone();
        self.run(move |connection| {
            let schema = schema(connection, &name, &columns)?;
            let mut buffer = Buffer::new(
                &runtime.memory_pool,
                (!explain_only).then_some(&runtime.disk_manager),
            );
            if explain_only {
                let (table, budget) = buffer.finish_schema(schema)?;
                return Ok((table, budget, false));
            }
            let pushed = native
                .as_ref()
                .map(|(keys, plan)| native_scan(connection, &name, &schema, keys, plan))
                .transpose()?
                .flatten();
            let proven = pushed.is_some();
            let max_rows = if proven {
                match native.as_ref().map(|(_, plan)| &plan.operation) {
                    Some(Native::Top { limit, .. }) => usize::try_from(*limit).ok(),
                    _ => None,
                }
            } else {
                None
            };
            let (suffix, params) = pushed.unwrap_or_else(|| {
                (
                    read_filters::where_clause(&filters, &schema, ident),
                    Vec::new(),
                )
            });
            let selected = schema
                .fields()
                .iter()
                .map(|field| ident(field.name()))
                .collect::<Vec<_>>()
                .join(", ");
            let scan = Scan {
                schema: schema.clone(),
                sql: format!("SELECT {selected} FROM {}{suffix}", ident(&name)),
                params,
                batch_size,
                max_rows,
            };
            if stream && (proven || raw_table) {
                let table = super::snapshot::stream_once(schema, move |context| {
                    let schema = scan.schema.clone();
                    let cancellation = snapshot.cancelled.clone().drop_guard();
                    let pool = context.runtime_env().memory_pool.clone();
                    let (sender, mut receiver) = tokio::sync::mpsc::channel(4);
                    let task = tokio::task::spawn_blocking(move || {
                        let connection = snapshot
                            .connection
                            .lock()
                            .map_err(|_| anyhow::anyhow!("SQLite connection poisoned"))?;
                        snapshot.stats.request();
                        scan.read(&connection, &snapshot, &pool, |batch| {
                            let memory =
                                MemoryConsumer::new("GraphLake SQLite output").register(&pool);
                            memory.try_grow(batch.get_array_memory_size())?;
                            Ok(sender.blocking_send((batch, memory)).is_ok())
                        })
                    });
                    Box::pin(RecordBatchStreamAdapter::new(
                        schema,
                        async_stream::try_stream! {
                            let _cancel_on_drop = cancellation;
                            while let Some((batch, _memory)) = receiver.recv().await {
                                yield batch;
                            }
                            task.await.map_err(|error| DataFusionError::External(error.into()))?
                                .map_err(|error| DataFusionError::External(error.into()))?;
                        },
                    ))
                })?;
                let budget =
                    MemoryConsumer::new("GraphLake SQLite stream").register(&runtime.memory_pool);
                return Ok((table, budget, proven));
            }
            scan.read(connection, &snapshot, &runtime.memory_pool, |batch| {
                buffer.push(batch)?;
                Ok(true)
            })?;
            let (table, budget) = buffer.finish(schema, &snapshot.stats)?;
            Ok((table, budget, proven))
        })
        .await
        .with_context(|| format!("reading SQLite table {relation}"))
    }
}

struct Scan {
    schema: SchemaRef,
    sql: String,
    params: Vec<Value>,
    batch_size: usize,
    max_rows: Option<usize>,
}

impl Scan {
    fn read(
        self,
        connection: &Connection,
        snapshot: &Snapshot,
        pool: &Arc<dyn datafusion::execution::memory_pool::MemoryPool>,
        mut emit: impl FnMut(RecordBatch) -> Result<bool>,
    ) -> Result<()> {
        let mut statement = connection.prepare(&self.sql)?;
        let mut rows = statement.query(params_from_iter(self.params))?;
        let raw = MemoryConsumer::new("GraphLake SQLite batch").register(pool);
        // Pre-size builders up to batch_size while keeping wide/LIMIT-1 reads small.
        let num_cols = self.schema.fields().len().max(1);
        let item_capacity = self
            .batch_size
            .min(self.max_rows.unwrap_or(self.batch_size))
            .min((16 * 1024 / num_cols).max(16));
        let data_capacity = if item_capacity <= 1 {
            0
        } else {
            item_capacity.saturating_mul(16).min(64 * 1024 / num_cols)
        };
        let mut columns = new_builders(&self.schema, item_capacity, data_capacity)?;
        let row_fixed = self.schema.fields().len().saturating_mul(32);
        let mut count = 0;
        let mut pending_bytes = 0usize;
        loop {
            ensure!(!snapshot.cancelled.is_cancelled(), "SQLite read cancelled");
            let row = rows.next()?;
            let done = row.is_none();
            if let Some(row) = row {
                let mut row_bytes = row_fixed;
                for (index, field) in self.schema.fields().iter().enumerate() {
                    let value = row.get_ref(index)?;
                    if let ValueRef::Text(bytes) | ValueRef::Blob(bytes) = value {
                        let extra = bytes.len().saturating_mul(2);
                        if extra >= 64 * 1024 {
                            raw.try_grow(
                                pending_bytes
                                    .saturating_add(row_bytes)
                                    .saturating_add(extra),
                            )?;
                            pending_bytes = 0;
                            row_bytes = 0;
                        } else {
                            row_bytes = row_bytes.saturating_add(extra);
                        }
                    }
                    columns[index].push(value, field)?;
                }
                pending_bytes = pending_bytes.saturating_add(row_bytes);
                if pending_bytes >= 64 * 1024 {
                    raw.try_grow(pending_bytes)?;
                    pending_bytes = 0;
                }
                count += 1;
            }
            if count > 0 && (done || count == self.batch_size) {
                if pending_bytes > 0 {
                    raw.try_grow(pending_bytes)?;
                    pending_bytes = 0;
                }
                let arrays = columns.iter_mut().map(ColumnBuilder::finish).collect();
                let batch = RecordBatch::try_new(self.schema.clone(), arrays)?;
                snapshot.stats.sqlite_batch(&batch);
                if let Some(statement) = rows.as_ref() {
                    snapshot
                        .stats
                        .sqlite_fullscan(statement.reset_status(StatementStatus::FullscanStep));
                }
                raw.free();
                if !emit(batch)? {
                    break;
                }
                count = 0;
                if !done {
                    columns = new_builders(&self.schema, item_capacity, data_capacity)?;
                }
            }
            if done {
                break;
            }
        }
        drop(rows);
        snapshot
            .stats
            .sqlite_fullscan(statement.get_status(StatementStatus::FullscanStep));
        Ok(())
    }
}

fn new_builders(
    schema: &Schema,
    item_capacity: usize,
    data_capacity: usize,
) -> Result<Vec<ColumnBuilder>> {
    schema
        .fields()
        .iter()
        .map(|field| ColumnBuilder::with_capacity(field.data_type(), item_capacity, data_capacity))
        .collect()
}

fn native_scan(
    connection: &Connection,
    relation: &str,
    schema: &Schema,
    keys: &[String],
    plan: &Pushdown,
) -> Result<Option<(String, Vec<Value>)>> {
    let suffix = match &plan.operation {
        Native::Filter => String::new(),
        Native::Top { order, limit } => {
            if !order.iter().all(|(name, _)| {
                schema
                    .field_with_name(name)
                    .is_ok_and(|field| field.data_type().is_integer())
            }) {
                return Ok(None);
            }
            format!("{} LIMIT {limit}", super::order_by(order, ident))
        }
        Native::Aggregate { .. } => return Ok(None),
    };
    let Some((strict, without_rowid)) = connection
        .query_row(
            "SELECT strict, wr FROM pragma_table_list(?1) WHERE schema='main' AND type='table'",
            [relation],
            |row| Ok((row.get::<_, bool>(0)?, row.get::<_, bool>(1)?)),
        )
        .optional()?
    else {
        return Ok(None);
    };
    let mut primary = connection
        .prepare("SELECT name, type FROM pragma_table_xinfo(?1) WHERE pk > 0 ORDER BY pk")?;
    let primary = primary
        .query_map([relation], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if primary.len() != keys.len() || !primary.iter().all(|(name, _)| keys.contains(name)) {
        return Ok(None);
    }
    if !strict {
        // Only a rowid alias guarantees unique integer keys in a non-STRICT table.
        // INTEGER PRIMARY KEY DESC has a separate PK index and is not an alias.
        let rowid_alias_pk = !without_rowid
            && primary.len() == 1
            && primary[0].1.eq_ignore_ascii_case("INTEGER")
            && connection.query_row(
                "SELECT NOT EXISTS(SELECT 1 FROM pragma_index_list(?1) WHERE origin='pk')",
                [relation],
                |row| row.get::<_, bool>(0),
            )?;
        if !rowid_alias_pk {
            return Ok(None);
        }
        let all_rowid = schema
            .fields()
            .iter()
            .all(|field| field.name() == &primary[0].0);
        // Non-STRICT non-PK columns can store mismatched storage classes on later rows,
        // so never push down LIMIT or filters past them; only allow unfiltered streaming
        // where ColumnBuilder validates every emitted value's SQLite storage class.
        if !all_rowid && (!matches!(plan.operation, Native::Filter) || !plan.filters.is_empty()) {
            return Ok(None);
        }
    }
    if !schema.fields().iter().all(|field| {
        matches!(
            field.data_type(),
            DataType::Int64
                | DataType::Float64
                | DataType::Boolean
                | DataType::Utf8
                | DataType::Binary
        )
    }) {
        return Ok(None);
    }
    let mut terms = keys
        .iter()
        .map(|key| format!("{} IS NOT NULL", ident(key)))
        .collect::<Vec<_>>();
    let mut params = Vec::new();
    for predicate in &plan.filters {
        if let Some(term) = read_filters::sql_term(predicate, schema, ident) {
            terms.push(term);
        } else if predicate.op == Comparison::Eq
            && schema
                .field_with_name(&predicate.column)
                .is_ok_and(|field| field.data_type() == &DataType::Utf8)
            && let Some(value) = predicate.value.as_str()
        {
            terms.push(format!("{} COLLATE BINARY = ?", ident(&predicate.column)));
            params.push(Value::Text(value.to_owned()));
        } else {
            return Ok(None);
        }
    }
    Ok(Some((
        format!(" WHERE {}{suffix}", terms.join(" AND ")),
        params,
    )))
}

fn schema(connection: &Connection, relation: &str, columns: &[String]) -> Result<SchemaRef> {
    let mut statement = connection.prepare(
        "SELECT name, type, \"notnull\" FROM pragma_table_xinfo(?1) WHERE hidden <> 1 ORDER BY cid",
    )?;
    let metadata = statement
        .query_map([relation], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, bool>(2)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    ensure!(!metadata.is_empty(), "unknown SQLite table {relation}");
    let requested = if columns.is_empty() {
        metadata.iter().map(|(name, _, _)| name.clone()).collect()
    } else {
        columns.to_vec()
    };
    let fields = requested.iter().map(|name| {
        let (_, kind, required) = metadata.iter().find(|(column, _, _)| column == name)
            .with_context(|| format!("missing SQLite column {relation}.{name}"))?;
        let declared = kind.to_ascii_uppercase();
        let kind = if declared == "BOOLEAN" || declared == "BOOL" { DataType::Boolean }
        else if declared.contains("INT") { DataType::Int64 }
        else if ["CHAR", "CLOB", "TEXT"].iter().any(|part| declared.contains(part)) { DataType::Utf8 }
        else if ["REAL", "FLOA", "DOUB"].iter().any(|part| declared.contains(part)) { DataType::Float64 }
        else if declared == "BLOB" { DataType::Binary }
        else { bail!("SQLite column {relation}.{name} needs a supported declared type, got {declared:?}"); };
        Ok(Field::new(name, kind, !required))
    }).collect::<Result<Vec<_>>>()?;
    Ok(Arc::new(Schema::new(fields)))
}

enum ColumnBuilder {
    Int64(Int64Builder),
    Float64(Float64Builder),
    Boolean(BooleanBuilder),
    String(StringBuilder),
    Binary(BinaryBuilder),
}

impl ColumnBuilder {
    fn with_capacity(kind: &DataType, item_capacity: usize, data_capacity: usize) -> Result<Self> {
        Ok(match kind {
            DataType::Int64 => Self::Int64(Int64Builder::with_capacity(item_capacity)),
            DataType::Float64 => Self::Float64(Float64Builder::with_capacity(item_capacity)),
            DataType::Boolean => Self::Boolean(BooleanBuilder::with_capacity(item_capacity)),
            DataType::Utf8 => {
                Self::String(StringBuilder::with_capacity(item_capacity, data_capacity))
            }
            DataType::Binary => {
                Self::Binary(BinaryBuilder::with_capacity(item_capacity, data_capacity))
            }
            _ => bail!("unsupported SQLite column type {kind}"),
        })
    }

    fn push(&mut self, value: ValueRef<'_>, field: &Field) -> Result<()> {
        if matches!(value, ValueRef::Null) {
            ensure!(
                field.is_nullable(),
                "NULL in required SQLite column {}",
                field.name()
            );
        }
        match (self, value) {
            (Self::Int64(builder), ValueRef::Integer(value)) => builder.append_value(value),
            (Self::Boolean(builder), ValueRef::Integer(value @ (0 | 1))) => {
                builder.append_value(value == 1)
            }
            (Self::Float64(builder), ValueRef::Real(value)) => builder.append_value(value),
            (Self::Float64(builder), ValueRef::Integer(value)) => {
                builder.append_value(value as f64)
            }
            (Self::String(builder), ValueRef::Text(value)) => {
                builder.append_value(std::str::from_utf8(value)?)
            }
            (Self::Binary(builder), ValueRef::Blob(value)) => builder.append_value(value),
            (Self::Int64(builder), ValueRef::Null) => builder.append_null(),
            (Self::Float64(builder), ValueRef::Null) => builder.append_null(),
            (Self::Boolean(builder), ValueRef::Null) => builder.append_null(),
            (Self::String(builder), ValueRef::Null) => builder.append_null(),
            (Self::Binary(builder), ValueRef::Null) => builder.append_null(),
            _ => bail!(
                "SQLite value does not match declared type for column {}",
                field.name()
            ),
        }
        Ok(())
    }

    fn finish(&mut self) -> ArrayRef {
        match self {
            Self::Int64(builder) => Arc::new(builder.finish()),
            Self::Float64(builder) => Arc::new(builder.finish()),
            Self::Boolean(builder) => Arc::new(builder.finish()),
            Self::String(builder) => Arc::new(builder.finish()),
            Self::Binary(builder) => Arc::new(builder.finish()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn read_transaction_keeps_snapshot_and_cannot_write() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("snapshot.db");
        let writer = Connection::open(&path)?;
        writer.execute_batch("PRAGMA journal_mode=WAL; CREATE TABLE a (id INTEGER); CREATE TABLE b (id INTEGER); INSERT INTO a VALUES (1); INSERT INTO b VALUES (2);")?;
        let snapshot = Snapshot::open(
            path.to_str().unwrap(),
            Duration::from_secs(1),
            Arc::new(ReadStats::default()),
        )
        .await?;
        writer.execute_batch("BEGIN; UPDATE a SET id=3; UPDATE b SET id=4; COMMIT;")?;
        let read = |connection: &Connection| -> Result<(i64, i64)> {
            Ok((
                connection.query_row("SELECT id FROM a", [], |r| r.get(0))?,
                connection.query_row("SELECT id FROM b", [], |r| r.get(0))?,
            ))
        };
        assert_eq!(snapshot.run(read).await?, (1, 2));
        assert!(
            snapshot
                .run(|connection| {
                    connection.execute("DELETE FROM a", [])?;
                    Ok(())
                })
                .await
                .is_err()
        );
        drop(snapshot);
        let fresh = Snapshot::open(
            path.to_str().unwrap(),
            Duration::from_secs(1),
            Arc::new(ReadStats::default()),
        )
        .await?;
        assert_eq!(fresh.run(read).await?, (3, 4));
        Ok(())
    }

    #[tokio::test]
    async fn cancelling_a_read_interrupts_sqlite_work() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("cancel.db");
        let writer = Connection::open(&path)?;
        writer.execute_batch("CREATE TABLE n (id INTEGER); WITH RECURSIVE x(id) AS (VALUES(1) UNION ALL SELECT id+1 FROM x WHERE id<1000) INSERT INTO n SELECT id FROM x;")?;
        let snapshot = Snapshot::open(
            path.to_str().unwrap(),
            Duration::from_secs(1),
            Arc::new(ReadStats::default()),
        )
        .await?;
        let (finished, done) = tokio::sync::oneshot::channel();
        let result = tokio::time::timeout(
            Duration::from_millis(50),
            snapshot.run(move |connection| {
                let result =
                    connection.query_row("SELECT sum(a.id) FROM n a, n b, n c", [], |row| {
                        row.get::<_, i64>(0)
                    });
                let _ = finished.send(result.is_err());
                Ok(())
            }),
        )
        .await;
        assert!(result.is_err());
        assert!(tokio::time::timeout(Duration::from_secs(2), done).await??);
        Ok(())
    }

    #[test]
    fn native_scan_supports_strict_float_and_safe_nonstrict_streaming() -> Result<()> {
        let conn = Connection::open_in_memory()?;
        conn.execute_batch(
            "CREATE TABLE strict_metrics(id INTEGER PRIMARY KEY, score REAL, name TEXT) STRICT;
             CREATE TABLE legacy_flags(id INTEGER PRIMARY KEY, score REAL, enabled BOOLEAN, status TEXT);
             CREATE TABLE legacy_no_rowid(id TEXT PRIMARY KEY, score REAL);",
        )?;
        let keys = vec!["id".to_owned()];
        let filter_plan = Pushdown {
            operation: Native::Filter,
            filters: Vec::new(),
        };
        let top_plan = Pushdown {
            operation: Native::Top {
                order: Vec::new(),
                limit: 1,
            },
            filters: Vec::new(),
        };

        let strict_schema = schema(&conn, "strict_metrics", &[])?;
        assert!(
            native_scan(&conn, "strict_metrics", &strict_schema, &keys, &filter_plan)?.is_some()
        );
        assert!(native_scan(&conn, "strict_metrics", &strict_schema, &keys, &top_plan)?.is_some());

        let legacy_schema = schema(&conn, "legacy_flags", &[])?;
        // Safe unfiltered streaming is allowed for rowid-alias non-STRICT tables with Float64/Boolean.
        assert!(native_scan(&conn, "legacy_flags", &legacy_schema, &keys, &filter_plan)?.is_some());
        // Pushing LIMIT past unvalidated non-STRICT columns remains disabled.
        assert!(native_scan(&conn, "legacy_flags", &legacy_schema, &keys, &top_plan)?.is_none());

        // Non-rowid non-STRICT primary keys remain disabled.
        let no_rowid_schema = schema(&conn, "legacy_no_rowid", &[])?;
        assert!(
            native_scan(
                &conn,
                "legacy_no_rowid",
                &no_rowid_schema,
                &keys,
                &filter_plan
            )?
            .is_none()
        );
        Ok(())
    }
}
