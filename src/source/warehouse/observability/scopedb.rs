use super::{Driver, Read};
use crate::catalog::warehouse_identifier;
use crate::source::warehouse::Pending;
use anyhow::{Context, Result, bail, ensure};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use datafusion::{
    arrow::{
        array::{ArrayRef, RecordBatch, TimestampNanosecondArray},
        compute::cast,
        datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit},
        ipc::reader::StreamReader,
    },
    execution::memory_pool::MemoryConsumer,
};
use reqwest::Method;
use serde::Deserialize;
#[cfg(feature = "admin")]
use serde_json::Value;
use serde_json::json;
use std::{collections::HashSet, sync::Arc, time::Duration};

pub(super) fn physical(relation: &str) -> Option<(&str, &str)> {
    let (kind, name) = relation.split_once('.')?;
    (matches!(kind, "tables" | "views") && warehouse_identifier(name)).then_some((kind, name))
}

#[derive(Deserialize)]
struct Column {
    name: String,
    data_type: String,
}
#[derive(Deserialize)]
struct Metadata {
    num_rows: u64,
    fields: Vec<Column>,
}
#[derive(Deserialize)]
struct Chunk {
    num_rows: u64,
}
#[derive(Deserialize)]
struct ResultSet {
    metadata: Metadata,
    delivery: Option<String>,
    format: Option<String>,
    rows: Option<String>,
    chunks: Option<Vec<Chunk>>,
}
#[derive(Deserialize)]
struct Statement {
    statement_id: String,
    status: String,
    result_set: Option<ResultSet>,
}

fn data_type(ty: &str) -> Result<DataType> {
    Ok(match ty {
        "string" => DataType::Utf8,
        "int" => DataType::Int64,
        "uint" => DataType::UInt64,
        "float" => DataType::Float64,
        "bool" | "boolean" => DataType::Boolean,
        "timestamp" => DataType::Timestamp(TimeUnit::Nanosecond, None),
        "date" => DataType::Date32,
        "binary" => DataType::Binary,
        _ => bail!("unsupported ScopeDB catalog type {ty}; select scalar columns in a named query"),
    })
}

impl Driver<'_> {
    fn catalog_path(&self) -> Vec<&str> {
        vec![
            "v1",
            "catalog",
            "databases",
            self.profile.database.as_deref().unwrap(),
            "schemas",
            self.profile.schema.as_deref().unwrap(),
        ]
    }

    #[cfg(feature = "admin")]
    pub(super) async fn scope_tables(&self) -> Result<Vec<String>> {
        let req = self.request(Method::GET, &self.catalog_path());
        let (_, json, _budget) = self.http.receive::<Value>(req).await?;
        parse_catalog_tables(&json)
    }

    pub(super) fn physical_statement(&self, relation: &str) -> Result<String> {
        let (_, name) = physical(relation).context("invalid physical ScopeDB relation")?;
        let database = self.profile.database.as_deref().unwrap();
        let schema = self.profile.schema.as_deref().unwrap();
        Ok(format!("FROM `{database}`.`{schema}`.`{name}`"))
    }

    pub(super) async fn physical_schema(&self, relation: &str) -> Result<SchemaRef> {
        let (kind, name) = physical(relation).context("invalid physical ScopeDB relation")?;
        let columns = if kind == "views" {
            let deadline = tokio::time::Instant::now() + self.timeout;
            let (_, result, _budget) = self
                .statement(
                    &format!("{} LIMIT 0", self.physical_statement(relation)?),
                    deadline,
                )
                .await?;
            ensure!(
                result.metadata.num_rows == 0,
                "unexpected rows in ScopeDB schema response"
            );
            result.metadata.fields
        } else {
            let mut path = self.catalog_path();
            path.extend([kind, name]);
            #[derive(Deserialize)]
            struct Table {
                columns: Vec<Column>,
            }
            self.http
                .receive::<Table>(self.request(Method::GET, &path))
                .await?
                .1
                .columns
        };
        let fields = columns
            .into_iter()
            .map(|c| Ok(Field::new(c.name, data_type(&c.data_type)?, true)))
            .collect::<Result<Vec<_>>>()?;
        ensure!(!fields.is_empty(), "missing ScopeDB columns");
        Ok(Arc::new(Schema::new(fields)))
    }

    async fn statement(
        &self,
        stmt: &str,
        deadline: tokio::time::Instant,
    ) -> Result<(
        String,
        ResultSet,
        datafusion::execution::memory_pool::MemoryReservation,
    )> {
        let mut body = json!({"statement":stmt,"format":"arrow"});
        if self.profile.tenant.is_some() {
            body["exec_timeout"] = json!(format!("PT{}S", self.timeout.as_secs().max(1)));
        } else {
            body["timeout_seconds"] = json!(self.timeout.as_secs_f64().clamp(0.001, 3600.0));
        }
        let remaining = remaining_timeout(deadline)?;
        let req = self
            .request(Method::POST, &["v1", "statements"])
            .timeout(remaining)
            .json(&body);
        let (_, mut result, mut budget) =
            tokio::time::timeout(remaining, self.http.receive::<Statement>(req))
                .await
                .context("ScopeDB statement timed out")??;
        let id = result.statement_id.clone();
        validate_statement_id(&id)?;
        let path = ["v1", "statements", &id];
        let mut pending = Pending(Some(
            self.request(Method::POST, &["v1", "statements", &id, "cancel"]),
        ));
        let mut delay = Duration::from_millis(50);
        while matches!(result.status.as_str(), "pending" | "running") {
            drop(budget);
            let remaining = remaining_timeout(deadline)?;
            tokio::time::sleep(delay.min(remaining)).await;
            delay = (delay * 2).min(Duration::from_secs(1));
            let remaining = remaining_timeout(deadline)?;
            let req = self
                .request(Method::GET, &path)
                .query(&[("format", "arrow")])
                .timeout(remaining);
            (_, result, budget) = tokio::time::timeout(remaining, self.http.receive(req))
                .await
                .context("ScopeDB statement timed out")??;
            ensure!(
                result.statement_id == id,
                "ScopeDB returned a different statement ID"
            );
        }
        if matches!(result.status.as_str(), "finished" | "failed" | "cancelled") {
            pending.0.take();
        }
        ensure!(
            result.status == "finished",
            "ScopeDB statement ended with {}",
            result.status
        );
        Ok((
            id,
            result.result_set.context("missing ScopeDB result set")?,
            budget,
        ))
    }

    pub(super) async fn scope_read(
        &self,
        stmt: &str,
        schema: &SchemaRef,
        size: usize,
        read: &mut Read,
    ) -> Result<()> {
        let deadline = tokio::time::Instant::now() + self.timeout;
        let (id, result, _budget) = self.statement(stmt, deadline).await?;
        read.version.clone_from(&id);
        let meta = &result.metadata;
        let mut names = HashSet::new();
        for column in &meta.fields {
            ensure!(
                names.insert(column.name.as_str()),
                "duplicate ScopeDB column"
            );
        }
        for field in schema.fields() {
            let col = meta
                .fields
                .iter()
                .find(|c| c.name == *field.name())
                .with_context(|| format!("missing ScopeDB column {}", field.name()))?;
            let expected = field.data_type();
            let native = data_type(&col.data_type)?;
            ensure!(
                expected == &native
                    || matches!(
                        (&native, expected),
                        (
                            DataType::Timestamp(TimeUnit::Nanosecond, _),
                            DataType::Timestamp(TimeUnit::Nanosecond, _)
                        )
                    ),
                "ScopeDB type changed for {}",
                field.name()
            );
        }
        ensure!(
            result.format.as_deref().unwrap_or("arrow") == "arrow",
            "unexpected ScopeDB result format"
        );
        match result.delivery.as_deref().unwrap_or("inline") {
            "inline" => {
                ensure!(result.chunks.is_none(), "invalid inline ScopeDB result");
                let text = result
                    .rows
                    .as_deref()
                    .context("missing inline ScopeDB rows")?;
                let decoded_budget =
                    MemoryConsumer::new("ScopeDB inline Arrow payload").register(&self.http.pool);
                let estimated = text.len().div_ceil(4).saturating_mul(3);
                if estimated > 0 {
                    decoded_budget.try_grow(estimated)?;
                }
                let bytes = STANDARD
                    .decode(text)
                    .context("invalid ScopeDB Arrow encoding")?;
                decoded_budget.try_resize(bytes.len())?;
                decode_ipc(&bytes, meta.num_rows, schema, size, read, &self.http.stats)?;
            }
            "chunked" => {
                let chunks = result.chunks.context("missing ScopeDB chunks")?;
                let count = chunks
                    .iter()
                    .try_fold(0u64, |n, c| n.checked_add(c.num_rows))
                    .context("invalid chunk row count")?;
                ensure!(
                    count == meta.num_rows && result.rows.is_none(),
                    "incomplete ScopeDB chunk manifest"
                );
                for (i, c) in chunks.iter().enumerate() {
                    if c.num_rows == 0 {
                        continue;
                    }
                    if read.stop_preview() {
                        break;
                    }
                    let remaining = remaining_timeout(deadline)?;
                    let req = self
                        .request(
                            Method::GET,
                            &["v1", "statements", &id, "chunks", &i.to_string()],
                        )
                        .timeout(remaining);
                    let (_, bytes, _page_budget) =
                        tokio::time::timeout(remaining, self.http.bytes(req))
                            .await
                            .context("ScopeDB statement timed out")??;
                    decode_ipc(&bytes, c.num_rows, schema, size, read, &self.http.stats)?;
                }
            }
            _ => bail!("unsupported ScopeDB result delivery"),
        }
        Ok(())
    }
}

fn remaining_timeout(deadline: tokio::time::Instant) -> Result<Duration> {
    deadline
        .checked_duration_since(tokio::time::Instant::now())
        .filter(|d| !d.is_zero())
        .context("ScopeDB statement timed out")
}

fn validate_statement_id(id: &str) -> Result<()> {
    ensure!(
        !id.is_empty()
            && id.len() <= 256
            && id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_')),
        "invalid ScopeDB statement ID"
    );
    Ok(())
}

#[cfg(any(feature = "admin", test))]
fn parse_catalog_tables(json: &serde_json::Value) -> Result<Vec<String>> {
    let mut names = Vec::new();
    for kind in ["tables", "views"] {
        let entries = match &json[kind] {
            serde_json::Value::Null => continue,
            serde_json::Value::Array(items) => items,
            _ => bail!("invalid ScopeDB catalog"),
        };
        for item in entries {
            let name = item["name"].as_str().context("missing catalog name")?;
            if warehouse_identifier(name) {
                names.push(format!("{kind}.{name}"));
            }
        }
    }
    Ok(names)
}

fn convert_column(col: &ArrayRef, target: &DataType) -> Result<ArrayRef> {
    match (col.data_type(), target) {
        (
            DataType::Timestamp(TimeUnit::Nanosecond, _),
            DataType::Timestamp(TimeUnit::Nanosecond, target_tz),
        ) => {
            // ScopeDB timestamps are UTC epoch nanoseconds; reinterpret timezone
            // metadata directly so arrow_cast never shifts wall-clock offsets.
            let ts = col
                .as_any()
                .downcast_ref::<TimestampNanosecondArray>()
                .context("expected ScopeDB nanosecond timestamp array")?;
            Ok(Arc::new(ts.clone().with_timezone_opt(target_tz.clone())))
        }
        _ => Ok(cast(col, target)?),
    }
}

fn decode_ipc(
    bytes: &[u8],
    count: u64,
    schema: &SchemaRef,
    size: usize,
    read: &mut Read,
    stats: &crate::source::ReadStats,
) -> Result<()> {
    if bytes.is_empty() && count == 0 {
        return Ok(());
    }
    let ipc = StreamReader::try_new(bytes, None)?;
    let ipc_schema = ipc.schema();
    let mut names = HashSet::new();
    ensure!(
        ipc_schema.fields().iter().all(|f| names.insert(f.name())),
        "duplicate ScopeDB Arrow column"
    );
    let indices = schema
        .fields()
        .iter()
        .map(|f| ipc_schema.index_of(f.name()))
        .collect::<Result<Vec<_>, _>>()?;
    for (&i, field) in indices.iter().zip(schema.fields()) {
        let actual = ipc_schema.field(i).data_type();
        ensure!(
            actual == field.data_type()
                || matches!(
                    (actual, field.data_type()),
                    (DataType::LargeUtf8 | DataType::Utf8View, DataType::Utf8)
                        | (
                            DataType::Timestamp(TimeUnit::Nanosecond, _) | DataType::Int64,
                            DataType::Timestamp(TimeUnit::Nanosecond, _)
                        )
                ),
            "ScopeDB Arrow type changed for {}",
            field.name()
        );
    }
    let mut actual_count = 0u64;
    for batch in ipc {
        let batch = batch?;
        actual_count += batch.num_rows() as u64;
        let arrays = indices
            .iter()
            .zip(schema.fields())
            .map(|(&i, f)| convert_column(batch.column(i), f.data_type()))
            .collect::<Result<Vec<_>, _>>()?;
        read.push(RecordBatch::try_new(schema.clone(), arrays)?, size, stats)?;
    }
    ensure!(
        actual_count == count,
        "incomplete ScopeDB result: expected {count} rows, received {actual_count}"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::source::{ReadStats, snapshot::Buffer};
    use datafusion::{
        arrow::{array::BinaryArray, ipc::writer::StreamWriter},
        execution::memory_pool::{GreedyMemoryPool, MemoryPool},
    };

    #[test]
    fn utc_nanosecond_timestamp_reinterprets_non_utc_timezone_without_shift() -> Result<()> {
        let instant_ns = 1_796_940_000_000_000_123_i64;
        let wire_schema = Arc::new(Schema::new(vec![
            Field::new("ts", DataType::Timestamp(TimeUnit::Nanosecond, None), false),
            Field::new("payload", DataType::Binary, true),
        ]));
        let wire_batch = RecordBatch::try_new(
            Arc::clone(&wire_schema),
            vec![
                Arc::new(TimestampNanosecondArray::from(vec![instant_ns])),
                Arc::new(BinaryArray::from_opt_vec(vec![Some(b"abc".as_slice())])),
            ],
        )?;
        let mut wire = Vec::new();
        {
            let mut writer = StreamWriter::try_new(&mut wire, &wire_schema)?;
            writer.write(&wire_batch)?;
            writer.finish()?;
        }

        for tz in ["Asia/Shanghai", "+08:00", "America/New_York"] {
            let target_schema = Arc::new(Schema::new(vec![
                Field::new(
                    "ts",
                    DataType::Timestamp(TimeUnit::Nanosecond, Some(tz.into())),
                    false,
                ),
                Field::new("payload", DataType::Binary, true),
            ]));
            let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1024 * 1024));
            let stats = ReadStats::default();
            let mut read = Read::new(
                Arc::clone(&target_schema),
                &[],
                Buffer::new(&pool, None),
                None,
            )?;
            decode_ipc(&wire, 1, &target_schema, 64, &mut read, &stats)?;
            let batch = &read.buffer.memory()[0];
            let ts = batch
                .column(0)
                .as_any()
                .downcast_ref::<TimestampNanosecondArray>()
                .unwrap();
            assert_eq!(
                ts.value(0),
                instant_ns,
                "tz={tz} must not shift UTC instant"
            );
            assert_eq!(
                batch.schema().field(0).data_type(),
                &DataType::Timestamp(TimeUnit::Nanosecond, Some(tz.into()))
            );
            let bin = batch
                .column(1)
                .as_any()
                .downcast_ref::<BinaryArray>()
                .unwrap();
            assert_eq!(bin.value(0), b"abc");
        }
        Ok(())
    }

    #[test]
    fn statement_id_and_catalog_null_views_validation() -> Result<()> {
        assert!(validate_statement_id("550e8400-e29b-41d4-a716-446655440000").is_ok());
        assert!(validate_statement_id("stmt_123").is_ok());
        for bad in ["", ".", "..", "a/b", "a?b=1", "a#c", "a b", "a%2fb"] {
            assert!(validate_statement_id(bad).is_err(), "{bad}");
        }

        let catalog = json!({"name": "public", "tables": [{"name": "deployments"}], "views": null});
        assert_eq!(parse_catalog_tables(&catalog)?, vec!["tables.deployments"]);
        let missing = json!({"name": "public"});
        assert!(parse_catalog_tables(&missing)?.is_empty());
        let invalid = json!({"name": "public", "views": "oops"});
        assert!(parse_catalog_tables(&invalid).is_err());
        Ok(())
    }
}
