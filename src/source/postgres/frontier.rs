use std::sync::Arc;

use anyhow::{Result, bail, ensure};
use datafusion::{
    arrow::datatypes::{DataType, SchemaRef},
    common::ScalarValue,
    execution::{SendableRecordBatchStream, TaskContext, memory_pool::MemoryConsumer},
    physical_plan::stream::RecordBatchStreamAdapter,
};
use futures::TryStreamExt;
use tokio_postgres::types::{ToSql, Type};

use super::{PgTable, Row, external, ident, to_batch};

impl PgTable {
    /// Return estimated table rows if the lookup has a usable index prefix.
    pub(crate) async fn index_estimate(&self, columns: &[String]) -> Result<Option<u64>> {
        if !columns.iter().all(|column| {
            self.schema.index_of(column).is_ok_and(|i| {
                matches!(
                    self.types[i],
                    Type::BOOL
                        | Type::INT2
                        | Type::INT4
                        | Type::INT8
                        | Type::TEXT
                        | Type::VARCHAR
                        | Type::UUID
                        | Type::BYTEA
                )
            })
        }) {
            return Ok(None);
        }
        let width = i64::try_from(columns.len())?;
        self.snapshot.stats.request();
        let row = self
            .snapshot
            .request(self.snapshot.client.query_opt(
                "SELECT t.reltuples::float8 FROM pg_class t
             WHERE t.oid = to_regclass($1) AND EXISTS (
               SELECT FROM pg_index i JOIN pg_class ix ON ix.oid = i.indexrelid
               JOIN pg_am am ON am.oid = ix.relam
               WHERE i.indrelid = t.oid AND i.indisvalid AND i.indisready
                 AND i.indpred IS NULL AND i.indnkeyatts >= $2::bigint AND am.amname = 'btree'
                 AND ARRAY(
                   SELECT a.attname::text
                   FROM unnest(i.indkey) WITH ORDINALITY k(attnum, ordinal)
                   JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = k.attnum
                   WHERE k.ordinal <= $2 ORDER BY a.attname::text COLLATE \"C\"
                 ) = ARRAY(SELECT key FROM unnest($3::text[]) AS key ORDER BY key COLLATE \"C\")
             )",
                &[&self.relation, &width, &columns],
            ))
            .await?;
        Ok(row
            .map(|row| row.try_get::<_, f64>(0))
            .transpose()?
            .map(|rows| rows.max(0.0) as u64))
    }

    pub(crate) fn lookup(
        &self,
        key_columns: &[String],
        keys: &[Vec<ScalarValue>],
        selected: &[String],
        schema: SchemaRef,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        ensure!(
            !keys.is_empty() && !key_columns.is_empty(),
            "empty frontier lookup"
        );
        ensure!(
            key_columns.len().saturating_mul(keys.len()) <= 32_000,
            "too many frontier lookup parameters"
        );
        let types = key_columns
            .iter()
            .map(|key| self.schema.index_of(key).map(|i| &self.types[i]))
            .collect::<Result<Vec<_>, _>>()?;
        let mut args = Vec::new();
        let mut tuples = Vec::new();
        for key in keys {
            ensure!(key.len() == types.len(), "frontier key arity mismatch");
            let mut row_args = Vec::with_capacity(types.len());
            let mut possible = true;
            for (value, ty) in key.iter().zip(&types) {
                match parameter(value, ty)? {
                    Some(param) => row_args.push(param),
                    None => {
                        possible = false;
                        break;
                    }
                }
            }
            if !possible {
                continue;
            }
            let mut fields = Vec::with_capacity(row_args.len());
            for param in row_args {
                args.push(param);
                fields.push(format!("${}", args.len()));
            }
            tuples.push(format!("({})", fields.join(", ")));
        }
        if tuples.is_empty() {
            return Ok(Box::pin(RecordBatchStreamAdapter::new(
                schema,
                futures::stream::empty(),
            )));
        }
        let selected = selected
            .iter()
            .zip(schema.fields())
            .map(|(name, field)| {
                let name = ident(name);
                if matches!(field.data_type(), DataType::Decimal128(..)) {
                    format!("{name}::text")
                } else {
                    name
                }
            })
            .collect::<Vec<_>>()
            .join(", ");
        let key_columns = key_columns
            .iter()
            .map(|col| ident(col))
            .collect::<Vec<_>>()
            .join(", ");
        let sql = format!(
            "SELECT {selected} FROM {} WHERE ({key_columns}) IN ({})",
            self.relation,
            tuples.join(", ")
        );
        let snapshot = Arc::clone(&self.snapshot);
        let output = Arc::clone(&schema);
        let stream = async_stream::try_stream! {
            snapshot.stats.frontier_request();
            let mut request = snapshot.active_request();
            let result = snapshot.client.query_raw(sql.as_str(), args.iter().map(|arg| arg.as_ref() as &(dyn ToSql + Sync)))
                .await.map_err(external)?;
            futures::pin_mut!(result);
            let batch_size = context.session_config().batch_size();
            let pool = &context.runtime_env().memory_pool;
            let raw = MemoryConsumer::new("PostgreSQL frontier rows").register(pool);
            let output = MemoryConsumer::new("PostgreSQL frontier batch").register(pool);
            let mut rows = Vec::new();
            loop {
                let row = result.try_next().await.map_err(external)?;
                let done = row.is_none();
                if done { request.finish(); }
                if let Some(row) = row {
                    raw.try_grow(row.raw_size_bytes().saturating_add(std::mem::size_of::<Row>()))?;
                    rows.push(row);
                }
                if !rows.is_empty() && (done || rows.len() == batch_size) {
                    let batch = to_batch(Arc::clone(&schema), &rows).map_err(external)?;
                    output.try_grow(batch.get_array_memory_size())?;
                    snapshot.stats.batch(&batch);
                    rows.clear();
                    raw.free();
                    yield batch;
                    output.free();
                }
                if done { break; }
            }
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(output, stream)))
    }
}

fn parameter(value: &ScalarValue, ty: &Type) -> Result<Option<Box<dyn ToSql + Send + Sync>>> {
    Ok(match (value, ty) {
        (ScalarValue::Boolean(Some(value)), &Type::BOOL) => Some(Box::new(*value)),
        (ScalarValue::Int16(Some(value)), &Type::INT2) => Some(Box::new(*value)),
        (ScalarValue::Int32(Some(value)), &Type::INT4) => Some(Box::new(*value)),
        (ScalarValue::Int64(Some(value)), &Type::INT8) => Some(Box::new(*value)),
        (ScalarValue::Utf8(Some(value)), &Type::TEXT | &Type::VARCHAR) => {
            (!value.contains('\0')).then(|| Box::new(value.clone()) as Box<dyn ToSql + Send + Sync>)
        }
        (ScalarValue::Utf8(Some(value)), &Type::UUID) => uuid::Uuid::parse_str(value)
            .ok()
            .filter(|uuid| uuid.to_string() == *value)
            .map(|uuid| Box::new(uuid) as Box<dyn ToSql + Send + Sync>),
        (ScalarValue::Binary(Some(value)), &Type::BYTEA) => Some(Box::new(value.clone())),
        (ScalarValue::Boolean(None), &Type::BOOL)
        | (ScalarValue::Int16(None), &Type::INT2)
        | (ScalarValue::Int32(None), &Type::INT4)
        | (ScalarValue::Int64(None), &Type::INT8)
        | (ScalarValue::Utf8(None), &Type::TEXT | &Type::VARCHAR | &Type::UUID)
        | (ScalarValue::Binary(None), &Type::BYTEA)
        | (ScalarValue::Null, _) => None,
        _ => bail!(
            "unsupported PostgreSQL frontier parameter type {ty} for {}",
            value.data_type()
        ),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frontier_parameter_filters_invalid_uuids_and_nul_strings() -> Result<()> {
        let valid_uuid = "aaaaaaaa-0000-0000-0000-000000000001";
        assert!(parameter(&ScalarValue::Utf8(Some(valid_uuid.into())), &Type::UUID)?.is_some());
        assert!(
            parameter(
                &ScalarValue::Utf8(Some("AAAAAAAA-0000-0000-0000-000000000001".into())),
                &Type::UUID
            )?
            .is_none()
        );
        assert!(parameter(&ScalarValue::Utf8(Some("not-a-uuid".into())), &Type::UUID)?.is_none());
        assert!(parameter(&ScalarValue::Utf8(Some("ok".into())), &Type::TEXT)?.is_some());
        assert!(parameter(&ScalarValue::Utf8(Some("bad\0nul".into())), &Type::TEXT)?.is_none());
        assert!(parameter(&ScalarValue::Utf8(Some("bad\0nul".into())), &Type::VARCHAR)?.is_none());
        assert!(parameter(&ScalarValue::Int64(Some(1)), &Type::TEXT).is_err());
        Ok(())
    }
}
