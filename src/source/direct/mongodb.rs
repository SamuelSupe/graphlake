use crate::{
    Source,
    source::{
        ReadStats,
        snapshot::Buffer,
        warehouse::types::{self, Encoding},
    },
};
use anyhow::{Context, Result, bail, ensure};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use datafusion::{
    arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit},
    catalog::TableProvider,
    execution::{
        memory_pool::{MemoryConsumer, MemoryReservation},
        runtime_env::RuntimeEnv,
    },
};
use futures::TryStreamExt;
use mongodb::{
    Client,
    bson::{Bson, Document, doc},
    options::ClientOptions,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};

pub(crate) struct Driver {
    client: Client,
    sample_size: u32,
    timeout: Duration,
    runtime: Arc<RuntimeEnv>,
    stats: Arc<ReadStats>,
}

#[derive(Default)]
struct Flattened<'a> {
    leaves: BTreeMap<String, &'a Bson>,
    documents: BTreeSet<String>,
}

fn flatten<'a>(
    document: &'a Document,
    prefix: &str,
    output: &mut Flattened<'a>,
    depth: usize,
) -> Result<()> {
    ensure!(depth < 64, "MongoDB document nesting exceeds 64 levels");
    for (name, value) in document {
        ensure!(
            !name.contains('.') && !name.starts_with('$'),
            "MongoDB field names containing dots or starting with $ require a normalized view"
        );
        let name = if prefix.is_empty() {
            name.clone()
        } else {
            format!("{prefix}.{name}")
        };
        if let Bson::Document(child) = value {
            output.documents.insert(name.clone());
            flatten(child, &name, output, depth + 1)?;
        } else {
            output.leaves.insert(name, value);
        }
    }
    Ok(())
}

fn check_path_conflicts(flattened: &Flattened<'_>, column: &str, message: &str) -> Result<()> {
    ensure!(!flattened.documents.contains(column), "{message}");
    for (dot, _) in column.match_indices('.') {
        let ancestor = &column[..dot];
        if let Some(&value) = flattened.leaves.get(ancestor) {
            ensure!(matches!(value, Bson::Null), "{message}");
        }
    }
    Ok(())
}

fn extract_row(document: &Document, schema: &Schema) -> Result<Vec<Option<String>>> {
    let mut flattened = Flattened::default();
    flatten(document, "", &mut flattened, 0)?;
    schema
        .fields()
        .iter()
        .map(|field| {
            check_path_conflicts(
                &flattened,
                field.name(),
                "MongoDB field type changed after schema sampling; normalize the collection or view",
            )?;
            cell(flattened.leaves.get(field.name()), field.data_type())
        })
        .collect()
}

fn kind(value: &Bson) -> Result<Option<DataType>> {
    Ok(Some(match value {
        Bson::Null => return Ok(None),
        Bson::Int32(_) | Bson::Int64(_) => DataType::Int64,
        Bson::Double(_) => DataType::Float64,
        Bson::Boolean(_) => DataType::Boolean,
        Bson::String(_) | Bson::ObjectId(_) | Bson::Decimal128(_) | Bson::Array(_) => {
            DataType::Utf8
        }
        Bson::Binary(_) => DataType::Binary,
        Bson::DateTime(_) => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        other => bail!(
            "unsupported MongoDB BSON value type {:?}",
            other.element_type()
        ),
    }))
}

fn cell(value: Option<&&Bson>, data_type: &DataType) -> Result<Option<String>> {
    let Some(value) = value.copied() else {
        return Ok(None);
    };
    let Some(actual) = kind(value)? else {
        return Ok(None);
    };
    ensure!(
        &actual == data_type,
        "MongoDB field type changed after schema sampling; normalize the collection or view"
    );
    Ok(Some(match value {
        Bson::Int32(v) => v.to_string(),
        Bson::Int64(v) => v.to_string(),
        Bson::Double(v) => v.to_string(),
        Bson::Boolean(v) => v.to_string(),
        Bson::String(v) => v.clone(),
        Bson::ObjectId(v) => v.to_hex(),
        Bson::Decimal128(v) => v.to_string(),
        Bson::Binary(v) => STANDARD.encode(&v.bytes),
        Bson::DateTime(v) => chrono::DateTime::from_timestamp_millis(v.timestamp_millis())
            .context("MongoDB datetime outside supported range")?
            .to_rfc3339(),
        Bson::Array(_) => serde_json::to_string(&value.clone().into_canonical_extjson())?,
        _ => unreachable!(),
    }))
}

fn projection<'a>(columns: impl Iterator<Item = &'a str>) -> Document {
    let mut projection = doc! { "_id": 0 };
    for column in columns {
        projection.insert(column, 1);
    }
    projection
}

impl Driver {
    pub(super) async fn open(
        source: &Source,
        timeout: Duration,
        runtime: Arc<RuntimeEnv>,
        stats: Arc<ReadStats>,
    ) -> Result<Self> {
        let Source::MongodbNative {
            dsn_env,
            schema_sample_size,
        } = source
        else {
            bail!("expected MongoDB source")
        };
        let uri = std::env::var(dsn_env)
            .with_context(|| format!("missing MongoDB connection string in {dsn_env}"))?;
        use sha2::{Digest, Sha256};
        type Key = ([u8; 32], Duration, tokio::runtime::Id);
        type ClientCell = Arc<tokio::sync::OnceCell<Client>>;
        static CLIENTS: std::sync::Mutex<std::collections::VecDeque<(Key, ClientCell)>> =
            std::sync::Mutex::new(std::collections::VecDeque::new());
        let key = (
            Sha256::digest(uri.as_bytes()).into(),
            timeout,
            tokio::runtime::Handle::current().id(),
        );
        let cell = {
            let mut clients = CLIENTS.lock().unwrap();
            let entry = clients
                .iter()
                .position(|(cached, _)| *cached == key)
                .and_then(|index| clients.remove(index))
                .unwrap_or_else(|| (key, Arc::default()));
            let cell = entry.1.clone();
            clients.push_front(entry);
            clients.truncate(16);
            cell
        };
        let client = cell
            .get_or_try_init(|| async {
                let mut options = ClientOptions::parse(uri)
                    .await
                    .context("invalid MongoDB connection string")?;
                if let Some(mongodb::options::Tls::Enabled(tls)) = &options.tls {
                    ensure!(
                        tls.allow_invalid_certificates != Some(true),
                        "MongoDB TLS requires certificate verification"
                    );
                }
                options.app_name = Some("GraphLake".into());
                options.connect_timeout = Some(timeout);
                options.server_selection_timeout = Some(timeout);
                options.max_pool_size.get_or_insert(16);
                Ok::<_, anyhow::Error>(Client::with_options(options)?)
            })
            .await?
            .clone();
        Ok(Self {
            client,
            sample_size: *schema_sample_size,
            timeout,
            runtime,
            stats,
        })
    }

    #[cfg(feature = "admin")]
    pub(super) async fn browse(&self, namespace: Option<&str>) -> Result<Vec<String>> {
        self.stats.request();
        let mut names = match namespace {
            Some(database) => {
                self.client
                    .database(database)
                    .list_collection_names()
                    .await?
            }
            None => self.client.list_database_names().await?,
        };
        names.sort();
        names.truncate(crate::source::browse_fetch_limit());
        Ok(names)
    }

    async fn schema(
        &self,
        collection: &mongodb::Collection<Document>,
        columns: &[String],
    ) -> Result<SchemaRef> {
        self.stats.request();
        let mut sample = collection
            .find(doc! {})
            .limit(self.sample_size as i64)
            .batch_size(self.sample_size.min(128))
            .max_time(self.timeout);
        if !columns.is_empty() {
            sample = sample.projection(projection(columns.iter().map(String::as_str)));
        }
        let mut cursor = sample.await?;
        let raw = MemoryConsumer::new("GraphLake MongoDB schema sample")
            .register(&self.runtime.memory_pool);
        let mut fields = BTreeMap::new();
        let mut documents = BTreeSet::new();
        while let Some(document) = cursor.try_next().await? {
            raw.try_grow(mongodb::bson::to_vec(&document)?.len().saturating_mul(3))?;
            sample_document(&document, columns, &mut fields, &mut documents)?;
            raw.free();
        }
        finalize_schema(columns, &fields, &documents)
    }

    pub(super) async fn table(
        &self,
        table: &str,
        columns: &[String],
        filters: &[crate::Predicate],
        batch_size: usize,
        explain: bool,
    ) -> Result<(Arc<dyn TableProvider>, MemoryReservation)> {
        let (database, name) = table
            .split_once('.')
            .context("expected database.collection")?;
        let collection = self.client.database(database).collection::<Document>(name);
        let schema = self.schema(&collection, columns).await?;
        let mut buffer = Buffer::new(
            &self.runtime.memory_pool,
            (!explain).then_some(&self.runtime.disk_manager),
        );
        if explain {
            return buffer.finish_schema(schema);
        }
        let projection = projection(schema.fields().iter().map(|field| field.name().as_str()));
        self.stats.request();
        let terms = filters
            .iter()
            .filter_map(|filter| mongo_predicate(&schema, filter))
            .collect::<Vec<_>>();
        let filter = if terms.is_empty() {
            doc! {}
        } else {
            doc! { "$and": terms }
        };
        let mut cursor = collection
            .find(filter)
            .projection(projection)
            .batch_size(batch_size.min(1024) as u32)
            .max_time(self.timeout)
            .await?;
        let raw = MemoryConsumer::new("GraphLake MongoDB rows").register(&self.runtime.memory_pool);
        let mut rows = Vec::new();
        loop {
            let document = cursor.try_next().await?;
            let done = document.is_none();
            if let Some(document) = document {
                let values = extract_row(&document, &schema)?;
                raw.try_grow(
                    values
                        .iter()
                        .map(|v| v.as_ref().map_or(0, String::len) + 32)
                        .sum::<usize>()
                        .saturating_mul(2),
                )?;
                rows.push(values);
            }
            if !rows.is_empty() && (done || rows.len() >= batch_size) {
                let batch = types::batch(schema.clone(), &rows, Encoding::Rfc3339)?;
                self.stats.warehouse_batch(&batch);
                buffer.push(batch)?;
                rows.clear();
                raw.free();
            }
            if done {
                return buffer.finish(schema, &self.stats);
            }
        }
    }
}

fn mongo_predicate(schema: &Schema, filter: &crate::Predicate) -> Option<Document> {
    use crate::Comparison;
    if filter.column.contains('.') || filter.column.starts_with('$') {
        return None;
    }
    let kind = schema.field_with_name(&filter.column).ok()?.data_type();
    let value = match kind {
        DataType::Int64 => Bson::Int64(filter.value.as_i64()?),
        DataType::Boolean if filter.op == Comparison::Eq => Bson::Boolean(filter.value.as_bool()?),
        _ => return None,
    };
    let op = match filter.op {
        Comparison::Eq => "$eq",
        Comparison::Lt => "$lt",
        Comparison::Le => "$lte",
        Comparison::Gt => "$gt",
        Comparison::Ge => "$gte",
        _ => return None,
    };
    Some(doc! { &filter.column: { op: value } })
}

fn sample_document(
    document: &Document,
    columns: &[String],
    fields: &mut BTreeMap<String, DataType>,
    documents: &mut BTreeSet<String>,
) -> Result<()> {
    let mut flattened = Flattened::default();
    flatten(document, "", &mut flattened, 0)?;
    for col in columns {
        check_path_conflicts(
            &flattened,
            col,
            &format!("mixed MongoDB types in field {col}; normalize the collection or view"),
        )?;
    }
    documents.extend(flattened.documents);
    for (name, value) in flattened.leaves {
        if !columns.is_empty() && !columns.contains(&name) {
            continue;
        }
        if let Some(kind) = kind(value)?
            && let Some(previous) = fields.insert(name.clone(), kind.clone())
        {
            ensure!(
                previous == kind,
                "mixed MongoDB types in field {name}; normalize the collection or view"
            );
        }
    }
    Ok(())
}

fn finalize_schema(
    columns: &[String],
    fields: &BTreeMap<String, DataType>,
    documents: &BTreeSet<String>,
) -> Result<SchemaRef> {
    let selected = if columns.is_empty() {
        fields.keys().cloned().collect()
    } else {
        columns.to_vec()
    };
    ensure!(
        !fields.is_empty(),
        "MongoDB schema sample has no typed fields; an empty collection needs a typed view or existing data"
    );
    for name in &selected {
        ensure!(
            !documents.contains(name),
            "mixed MongoDB types in field {name}; normalize the collection or view"
        );
        for (dot, _) in name.match_indices('.') {
            let ancestor = &name[..dot];
            ensure!(
                !fields.contains_key(ancestor),
                "mixed MongoDB types in field {name}; normalize the collection or view"
            );
        }
    }
    Ok(Arc::new(Schema::new(
        selected
            .iter()
            .map(|name| {
                Ok(Field::new(
                    name,
                    fields
                        .get(name)
                        .with_context(|| {
                            format!(
                                "cannot infer MongoDB field {name}; increase schema_sample_size or normalize the view"
                            )
                        })?
                        .clone(),
                    true,
                ))
            })
            .collect::<Result<Vec<_>>>()?,
    )))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn infer(docs: &[Document], columns: &[String]) -> Result<SchemaRef> {
        let mut fields = BTreeMap::new();
        let mut documents = BTreeSet::new();
        for doc in docs {
            sample_document(doc, columns, &mut fields, &mut documents)?;
        }
        finalize_schema(columns, &fields, &documents)
    }

    #[test]
    fn subdocument_and_scalar_ancestor_conflicts_fail_instead_of_emitting_null() -> Result<()> {
        let cols = vec!["_id".into(), "meta".into()];
        let schema = infer(&[doc! { "_id": 1i64, "meta": "ok" }], &cols)?;

        // Non-empty and empty embedded subdocuments must fail row extraction.
        let nested_err =
            extract_row(&doc! { "_id": 2i64, "meta": { "nested": "v" } }, &schema).unwrap_err();
        assert!(format!("{nested_err:#}").contains("type changed"));
        let empty_err = extract_row(&doc! { "_id": 3i64, "meta": {} }, &schema).unwrap_err();
        assert!(format!("{empty_err:#}").contains("type changed"));

        // Schema sampling must also reject mixed scalar + subdocument paths.
        assert!(
            infer(
                &[
                    doc! { "_id": 1i64, "meta": "ok" },
                    doc! { "_id": 2i64, "meta": {} }
                ],
                &cols
            )
            .is_err()
        );
        assert!(
            infer(
                &[
                    doc! { "_id": 1i64, "meta": "ok" },
                    doc! { "_id": 2i64, "meta": { "nested": "v" } }
                ],
                &[]
            )
            .is_err()
        );

        // Symmetrically, a non-null scalar at an ancestor of a projected nested field must fail.
        let nested_cols = vec!["_id".into(), "meta.nested".into()];
        let nested_schema = infer(
            &[doc! { "_id": 1i64, "meta": { "nested": "v" } }],
            &nested_cols,
        )?;
        let scalar_ancestor_err =
            extract_row(&doc! { "_id": 2i64, "meta": "oops" }, &nested_schema).unwrap_err();
        assert!(format!("{scalar_ancestor_err:#}").contains("type changed"));
        assert!(
            extract_row(
                &doc! { "_id": 3i64, "meta": { "nested": {} } },
                &nested_schema
            )
            .is_err()
        );
        // Missing, null parent, or empty parent document remain valid NULLs for nested leaves.
        assert_eq!(
            extract_row(&doc! { "_id": 4i64, "meta": Bson::Null }, &nested_schema)?,
            vec![Some("4".into()), None]
        );
        assert_eq!(
            extract_row(&doc! { "_id": 5i64, "meta": {} }, &nested_schema)?,
            vec![Some("5".into()), None]
        );
        assert_eq!(
            extract_row(&doc! { "_id": 6i64 }, &nested_schema)?,
            vec![Some("6".into()), None]
        );
        Ok(())
    }
}
