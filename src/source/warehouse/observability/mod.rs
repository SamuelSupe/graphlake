//! Named, read-only relations backed by the Guance and ScopeDB query APIs.
mod guance;
mod query;
mod scopedb;

use super::{Buffer, Http};
use crate::{
    NativeSource, Source,
    catalog::{column_schema_for, warehouse_identifier},
    source::{ReadStats, SourceConsistency},
};
use anyhow::{Context, Result, ensure};
use datafusion::{
    arrow::{array::RecordBatch, datatypes::SchemaRef},
    execution::{disk_manager::DiskManager, memory_pool::MemoryPool},
};
use reqwest::{
    RequestBuilder,
    header::{HeaderMap, HeaderValue},
};
use serde::Deserialize;
use std::{sync::Arc, time::Duration};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Profile {
    uri: String,
    #[serde(default)]
    api_key: String,
    #[serde(default)]
    #[cfg_attr(not(feature = "admin"), allow(dead_code))]
    preview_models: Vec<String>,
    workspace: Option<String>,
    tenant: Option<String>,
    database: Option<String>,
    schema: Option<String>,
}

pub(crate) struct Driver<'a> {
    config: &'a NativeSource,
    guance: bool,
    http: Http,
    headers: HeaderMap,
    profile: Profile,
    timeout: Duration,
}

pub(crate) struct Read {
    pub(crate) schema: SchemaRef,
    pub(crate) buffer: Buffer,
    pub(crate) version: String,
    pub(crate) partial: bool,
    remaining: Option<usize>,
    projection: Vec<usize>,
}

impl Read {
    fn new(
        schema: SchemaRef,
        columns: &[String],
        buffer: Buffer,
        limit: Option<usize>,
    ) -> Result<Self> {
        let projection = if columns.is_empty() {
            (0..schema.fields().len()).collect()
        } else {
            columns
                .iter()
                .map(|name| schema.index_of(name))
                .collect::<Result<Vec<_>, _>>()?
        };
        Ok(Self {
            schema: Arc::new(schema.project(&projection)?),
            buffer,
            projection,
            version: uuid::Uuid::new_v4().to_string(),
            remaining: limit,
            partial: false,
        })
    }

    fn push(&mut self, batch: RecordBatch, size: usize, stats: &ReadStats) -> Result<()> {
        stats.warehouse_batch(&batch);
        let mut batch = batch.project(&self.projection)?;
        if let Some(left) = &mut self.remaining {
            if batch.num_rows() > *left {
                batch = batch.slice(0, *left);
                self.partial = true;
            }
            *left -= batch.num_rows();
        }
        if batch.num_rows() > 0 {
            self.buffer.push_chunks(batch, size)?;
        }
        Ok(())
    }

    fn stop_preview(&mut self) -> bool {
        if self.remaining == Some(0) {
            self.partial = true;
            true
        } else {
            false
        }
    }
}

pub(crate) fn validate_config(config: &NativeSource, guance: bool) -> Result<()> {
    validate_connection_name(&config.connection)?;
    validate_tables(config, guance)
}

fn validate_connection_name(name: &str) -> Result<()> {
    ensure!(
        !name.is_empty()
            && name.len() <= 64
            && name
                .bytes()
                .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_'),
        "expected uppercase connection profile name"
    );
    Ok(())
}

fn validate_table_name(name: &str, guance: bool) -> Result<()> {
    ensure!(
        warehouse_identifier(name) && !(guance && guance::resource_schema(name).is_some()),
        "invalid or reserved native relation name {name}"
    );
    Ok(())
}

fn validate_tables(config: &NativeSource, guance: bool) -> Result<()> {
    for (name, table) in &config.tables {
        validate_table_name(name, guance)?;
        validate_table(table, guance).with_context(|| format!("invalid native relation {name}"))?;
    }
    Ok(())
}

pub(crate) fn validate_reference(
    config: &NativeSource,
    guance: bool,
    relation: &str,
) -> Result<()> {
    ensure!(
        config.tables.contains_key(relation)
            || if guance {
                guance::resource_schema(relation).is_some()
            } else {
                scopedb::physical(relation).is_some()
            },
        "unknown native relation {relation}"
    );
    Ok(())
}

fn validate_table(table: &crate::NativeTable, guance: bool) -> Result<()> {
    column_schema_for(&table.columns, !guance)?;
    ensure!(table.query.len() <= 65536, "native query exceeds 64 KiB");
    if guance {
        ensure!(
            table.time_range.is_some_and(|[a, b]| a >= 0 && a < b),
            "DQL requires an absolute time_range in milliseconds"
        );
        query::dql(&table.query)?;
    } else {
        ensure!(
            table.time_range.is_none(),
            "time_range is only valid for DQL"
        );
        query::scopeql(&table.query)?;
    }
    Ok(())
}

impl<'a> Driver<'a> {
    pub(crate) fn open(
        source: &'a Source,
        timeout: Duration,
        pool: Arc<dyn MemoryPool>,
        stats: Arc<ReadStats>,
    ) -> Result<Self> {
        let (config, guance, prefix) = match source {
            Source::Guance(config) => (config, true, "GUANCE"),
            Source::Scopedb(config) => (config, false, "SCOPEDB"),
            _ => anyhow::bail!("expected a native query source"),
        };
        validate_connection_name(&config.connection)?;
        let var = format!("GRAPHLAKE_{prefix}_{}", config.connection);
        let mut profile: Profile = serde_json::from_str(
            &std::env::var(&var).with_context(|| format!("missing connection profile {var}"))?,
        )
        .map_err(|_| anyhow::anyhow!("invalid connection profile {var}"))?;
        profile.tenant = profile.tenant.filter(|s| !s.trim().is_empty());
        let mut headers = HeaderMap::new();
        if guance {
            ensure!(
                !profile.api_key.is_empty()
                    && profile
                        .workspace
                        .as_deref()
                        .is_some_and(|s| warehouse_identifier(s) && s != "*"),
                "Guance profile requires workspace and api_key"
            );
        } else {
            ensure!(
                !profile.api_key.is_empty()
                    || profile.tenant.as_deref().is_some_and(|s| !s.is_empty()),
                "ScopeDB profile requires api_key or tenant"
            );
            for v in [&profile.database, &profile.schema] {
                ensure!(
                    v.as_deref().is_some_and(warehouse_identifier),
                    "ScopeDB profile requires database and schema"
                );
            }
        }
        if !profile.api_key.is_empty() {
            let (name, value) = if guance {
                ("df-api-key", profile.api_key.clone())
            } else {
                ("authorization", format!("Bearer {}", profile.api_key))
            };
            let mut value =
                HeaderValue::from_str(&value).context("invalid key in connection profile")?;
            value.set_sensitive(true);
            headers.insert(name, value);
        }
        if !guance && let Some(tenant) = &profile.tenant {
            headers.insert("x-scopedb-tenant-id", HeaderValue::from_str(tenant)?);
        }
        let http = Http::new(&profile.uri, None, timeout, pool, stats)?;
        Ok(Self {
            config,
            guance,
            http,
            headers,
            profile,
            timeout,
        })
    }

    #[cfg(feature = "admin")]
    pub(crate) fn namespace(&self) -> Option<String> {
        (!self.guance).then(|| {
            format!(
                "{}.{}",
                self.profile.database.as_ref().unwrap(),
                self.profile.schema.as_ref().unwrap()
            )
        })
    }

    #[cfg(feature = "admin")]
    pub(crate) fn allows_preview(&self, model: &str) -> bool {
        self.profile.preview_models.iter().any(|m| m == model)
    }

    fn request(&self, method: reqwest::Method, path: &[&str]) -> RequestBuilder {
        self.http
            .client
            .request(method, self.http.endpoint(path))
            .headers(self.headers.clone())
    }

    pub(crate) fn consistency(&self) -> &'static str {
        if self.guance {
            SourceConsistency::Guance
        } else {
            SourceConsistency::Scopedb
        }
        .label()
    }

    #[cfg(feature = "admin")]
    pub(crate) async fn tables(&self) -> Result<Vec<String>> {
        let mut names = self
            .config
            .tables
            .keys()
            .filter(|name| validate_table_name(name, self.guance).is_ok())
            .cloned()
            .collect::<Vec<_>>();
        if self.guance {
            names.extend(["services".into(), "monitors".into(), "measurements".into()]);
        } else {
            names.extend(self.scope_tables().await?);
        }
        names.sort();
        names.dedup();
        Ok(names)
    }

    pub(crate) async fn read(
        &self,
        relation: &str,
        columns: &[String],
        size: usize,
        disk: Option<&Arc<DiskManager>>,
        explain: bool,
        limit: Option<usize>,
    ) -> Result<Read> {
        validate_reference(self.config, self.guance, relation)?;
        let native = self.config.tables.get(relation);
        if let Some(native) = native {
            validate_table_name(relation, self.guance)?;
            validate_table(native, self.guance)
                .with_context(|| format!("invalid native relation {relation}"))?;
        }
        let schema = if self.guance
            && let Some(schema) = guance::resource_schema(relation)
        {
            Arc::new(schema)
        } else if let Some(native) = native {
            column_schema_for(&native.columns, !self.guance)?
        } else {
            self.physical_schema(relation).await?
        };
        let mut read = Read::new(
            schema.clone(),
            columns,
            Buffer::new(&self.http.pool, disk),
            limit,
        )?;
        if !explain {
            if self.guance {
                if guance::resource_schema(relation).is_some() {
                    self.resource(relation, &schema, size, &mut read).await?;
                } else {
                    self.dql(native.unwrap(), &schema, size, &mut read).await?;
                }
            } else {
                let stmt = match native {
                    Some(table) => query::scopeql(&table.query)?,
                    None => self.physical_statement(relation)?,
                };
                let stmt = match limit {
                    Some(n) => format!("({stmt}) LIMIT {}", n.saturating_add(1)),
                    None => stmt,
                };
                self.scope_read(&stmt, &schema, size, &mut read).await?;
            }
        }
        Ok(read)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{NativeTable, TextColumn};
    use datafusion::execution::memory_pool::GreedyMemoryPool;
    use std::collections::BTreeMap;

    #[test]
    fn scopedb_allows_binary_columns_while_guance_rejects_them() {
        let binary_cols = vec![TextColumn {
            name: "payload".into(),
            data_type: "Binary".into(),
            nullable: true,
        }];
        let scope_table = NativeTable {
            query: "FROM deployments SELECT payload".into(),
            columns: binary_cols.clone(),
            time_range: None,
        };
        assert!(validate_table(&scope_table, false).is_ok());

        let guance_table = NativeTable {
            query: "L::app:(payload)".into(),
            columns: binary_cols,
            time_range: Some([1000, 2000]),
        };
        assert!(validate_table(&guance_table, true).is_err());
    }

    #[tokio::test]
    async fn unrelated_draft_table_does_not_block_reading_other_relations() -> Result<()> {
        let mut tables = BTreeMap::new();
        // Unfinished draft entry with invalid empty query and columns.
        tables.insert(
            "draft_wip".into(),
            NativeTable {
                query: String::new(),
                columns: Vec::new(),
                time_range: None,
            },
        );
        tables.insert(
            "valid_logs".into(),
            NativeTable {
                query: "L::app:(id)".into(),
                columns: vec![TextColumn {
                    name: "id".into(),
                    data_type: "Int64".into(),
                    nullable: false,
                }],
                time_range: Some([1000, 2000]),
            },
        );
        let config = NativeSource {
            connection: "TEST".into(),
            tables,
        };
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1024 * 1024));
        let stats = Arc::new(ReadStats::default());
        let http = Http::new(
            "http://127.0.0.1:1",
            None,
            Duration::from_secs(1),
            pool,
            stats,
        )?;
        let driver = Driver {
            config: &config,
            guance: true,
            http,
            headers: HeaderMap::new(),
            profile: Profile {
                uri: "http://127.0.0.1:1".into(),
                api_key: "key".into(),
                preview_models: Vec::new(),
                workspace: Some("wksp".into()),
                tenant: None,
                database: None,
                schema: None,
            },
            timeout: Duration::from_secs(1),
        };
        // Built-in resource and valid named table succeed in explain mode despite draft_wip.
        #[cfg(feature = "admin")]
        {
            let listed = driver.tables().await?;
            assert!(listed.contains(&"services".to_owned()));
            assert!(listed.contains(&"valid_logs".to_owned()));
        }
        let built_in = driver.read("services", &[], 64, None, true, None).await?;
        assert_eq!(built_in.schema.fields().len(), 4);
        let named = driver.read("valid_logs", &[], 64, None, true, None).await?;
        assert_eq!(named.schema.fields().len(), 1);
        // Reading the unfinished draft table itself still fails validation.
        assert!(
            driver
                .read("draft_wip", &[], 64, None, true, None)
                .await
                .is_err()
        );
        Ok(())
    }

    #[test]
    fn empty_tenant_profile_normalizes_to_none() -> Result<()> {
        let mut profile: Profile = serde_json::from_str(
            r#"{"uri":"http://127.0.0.1:1","api_key":"k","database":"db","schema":"s","tenant":""}"#,
        )?;
        profile.tenant = profile.tenant.filter(|s| !s.trim().is_empty());
        assert!(profile.tenant.is_none());
        Ok(())
    }
}
