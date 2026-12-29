use super::{ApiResult, App, Error, access::Principal};
use crate::{
    Source,
    source::{ReadStats, warehouse::observability::Driver},
};
use axum::{
    Extension, Json,
    extract::{Path, State},
    http::StatusCode,
};
use datafusion::{
    arrow::{array::Array, util::display::array_value_to_string},
    execution::runtime_env::RuntimeEnvBuilder,
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::sync::Arc;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Request {
    source: Source,
    table: Option<String>,
    measurement: Option<String>,
}

pub(super) async fn run(
    State(app): State<Arc<App>>,
    Path(model): Path<String>,
    Extension(principal): Extension<Principal>,
    Json(request): Json<Request>,
) -> ApiResult<Json<Value>> {
    if super::access::partition(&app, &principal, &model)?.is_some() {
        return Err(super::access::forbidden());
    }
    let _slot = app.metadata_work.try_acquire().map_err(|_| Error::busy())?;
    if principal != Principal::Admin {
        let Some((guance, connection)) = source_connection(&request.source) else {
            return Err(super::access::forbidden());
        };
        let target_model = model.clone();
        let target_connection = connection.to_owned();
        let approved = app
            .read_models(move |models| {
                let path = models.source_path(&target_model)?;
                let saved = super::models::parse(&models.get(&target_model)?.yaml, &path)?;
                Ok(saved.sources.values().any(|source| {
                    source_connection(source) == Some((guance, target_connection.as_str()))
                }))
            })
            .await
            .unwrap_or(false);
        if !approved {
            return Err(super::access::forbidden());
        }
    }
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_limit(app.options.memory_bytes, 1.0)
        .build()
        .map_err(|_| Error::busy())?;
    let driver = Driver::open(
        &request.source,
        app.options.timeout,
        runtime.memory_pool.clone(),
        Arc::new(ReadStats::default()),
    )
    .map_err(|error| {
        if principal == Principal::Admin {
            Error::invalid("connection_profile", error.to_string())
        } else {
            super::access::forbidden()
        }
    })?;
    if principal != Principal::Admin && !driver.allows_preview(&model) {
        return Err(super::access::forbidden());
    }
    let future = async {
        if let Some(name) = request.measurement {
            return Ok(json!({"fields":driver.measurement_fields(&name).await?}));
        }
        let name = request
            .table
            .as_deref()
            .ok_or_else(|| anyhow::anyhow!("missing native table"))?;
        let limits = &crate::runtime::limits().service;
        let read = driver
            .read(name, &[], 64, None, false, Some(limits.native_preview_rows))
            .await?;
        let columns = read
            .schema
            .fields()
            .iter()
            .map(|f| f.name())
            .collect::<Vec<_>>();
        let mut rows = Vec::new();
        let mut bytes = 0usize;
        for batch in read.buffer.memory() {
            for idx in 0..batch.num_rows() {
                let row = batch
                    .columns()
                    .iter()
                    .map(|a| {
                        if a.is_null(idx) {
                            Ok(None)
                        } else {
                            array_value_to_string(a, idx).map(Some)
                        }
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                bytes += row.iter().flatten().map(String::len).sum::<usize>();
                anyhow::ensure!(
                    bytes <= limits.native_preview_bytes,
                    "{}",
                    preview_size_error()
                );
                rows.push(row);
            }
        }
        Ok::<_, anyhow::Error>(
            json!({"columns":columns,"rows":rows,"partial":read.partial,"version":read.version}),
        )
    };
    tokio::time::timeout(app.options.timeout, future)
        .await
        .map_err(|_| {
            Error::new(
                StatusCode::GATEWAY_TIMEOUT,
                "timeout",
                "Native preview timed out",
            )
        })?
        .map(Json)
        .map_err(|e| Error::invalid("native_preview", preview_error(&e)))
}

fn source_connection(source: &Source) -> Option<(bool, &str)> {
    match source {
        Source::Guance(config) => Some((true, config.connection.as_str())),
        Source::Scopedb(config) => Some((false, config.connection.as_str())),
        _ => None,
    }
}

fn preview_size_error() -> String {
    let bytes = crate::runtime::limits().service.native_preview_bytes;
    if bytes == 1024 * 1024 {
        "native preview exceeds 1 MiB".into()
    } else {
        format!("native preview exceeds {bytes} bytes")
    }
}

fn preview_error(error: &anyhow::Error) -> String {
    for cause in error.chain() {
        if cause.downcast_ref::<reqwest::Error>().is_some() {
            continue;
        }
        let message = cause.to_string();
        if message == preview_size_error()
            || matches!(
                message.as_str(),
                "missing native table"
                    | "invalid measurement"
                    | "table needs an explicit column schema"
                    | "native query exceeds 64 KiB"
                    | "DQL requires an absolute time_range in milliseconds"
                    | "time_range is only valid for DQL"
                    | "comments, escapes and multiple statements are unsupported"
                    | "unbalanced native query"
                    | "expected a ScopeQL read pipeline"
                    | "expected a read-only ScopeQL pipeline"
                    | "expected a DQL namespace selection"
                    | "unsupported DQL namespace"
                    | "expected DQL source and projection"
                    | "invalid DQL source"
                    | "DQL time, workspace overrides and subqueries are unsupported"
                    | "expected uppercase connection profile name"
                    | "invalid column Arrow type"
                    | "duplicate DQL column"
                    | "DQL row width mismatch"
            )
            || [
                "unsupported DQL function ",
                "invalid or reserved native relation name ",
                "invalid native relation ",
                "unknown native relation ",
                "duplicate column ",
                "unsupported column type ",
                "decimal requires ",
                "missing Guance column ",
                "Guance column ",
                "missing DQL column ",
                "DQL tag and column name collision: ",
                "reserved DQL column ",
                "missing ScopeDB column ",
                "ScopeDB type changed for ",
                "ScopeDB Arrow type changed for ",
                "unsupported ScopeDB catalog type ",
                "duplicate ScopeDB ",
            ]
            .iter()
            .any(|prefix| message.starts_with(prefix))
        {
            return message;
        }
    }
    "原生查询预览失败，请检查查询语句、字段声明或数据源状态".into()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::NativeSource;
    use std::collections::BTreeMap;

    #[test]
    fn preview_error_redacts_internal_urls_and_keeps_safe_diagnostics() {
        let internal = anyhow::anyhow!(
            "error sending request for url (https://internal-scopedb.corp:9443/v1/statements?secret=1): connection refused"
        );
        let sanitized = preview_error(&internal);
        assert!(!sanitized.contains("internal-scopedb.corp"));
        assert!(!sanitized.contains("9443"));
        assert!(!sanitized.contains("secret"));

        let safe = anyhow::anyhow!("expected a read-only ScopeQL pipeline")
            .context("invalid native relation bad");
        assert_eq!(preview_error(&safe), "invalid native relation bad");

        let safe_inner = anyhow::anyhow!("expected a read-only ScopeQL pipeline")
            .context("outer transport wrapper https://hidden.internal");
        assert_eq!(
            preview_error(&safe_inner),
            "expected a read-only ScopeQL pipeline"
        );
    }

    #[test]
    fn source_connection_distinguishes_kind_and_profile_name() {
        let guance = Source::Guance(NativeSource {
            connection: "RELEASE".into(),
            tables: BTreeMap::new(),
        });
        let scopedb = Source::Scopedb(NativeSource {
            connection: "RELEASE".into(),
            tables: BTreeMap::new(),
        });
        let sqlite = Source::Sqlite {
            path: "local.db".into(),
        };
        assert_eq!(source_connection(&guance), Some((true, "RELEASE")));
        assert_eq!(source_connection(&scopedb), Some((false, "RELEASE")));
        assert_ne!(source_connection(&guance), source_connection(&scopedb));
        assert_eq!(source_connection(&sqlite), None);
    }
}
