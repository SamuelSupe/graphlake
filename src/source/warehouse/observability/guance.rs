use super::{Driver, Read};
use crate::NativeTable;
use anyhow::{Context, Result, bail, ensure};
use datafusion::arrow::{
    datatypes::{DataType, Field, Schema, SchemaRef},
    json::ReaderBuilder,
};
use datafusion::execution::memory_pool::MemoryConsumer;
use reqwest::{Method, RequestBuilder};
use serde_json::{Map, Value, json};
use std::collections::{BTreeSet, HashSet};

pub(super) fn resource_schema(relation: &str) -> Option<Schema> {
    let names: &[(&str, bool)] = match relation {
        "services" => &[
            ("workspace", false),
            ("uuid", false),
            ("service", false),
            ("team", true),
        ],
        "monitors" => &[("workspace", false), ("uuid", false), ("name", true)],
        "measurements" => &[("workspace", false), ("name", false), ("description", true)],
        _ => return None,
    };
    Some(Schema::new(
        names
            .iter()
            .map(|&(name, nullable)| Field::new(name, DataType::Utf8, nullable))
            .collect::<Vec<_>>(),
    ))
}

fn rows(
    read: &mut Read,
    schema: &SchemaRef,
    values: &[Value],
    size: usize,
    driver: &Driver,
) -> Result<()> {
    for slice in values.chunks(size) {
        for row in slice {
            for field in schema.fields() {
                let cell = row
                    .get(field.name())
                    .with_context(|| format!("missing Guance column {}", field.name()))?;
                let valid = if cell.is_null() {
                    field.is_nullable()
                } else {
                    match field.data_type() {
                        DataType::Utf8 => cell.is_string(),
                        DataType::Boolean => cell.is_boolean(),
                        t if t.is_integer() => cell.is_i64() || cell.is_u64(),
                        t if t.is_floating() => cell.is_number(),
                        _ => cell.is_string() || cell.is_number(),
                    }
                };
                ensure!(
                    valid,
                    "Guance column {} changed type or nullability",
                    field.name()
                );
            }
        }
        let mut decoder = ReaderBuilder::new(schema.clone())
            .with_batch_size(size)
            .build_decoder()?;
        decoder.serialize(slice)?;
        if let Some(batch) = decoder.flush()? {
            read.push(batch, size, &driver.http.stats)?;
        }
    }
    Ok(())
}

impl Driver<'_> {
    async fn guance_json(
        &self,
        request: RequestBuilder,
    ) -> Result<(Value, datafusion::execution::memory_pool::MemoryReservation)> {
        let (_, body, budget) = self.http.receive::<Value>(request).await?;
        ensure!(
            body["code"] == 200,
            "Guance OpenAPI request failed (code {})",
            body["code"].as_i64().unwrap_or(0)
        );
        Ok((body, budget))
    }

    #[cfg(feature = "admin")]
    pub(crate) async fn measurement_fields(&self, name: &str) -> Result<Value> {
        ensure!(
            self.guance && !name.trim().is_empty() && name.len() <= 256,
            "invalid measurement"
        );
        let request = self
            .request(
                Method::GET,
                &["api", "v1", "metric_info", "measurement", "schema"],
            )
            .query(&[("measurement", name)]);
        let (mut json, _budget) = self.guance_json(request).await?;
        let fields = json["content"]["fields"].take();
        ensure!(fields.is_array(), "invalid measurement schema");
        Ok(fields)
    }

    pub(super) async fn resource(
        &self,
        relation: &str,
        schema: &SchemaRef,
        size: usize,
        read: &mut Read,
    ) -> Result<()> {
        let (path, metric): (&[&str], bool) = match relation {
            "services" => (&["api", "v1", "service_manage", "list"], false),
            "monitors" => (&["api", "v1", "checker", "list"], false),
            "measurements" => (&["api", "v1", "metric_info", "measurement", "list"], true),
            _ => bail!("unknown Guance resource"),
        };
        let mut seen = HashSet::new();
        let mut expected = None;
        let deadline = tokio::time::Instant::now() + self.timeout;
        let ids_budget =
            datafusion::execution::memory_pool::MemoryConsumer::new("Guance resource identities")
                .register(&self.http.pool);
        for page in 1..=10000usize {
            let remaining = deadline
                .checked_duration_since(tokio::time::Instant::now())
                .filter(|d| !d.is_zero())
                .context("Guance resource request timed out")?;
            let mut request = self.request(Method::GET, path).timeout(remaining);
            if metric {
                request = request.query(&[("limit", 100), ("offset", (page - 1) * 100)]);
            } else {
                request = request.query(&[("pageSize", 100), ("pageIndex", page)]);
            }
            if relation == "services" {
                request = request.query(&[("originStr", 0)]);
            }
            let (body, _budget) = tokio::time::timeout(remaining, self.guance_json(request))
                .await
                .context("Guance resource request timed out")??;
            let data = body["content"]["data"]
                .as_array()
                .context("missing Guance resource list")?;
            let mut local = Vec::with_capacity(data.len());
            for item in data {
                let id = item[if metric { "name" } else { "uuid" }]
                    .as_str()
                    .context("missing resource identity")?;
                ids_budget.try_grow(id.len() + 64)?;
                ensure!(
                    seen.insert(id.to_owned()),
                    "Guance resource list changed while paging"
                );
                if let Some(workspace) = item["workspaceUUID"].as_str() {
                    ensure!(
                        Some(workspace) == self.profile.workspace.as_deref(),
                        "Guance workspace mismatch"
                    );
                }
                let mut row = json!({"workspace":self.profile.workspace});
                for field in schema.fields().iter().skip(1) {
                    let key = field.name();
                    row[key] = resource_field(relation, key, item);
                }
                local.push(row);
            }
            rows(read, schema, &local, size, self)?;
            if metric {
                if data.len() < 100 {
                    return Ok(());
                }
            } else {
                let page_info = &body["pageInfo"];
                for (field, value) in [("pageIndex", page), ("count", data.len())] {
                    ensure!(
                        page_info[field].is_null()
                            || page_info[field].as_u64() == Some(value as u64),
                        "invalid Guance {field}"
                    );
                }
                if page_info["totalCount"].is_null() && expected.is_none() {
                    if data.is_empty() {
                        return Ok(());
                    }
                    if read.stop_preview() {
                        return Ok(());
                    }
                    continue;
                }
                let total = page_info["totalCount"]
                    .as_u64()
                    .context("missing Guance totalCount")?;
                ensure!(
                    expected.is_none_or(|n| n == total),
                    "Guance resource pagination changed"
                );
                expected = Some(total);
                if seen.len() as u64 == total {
                    return Ok(());
                }
                ensure!(
                    !data.is_empty() && (seen.len() as u64) < total,
                    "incomplete Guance resource list"
                );
            }
            if read.stop_preview() {
                return Ok(());
            }
        }
        bail!("Guance resource page budget exceeded")
    }

    pub(super) async fn dql(
        &self,
        table: &NativeTable,
        schema: &SchemaRef,
        size: usize,
        read: &mut Read,
    ) -> Result<()> {
        let range = table.time_range.context("missing DQL time range")?;
        read.version = format!("{}:{}:{}", range[0], range[1], read.version);
        let aggregate = super::query::is_aggregate(&table.query)?;
        let mut query = json!({"q":table.query,"timeRange":range,"workspaceUUID":self.profile.workspace,
            "disableMultipleField":false,"disable_truncate":true});
        if aggregate {
            query["disable_sampling"] = json!(true);
        } else {
            query["cursor_time"] = json!(range[1]);
        }
        let mut seen = BTreeSet::new();
        let deadline = tokio::time::Instant::now() + self.timeout;
        for _ in 0..10000 {
            let remaining = deadline
                .checked_duration_since(tokio::time::Instant::now())
                .filter(|d| !d.is_zero())
                .context("Guance DQL request timed out")?;
            let request = self
                .request(Method::POST, &["api", "v1", "df", "query_data_v1"])
                .timeout(remaining)
                .json(&json!({"queries":[{"qtype":"dql","query":query}]}));
            let (body, _budget) = tokio::time::timeout(remaining, self.guance_json(request))
                .await
                .context("Guance DQL request timed out")??;
            let items = body["content"]["data"]
                .as_array()
                .context("missing DQL results")?;
            ensure!(items.len() == 1, "expected one DQL result");
            let item = &items[0];
            check_dql_status(item)?;
            let incomplete = !item["warnings"].is_null()
                && !item["warnings"].as_array().is_some_and(Vec::is_empty)
                || item["is_order_by_ignored"] == true
                || item["truncated"] == true
                || item["is_running"] == true
                || item["sampling_required"] == true
                || item["sample"].as_f64().is_some_and(|s| s > 0.0 && s < 1.0);
            ensure!(
                !incomplete || read.remaining.is_some(),
                "incomplete, restricted or sampled DQL result"
            );
            read.partial |= incomplete;
            if let Some(times) = item["time_range"].as_array() {
                ensure!(
                    times.len() == 2
                        && times[0].as_i64().zip(times[1].as_i64()).is_some_and(
                            |(start, end)| range[0] <= start && start <= end && end <= range[1]
                        ),
                    "DQL response outside requested time window"
                );
            }
            let groups = item["series"].as_array().context("missing DQL series")?;
            for series in groups {
                let columns = series["columns"]
                    .as_array()
                    .context("missing DQL columns")?;
                let mut names = BTreeSet::new();
                for name in columns {
                    ensure!(
                        names.insert(name.as_str().context("invalid DQL column name")?),
                        "duplicate DQL column"
                    );
                }
                let mut base = Map::new();
                if let Some(tags) = series["tags"].as_object() {
                    for (k, v) in tags {
                        ensure!(names.insert(k), "DQL tag and column name collision: {k}");
                        if schema.field_with_name(k).is_ok() {
                            base.insert(k.clone(), v.clone());
                        }
                    }
                } else {
                    ensure!(series["tags"].is_null(), "invalid DQL series tags");
                }
                for (key, value) in [
                    ("workspace", json!(self.profile.workspace)),
                    ("window_start_ms", json!(range[0])),
                    ("window_end_ms", json!(range[1])),
                ] {
                    if schema.field_with_name(key).is_ok() {
                        ensure!(names.insert(key), "reserved DQL column {key}");
                        base.insert(key.into(), value);
                    }
                }
                for field in schema.fields() {
                    ensure!(
                        names.contains(field.name().as_str()),
                        "missing DQL column {}",
                        field.name()
                    );
                }
                let selected = columns
                    .iter()
                    .enumerate()
                    .filter_map(|(index, name)| {
                        let name = name.as_str()?;
                        schema
                            .field_with_name(name)
                            .is_ok()
                            .then_some((index, name))
                    })
                    .collect::<Vec<_>>();
                let base_bytes = serde_json::to_vec(&base)?.len() + schema.fields().len() * 128;
                for chunk in series["values"]
                    .as_array()
                    .context("missing DQL values")?
                    .chunks(size)
                {
                    let expanded =
                        MemoryConsumer::new("Guance grouped rows").register(&self.http.pool);
                    expanded.try_grow(base_bytes.saturating_mul(chunk.len()))?;
                    let mut mapped = Vec::with_capacity(chunk.len());
                    for values in chunk {
                        let values = values.as_array().context("invalid DQL row")?;
                        ensure!(values.len() == columns.len(), "DQL row width mismatch");
                        let mut row = base.clone();
                        for &(index, name) in &selected {
                            row.insert(name.into(), values[index].clone());
                        }
                        mapped.push(Value::Object(row));
                    }
                    rows(read, schema, &mapped, size, self)?;
                }
            }
            let cursor = item["next_cursor_time"].as_i64();
            let old = item["search_after"].as_array().filter(|a| !a.is_empty());
            if cursor.is_none_or(|c| c < 0) && (cursor.is_some() || old.is_none()) {
                let terminal = cursor.is_some_and(|t| t < 0)
                    || item["complete"] == true
                    || item["search_after"].as_array().is_some_and(Vec::is_empty)
                    || (item["query_status"] == "success" && item["truncated"] == false);
                if !terminal || item["complete"] == false {
                    ensure!(
                        read.remaining.is_some(),
                        "DQL returned an incomplete final page"
                    );
                    read.partial = true;
                }
                return Ok(());
            }
            if read.stop_preview() {
                return Ok(());
            }
            ensure!(
                !aggregate,
                "segmented DQL aggregate requires a smaller time window"
            );
            if let Some(time) = cursor {
                query["cursor_time"] = json!(time);
                query["cursor_token"] = json!(item["next_cursor_token"].as_str().unwrap_or(""));
            } else {
                query.as_object_mut().unwrap().remove("cursor_time");
                query["search_after"] = json!(old);
            }
            let key = (
                query["cursor_time"].clone(),
                query["cursor_token"].clone(),
                query["search_after"].clone(),
            );
            let key = serde_json::to_string(&key)?;
            ensure!(
                key.len() <= 1024 && seen.insert(key),
                "invalid or repeated DQL cursor"
            );
        }
        bail!("DQL page budget exceeded")
    }
}

fn resource_field(relation: &str, key: &str, item: &Value) -> Value {
    if key == "team" {
        item.pointer("/serviceCatelog/Team/team")
            .filter(|v| !v.is_null())
            .unwrap_or(&item["team"])
            .clone()
    } else if relation == "monitors" && key == "name" {
        item.pointer("/jsonScript/name")
            .filter(|v| !v.is_null())
            .unwrap_or(&item["name"])
            .clone()
    } else {
        item[key].clone()
    }
}

fn check_dql_status(item: &Value) -> Result<()> {
    ensure!(
        item["query_error"].is_null()
            && (item["query_status"].is_null()
                || matches!(item["query_status"].as_str(), Some("success" | "completed"))),
        "Guance DQL query failed"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resource_field_falls_back_when_nested_value_is_null() {
        let svc = json!({"serviceCatelog": {"Team": {"team": null}}, "team": "payments"});
        assert_eq!(resource_field("services", "team", &svc), json!("payments"));

        let mon = json!({"jsonScript": {"name": null}, "name": "slo-alert"});
        assert_eq!(resource_field("monitors", "name", &mon), json!("slo-alert"));

        let nested = json!({"jsonScript": {"name": "error budget"}, "name": "fallback"});
        assert_eq!(
            resource_field("monitors", "name", &nested),
            json!("error budget")
        );
    }

    #[test]
    fn check_dql_status_rejects_non_success_statuses() {
        assert!(check_dql_status(&json!({})).is_ok());
        assert!(check_dql_status(&json!({"query_status": "success"})).is_ok());
        assert!(check_dql_status(&json!({"query_status": "completed"})).is_ok());
        assert!(check_dql_status(&json!({"query_status": "failed"})).is_err());
        assert!(check_dql_status(&json!({"query_status": "timeout"})).is_err());
        assert!(check_dql_status(&json!({"query_status": "cancelled"})).is_err());
        assert!(check_dql_status(&json!({"query_error": {"errorCode": "bad"}})).is_err());
    }
}
