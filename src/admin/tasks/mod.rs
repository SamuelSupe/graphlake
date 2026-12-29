mod impact;
mod legacy;
mod plan;

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::Write,
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use futures::TryStreamExt;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::time::Instant;

use crate::{
    BusinessTask, Engine, Language, ModelCatalog as Catalog, QueryOptions, SourceVersion,
    TaskOptions,
    arrow::{
        array::{Array, Int64Array},
        datatypes::DataType,
        util::display::{ArrayFormatter, FormatOptions},
    },
};

use super::{
    ApiResult, App, Error,
    access::{self, Principal},
    freshness, local_tables, query, users,
};

pub(super) use impact::{
    ImpactInput, ImpactStamp, SaveTaskSuite, check_suite_revision, http_business_status,
    http_impact, http_read_suite, http_rollback_impact, http_save_suite, managed_suite_path,
    save_suite, suite_path, suite_revision, validate_impact,
};

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RunTask {
    pub model: String,
    pub model_revision: String,
    pub task: String,
    pub parameters: Value,
}

struct Parameters {
    values: BTreeMap<String, Value>,
    window: Option<(i64, i64)>,
    as_of: Option<i64>,
}

#[derive(Debug)]
struct WindowTooLong(u32);

impl std::fmt::Display for WindowTooLong {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "event window must be positive and at most {} days",
            self.0
        )
    }
}

impl std::error::Error for WindowTooLong {}

fn time(value: &str) -> Result<i64> {
    let parsed = chrono::DateTime::parse_from_rfc3339(value)?;
    ensure!(
        parsed.timestamp_subsec_nanos().is_multiple_of(1_000_000),
        "time precision must be milliseconds or coarser"
    );
    Ok(parsed.timestamp_millis())
}

fn identifier(value: String) -> Result<Value> {
    let max = crate::runtime::limits().tasks.max_parameter_bytes;
    ensure!(
        !value.trim().is_empty() && value.len() <= max && !value.contains('\0'),
        "identifiers must contain 1 to {max} bytes"
    );
    Ok(Value::String(value))
}

fn parameter_keys<'a>(catalog: &'a Catalog, task: &str) -> Result<(Vec<&'a str>, bool, bool)> {
    Ok(match BusinessTask::from_id(task) {
        Some(BusinessTask::OffboardedAccountExposure) => {
            (vec!["namespace", "person_id"], true, true)
        }
        Some(BusinessTask::AlertIdentityDeviceContext) => (vec!["alert_id"], true, false),
        None => {
            let definition = catalog.task_definitions.get(task).context("unknown task")?;
            (
                definition.parameters.keys().map(String::as_str).collect(),
                definition.windowed(),
                false,
            )
        }
    })
}

impl Parameters {
    fn new(catalog: &Catalog, task: &str, value: Value) -> Result<Self> {
        let (keys, windowed, snapshot) = parameter_keys(catalog, task)?;
        let mut params = serde_json::from_value::<BTreeMap<String, String>>(value)
            .context("expected a task parameter object with string values")?;
        let mut get = |key: &str| {
            params
                .remove(key)
                .with_context(|| format!("missing task parameter {key}"))
        };
        let mut values = BTreeMap::new();
        for key in keys {
            values.insert(key.to_owned(), identifier(get(key)?)?);
        }
        let window = if windowed {
            let start = time(&get("window_start")?)?;
            let end = time(&get("window_end")?)?;
            let days = catalog.task_options.max_window_days;
            ensure!(
                start < end,
                "event window must be positive and at most {days} days"
            );
            values.insert("window_start".into(), json!(start));
            values.insert("window_end".into(), json!(end));
            Some((start, end))
        } else {
            None
        };
        let as_of = if snapshot {
            let point = time(&get("as_of")?)?;
            ensure!(
                window.is_none_or(|(_, end)| point >= end),
                "window_end must be at or before as_of"
            );
            values.insert("as_of".into(), json!(point));
            Some(point)
        } else {
            None
        };
        ensure!(params.is_empty(), "unexpected task parameters");
        let days = catalog.task_options.max_window_days;
        if window.is_some_and(|(start, end)| end - start > i64::from(days) * 86_400_000) {
            return Err(WindowTooLong(days).into());
        }
        Ok(Self {
            values,
            window,
            as_of,
        })
    }
}

#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(deny_unknown_fields)]
struct Evidence {
    label: String,
    tenant_id: String,
    source_system: Option<String>,
    record_id: Option<String>,
    observed_at_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    source_version: Option<String>,
}

impl Evidence {
    fn complete(&self) -> bool {
        self.source_system
            .as_ref()
            .is_some_and(|v| !v.trim().is_empty())
            && self
                .record_id
                .as_ref()
                .is_some_and(|v| !v.trim().is_empty())
            && self.observed_at_ms.is_some()
    }
}

#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(deny_unknown_fields)]
struct Finding {
    kind: String,
    values: BTreeMap<String, Option<String>>,
    evidence: Vec<Evidence>,
}

type Row = BTreeMap<String, Option<String>>;

struct StepRows {
    rows: Vec<Row>,
    sources: Vec<SourceVersion>,
    truncated: bool,
}

#[derive(Serialize)]
struct TaskResult {
    scope: Value,
    subject: &'static str,
    anchor: Option<Evidence>,
    findings: Vec<Finding>,
    sources: BTreeMap<String, Vec<SourceVersion>>,
    execution_status: &'static str,
    truncated: bool,
    limitations: Vec<&'static str>,
}

fn take_evidence(step: &plan::Step, row: &mut Row, tenant: &str) -> Result<Vec<Evidence>> {
    step.evidence
        .iter()
        .enumerate()
        .map(|(index, (_, label))| {
            let mut get = |column: &str| row.remove(&format!("ev{index}_{column}")).flatten();
            Ok(Evidence {
                label: label.clone(),
                tenant_id: tenant.into(),
                record_id: get("record_id"),
                source_system: get("source_system"),
                observed_at_ms: get("observed_at_ms").map(|v| v.parse()).transpose()?,
                source_version: get("source_version"),
            })
        })
        .collect()
}

async fn read_step(
    engine: &Engine,
    step: &plan::Step,
    mut options: QueryOptions,
    parameters: &Parameters,
    start: Instant,
    max_rows: usize,
) -> Result<StepRows> {
    let limits = &crate::runtime::limits().tasks;
    options.timeout = options
        .timeout
        .checked_sub(start.elapsed())
        .filter(|v| !v.is_zero())
        .context("query deadline exceeded")?;
    options.graph.snapshot_time = step
        .snapshot
        .then(|| parameters.as_of.expect("grant step has as_of").to_string());
    options.parameters.clone_from(&parameters.values);
    let mut statement = format!("{} RETURN {}", step.pattern, step.fields);
    for (index, (alias, label)) in step.evidence.iter().enumerate() {
        let evidence = engine.catalog.task_evidence(label)?;
        for (column, field) in [
            ("record_id", &evidence.record_key[1]),
            ("source_system", &evidence.source_system),
            ("observed_at_ms", &evidence.observed_at),
        ] {
            write!(statement, ", {alias}.{field} AS ev{index}_{column}")?;
        }
        if let Some(version) = &evidence.source_version {
            write!(statement, ", {alias}.{version} AS ev{index}_source_version")?;
        }
    }
    // One extra row distinguishes an exact fit from an incomplete result.
    write!(statement, " LIMIT {}", max_rows + 1)?;
    let mut output = Box::pin(engine.query(Language::Cypher, &statement, options)).await?;
    let mut rows = Vec::new();
    let mut bytes = 0;
    let mut truncated = false;
    let format = FormatOptions::default();
    'batches: while let Some(batch) = output.batches.try_next().await? {
        let schema = batch.schema_ref();
        let formatters = batch
            .columns()
            .iter()
            .map(|column| ArrayFormatter::try_new(column.as_ref(), &format))
            .collect::<Result<Vec<_>, _>>()?;
        for row in 0..batch.num_rows() {
            if rows.len() >= max_rows {
                truncated = true;
                break 'batches;
            }
            let mut record = BTreeMap::new();
            for (i, field) in schema.fields().iter().enumerate() {
                let array = batch.column(i);
                let name = field.name();
                let projected = i < step.projection_count;
                let numeric = !projected && name.ends_with("_ms");
                let value = if array.is_null(row) {
                    None
                } else if numeric {
                    Some(
                        array
                            .as_any()
                            .downcast_ref::<Int64Array>()
                            .context("business time field is not Int64")?
                            .value(row)
                            .to_string(),
                    )
                } else {
                    ensure!(
                        projected
                            || matches!(
                                field.data_type(),
                                DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8
                            ),
                        "business identifier or evidence field is not text"
                    );
                    Some(formatters[i].value(row).try_to_string()?)
                };
                if value
                    .as_ref()
                    .is_some_and(|s| s.len() > limits.max_cell_bytes)
                {
                    truncated = true;
                    break 'batches;
                }
                bytes += value.as_ref().map_or(0, String::len) + name.len();
                if bytes > limits.max_result_bytes {
                    truncated = true;
                    break 'batches;
                }
                record.insert(name.clone(), value);
            }
            rows.push(record);
        }
    }
    Ok(StepRows {
        rows,
        sources: output.versions,
        truncated,
    })
}

async fn execute(
    engine: &Engine,
    task_id: &str,
    mut parameters: Parameters,
    options: QueryOptions,
    max_rows: usize,
) -> Result<TaskResult> {
    let limits = &crate::runtime::limits().tasks;
    let start = Instant::now();
    let task = BusinessTask::from_id(task_id);
    let plan = plan::Plan::new(&engine.catalog, task_id);
    let scope = match parameters.window {
        Some((start, end)) => {
            json!({"window_start_ms":start,"window_end_ms":end,"as_of_ms":parameters.as_of})
        }
        None => json!({}),
    };
    let mut result = TaskResult {
        scope,
        subject: "not_found",
        anchor: None,
        findings: Vec::new(),
        sources: BTreeMap::new(),
        execution_status: "complete",
        truncated: false,
        limitations: match task {
            None => vec![],
            Some(BusinessTask::OffboardedAccountExposure) => vec![
                "Grants show recorded direct entitlements and one account-to-role path. Deny policies, conditions, account disablement and live access are outside this task.",
                "Access outcomes represent events in the returned source coverage. Missing logs or grants leave access unknown.",
            ],
            Some(BusinessTask::AlertIdentityDeviceContext) => vec![
                "Identity assignments apply at the alert time. Device activity and shared IPs are correlations.",
                "Source coverage, retention and freshness may be incomplete. Multiple assignments remain separate.",
            ],
        },
    };
    let anchor = plan.anchor;
    if task.is_some_and(|task| engine.catalog.task_options.steps.contains_key(&task)) {
        result
            .limitations
            .push("This model selects the investigation steps. Only enabled steps are evaluated.");
    }
    let mut read = read_step(engine, &anchor, options.clone(), &parameters, start, 2).await?;
    result.sources.insert(anchor.kind.clone(), read.sources);
    ensure!(
        !read.truncated && read.rows.len() <= 1,
        "task subject is ambiguous or exceeds result limits"
    );
    let Some(mut row) = read.rows.pop() else {
        return Ok(result);
    };
    let tenant = row
        .remove("tenant_id")
        .flatten()
        .filter(|s| !s.trim().is_empty())
        .context("task subject has no tenant")?;
    result.anchor = take_evidence(&anchor, &mut row, &tenant)?.pop();
    result.subject = "found";
    result.scope["tenant_id"] = json!(tenant);
    parameters.values.insert("tenant".into(), json!(tenant));
    if let Some((key, value)) = row.into_iter().next() {
        let point = value.as_deref().map(str::parse::<i64>).transpose()?;
        result.scope[&key] = json!(point);
        match task {
            None => anyhow::bail!("unexpected task anchor column"),
            Some(BusinessTask::OffboardedAccountExposure) => {
                if point.is_none_or(|t| t > parameters.as_of.expect("offboarding as_of")) {
                    result.subject = "no_departure_at_as_of";
                } else {
                    parameters.values.insert("departed".into(), json!(point));
                }
            }
            Some(BusinessTask::AlertIdentityDeviceContext) => {
                let point = point.context("alert has no event time")?;
                ensure!(
                    parameters
                        .window
                        .is_some_and(|(start, end)| point >= start && point < end),
                    "event window must include the alert time"
                );
                parameters.values.insert("alert_time".into(), json!(point));
            }
        }
    }
    if result.anchor.as_ref().is_none_or(|e| !e.complete()) {
        result.execution_status = "partial";
        result
            .limitations
            .push("The subject record is missing required evidence.");
    }
    if result.subject != "found" {
        return Ok(result);
    }
    let mut bytes = 0;
    let mut missing_evidence = false;
    for step in &plan.steps {
        let remaining = max_rows.saturating_sub(result.findings.len());
        let read = read_step(engine, step, options.clone(), &parameters, start, remaining)
            .await
            .with_context(|| format!("executing task step {}", step.kind))?;
        result.sources.insert(step.kind.clone(), read.sources);
        for mut values in read.rows {
            let evidence = take_evidence(step, &mut values, &tenant)?;
            missing_evidence |= evidence.iter().any(|e| !e.complete());
            let kind = if let Some(rule) = &step.classify {
                values
                    .get(&rule.field)
                    .and_then(Option::as_ref)
                    .and_then(|value| rule.values.get(value))
                    .unwrap_or(&step.kind)
                    .as_str()
            } else if task == Some(BusinessTask::OffboardedAccountExposure)
                && step.kind == "access_after_departure"
            {
                let rules = &engine.catalog.task_options;
                match values.get("outcome").and_then(Option::as_ref) {
                    Some(v) if rules.success_values.contains(v) => {
                        "successful_access_after_departure"
                    }
                    Some(v) if rules.failure_values.contains(v) => "failed_access_after_departure",
                    _ => "unknown_access_outcome",
                }
            } else {
                &step.kind
            };
            let finding = Finding {
                kind: kind.into(),
                values,
                evidence,
            };
            bytes += serde_json::to_vec(&finding)?.len();
            if bytes > limits.max_result_bytes {
                result.truncated = true;
                break;
            }
            result.findings.push(finding);
        }
        result.truncated |= read.truncated;
        if bytes > limits.max_result_bytes {
            break;
        }
    }
    result.findings.sort();
    if result.truncated || missing_evidence {
        result.execution_status = "partial";
    }
    if missing_evidence {
        result
            .limitations
            .push("One or more findings are missing required source evidence.");
    }
    Ok(result)
}

fn task_args(catalog: &Catalog, task: &str) -> Value {
    let (keys, windowed, snapshot) = parameter_keys(catalog, task).expect("listed task");
    let mut properties = json!({});
    let mut required = Vec::new();
    if windowed {
        for key in ["window_start", "window_end"] {
            properties[key] = json!({"type":"string","format":"date-time"});
            required.push(key);
        }
    }
    for key in keys {
        properties[key] = json!({"type":"string","minLength":1,"maxLength":crate::runtime::limits().tasks.max_parameter_bytes});
        required.push(key);
    }
    if snapshot {
        properties["as_of"] = json!({"type":"string","format":"date-time"});
        required.push("as_of");
    }
    json!({"type":"object","properties":properties,"required":required,"additionalProperties":false})
}

async fn published(
    app: &Arc<App>,
    principal: &Principal,
    model: &str,
    expected: Option<&str>,
) -> ApiResult<(String, Engine, Option<ImpactStamp>)> {
    access::check_query(app, principal, model)?;
    let revision = match expected {
        Some(revision) => revision.to_owned(),
        None => app.published_model_revision(model).await?,
    };
    let (_, _, engine) = app.query_model(model, &revision, principal).await?;
    let models = app.models.lock().unwrap().read_files();
    let stamp = models.task_stamp(model, &revision)?;
    Ok((revision, engine, stamp))
}

pub(super) async fn list(app: &Arc<App>, principal: &Principal, model: &str) -> ApiResult<Value> {
    let (revision, engine, stamp) = published(app, principal, model, None).await?;
    if let Some(term) = access::partition(app, principal, model)? {
        users::apply_partition(&engine.catalog, &mut Default::default(), &term)?;
    }
    let tasks = engine.catalog.task_ids().map(|task| {
        json!({"id":task, "parameters":task_args(&engine.catalog, task), "validation":stamp.as_ref(),
            "description":match BusinessTask::from_id(task) {
                None => engine.catalog.task_definitions[task].description.as_str(),
                Some(BusinessTask::OffboardedAccountExposure) => "Find residual grants and post-departure access events with evidence.",
                Some(BusinessTask::AlertIdentityDeviceContext) => "Find direct alert context, identity assignments and device or IP correlations with evidence.",
            }})
    }).collect::<Vec<_>>();
    Ok(json!({"model_revision":revision,"tasks":tasks}))
}

pub(super) async fn run(
    app: &Arc<App>,
    principal: &Principal,
    args: RunTask,
    timeout: Duration,
    max_rows: usize,
) -> ApiResult<Value> {
    let (revision, mut engine, stamp) =
        published(app, principal, &args.model, Some(&args.model_revision)).await?;
    if !engine.catalog.task_ids().any(|task| task == args.task) {
        return Err(Error::not_found());
    }
    let stamp = stamp.ok_or_else(|| {
        Error::invalid("task_unvalidated", "发布版本需要使用当前业务场景重新校验")
    })?;
    let p = Parameters::new(&engine.catalog, &args.task, args.parameters)
        .map_err(|error| Error::invalid("invalid_task_parameters", error.to_string()))?;
    let mut options = app.options.clone();
    options.timeout = options.timeout.min(timeout);
    let _active = query::admit(
        app,
        uuid::Uuid::new_v4(),
        &args.model,
        principal,
        &mut options,
    )
    .await?;
    let partition = access::partition(app, principal, &args.model)?;
    if let Some(term) = &partition {
        users::apply_partition(&engine.catalog, &mut options.graph, term)?;
    }
    access::check_query(app, principal, &args.model)?;
    let policy = freshness::policy(&engine.catalog, None);
    let strict = policy != crate::FreshnessPolicy::default();
    let observations = if strict {
        freshness::observe(app, &engine.catalog).await
    } else {
        Vec::new()
    };
    freshness::check(&policy, &observations, false)?;
    options.graph.require_consistent_snapshot |= policy.require_consistent_snapshot;
    let started = Instant::now();
    let _selection = tokio::time::timeout(
        options.timeout,
        local_tables::managed::resolve(
            app,
            &mut engine,
            &args.model,
            options.timeout.as_secs() + 30,
        ),
    )
    .await
    .map_err(|_| task_error(anyhow::anyhow!("task source resolution timed out")))??;
    options.timeout = options.timeout.saturating_sub(started.elapsed());
    let result = execute(&engine, &args.task, p, options, max_rows)
        .await
        .map_err(task_error)?;
    if strict {
        if result
            .sources
            .values()
            .any(|versions| !freshness::versions_match(&observations, versions, false))
        {
            return Err(freshness::conflict("本地副本在查询固定输入期间更新"));
        }
        freshness::recheck(
            app,
            &engine.catalog,
            &args.model,
            &revision,
            &policy,
            &observations,
            false,
        )
        .await?;
    }
    access::check_query(app, principal, &args.model)?;
    if access::partition(app, principal, &args.model)? != partition {
        return Err(access::forbidden());
    }
    let coverage = coverage(&result.findings, &args.task, &engine.catalog.task_options);
    let mut result = serde_json::to_value(result).map_err(|_| Error::storage())?;
    result["coverage"] = coverage;
    result["model_revision"] = json!(revision);
    result["task"] = json!(args.task);
    result["validation_report_id"] = json!(stamp.report_id);
    Ok(result)
}

fn coverage(findings: &[Finding], task: &str, options: &TaskOptions) -> Value {
    let mut counts = BTreeMap::new();
    let mut incomplete = 0;
    let mut observed = BTreeSet::new();
    let mut assigned = BTreeMap::<&str, BTreeSet<(&str, &str)>>::new();
    for finding in findings {
        *counts.entry(&finding.kind).or_insert(0) += 1;
        incomplete += usize::from(finding.evidence.iter().any(|item| !item.complete()));
        let get = |field: &str| finding.values.get(field).and_then(|value| value.as_deref());
        if let Some(account) = get("account_id") {
            if finding.kind == "direct_account" {
                observed.insert(account);
            }
            if finding.kind == "identity_assignment"
                && let (Some(namespace), Some(person)) = (get("namespace"), get("person_id"))
            {
                assigned
                    .entry(account)
                    .or_default()
                    .insert((namespace, person));
            }
        }
    }
    let mut coverage = json!({
        "finding_counts":counts, "incomplete_evidence_findings":incomplete,
        "source_retention":options.source_retention.as_deref().unwrap_or("unknown"),
        "source_freshness":options.source_freshness.as_deref().unwrap_or("unknown")
    });
    if options.source_retention.is_some() || options.source_freshness.is_some() {
        coverage["source_coverage_basis"] = json!("model_declaration");
    }
    if task == BusinessTask::AlertIdentityDeviceContext.id() {
        let enabled = |step| {
            options
                .steps
                .get(&BusinessTask::AlertIdentityDeviceContext)
                .is_none_or(|kinds| kinds.contains(step))
        };
        if enabled("direct_account") && enabled("identity_assignment") {
            coverage["direct_accounts_without_identity"] = json!(
                observed
                    .into_iter()
                    .filter(|account| !assigned.contains_key(account))
                    .collect::<Vec<_>>()
            );
        }
        if enabled("identity_assignment") {
            coverage["accounts_with_multiple_identities"] = json!(
                assigned
                    .iter()
                    .filter_map(|(account, candidates)| (candidates.len() > 1).then_some(account))
                    .collect::<Vec<_>>()
            );
        }
    }
    coverage
}

fn task_error(error: anyhow::Error) -> Error {
    for cause in error.chain() {
        let message = cause.to_string();
        if [
            "task subject is ambiguous",
            "task subject has no tenant",
            "alert has no event time",
            "event window must include the alert time",
        ]
        .iter()
        .any(|prefix| message.starts_with(prefix))
        {
            return Error::invalid("task_precondition", message);
        }
    }
    query::query_error(error)
}
