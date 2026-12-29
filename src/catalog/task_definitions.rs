use std::collections::{BTreeMap, BTreeSet};

use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};

use super::{
    ModelCatalog as Catalog, ValidationSite,
    semantics::EvidenceSemantics,
    tasks::{BusinessTask, templates},
};

/// Model-wide investigation rules. Aliases refer to the logical labels in built-in tasks.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct TaskOptions {
    pub max_window_days: u32,
    pub success_values: BTreeSet<String>,
    pub failure_values: BTreeSet<String>,
    pub labels: BTreeMap<String, String>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub fields: BTreeMap<String, String>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub steps: BTreeMap<BusinessTask, BTreeSet<String>>,
    pub source_retention: Option<String>,
    pub source_freshness: Option<String>,
}

impl Default for TaskOptions {
    fn default() -> Self {
        Self {
            max_window_days: 31,
            success_values: BTreeSet::from(["success".into()]),
            failure_values: BTreeSet::from(["failure".into()]),
            labels: BTreeMap::new(),
            fields: BTreeMap::new(),
            steps: BTreeMap::new(),
            source_retention: None,
            source_freshness: None,
        }
    }
}

impl TaskOptions {
    pub(super) fn is_default(&self) -> bool {
        self == &Self::default()
    }

    pub(crate) fn label<'a>(&'a self, name: &'a str) -> &'a str {
        self.labels.get(name).map_or(name, String::as_str)
    }

    pub(crate) fn field<'a>(&'a self, name: &'a str) -> &'a str {
        self.fields.get(name).map_or(name, String::as_str)
    }

    pub(crate) fn tenant(&self) -> &str {
        self.field("tenant_id")
    }

    fn validate(&self) -> Result<()> {
        let limits = &crate::runtime::limits().tasks;
        ensure!(
            (1..=36_500).contains(&self.max_window_days),
            "max_window_days must be between 1 and 36500"
        );
        ensure!(
            self.success_values.is_disjoint(&self.failure_values)
                && self
                    .success_values
                    .iter()
                    .chain(&self.failure_values)
                    .all(|v| !v.trim().is_empty() && v.len() <= limits.max_value_bytes),
            "success_values and failure_values must be disjoint and contain nonempty values"
        );
        for value in self.source_retention.iter().chain(&self.source_freshness) {
            ensure!(
                !value.trim().is_empty() && value.len() <= limits.max_coverage_bytes,
                "source coverage declarations must contain 1 to {} bytes",
                limits.max_coverage_bytes
            );
        }
        for (&task, kinds) in &self.steps {
            ensure!(
                !kinds.is_empty()
                    && kinds
                        .iter()
                        .all(|kind| templates::steps(task).iter().any(|step| step.kind == kind)),
                "steps for {} must be a nonempty subset of built-in step kinds",
                task.id()
            );
        }
        if !self.fields.is_empty() {
            let known = BusinessTask::ALL
                .into_iter()
                .flat_map(BusinessTask::fields)
                .collect::<BTreeSet<_>>();
            ensure!(
                self.fields
                    .iter()
                    .all(|(name, value)| known.contains(name.as_str()) && identifier(value)),
                "invalid built-in task field alias"
            );
            ensure!(
                known
                    .iter()
                    .map(|name| self.field(name))
                    .collect::<BTreeSet<_>>()
                    .len()
                    == known.len(),
                "built-in task fields must remain distinct"
            );
        }
        if self.labels.is_empty() {
            return Ok(());
        }
        let known = BusinessTask::ALL
            .into_iter()
            .flat_map(|t| t.labels())
            .map(|l| l.name)
            .collect::<BTreeSet<_>>();
        ensure!(
            self.labels
                .iter()
                .all(|(key, value)| known.contains(key.as_str()) && identifier(value)),
            "invalid built-in task label alias"
        );
        ensure!(
            known
                .iter()
                .map(|name| self.label(name))
                .collect::<BTreeSet<_>>()
                .len()
                == known.len(),
            "built-in task labels must remain distinct"
        );
        Ok(())
    }
}

/// A named read-only investigation. Each parameter binds one non-tenant anchor key.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TaskDefinition {
    pub description: String,
    pub anchor: String,
    pub parameters: BTreeMap<String, String>,
    pub steps: Vec<TaskStep>,
}

/// Each path starts at n0. Hop i (starting at 1) adds edge r{i} and node n{i}.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TaskStep {
    pub kind: String,
    pub path: Vec<TaskHop>,
    pub fields: BTreeMap<String, String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub event_time: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub classify: Option<TaskClassification>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TaskHop {
    pub edge: String,
    #[serde(default)]
    pub reverse: bool,
}

/// Exact string matches override the step kind. Null and unlisted values retain it.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TaskClassification {
    pub field: String,
    pub values: BTreeMap<String, String>,
}

fn identifier(value: &str) -> bool {
    value.len() <= 128
        && value.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_')
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_')
        && !value.starts_with("__graphlake_")
}

impl TaskDefinition {
    pub fn windowed(&self) -> bool {
        self.steps.iter().any(|step| step.event_time.is_some())
    }

    fn validate(&self, catalog: &Catalog) -> Result<()> {
        let limits = &crate::runtime::limits().tasks;
        let tenant = catalog.task_options.tenant();
        ensure!(
            !self.description.trim().is_empty()
                && self.description.len() <= limits.max_description_bytes,
            "task description must contain 1 to {} bytes",
            limits.max_description_bytes
        );
        let root = catalog
            .nodes
            .get(&self.anchor)
            .context("unknown task anchor")?;
        ensure!(
            identifier(&self.anchor)
                && !root.unpartitioned
                && root.key.first().is_some_and(|key| key == tenant),
            "task anchor requires {tenant} as first key"
        );
        catalog.task_evidence(&self.anchor)?;
        ensure!(
            !self.parameters.is_empty()
                && self.parameters.len() == root.key.len() - 1
                && self.parameters.keys().all(|key| identifier(key)
                    && key != tenant
                    && !matches!(
                        key.as_str(),
                        "tenant" | "tenant_id" | "window_start" | "window_end"
                    ))
                && self.parameters.values().all(|field| identifier(field))
                && self.parameters.values().collect::<BTreeSet<_>>()
                    == root.key[1..].iter().collect::<BTreeSet<_>>(),
            "parameters must bind each non-tenant anchor key exactly once"
        );
        let mut kinds = BTreeSet::new();
        ensure!(
            (1..=limits.max_steps).contains(&self.steps.len()),
            "task requires 1 to {} steps",
            limits.max_steps
        );
        for step in &self.steps {
            ensure!(
                identifier(&step.kind) && step.kind != "anchor" && kinds.insert(&step.kind),
                "invalid or duplicate task step kind"
            );
            ensure!(
                (1..=limits.max_hops).contains(&step.path.len())
                    && (1..=limits.max_fields).contains(&step.fields.len()),
                "task step requires 1 to {} hops and 1 to {} fields",
                limits.max_hops,
                limits.max_fields
            );
            let mut node = &self.anchor;
            let mut bindings = BTreeMap::from([(
                "n0".to_owned(),
                (&root.key, &root.properties, &root.semantics),
            )]);
            for (i, hop) in step.path.iter().enumerate() {
                let edge = catalog.edges.get(&hop.edge).context("unknown task edge")?;
                let (from, to) = if hop.reverse {
                    (&edge.to, &edge.from)
                } else {
                    (&edge.from, &edge.to)
                };
                let next = &catalog.nodes[&to.node];
                ensure!(
                    identifier(&hop.edge)
                        && identifier(&to.node)
                        && &from.node == node
                        && !edge.unpartitioned
                        && !next.unpartitioned
                        && [&edge.key, &from.columns, &to.columns, &next.key]
                            .iter()
                            .all(|keys| keys.first().is_some_and(|key| key == tenant)),
                    "task path must follow mapped endpoints within {tenant}"
                );
                catalog.task_evidence(&hop.edge)?;
                bindings.insert(
                    format!("r{}", i + 1),
                    (&edge.key, &edge.properties, &edge.semantics),
                );
                bindings.insert(
                    format!("n{}", i + 1),
                    (&next.key, &next.properties, &next.semantics),
                );
                node = &to.node;
            }
            for name in step.fields.keys() {
                ensure!(
                    identifier(name)
                        && !name
                            .strip_prefix("ev")
                            .is_some_and(|s| s.starts_with(|c: char| c.is_ascii_digit())),
                    "invalid or reserved task output field {name}"
                );
            }
            for reference in step.fields.values().chain(&step.event_time) {
                let (alias, field) = reference
                    .split_once('.')
                    .context("expected alias.property in task")?;
                let (key, properties, semantics) =
                    bindings.get(alias).context("unknown task path alias")?;
                ensure!(
                    identifier(field) && key.iter().chain(*properties).any(|f| f == field),
                    "task field {reference} is not exposed"
                );
                if step.event_time.as_ref() == Some(reference) {
                    ensure!(
                        semantics
                            .as_ref()
                            .and_then(|s| s.properties.get(field))
                            .and_then(|p| p.unit.as_deref())
                            == Some("ms"),
                        "task event_time requires epoch milliseconds"
                    );
                }
            }
            if let Some(rule) = &step.classify {
                ensure!(
                    step.fields.contains_key(&rule.field)
                        && !rule.values.is_empty()
                        && rule.values.values().all(|v| identifier(v)),
                    "invalid task classification field or kind"
                );
            }
        }
        Ok(())
    }
}

impl Catalog {
    pub(crate) fn validate_task_definitions(&self) -> Result<()> {
        if self.tasks.is_empty()
            && self.task_definitions.is_empty()
            && self.task_options.is_default()
        {
            return Ok(());
        }
        let limits = &crate::runtime::limits().tasks;
        // Every enabled task requires at least one positive publication scenario.
        let max = limits.max_tasks.min(limits.max_cases);
        ensure!(
            self.tasks.len() + self.task_definitions.len() <= max,
            "a model can enable at most {max} tasks because each requires a positive scenario"
        );
        self.task_options
            .validate()
            .context("invalid task_options")?;
        for (id, definition) in &self.task_definitions {
            ensure!(
                identifier(id) && BusinessTask::from_id(id).is_none(),
                "invalid or reserved task ID {id}"
            );
            definition
                .validate(self)
                .with_context(|| ValidationSite::field(id, "task_definitions", None))?;
        }
        Ok(())
    }

    pub(crate) fn task_evidence(&self, label: &str) -> Result<&EvidenceSemantics> {
        let semantics = self
            .nodes
            .get(label)
            .and_then(|n| n.semantics.as_ref())
            .or_else(|| self.edges.get(label).and_then(|e| e.semantics.as_ref()))
            .with_context(|| format!("missing task evidence on {label}"))?;
        let evidence = semantics
            .evidence
            .as_ref()
            .context("missing task evidence metadata")?;
        ensure!(
            evidence.record_key.len() == 2
                && evidence.record_key[0] == self.task_options.tenant()
                && evidence
                    .record_key
                    .iter()
                    .chain([&evidence.source_system, &evidence.observed_at])
                    .chain(&evidence.source_version)
                    .all(|field| identifier(field))
                && semantics
                    .properties
                    .get(&evidence.observed_at)
                    .and_then(|p| p.unit.as_deref())
                    == Some("ms"),
            "task evidence requires [{}, record ID] and an observation time in ms",
            self.task_options.tenant()
        );
        Ok(evidence)
    }

    #[cfg(feature = "admin")]
    pub(crate) fn task_ids(&self) -> impl Iterator<Item = &str> {
        self.tasks
            .iter()
            .map(|task| task.id())
            .chain(self.task_definitions.keys().map(String::as_str))
    }

    #[cfg(feature = "admin")]
    pub(crate) fn task_labels(&self, id: &str) -> BTreeSet<String> {
        if let Some(builtin) = BusinessTask::from_id(id) {
            return builtin
                .enabled_labels(self)
                .map(|label| self.task_options.label(label.name).to_owned())
                .collect();
        }
        let task = &self.task_definitions[id];
        let mut labels = BTreeSet::from([task.anchor.clone()]);
        for hop in task.steps.iter().flat_map(|step| &step.path) {
            let edge = &self.edges[&hop.edge];
            labels.extend([
                hop.edge.clone(),
                edge.from.node.clone(),
                edge.to.node.clone(),
            ]);
        }
        labels
    }
}

#[cfg(feature = "admin")]
impl TaskDefinition {
    pub(crate) fn validate_types(
        &self,
        catalog: &Catalog,
        schemas: &BTreeMap<String, crate::arrow::datatypes::SchemaRef>,
    ) -> Result<()> {
        use crate::arrow::datatypes::DataType;
        let field_type = |label: &str, field: &str| -> Result<_> {
            Ok(schemas
                .get(label)
                .context("missing task schema")?
                .field_with_name(field)?
                .data_type())
        };
        let text = |label: &str, field: &str| -> Result<()> {
            ensure!(
                matches!(
                    field_type(label, field)?,
                    DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
                ),
                "task field {label}.{field} requires a string"
            );
            Ok(())
        };
        let millis = |label: &str, field: &str| -> Result<()> {
            ensure!(
                *field_type(label, field)? == DataType::Int64,
                "task field {label}.{field} requires Int64 epoch milliseconds"
            );
            Ok(())
        };
        let check_evidence = |label: &str| -> Result<()> {
            let evidence = catalog.task_evidence(label)?;
            for name in evidence
                .record_key
                .iter()
                .chain([&evidence.source_system])
                .chain(&evidence.source_version)
            {
                text(label, name)?;
            }
            millis(label, &evidence.observed_at)
        };
        check_evidence(&self.anchor)?;
        for key in self.parameters.values() {
            text(&self.anchor, key)?;
        }
        for step in &self.steps {
            let mut labels = BTreeMap::from([("n0".to_owned(), &self.anchor)]);
            for (i, hop) in step.path.iter().enumerate() {
                check_evidence(&hop.edge)?;
                let edge = &catalog.edges[&hop.edge];
                labels.insert(format!("r{}", i + 1), &hop.edge);
                labels.insert(
                    format!("n{}", i + 1),
                    if hop.reverse {
                        &edge.from.node
                    } else {
                        &edge.to.node
                    },
                );
            }
            if let Some(time) = &step.event_time {
                let (alias, field) = time.split_once('.').context("missing event time field")?;
                millis(labels[alias], field)?;
            }
        }
        Ok(())
    }
}
