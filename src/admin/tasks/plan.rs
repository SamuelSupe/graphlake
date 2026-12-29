//! Resolve built-in templates and model-defined paths to the same read-only step contract.
use std::fmt::Write;

use crate::{
    BusinessTask, ModelCatalog as Catalog, TaskClassification, TaskDefinition, TaskOptions,
    catalog::tasks::templates,
};

// Only the static templates use this resolver. Their ':' and '.' tokens introduce
// a label or a property. Resolve the original token once so swapped aliases work
// without renaming bound parameters or the public projection aliases.
fn resolve_tokens(mut text: &str, names: &TaskOptions) -> String {
    let mut resolved = String::with_capacity(text.len());
    while let Some(start) = text.find([':', '.']) {
        let (prefix, rest) = text.split_at(start + 1);
        resolved.push_str(prefix);
        let end = rest
            .find(|c: char| !c.is_ascii_alphanumeric() && c != '_')
            .unwrap_or(rest.len());
        let (name, suffix) = rest.split_at(end);
        resolved.push_str(if prefix.ends_with(':') {
            names.label(name)
        } else {
            names.field(name)
        });
        text = suffix;
    }
    resolved.push_str(text);
    resolved
}

pub(super) struct Step {
    pub kind: String,
    pub pattern: String,
    pub fields: String,
    pub evidence: Vec<(String, String)>,
    pub snapshot: bool,
    pub classify: Option<TaskClassification>,
    pub projection_count: usize,
}

pub(super) struct Plan {
    pub anchor: Step,
    pub steps: Vec<Step>,
}

impl Plan {
    pub fn new(catalog: &Catalog, id: &str) -> Self {
        if let Some(task) = BusinessTask::from_id(id) {
            let resolve = |step: &templates::Step| Step {
                kind: step.kind.into(),
                pattern: resolve_tokens(step.pattern, &catalog.task_options),
                fields: resolve_tokens(step.fields, &catalog.task_options),
                evidence: step
                    .evidence
                    .iter()
                    .map(|(alias, label)| {
                        (
                            (*alias).to_owned(),
                            catalog.task_options.label(label).to_owned(),
                        )
                    })
                    .collect(),
                snapshot: step.snapshot,
                classify: None,
                projection_count: 0,
            };
            return Self {
                anchor: resolve(&templates::anchor(task)),
                steps: task.enabled_steps(catalog).map(resolve).collect(),
            };
        }
        Self::custom(catalog, &catalog.task_definitions[id])
    }

    fn custom(catalog: &Catalog, task: &TaskDefinition) -> Self {
        // Catalog validation restricts references to named fields of this exact mapped path.
        // The only caller-supplied values are bound by the query parameter API.
        let root = format!("MATCH (n0:{})", task.anchor);
        let tenant = catalog.task_options.tenant();
        let predicate = task
            .parameters
            .iter()
            .map(|(param, field)| format!("n0.{field} = ${param}"))
            .collect::<Vec<_>>()
            .join(" AND ");
        let anchor = Step {
            kind: "anchor".into(),
            pattern: format!("{root} WHERE {predicate}"),
            fields: format!("n0.{tenant} AS tenant_id"),
            evidence: vec![("n0".into(), task.anchor.clone())],
            snapshot: false,
            classify: None,
            projection_count: 0,
        };
        let steps = task
            .steps
            .iter()
            .map(|step| {
                let mut pattern = root.clone();
                let mut evidence = Vec::new();
                for (index, hop) in step.path.iter().enumerate() {
                    let edge = &catalog.edges[&hop.edge];
                    let i = index + 1;
                    let (left, right, node) = if hop.reverse {
                        ("<-", "-", &edge.from.node)
                    } else {
                        ("-", "->", &edge.to.node)
                    };
                    write!(pattern, "{left}[r{i}:{}]{right}(n{i}:{node})", hop.edge).unwrap();
                    evidence.push((format!("r{i}"), hop.edge.clone()));
                }
                write!(pattern, " WHERE n0.{tenant} = $tenant AND {predicate}").unwrap();
                if let Some(time) = &step.event_time {
                    write!(
                        pattern,
                        " AND {time} >= $window_start AND {time} < $window_end"
                    )
                    .unwrap();
                }
                let fields = step
                    .fields
                    .iter()
                    .map(|(name, reference)| format!("{reference} AS {name}"))
                    .collect::<Vec<_>>()
                    .join(", ");
                Step {
                    kind: step.kind.clone(),
                    pattern,
                    fields,
                    evidence,
                    snapshot: false,
                    classify: step.classify.clone(),
                    projection_count: step.fields.len(),
                }
            })
            .collect();
        Self { anchor, steps }
    }
}
