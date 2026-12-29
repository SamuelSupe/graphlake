use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

#[path = "task_templates.rs"]
pub(crate) mod templates;

use super::{ModelCatalog as Catalog, ValidationSite, semantics::RelationKind};

/// Built-in investigations enabled by a graph model.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum BusinessTask {
    OffboardedAccountExposure,
    AlertIdentityDeviceContext,
}

impl BusinessTask {
    pub(crate) const ALL: [Self; 2] = [
        Self::OffboardedAccountExposure,
        Self::AlertIdentityDeviceContext,
    ];

    pub(crate) fn from_id(id: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|task| task.id() == id)
    }

    pub(crate) fn enabled_steps(
        self,
        catalog: &Catalog,
    ) -> impl Iterator<Item = &'static templates::Step> {
        let enabled = catalog.task_options.steps.get(&self);
        templates::steps(self)
            .iter()
            .filter(move |step| enabled.is_none_or(|kinds| kinds.contains(step.kind)))
    }

    pub(crate) fn enabled_labels(self, catalog: &Catalog) -> impl Iterator<Item = &'static Label> {
        let required: BTreeSet<_> = self
            .enabled_steps(catalog)
            .flat_map(templates::Step::labels)
            .collect();
        self.labels()
            .iter()
            .copied()
            .filter(move |label| required.contains(label.name))
    }

    pub(super) fn fields(self) -> BTreeSet<&'static str> {
        self.labels()
            .iter()
            .flat_map(|l| l.text_fields().chain(l.time_fields()))
            .chain(["source_version"])
            .collect()
    }

    pub const fn id(self) -> &'static str {
        match self {
            Self::OffboardedAccountExposure => "offboarded_account_exposure",
            Self::AlertIdentityDeviceContext => "alert_identity_device_context",
        }
    }

    pub(crate) fn labels(self) -> &'static [&'static Label] {
        match self {
            Self::OffboardedAccountExposure => &[
                &PERSON,
                &ACCOUNT,
                &RESOURCE,
                &ROLE,
                &IDENTIFIED,
                &GRANTED,
                &MEMBER,
                &ROLE_GRANT,
                &ACCESSED,
            ],
            Self::AlertIdentityDeviceContext => &[
                &ALERT,
                &ACCOUNT,
                &PERSON,
                &DEVICE,
                &IP,
                &IDENTIFIED,
                &ALERT_ACCOUNT,
                &ALERT_DEVICE,
                &USED_DEVICE,
                &USED_IP,
            ],
        }
    }
}

#[cfg(feature = "admin")]
pub(crate) fn builtin_task_schema() -> serde_json::Value {
    use serde_json::json;
    let mut schema = json!({});
    for task in BusinessTask::ALL {
        let steps = templates::steps(task)
            .iter()
            .map(|step| (step.kind, step.labels().collect::<BTreeSet<_>>()))
            .collect::<std::collections::BTreeMap<_, _>>();
        schema[task.id()] = json!({
            "anchor": templates::anchor(task).labels().next(),
            "steps": steps, "fields": task.fields()
        });
    }
    schema
}

pub(crate) struct Label {
    pub name: &'static str,
    key: &'static [&'static str],
    text: &'static [&'static str],
    time: &'static [&'static str],
    edge: Option<(&'static Label, &'static Label, RelationKind)>,
    evidence: bool,
    grant_interval: bool,
}

const PERSON: Label = Label::node(
    "Person",
    &["tenant_id", "namespace", "person_id"],
    &[],
    &["departed_at_ms"],
    true,
);
const ACCOUNT: Label = Label::node("Account", &["tenant_id", "account_id"], &[], &[], false);
const RESOURCE: Label = Label::node("Resource", &["tenant_id", "resource_id"], &[], &[], false);
const ROLE: Label = Label::node("Role", &["tenant_id", "role_id"], &[], &[], false);
const ALERT: Label = Label::node(
    "Alert",
    &["tenant_id", "alert_id"],
    &[],
    &["happened_at_ms"],
    true,
);
const DEVICE: Label = Label::node("Device", &["tenant_id", "device_id"], &[], &[], false);
const IP: Label = Label::node("IP", &["tenant_id", "address"], &[], &[], false);
const INTERVAL: &[&str] = &["valid_from_ms", "valid_to_ms"];
const EVENT: &[&str] = &["happened_at_ms"];
const IDENTIFIED: Label = Label::edge(
    "IDENTIFIED_AS",
    &ACCOUNT,
    &PERSON,
    RelationKind::IdentityLink,
    &[],
    INTERVAL,
    false,
);
const GRANTED: Label = Label::edge(
    "GRANTED",
    &ACCOUNT,
    &RESOURCE,
    RelationKind::Entitlement,
    &["action"],
    INTERVAL,
    true,
);
const MEMBER: Label = Label::edge(
    "MEMBER_OF",
    &ACCOUNT,
    &ROLE,
    RelationKind::Entitlement,
    &[],
    INTERVAL,
    true,
);
const ROLE_GRANT: Label = Label::edge(
    "ROLE_GRANT",
    &ROLE,
    &RESOURCE,
    RelationKind::Entitlement,
    &["action"],
    INTERVAL,
    true,
);
const ACCESSED: Label = Label::edge(
    "ACCESSED",
    &ACCOUNT,
    &RESOURCE,
    RelationKind::ObservedUse,
    &["action", "outcome"],
    EVENT,
    false,
);
const ALERT_ACCOUNT: Label = Label::edge(
    "ALERT_ACCOUNT",
    &ALERT,
    &ACCOUNT,
    RelationKind::ObservedUse,
    &[],
    &[],
    false,
);
const ALERT_DEVICE: Label = Label::edge(
    "ALERT_DEVICE",
    &ALERT,
    &DEVICE,
    RelationKind::ObservedUse,
    &[],
    &[],
    false,
);
const USED_DEVICE: Label = Label::edge(
    "USED_DEVICE",
    &ACCOUNT,
    &DEVICE,
    RelationKind::Correlation,
    &[],
    EVENT,
    false,
);
const USED_IP: Label = Label::edge(
    "USED_IP",
    &ACCOUNT,
    &IP,
    RelationKind::Correlation,
    &[],
    EVENT,
    false,
);

impl Label {
    const fn node(
        name: &'static str,
        key: &'static [&'static str],
        text: &'static [&'static str],
        time: &'static [&'static str],
        evidence: bool,
    ) -> Self {
        Self {
            name,
            key,
            text,
            time,
            edge: None,
            evidence,
            grant_interval: false,
        }
    }

    const fn edge(
        name: &'static str,
        from: &'static Label,
        to: &'static Label,
        kind: RelationKind,
        text: &'static [&'static str],
        time: &'static [&'static str],
        grant_interval: bool,
    ) -> Self {
        Self {
            name,
            key: &["tenant_id", "record_id"],
            text,
            time,
            edge: Some((from, to, kind)),
            evidence: true,
            grant_interval,
        }
    }

    fn text_fields(&self) -> impl Iterator<Item = &'static str> + '_ {
        self.key.iter().chain(self.text).copied().chain(
            self.evidence
                .then_some(["record_id", "source_system"])
                .into_iter()
                .flatten(),
        )
    }

    fn time_fields(&self) -> impl Iterator<Item = &'static str> + '_ {
        self.time
            .iter()
            .copied()
            .chain(self.evidence.then_some("observed_at_ms"))
    }

    pub(super) fn validate(&self, catalog: &Catalog) -> Result<()> {
        let names = &catalog.task_options;
        let (key, properties, semantics, scd2, unpartitioned) =
            if let Some((from, to, kind)) = self.edge {
                let edge = catalog
                    .edges
                    .get(catalog.task_options.label(self.name))
                    .context("required task edge is missing")?;
                ensure!(
                    edge.from.node == catalog.task_options.label(from.name)
                        && edge.to.node == catalog.task_options.label(to.name)
                        && edge
                            .from
                            .columns
                            .first()
                            .is_some_and(|key| key == names.tenant())
                        && edge
                            .to
                            .columns
                            .first()
                            .is_some_and(|key| key == names.tenant()),
                    "task edge must map {} to {} within the tenant",
                    from.name,
                    to.name
                );
                ensure!(
                    edge.semantics
                        .as_ref()
                        .and_then(|s| s.relation.as_ref())
                        .is_some_and(|r| r.kind == kind),
                    "task edge requires relation kind {kind:?}"
                );
                (
                    &edge.key,
                    &edge.properties,
                    edge.semantics.as_ref(),
                    edge.scd2.as_ref(),
                    edge.unpartitioned,
                )
            } else {
                let node = catalog
                    .nodes
                    .get(catalog.task_options.label(self.name))
                    .context("required task node is missing")?;
                (
                    &node.key,
                    &node.properties,
                    node.semantics.as_ref(),
                    node.scd2.as_ref(),
                    node.unpartitioned,
                )
            };
        let expected_key = self
            .key
            .iter()
            .map(|name| names.field(name))
            .collect::<Vec<_>>();
        ensure!(
            !unpartitioned && key == &expected_key,
            "task requires business key {:?}",
            expected_key
        );
        for field in self.text_fields().chain(self.time_fields()) {
            let field = names.field(field);
            ensure!(
                key.iter().chain(properties).any(|name| name == field),
                "task requires exposed field {field}"
            );
        }
        for field in self.time_fields() {
            let unit = semantics
                .and_then(|s| s.properties.get(names.field(field)))
                .and_then(|property| property.unit.as_deref());
            ensure!(
                unit.is_none_or(|unit| unit == "ms")
                    && (field != "observed_at_ms" || unit == Some("ms")),
                "task time field {field} must use epoch milliseconds (unit ms)"
            );
        }
        if let Some(scd2) = scd2 {
            ensure!(
                self.grant_interval
                    && scd2.valid_from.as_deref() == Some(names.field("valid_from_ms"))
                    && scd2.valid_to.as_deref() == Some(names.field("valid_to_ms"))
                    && scd2.open_end.is_none(),
                "task requires unfiltered history or an SCD2 grant interval with a null open end"
            );
        }
        if self.evidence {
            let evidence = semantics
                .and_then(|s| s.evidence.as_ref())
                .context("task requires evidence metadata")?;
            ensure!(
                evidence.source_system == names.field("source_system")
                    && evidence.observed_at == names.field("observed_at_ms")
                    && evidence.record_key == [names.tenant(), names.field("record_id")]
                    && evidence
                        .source_version
                        .as_deref()
                        .is_none_or(|name| name == names.field("source_version")),
                "task evidence requires source_system, [tenant_id, record_id], observed_at_ms and optional source_version"
            );
        }
        Ok(())
    }

    #[cfg(feature = "admin")]
    pub(crate) fn validate_types(
        &self,
        catalog: &Catalog,
        schema: &crate::arrow::datatypes::Schema,
    ) -> Result<()> {
        use crate::arrow::datatypes::DataType;
        for field in self
            .text_fields()
            .chain(self.has_source_version(catalog).then_some("source_version"))
        {
            let field = catalog.task_options.field(field);
            let ty = schema.field_with_name(field)?.data_type();
            ensure!(
                matches!(
                    ty,
                    DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8
                ),
                "task field {field} requires a string type, got {ty}"
            );
        }
        for field in self.time_fields() {
            let field = catalog.task_options.field(field);
            let ty = schema.field_with_name(field)?.data_type();
            ensure!(
                *ty == DataType::Int64,
                "task field {field} requires Int64 epoch milliseconds, got {ty}"
            );
        }
        Ok(())
    }

    #[cfg(feature = "admin")]
    pub(crate) fn has_source_version(&self, catalog: &Catalog) -> bool {
        let semantics = if self.edge.is_some() {
            catalog.edges[catalog.task_options.label(self.name)]
                .semantics
                .as_ref()
        } else {
            catalog.nodes[catalog.task_options.label(self.name)]
                .semantics
                .as_ref()
        };
        semantics
            .and_then(|s| s.evidence.as_ref())
            .is_some_and(|e| e.source_version.is_some())
    }
}

impl Catalog {
    pub(super) fn validate_tasks(&self) -> Result<()> {
        for task in &self.tasks {
            for label in task.enabled_labels(self) {
                label.validate(self).with_context(|| {
                    ValidationSite::field(self.task_options.label(label.name), "tasks", None)
                })?;
            }
        }
        Ok(())
    }
}
