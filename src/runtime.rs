//! Process-wide execution limits, fixed before the first query or service starts.

use std::{io::Read, path::Path, sync::OnceLock};

use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};

mod execution;
pub(crate) mod query;
pub(crate) mod sync;
pub(crate) mod tasks;

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct RuntimeLimits {
    pub service: execution::ServiceLimits,
    pub cluster: execution::ClusterLimits,
    pub engine: execution::EnginePolicy,
    pub query: query::QueryLimits,
    pub sync: sync::SyncLimits,
    pub tasks: tasks::TaskLimits,
    pub preview_rows: usize,
    pub preview_bytes: usize,
    pub browse_items: usize,
    pub canvas_elements: usize,
    pub force_vertices: usize,
    pub distributed_min_partitions: usize,
    pub distributed_max_partitions: usize,
    pub distributed_max_workers: usize,
    pub sync_slots: usize,
    pub sync_history: usize,
    pub max_traversal_hops: u32,
    pub low_memory_mib: usize,
    pub low_memory_partitions: usize,
    pub low_memory_batch_size: usize,
}

impl Default for RuntimeLimits {
    fn default() -> Self {
        Self {
            service: Default::default(),
            cluster: Default::default(),
            engine: Default::default(),
            query: Default::default(),
            sync: Default::default(),
            tasks: Default::default(),
            preview_rows: 500,
            preview_bytes: 1024 * 1024,
            browse_items: 2000,
            canvas_elements: 3000,
            force_vertices: 400,
            distributed_min_partitions: 2,
            distributed_max_partitions: 8,
            distributed_max_workers: 32,
            sync_slots: 2,
            sync_history: 20,
            max_traversal_hops: 256,
            low_memory_mib: 32,
            low_memory_partitions: 2,
            low_memory_batch_size: 128,
        }
    }
}

impl RuntimeLimits {
    fn parse(yaml: &str) -> Result<Self> {
        let limits: Self = serde_saphyr::from_str(yaml)?;
        for (key, value, min, max) in [
            ("preview_rows", limits.preview_rows, 1, 100_000),
            (
                "preview_bytes",
                limits.preview_bytes,
                1024,
                16 * 1024 * 1024,
            ),
            ("browse_items", limits.browse_items, 1, 100_000),
            ("canvas_elements", limits.canvas_elements, 3, 100_000),
            ("force_vertices", limits.force_vertices, 1, 3000),
            (
                "distributed_max_partitions",
                limits.distributed_max_partitions,
                2,
                64,
            ),
            (
                "distributed_min_partitions",
                limits.distributed_min_partitions,
                2,
                limits.distributed_max_partitions,
            ),
            (
                "distributed_max_workers",
                limits.distributed_max_workers,
                1,
                256,
            ),
            ("sync_slots", limits.sync_slots, 1, 16),
            ("sync_history", limits.sync_history, 1, 100),
            (
                "max_traversal_hops",
                limits.max_traversal_hops as usize,
                1,
                1024,
            ),
            ("low_memory_mib", limits.low_memory_mib, 0, 65_536),
            ("low_memory_partitions", limits.low_memory_partitions, 2, 64),
            (
                "low_memory_batch_size",
                limits.low_memory_batch_size,
                1,
                65_536,
            ),
        ] {
            ensure!(
                (min..=max).contains(&value),
                "{key} must be between {min} and {max}"
            );
        }
        limits.query.validate()?;
        limits.sync.validate()?;
        limits.tasks.validate()?;
        limits.service.validate()?;
        limits.cluster.validate()?;
        limits.engine.validate()?;
        ensure!(
            limits.cluster.heartbeat_timeout_ms >= 2 * limits.cluster.heartbeat_interval_ms,
            "cluster.heartbeat_timeout_ms must allow at least two heartbeat intervals"
        );
        ensure!(
            limits.cluster.opendal_max_backoff_ms >= limits.cluster.opendal_initial_backoff_ms,
            "cluster.opendal_max_backoff_ms must cover opendal_initial_backoff_ms"
        );
        Ok(limits)
    }
}

static LIMITS: OnceLock<RuntimeLimits> = OnceLock::new();

pub(crate) fn limits() -> &'static RuntimeLimits {
    LIMITS.get_or_init(RuntimeLimits::default)
}

/// Load optional process-wide limits from YAML before using any engine or service.
/// Call once, before starting worker threads. Missing fields retain their defaults.
/// Invalid, oversized, or late configuration is rejected without replacing active limits.
pub fn configure_runtime(path: impl AsRef<Path>) -> Result<()> {
    let path = path.as_ref();
    let mut yaml = String::new();
    std::fs::File::open(path)
        .with_context(|| format!("opening runtime configuration {}", path.display()))?
        .take(65_537)
        .read_to_string(&mut yaml)?;
    ensure!(yaml.len() <= 65_536, "runtime configuration exceeds 64 KiB");
    let limits = RuntimeLimits::parse(&yaml)
        .with_context(|| format!("invalid runtime configuration {}", path.display()))?;
    ensure!(
        LIMITS.set(limits).is_ok(),
        "runtime limits already initialized"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn runtime_config_merges_defaults_and_rejects_invalid_limits() -> Result<()> {
        assert_eq!(
            RuntimeLimits::parse(include_str!("../deploy/runtime.example.yaml"))?,
            RuntimeLimits::default()
        );
        let limits = RuntimeLimits::parse("preview_rows: 3\nlow_memory_mib: 0")?;
        assert_eq!(limits.preview_rows, 3);
        assert_eq!(limits.low_memory_mib, 0);
        assert_eq!(limits.sync_slots, 2);
        for yaml in [
            "service: {query_waiters: -1}",
            "service: {max_timeout_ms: 0}",
            "service: {max_query_slots: 65}",
            "engine: {gremlin_max_steps: 0}",
            "engine: {partition_memory_mib: 0}",
            "cluster: {opendal_attempts: 0}",
            "cluster: {heartbeat_interval_ms: 4000}",
            "cluster: {opendal_initial_backoff_ms: 900}",
            "query: {unknown: true}",
            "sync: {unknown: true}",
            "tasks: {unknown: true}",
            "preview_row: 10",
            "preview_rows: 0",
            "sync_slots: 0",
            "sync_history: 0",
            "max_traversal_hops: 1025",
            "low_memory_partitions: 1",
            "distributed_min_partitions: 9",
            "distributed_max_partitions: 65",
        ] {
            assert!(RuntimeLimits::parse(yaml).is_err(), "{yaml}");
        }
        Ok(())
    }
}
