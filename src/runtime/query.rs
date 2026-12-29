//! Query preview, neighborhood paging and retained downloads.
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};

use super::execution::limits;

limits!(QueryLimits, "query", {
    queue_wait_ms: u64 = 500, 1..=3600000;
    graph_hydrate_timeout_ms: u64 = 750, 1..=3600000;
    graph_elements: usize = 12000, 3..=1000000;
    graph_bytes: usize = 8388608, 1024..=268435456;
    graph_memory_divisor: usize = 8, 1..=1024;
    graph_page_elements: usize = 240, 3..=100000;
    graph_page_bytes: usize = 120000, 1024..=245760;
    graph_properties: usize = 40, 1..=4096;
    graph_property_bytes: usize = 1024, 1..=65536;
    graph_properties_bytes: usize = 8192, 1..=1048576;
    graph_list_items: usize = 513, 1..=100000;
    path_previews: usize = 30, 0..=10000;
    path_preview_bytes: usize = 4096, 1..=16777216;
    path_preview_reserve_bytes: usize = 65536, 0..=16777216;
    path_value_bytes: usize = 256, 1..=65536;
    neighbor_page_size: usize = 50, 1..=10000;
    neighbor_sessions: usize = 8, 1..=1024;
    neighbor_session_bytes: u64 = 67108864, 1024..=4294967296;
    neighbor_session_ttl_seconds: u64 = 900, 1..=604800;
    neighbor_checkpoints: usize = 32, 1..=4096;
    neighbor_checkpoint_bytes: u64 = 268435456, 1024..=17179869184;
    neighbor_checkpoint_ttl_seconds: u64 = 3600, 1..=604800;
    cursor_history: usize = 8, 0..=64;
    search_page_size: usize = 100, 1..=1000;
    search_indexes: usize = 8, 1..=1024;
    search_index_bytes: usize = 8388608, 1024..=268435456;
    preview_arrow_bytes: u64 = 16777216, 1024..=268435456;
    preview_inline_bytes: usize = 1048576, 0..=268435456;
    snapshots_per_owner: usize = 4, 1..=1024;
    snapshots_total: usize = 32, 1..=4096;
    snapshot_bytes: u64 = 1073741824, 1024..=1099511627776;
    snapshot_ttl_seconds: u64 = 1800, 1..=604800;
    tickets_total: usize = 4, 1..=1024;
    ticket_ttl_seconds: u64 = 60, 1..=604800;
    downloads_per_owner: usize = 1, 1..=64;
    download_idle_seconds: u64 = 60, 1..=86400;
    cleanup_interval_seconds: u64 = 15, 1..=3600;
});

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn query_limits_reject_invalid_page_and_storage_budgets() -> Result<()> {
        for yaml in [
            "graph_memory_divisor: 0",
            "graph_page_elements: 2",
            "graph_page_bytes: 245761",
            "neighbor_sessions: 0",
            "search_page_size: 0",
            "tickets_total: 0",
            "snapshot_ttl_seconds: 0",
        ] {
            let limits: QueryLimits = serde_saphyr::from_str(yaml)?;
            assert!(limits.validate().is_err(), "{yaml}");
        }
        Ok(())
    }
}
