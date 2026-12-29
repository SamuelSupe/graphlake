//! Scalar settings with independent defaults and inclusive safety bounds.
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};

macro_rules! limits {
    ($name:ident, $section:literal, { $($field:ident: $ty:ty = $value:literal, $min:literal..=$max:literal;)+ }) => {
        #[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
        #[serde(default, deny_unknown_fields)]
        pub(crate) struct $name {
            $(pub $field: $ty,)+
        }

        impl Default for $name {
            fn default() -> Self {
                Self { $($field: $value,)+ }
            }
        }

        impl $name {
            pub(super) fn validate(&self) -> Result<()> {
                $(ensure!(($min..=$max).contains(&self.$field),
                    "{}.{} must be between {} and {}", $section, stringify!($field), stringify!($min), stringify!($max));)+
                Ok(())
            }
        }
    };
}

pub(super) use limits;

limits!(EnginePolicy, "engine", {
    partition_memory_mib: usize = 16, 1..=65536;
    gremlin_max_steps: usize = 256, 1..=1024;
    gremlin_max_scans: usize = 512, 1..=4096;
    gremlin_max_plan_kib: usize = 256, 1..=1024;
});

limits!(ServiceLimits, "service", {
    max_timeout_ms: u64 = 60000, 1..=3600000;
    max_query_slots: usize = 8, 1..=64;
    query_memory_mib: usize = 2048, 256..=65536;
    query_waiters: usize = 16, 0..=1024;
    export_waiters: usize = 4, 0..=256;
    download_waiters: usize = 4, 0..=256;
    export_slots: usize = 1, 1..=32;
    download_slots: usize = 2, 1..=64;
    metadata_slots: usize = 4, 1..=64;
    schema_slots: usize = 1, 1..=32;
    model_probe_slots: usize = 2, 1..=32;
    model_probe_memory_mib: usize = 32, 1..=256;
    validation_slots: usize = 4, 1..=32;
    exploration_slots: usize = 4, 1..=64;
    exploration_requests: usize = 8, 1..=128;
    exploration_producers: usize = 2, 1..=32;
    exploration_recoveries: usize = 2, 1..=32;
    native_preview_rows: usize = 50, 1..=100000;
    native_preview_bytes: usize = 1048576, 1..=16777216;
    mcp_max_rows: usize = 500, 1..=100000;
    mcp_response_bytes: usize = 8388608, 1024..=67108864;
});

limits!(ClusterLimits, "cluster", {
    csr_max_hops: u32 = 1024, 1..=4096;
    low_memory_mib: usize = 64, 0..=65536;
    max_stages: usize = 48, 1..=256;
    remote_stage_slots: usize = 4, 1..=64;
    max_dispatch_slots: usize = 256, 1..=4096;
    max_dispatch_waiters: usize = 128, 1..=4096;
    heartbeat_interval_ms: u64 = 2000, 500..=60000;
    heartbeat_timeout_ms: u64 = 6000, 1000..=300000;
    opendal_attempts: usize = 4, 1..=16;
    opendal_initial_backoff_ms: u64 = 50, 1..=60000;
    opendal_max_backoff_ms: u64 = 800, 1..=60000;
});

impl ClusterLimits {
    #[cfg(feature = "admin")]
    pub(crate) fn low_memory(&self, bytes: usize) -> bool {
        self.low_memory_mib > 0 && bytes <= self.low_memory_mib.saturating_mul(1024 * 1024)
    }
}
