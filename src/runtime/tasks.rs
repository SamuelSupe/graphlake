//! Limits for investigations, their results and publication checks.
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};

use super::execution::limits;

limits!(TaskLimits, "tasks", {
    max_tasks: usize = 16, 1..=256;
    max_cases: usize = 16, 1..=256;
    max_steps: usize = 16, 1..=128;
    max_hops: usize = 16, 1..=64;
    max_fields: usize = 64, 1..=256;
    max_case_rows: usize = 50, 1..=10000;
    max_parameter_bytes: usize = 256, 1..=4096;
    max_description_bytes: usize = 1024, 1..=65536;
    max_coverage_bytes: usize = 256, 1..=4096;
    max_value_bytes: usize = 1024, 7..=65536;
    max_cell_bytes: usize = 1024, 1..=1048576;
    max_result_bytes: usize = 786432, 1024..=16777216;
    max_suite_bytes: usize = 1048576, 1024..=8388608;
    max_report_bytes: usize = 2097152, 1024..=16777216;
    validation_memory_mib: usize = 64, 1..=4096;
    validation_spill_mib: usize = 64, 0..=4096;
    ha_validation_timeout_ms: u64 = 8000, 1..=60000;
});

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn task_limits_allow_no_spill_but_reject_invalid_dimensions() -> Result<()> {
        let limits: TaskLimits = serde_saphyr::from_str("validation_spill_mib: 0")?;
        limits.validate()?;
        for yaml in [
            "max_cases: 0",
            "max_hops: 65",
            "max_case_rows: 0",
            "max_suite_bytes: 8388609",
            "max_cell_bytes: 0",
            "validation_memory_mib: 0",
            "ha_validation_timeout_ms: 0",
        ] {
            let limits: TaskLimits = serde_saphyr::from_str(yaml)?;
            assert!(limits.validate().is_err(), "{yaml}");
        }
        Ok(())
    }
}
