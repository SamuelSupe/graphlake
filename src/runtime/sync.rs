use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Deserialize, Serialize, Eq, PartialEq)]
#[serde(default, deny_unknown_fields)]
pub struct SyncLimits {
    pub max_tables: usize,
    pub max_columns: usize,
    pub min_interval_seconds: u64,
    pub max_interval_seconds: u64,
    pub min_timeout_seconds: u64,
    pub max_timeout_seconds: u64,
    pub default_timeout_seconds: u64,
    pub retry_seconds: u64,
    pub managed_retry_max_seconds: u64,
}

impl Default for SyncLimits {
    fn default() -> Self {
        Self {
            max_tables: 256,
            max_columns: 512,
            min_interval_seconds: 30,
            max_interval_seconds: 2_592_000,
            min_timeout_seconds: 1,
            max_timeout_seconds: 43_200,
            default_timeout_seconds: 3600,
            retry_seconds: 30,
            managed_retry_max_seconds: 960,
        }
    }
}

impl SyncLimits {
    // Persisted definitions must remain readable when an operator tightens admission.
    pub(crate) const TABLE_CAP: usize = 1024;
    pub(crate) const COLUMN_CAP: usize = 4096;
    pub(crate) const INTERVAL_CAP: u64 = 365 * 86_400;
    pub(crate) const TIMEOUT_CAP: u64 = 7 * 86_400;

    pub(super) fn validate(&self) -> Result<()> {
        for (key, value, min, max) in [
            (
                "max_tables",
                self.max_tables as u64,
                1,
                Self::TABLE_CAP as u64,
            ),
            (
                "max_columns",
                self.max_columns as u64,
                1,
                Self::COLUMN_CAP as u64,
            ),
            (
                "max_interval_seconds",
                self.max_interval_seconds,
                1,
                Self::INTERVAL_CAP,
            ),
            (
                "min_interval_seconds",
                self.min_interval_seconds,
                1,
                self.max_interval_seconds,
            ),
            (
                "max_timeout_seconds",
                self.max_timeout_seconds,
                1,
                Self::TIMEOUT_CAP,
            ),
            (
                "min_timeout_seconds",
                self.min_timeout_seconds,
                1,
                self.max_timeout_seconds,
            ),
            (
                "default_timeout_seconds",
                self.default_timeout_seconds,
                self.min_timeout_seconds,
                self.max_timeout_seconds,
            ),
            (
                "managed_retry_max_seconds",
                self.managed_retry_max_seconds,
                1,
                86_400,
            ),
            (
                "retry_seconds",
                self.retry_seconds,
                1,
                self.managed_retry_max_seconds,
            ),
        ] {
            ensure!(
                (min..=max).contains(&value),
                "sync.{key} must be between {min} and {max}"
            );
        }
        Ok(())
    }

    #[cfg(feature = "admin")]
    pub(crate) fn managed_retry_ms(&self, failures: u8) -> u64 {
        let scale = 2u64.saturating_pow(u32::from(failures.saturating_sub(1)));
        self.retry_seconds
            .saturating_mul(scale)
            .min(self.managed_retry_max_seconds)
            * 1000
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(feature = "admin")]
    #[test]
    fn managed_backoff_stops_at_the_configured_delay() {
        let limits = SyncLimits {
            retry_seconds: 3,
            managed_retry_max_seconds: 10,
            ..Default::default()
        };
        assert_eq!(
            [1, 2, 3, u8::MAX].map(|n| limits.managed_retry_ms(n)),
            [3000, 6000, 10000, 10000]
        );
    }

    #[test]
    fn sync_policy_checks_related_limits() {
        for yaml in [
            "max_tables: 0",
            "max_columns: 4097",
            "min_interval_seconds: 31\nmax_interval_seconds: 30",
            "min_timeout_seconds: 30\ndefault_timeout_seconds: 29",
            "max_timeout_seconds: 14\ndefault_timeout_seconds: 15",
            "retry_seconds: 11\nmanaged_retry_max_seconds: 10",
        ] {
            let limits: SyncLimits = serde_saphyr::from_str(yaml).unwrap();
            assert!(limits.validate().is_err(), "{yaml}");
        }
    }
}
