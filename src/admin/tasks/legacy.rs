//! Explicit compatibility for archived built-in investigations published with 1.1.12.
use crate::admin::models;

// These are the original 1.1.12 Cargo build and its packaged v1.1.12+src.01bc85555dcb
// runner IDs. A new build identity alone is insufficient to opt in another runner.
const LEGACY_RUNNERS: [&str; 2] = [
    "yMWiqKtYCRfLZpLJjy546HkVynFZv1mTp0W2ojDr0Ao",
    "OzyQMBrAW-oK2Xsp4b3ASQx4vuSlw7a8TnjU2k2ATBs",
];

// Pin the receiving implementation too. A future source change expires the
// exception until the compatibility of that implementation is reviewed.
const REVIEWED_SOURCE: &str = "EYFnV_VRAUelcr-Vx2R66pukrauRxgArn4pVErsy1o4";

pub(super) fn compatible(runner: &str, source: &'static str) -> bool {
    static REVIEWED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    LEGACY_RUNNERS.contains(&runner)
        && crate::runtime::limits() == &Default::default()
        && *REVIEWED.get_or_init(|| models::revision(source) == REVIEWED_SOURCE)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::tasks::ImpactStamp;

    #[test]
    fn legacy_validation_requires_the_reviewed_runner_same_suite_and_original_rules()
    -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let models = models::Models::new(dir.path().to_owned());
        let original = include_str!("../../../examples/security-tasks/model.yaml");
        let changed = format!("{original}\ntask_options: {{max_window_days: 45}}\n");
        let archived = |yaml: &str| -> anyhow::Result<String> {
            let revision = models::revision(yaml);
            std::fs::write(
                dir.path().join(format!(".graphlake-test.{revision}.yaml")),
                yaml,
            )?;
            Ok(revision)
        };
        let old = archived(original)?;
        let new = archived(&changed)?;
        let valid = |runner: &str, suite: &str, revision: &str| -> anyhow::Result<bool> {
            let stamp: ImpactStamp = serde_json::from_value(serde_json::json!({
                "runner_revision": runner, "suite_revision": "original", "report_id": "published"
            }))?;
            stamp
                .current(Some(suite), &models, "test", revision)
                .map_err(|e| anyhow::anyhow!(e.message))
        };
        for runner in LEGACY_RUNNERS {
            assert!(valid(runner, "original", &old)?);
            assert!(!valid(runner, "different", &old)?);
            assert!(!valid(runner, "original", &new)?);
        }
        assert!(!valid("unknown", "original", &old)?);
        Ok(())
    }
}
