//! Disaster recovery (DR) role, mirroring cadence, and read-replica settings (`[dr]`).

use std::num::NonZeroU64;
use std::time::Duration;

use anyhow::{Result, ensure};
use clap::ValueEnum;
use serde::{Deserialize, Serialize};

/// Default cross-region read-replica polling interval in milliseconds.
pub const DEFAULT_REPLICA_POLL_INTERVAL_MS: u64 = 1_000;

/// Default full-bucket DR mirror reconciliation safety-net interval in seconds.
pub const DEFAULT_MIRROR_RECONCILE_INTERVAL_SECS: u64 = 60;

/// Default debounce window for coalescing event-driven DR mirror flushes in milliseconds.
pub const DEFAULT_MIRROR_DEBOUNCE_MS: u64 = 100;

/// Operating DR role for a `strata-node` instance (`[dr].role`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, ValueEnum, Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum DrRole {
    /// Normal active primary/replica node accepting reads and writes in the active region.
    #[default]
    Active,
    /// Strictly read-only cross-region standby node tailing a mirrored object-store bucket.
    ReadReplica,
}

impl DrRole {
    /// Numeric Prometheus/OTLP gauge encoding (`0 = active`, `1 = read_replica`).
    #[must_use]
    pub const fn as_gauge_value(self) -> u64 {
        match self {
            Self::Active => 0,
            Self::ReadReplica => 1,
        }
    }
}

/// Disaster-recovery configuration section (`[dr]`) in `strata-node.toml`.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct DrConfig {
    /// Node DR role (`active` or `read-replica`).
    #[serde(default)]
    pub role: DrRole,
    /// Cluster generation tracked by this node (`gen-{generation}`, defaults to `1`).
    #[serde(default = "default_generation")]
    pub generation: NonZeroU64,
    /// Optional active-region gRPC endpoint hint returned in `READ_ONLY_REPLICA` errors.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_region_endpoint: Option<String>,
    /// Poll interval in milliseconds for `read-replica` nodes tailing mirrored artifacts.
    #[serde(default = "default_replica_poll_interval_ms")]
    pub replica_poll_interval_ms: u64,
    /// Full-bucket `LIST` reconciliation safety-net interval in seconds for active DR mirroring.
    #[serde(default = "default_mirror_reconcile_interval_secs")]
    pub mirror_reconcile_interval_secs: u64,
    /// Debounce delay in milliseconds coalescing event-driven DR mirror flushes.
    #[serde(default = "default_mirror_debounce_ms")]
    pub mirror_debounce_ms: u64,
    /// Optional default bounded-staleness limit (ms) enforced on read-replica queries.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_max_staleness_ms: Option<u64>,
}

impl Default for DrConfig {
    fn default() -> Self {
        Self {
            role: DrRole::Active,
            generation: default_generation(),
            active_region_endpoint: None,
            replica_poll_interval_ms: DEFAULT_REPLICA_POLL_INTERVAL_MS,
            mirror_reconcile_interval_secs: DEFAULT_MIRROR_RECONCILE_INTERVAL_SECS,
            mirror_debounce_ms: DEFAULT_MIRROR_DEBOUNCE_MS,
            default_max_staleness_ms: None,
        }
    }
}

impl DrConfig {
    /// Validates timing bounds and staleness settings.
    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.replica_poll_interval_ms >= 10,
            "dr.replica_poll_interval_ms must be >= 10"
        );
        ensure!(
            self.mirror_reconcile_interval_secs >= 1,
            "dr.mirror_reconcile_interval_secs must be >= 1"
        );
        ensure!(
            self.default_max_staleness_ms != Some(0),
            "dr.default_max_staleness_ms must be >= 1 when set"
        );
        Ok(())
    }

    #[must_use]
    pub const fn replica_poll_interval(&self) -> Duration {
        Duration::from_millis(self.replica_poll_interval_ms)
    }

    #[must_use]
    pub const fn mirror_reconcile_interval(&self) -> Duration {
        Duration::from_secs(self.mirror_reconcile_interval_secs)
    }

    #[must_use]
    pub const fn mirror_debounce(&self) -> Duration {
        Duration::from_millis(self.mirror_debounce_ms)
    }
}

const fn default_generation() -> NonZeroU64 {
    NonZeroU64::MIN
}

const fn default_replica_poll_interval_ms() -> u64 {
    DEFAULT_REPLICA_POLL_INTERVAL_MS
}

const fn default_mirror_reconcile_interval_secs() -> u64 {
    DEFAULT_MIRROR_RECONCILE_INTERVAL_SECS
}

const fn default_mirror_debounce_ms() -> u64 {
    DEFAULT_MIRROR_DEBOUNCE_MS
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dr_config_toml_round_trip_and_validation() {
        let raw = r#"
role = "read-replica"
generation = 2
active_region_endpoint = "https://us-east.strata.internal:7000"
replica_poll_interval_ms = 250
mirror_reconcile_interval_secs = 30
mirror_debounce_ms = 50
default_max_staleness_ms = 5000
"#;
        let cfg: DrConfig = toml::from_str(raw).expect("parse dr config");
        cfg.validate().expect("valid dr config");
        assert_eq!(cfg.role, DrRole::ReadReplica);
        assert_eq!(cfg.role.as_gauge_value(), 1);
        assert_eq!(cfg.generation.get(), 2);
        assert_eq!(cfg.replica_poll_interval(), Duration::from_millis(250));
        assert_eq!(cfg.mirror_reconcile_interval(), Duration::from_secs(30));
        assert_eq!(cfg.mirror_debounce(), Duration::from_millis(50));

        let mut bad = cfg.clone();
        bad.replica_poll_interval_ms = 5;
        assert!(bad.validate().is_err());

        let mut bad_stale = cfg;
        bad_stale.default_max_staleness_ms = Some(0);
        assert!(bad_stale.validate().is_err());
    }
}
