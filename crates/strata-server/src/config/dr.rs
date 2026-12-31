//! Disaster recovery (DR) role, mirroring cadence, and read-replica settings (`[dr]`).

use std::collections::BTreeSet;
use std::num::NonZeroU64;
use std::time::Duration;

use anyhow::{Result, ensure};
use clap::ValueEnum;
use serde::{Deserialize, Serialize};

use super::PrimaryStoreConfig;

/// Default cross-region read-replica polling interval in milliseconds.
pub const DEFAULT_REPLICA_POLL_INTERVAL_MS: u64 = 1_000;

/// Default full-bucket DR mirror reconciliation safety-net interval in seconds.
pub const DEFAULT_MIRROR_RECONCILE_INTERVAL_SECS: u64 = 60;

/// Default debounce window for coalescing event-driven DR mirror flushes in milliseconds.
pub const DEFAULT_MIRROR_DEBOUNCE_MS: u64 = 100;

/// Default 3rd-region DR witness lease TTL in milliseconds (30 seconds).
pub const DEFAULT_WITNESS_LEASE_TTL_MS: u64 = 30_000;

/// Default 3rd-region DR witness lease renewal / poll interval in milliseconds (5 seconds).
pub const DEFAULT_WITNESS_RENEW_INTERVAL_MS: u64 = 5_000;

/// Default local pre-expiry primary fencing safety margin in milliseconds (5 seconds).
pub const DEFAULT_WITNESS_SAFETY_MARGIN_MS: u64 = 5_000;

/// Default standby takeover grace period past lease expiry in milliseconds (2 seconds).
pub const DEFAULT_WITNESS_TAKEOVER_GRACE_MS: u64 = 2_000;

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

/// Optional 3rd-region [`strata_substrate::ObjectStore`] CAS witness-lease configuration
/// (`[dr.witness]`) enabling split-brain-free automated DR failover.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct DrWitnessConfig {
    /// 3rd-region object store hosting `dr/lease.json` via CAS (`OS1`–`OS3`).
    pub store: PrimaryStoreConfig,
    /// Logical region identifier for lease ownership (defaults to `node.zone` when empty).
    #[serde(default)]
    pub region_id: String,
    /// Witness lease TTL in milliseconds (`>= 500`, default `30_000`).
    #[serde(default = "default_witness_lease_ttl_ms")]
    pub lease_ttl_ms: u64,
    /// Renewal (active) / monitor (read-replica) poll interval in milliseconds (`>= 50`, default `5_000`).
    #[serde(default = "default_witness_renew_interval_ms")]
    pub renew_interval_ms: u64,
    /// Pre-expiry primary fencing margin in milliseconds (`< lease_ttl_ms`, default `5_000`).
    #[serde(default = "default_witness_safety_margin_ms")]
    pub safety_margin_ms: u64,
    /// Post-expiry standby takeover grace window in milliseconds (default `2_000`).
    #[serde(default = "default_witness_takeover_grace_ms")]
    pub takeover_grace_ms: u64,
    /// Opt-in automated standby promotion when the active primary's witness lease expires.
    #[serde(default)]
    pub auto_promote: bool,
    /// Optional target owner node ID stamped on promoted heads (defaults to `node.node_id`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_owner_node_id: Option<String>,
    /// Optional replica set stamped on promoted heads (defaults to `[target_owner_node_id]`).
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub new_replicas: BTreeSet<String>,
}

impl DrWitnessConfig {
    /// Validates witness lease timing invariants so the primary always fences strictly before expiry.
    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.lease_ttl_ms >= 500,
            "dr.witness.lease_ttl_ms must be >= 500"
        );
        ensure!(
            self.renew_interval_ms >= 50,
            "dr.witness.renew_interval_ms must be >= 50"
        );
        ensure!(
            self.safety_margin_ms < self.lease_ttl_ms,
            "dr.witness.safety_margin_ms must be < dr.witness.lease_ttl_ms"
        );
        ensure!(
            self.renew_interval_ms < self.lease_ttl_ms,
            "dr.witness.renew_interval_ms must be < dr.witness.lease_ttl_ms"
        );
        Ok(())
    }

    #[must_use]
    pub const fn renew_interval(&self) -> Duration {
        Duration::from_millis(self.renew_interval_ms)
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
    /// Optional 3rd-region CAS witness configuration (`[dr.witness]`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub witness: Option<Box<DrWitnessConfig>>,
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
            witness: None,
        }
    }
}

impl DrConfig {
    /// Validates timing bounds, staleness settings, and optional witness lease config.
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
        if let Some(witness) = &self.witness {
            witness.validate()?;
        }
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

const fn default_witness_lease_ttl_ms() -> u64 {
    DEFAULT_WITNESS_LEASE_TTL_MS
}

const fn default_witness_renew_interval_ms() -> u64 {
    DEFAULT_WITNESS_RENEW_INTERVAL_MS
}

const fn default_witness_safety_margin_ms() -> u64 {
    DEFAULT_WITNESS_SAFETY_MARGIN_MS
}

const fn default_witness_takeover_grace_ms() -> u64 {
    DEFAULT_WITNESS_TAKEOVER_GRACE_MS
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

        let witness_toml = r#"
role = "read-replica"
generation = 1

[witness]
region_id = "eu-west-1"
lease_ttl_ms = 2000
renew_interval_ms = 200
safety_margin_ms = 400
takeover_grace_ms = 200
auto_promote = true

[witness.store]
adapter = "memory"
"#;
        let wcfg: DrConfig = toml::from_str(witness_toml).expect("parse witness dr config");
        wcfg.validate().expect("valid witness config");
        assert!(wcfg.witness.as_ref().expect("witness").auto_promote);

        let mut bad_margin = wcfg;
        bad_margin.witness.as_mut().unwrap().safety_margin_ms = 2000;
        assert!(bad_margin.validate().is_err());
    }
}
