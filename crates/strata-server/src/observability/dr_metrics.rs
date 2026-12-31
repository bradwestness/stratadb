//! Lock-free DR mirroring and cross-region read-replica telemetry gauges and counters.

use std::fmt::Write as _;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use serde_json::{Value, json};

use crate::config::DrRole;

use super::otlp_payload::kv_str;

/// Point-in-time snapshot of DR role, mirror flush counts, standby replica lag, and witness lease.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DrMetricsSnapshot {
    pub role: u64,
    pub frozen: bool,
    pub replica_lag_us: u64,
    pub replica_applied_position: u64,
    pub replica_applied_epoch: u64,
    pub mirror_event_flushes: u64,
    pub mirror_reconcile_flushes: u64,
    pub witness_configured: bool,
    pub witness_lease_held: bool,
    pub witness_lease_remaining_us: u64,
    pub witness_auto_promotions: u64,
}

/// Lock-free DR metrics state mounted inside [`super::metrics::ServerMetrics`].
#[derive(Default)]
pub struct DrMetrics {
    role: AtomicU64,
    frozen: AtomicBool,
    witness_fenced: AtomicBool,
    replica_lag_us: AtomicU64,
    replica_applied_position: AtomicU64,
    replica_applied_epoch: AtomicU64,
    mirror_event_flushes: AtomicU64,
    mirror_reconcile_flushes: AtomicU64,
    witness_configured: AtomicBool,
    witness_lease_held: AtomicBool,
    witness_lease_remaining_us: AtomicU64,
    witness_auto_promotions: AtomicU64,
}

impl DrMetrics {
    /// Sets the node's DR role gauge (`0 = active`, `1 = read_replica`).
    pub fn set_role(&self, role: DrRole) {
        self.role.store(role.as_gauge_value(), Ordering::Relaxed);
    }

    /// Marks this region frozen via durable `dr/state.json` (fencing local writes with `REGION_FROZEN`).
    pub fn set_frozen(&self, frozen: bool) {
        self.frozen.store(frozen, Ordering::Release);
    }

    /// Marks this region fenced due to missing/expired/superseded 3rd-region witness lease.
    pub fn set_witness_fenced(&self, fenced: bool) {
        self.witness_fenced.store(fenced, Ordering::Release);
    }

    /// Returns `true` when this region is frozen by operator state OR witness lease fencing.
    #[must_use]
    pub fn is_frozen(&self) -> bool {
        self.frozen.load(Ordering::Acquire) || self.witness_fenced.load(Ordering::Acquire)
    }

    /// Records 3rd-region witness lease presence, ownership, and remaining safe duration.
    pub fn record_witness_status(&self, held: bool, remaining_us: u64) {
        self.witness_configured.store(true, Ordering::Relaxed);
        self.witness_lease_held.store(held, Ordering::Release);
        self.witness_lease_remaining_us
            .store(remaining_us, Ordering::Relaxed);
    }

    /// Increments the counter of automated standby promotions triggered by an expired witness lease.
    pub fn record_witness_auto_promotion(&self) {
        self.witness_auto_promotions.fetch_add(1, Ordering::Relaxed);
    }

    /// Updates cross-region read-replica replication progress and lag gauges.
    pub fn record_replica_sync(&self, lag_us: u64, applied_position: u64, applied_epoch: u64) {
        self.replica_lag_us.store(lag_us, Ordering::Relaxed);
        self.replica_applied_position
            .store(applied_position, Ordering::Relaxed);
        self.replica_applied_epoch
            .store(applied_epoch, Ordering::Relaxed);
    }

    /// Increments the counter of event-driven DR mirror flushes (zero bucket `LIST`).
    pub fn record_mirror_event_flush(&self) {
        self.mirror_event_flushes.fetch_add(1, Ordering::Relaxed);
    }

    /// Increments the counter of full-bucket `LIST` DR mirror reconciliation passes.
    pub fn record_mirror_reconcile_flush(&self) {
        self.mirror_reconcile_flushes
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Captures a lock-free snapshot of all DR gauges and counters.
    #[must_use]
    pub fn snapshot(&self) -> DrMetricsSnapshot {
        DrMetricsSnapshot {
            role: self.role.load(Ordering::Relaxed),
            frozen: self.is_frozen(),
            replica_lag_us: self.replica_lag_us.load(Ordering::Relaxed),
            replica_applied_position: self.replica_applied_position.load(Ordering::Relaxed),
            replica_applied_epoch: self.replica_applied_epoch.load(Ordering::Relaxed),
            mirror_event_flushes: self.mirror_event_flushes.load(Ordering::Relaxed),
            mirror_reconcile_flushes: self.mirror_reconcile_flushes.load(Ordering::Relaxed),
            witness_configured: self.witness_configured.load(Ordering::Relaxed),
            witness_lease_held: self.witness_lease_held.load(Ordering::Acquire),
            witness_lease_remaining_us: self.witness_lease_remaining_us.load(Ordering::Relaxed),
            witness_auto_promotions: self.witness_auto_promotions.load(Ordering::Relaxed),
        }
    }
}

/// Appends DR role, mirror flush, and read-replica lag metrics in Prometheus text format.
#[allow(clippy::cast_precision_loss)]
pub(super) fn render_dr_metrics(out: &mut String, node_id: &str, snap: &DrMetricsSnapshot) {
    let lag_secs = (snap.replica_lag_us as f64) / 1_000_000.0;
    let _ = writeln!(
        out,
        "# HELP strata_dr_role Node disaster-recovery role (0=active, 1=read_replica).\n\
         # TYPE strata_dr_role gauge\n\
         strata_dr_role{{node_id=\"{node_id}\"}} {}",
        snap.role
    );
    let _ = writeln!(
        out,
        "# HELP strata_dr_frozen Whether this region is frozen against writes (1=frozen, 0=active).\n\
         # TYPE strata_dr_frozen gauge\n\
         strata_dr_frozen{{node_id=\"{node_id}\"}} {}",
        u8::from(snap.frozen)
    );
    let _ = writeln!(
        out,
        "# HELP strata_replica_lag_seconds Cross-region read-replica HLC replication lag in seconds.\n\
         # TYPE strata_replica_lag_seconds gauge\n\
         strata_replica_lag_seconds{{node_id=\"{node_id}\"}} {lag_secs:.6}"
    );
    let _ = writeln!(
        out,
        "# HELP strata_replica_applied_position Highest log position applied on a cross-region read replica.\n\
         # TYPE strata_replica_applied_position gauge\n\
         strata_replica_applied_position{{node_id=\"{node_id}\"}} {}",
        snap.replica_applied_position
    );
    let _ = writeln!(
        out,
        "# HELP strata_replica_applied_epoch Highest epoch observed on a cross-region read replica.\n\
         # TYPE strata_replica_applied_epoch gauge\n\
         strata_replica_applied_epoch{{node_id=\"{node_id}\"}} {}",
        snap.replica_applied_epoch
    );
    let _ = writeln!(
        out,
        "# HELP strata_dr_mirror_flushes_total Total DR secondary mirror flushes by trigger.\n\
         # TYPE strata_dr_mirror_flushes_total counter\n\
         strata_dr_mirror_flushes_total{{node_id=\"{node_id}\",trigger=\"event\"}} {}\n\
         strata_dr_mirror_flushes_total{{node_id=\"{node_id}\",trigger=\"reconcile\"}} {}",
        snap.mirror_event_flushes, snap.mirror_reconcile_flushes
    );
    let witness_rem_secs = (snap.witness_lease_remaining_us as f64) / 1_000_000.0;
    let _ = writeln!(
        out,
        "# HELP strata_dr_witness_configured Whether a 3rd-region DR witness lease store is configured.\n\
         # TYPE strata_dr_witness_configured gauge\n\
         strata_dr_witness_configured{{node_id=\"{node_id}\"}} {}",
        u8::from(snap.witness_configured)
    );
    let _ = writeln!(
        out,
        "# HELP strata_dr_witness_lease_held Whether this node currently holds a valid 3rd-region witness lease.\n\
         # TYPE strata_dr_witness_lease_held gauge\n\
         strata_dr_witness_lease_held{{node_id=\"{node_id}\"}} {}",
        u8::from(snap.witness_lease_held)
    );
    let _ = writeln!(
        out,
        "# HELP strata_dr_witness_lease_remaining_seconds Remaining safe write seconds on the 3rd-region witness lease.\n\
         # TYPE strata_dr_witness_lease_remaining_seconds gauge\n\
         strata_dr_witness_lease_remaining_seconds{{node_id=\"{node_id}\"}} {witness_rem_secs:.6}"
    );
    let _ = writeln!(
        out,
        "# HELP strata_dr_witness_auto_promotions_total Automated standby promotions triggered by witness lease expiry.\n\
         # TYPE strata_dr_witness_auto_promotions_total counter\n\
         strata_dr_witness_auto_promotions_total{{node_id=\"{node_id}\"}} {}",
        snap.witness_auto_promotions
    );
}

/// Appends DR role and cross-region read-replica metrics to an OTLP JSON metric list.
#[allow(clippy::cast_precision_loss)]
pub(super) fn append_dr_otlp_metrics(
    metrics: &mut Vec<Value>,
    node_id: &str,
    snap: &DrMetricsSnapshot,
    start_ns: u64,
    now_ns: u64,
) {
    let lag_secs = (snap.replica_lag_us as f64) / 1_000_000.0;
    let node_attr = [kv_str("node_id", node_id)];
    metrics.push(json!({
        "name": "strata_dr_role",
        "description": "Node disaster-recovery role (0=active, 1=read_replica)",
        "gauge": { "dataPoints": [{
            "timeUnixNano": now_ns.to_string(),
            "asInt": i64::try_from(snap.role).unwrap_or(i64::MAX).to_string(),
            "attributes": node_attr,
        }] },
    }));
    metrics.push(json!({
        "name": "strata_dr_frozen",
        "description": "Whether this region is frozen against writes (1=frozen, 0=active)",
        "gauge": { "dataPoints": [{
            "timeUnixNano": now_ns.to_string(),
            "asInt": u8::from(snap.frozen).to_string(),
            "attributes": [kv_str("node_id", node_id)],
        }] },
    }));
    metrics.push(json!({
        "name": "strata_dr_witness_lease_held",
        "description": "Whether this node currently holds a valid 3rd-region witness lease",
        "gauge": { "dataPoints": [{
            "timeUnixNano": now_ns.to_string(),
            "asInt": u8::from(snap.witness_lease_held).to_string(),
            "attributes": [kv_str("node_id", node_id)],
        }] },
    }));
    metrics.push(json!({
        "name": "strata_replica_lag_seconds",
        "description": "Cross-region read-replica HLC replication lag in seconds",
        "gauge": { "dataPoints": [{
            "timeUnixNano": now_ns.to_string(),
            "asDouble": lag_secs,
            "attributes": [kv_str("node_id", node_id)],
        }] },
    }));
    metrics.push(json!({
        "name": "strata_replica_applied_position",
        "description": "Highest log position applied on a cross-region read replica",
        "gauge": { "dataPoints": [{
            "timeUnixNano": now_ns.to_string(),
            "asInt": i64::try_from(snap.replica_applied_position).unwrap_or(i64::MAX).to_string(),
            "attributes": [kv_str("node_id", node_id)],
        }] },
    }));
    metrics.push(json!({
        "name": "strata_dr_mirror_flushes_total",
        "description": "Total DR secondary mirror flushes by trigger",
        "sum": {
            "aggregationTemporality": 2,
            "isMonotonic": true,
            "dataPoints": [
                {
                    "startTimeUnixNano": start_ns.to_string(),
                    "timeUnixNano": now_ns.to_string(),
                    "asInt": snap.mirror_event_flushes.to_string(),
                    "attributes": [kv_str("node_id", node_id), kv_str("trigger", "event")],
                },
                {
                    "startTimeUnixNano": start_ns.to_string(),
                    "timeUnixNano": now_ns.to_string(),
                    "asInt": snap.mirror_reconcile_flushes.to_string(),
                    "attributes": [kv_str("node_id", node_id), kv_str("trigger", "reconcile")],
                },
            ],
        },
    }));
}
