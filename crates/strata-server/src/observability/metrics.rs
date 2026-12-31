//! Lock-free server telemetry counters, gauges, and fixed-bucket latency histograms.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

/// Prometheus histogram upper bounds in seconds (14 finite buckets + `+Inf`).
pub const LATENCY_BUCKETS_SECS: [f64; 14] = [
    0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
];

/// Fixed-bucket upper bounds in nanoseconds matching [`LATENCY_BUCKETS_SECS`].
const LATENCY_BUCKETS_NANOS: [u64; 14] = [
    500_000,
    1_000_000,
    2_500_000,
    5_000_000,
    10_000_000,
    25_000_000,
    50_000_000,
    100_000_000,
    250_000_000,
    500_000_000,
    1_000_000_000,
    2_500_000_000,
    5_000_000_000,
    10_000_000_000,
];

/// Lock-free fixed-bucket Prometheus/OTLP latency histogram.
pub struct AtomicHistogram {
    buckets: [AtomicU64; 15],
    sum_nanos: AtomicU64,
    count: AtomicU64,
}

impl Default for AtomicHistogram {
    fn default() -> Self {
        Self {
            buckets: std::array::from_fn(|_| AtomicU64::new(0)),
            sum_nanos: AtomicU64::new(0),
            count: AtomicU64::new(0),
        }
    }
}

/// Point-in-time snapshot of an [`AtomicHistogram`].
#[derive(Clone, Debug, Default, PartialEq)]
pub struct HistogramSnapshot {
    /// Non-cumulative per-bucket counts (indices `0..14` = finite bounds, `14` = `+Inf` overflow).
    pub bucket_counts: [u64; 15],
    pub sum_secs: f64,
    pub count: u64,
}

impl AtomicHistogram {
    /// Records one latency observation without taking any lock.
    pub fn observe(&self, dur: Duration) {
        let nanos = u64::try_from(dur.as_nanos()).unwrap_or(u64::MAX);
        let idx = LATENCY_BUCKETS_NANOS
            .iter()
            .position(|&bound| nanos <= bound)
            .unwrap_or(LATENCY_BUCKETS_NANOS.len());
        self.buckets[idx].fetch_add(1, Ordering::Relaxed);
        self.sum_nanos.fetch_add(nanos, Ordering::Relaxed);
        self.count.fetch_add(1, Ordering::Relaxed);
    }

    /// Captures a lock-free snapshot of bucket counts, total count, and sum in seconds.
    #[must_use]
    #[allow(clippy::cast_precision_loss)]
    pub fn snapshot(&self) -> HistogramSnapshot {
        let mut bucket_counts = [0_u64; 15];
        for (slot, atomic) in bucket_counts.iter_mut().zip(&self.buckets) {
            *slot = atomic.load(Ordering::Relaxed);
        }
        let sum_nanos = self.sum_nanos.load(Ordering::Relaxed);
        let count = self.count.load(Ordering::Relaxed);
        HistogramSnapshot {
            bucket_counts,
            sum_secs: (sum_nanos as f64) / 1_000_000_000.0,
            count,
        }
    }
}

/// RPC method label for `strata_rpc_requests_total`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RpcMethod {
    Get = 0,
    GetMany = 1,
    Put = 2,
    Patch = 3,
    Delete = 4,
    Batch = 5,
    Scan = 6,
    Aggregate = 7,
    History = 8,
    Snapshot = 9,
    Subscribe = 10,
    Watch = 11,
    Admin = 12,
}

impl RpcMethod {
    pub const ALL: [Self; 13] = [
        Self::Get,
        Self::GetMany,
        Self::Put,
        Self::Patch,
        Self::Delete,
        Self::Batch,
        Self::Scan,
        Self::Aggregate,
        Self::History,
        Self::Snapshot,
        Self::Subscribe,
        Self::Watch,
        Self::Admin,
    ];

    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Get => "get",
            Self::GetMany => "get_many",
            Self::Put => "put",
            Self::Patch => "patch",
            Self::Delete => "delete",
            Self::Batch => "batch",
            Self::Scan => "scan",
            Self::Aggregate => "aggregate",
            Self::History => "history",
            Self::Snapshot => "snapshot",
            Self::Subscribe => "subscribe",
            Self::Watch => "watch",
            Self::Admin => "admin",
        }
    }
}

/// Denial reason label for `strata_auth_denied_total`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AuthDenyReason {
    Unauthenticated = 0,
    PermissionDenied = 1,
    UnknownKid = 2,
    PeerMtls = 3,
}

impl AuthDenyReason {
    pub const ALL: [Self; 4] = [
        Self::Unauthenticated,
        Self::PermissionDenied,
        Self::UnknownKid,
        Self::PeerMtls,
    ];

    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Unauthenticated => "unauthenticated",
            Self::PermissionDenied => "permission_denied",
            Self::UnknownKid => "unknown_kid",
            Self::PeerMtls => "peer_mtls",
        }
    }
}

/// Failover path label for `strata_failover_takeovers_total`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FailoverKind {
    Standard = 0,
    ProtectedArchive = 1,
    Stateless = 2,
}

impl FailoverKind {
    pub const ALL: [Self; 3] = [Self::Standard, Self::ProtectedArchive, Self::Stateless];

    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Standard => "standard",
            Self::ProtectedArchive => "protected_archive",
            Self::Stateless => "stateless",
        }
    }
}

/// Membership transition label for `strata_membership_transitions_total`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MembershipAction {
    ShrinkDegraded = 0,
    RegrowRf2 = 1,
    LearnerAdded = 2,
    LearnerRemoved = 3,
}

impl MembershipAction {
    pub const ALL: [Self; 4] = [
        Self::ShrinkDegraded,
        Self::RegrowRf2,
        Self::LearnerAdded,
        Self::LearnerRemoved,
    ];

    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ShrinkDegraded => "shrink_degraded",
            Self::RegrowRf2 => "regrow_rf2",
            Self::LearnerAdded => "learner_added",
            Self::LearnerRemoved => "learner_removed",
        }
    }
}

/// Object-store operation label for `strata_object_store_ops_total`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ObjectStoreOp {
    Get = 0,
    Head = 1,
    Put = 2,
    Delete = 3,
    List = 4,
}

impl ObjectStoreOp {
    pub const ALL: [Self; 5] = [Self::Get, Self::Head, Self::Put, Self::Delete, Self::List];

    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Get => "get",
            Self::Head => "head",
            Self::Put => "put",
            Self::Delete => "delete",
            Self::List => "list",
        }
    }
}

/// Lock-free point-in-time snapshot of one hosted partition's runtime gauges.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PartitionMetricsSnapshot {
    pub partition_id: String,
    pub degraded: bool,
    pub epoch: u64,
    pub replicas: u64,
    pub memtable_bytes: u64,
    pub fold_lag_entries: u64,
    pub clock_skew_clamps: u64,
}

/// Lock-free server-wide metrics registry mounted on [`crate::grpc::ServerContext`].
pub struct ServerMetrics {
    pub write_duration: AtomicHistogram,
    pub read_duration: AtomicHistogram,
    pub object_store_duration: AtomicHistogram,
    rpc_ok: [AtomicU64; 13],
    rpc_err: [AtomicU64; 13],
    auth_denied: [AtomicU64; 4],
    failover_takeovers: [AtomicU64; 3],
    membership_transitions: [AtomicU64; 4],
    object_store_ok: [AtomicU64; 5],
    object_store_err: [AtomicU64; 5],
    in_flight_rpcs: AtomicU64,
    backpressure_throttled: AtomicU64,
    backpressure_rejected: AtomicU64,
    routing_moved: AtomicU64,
    no_quorum: AtomicU64,
    dr_mirror_pending: AtomicU64,
    primary_fold_lag_entries: AtomicU64,
    primary_clock_skew_clamps: AtomicU64,
    primary_degraded: AtomicU64,
    primary_epoch: AtomicU64,
    primary_replicas: AtomicU64,
    pub host_stats: super::host_stats::HostStatsCollector,
    pub dr: super::dr_metrics::DrMetrics,
    pub partition_writes: super::partition_load::PartitionWriteTracker,
}

impl Default for ServerMetrics {
    fn default() -> Self {
        Self {
            write_duration: AtomicHistogram::default(),
            read_duration: AtomicHistogram::default(),
            object_store_duration: AtomicHistogram::default(),
            rpc_ok: std::array::from_fn(|_| AtomicU64::new(0)),
            rpc_err: std::array::from_fn(|_| AtomicU64::new(0)),
            auth_denied: std::array::from_fn(|_| AtomicU64::new(0)),
            failover_takeovers: std::array::from_fn(|_| AtomicU64::new(0)),
            membership_transitions: std::array::from_fn(|_| AtomicU64::new(0)),
            object_store_ok: std::array::from_fn(|_| AtomicU64::new(0)),
            object_store_err: std::array::from_fn(|_| AtomicU64::new(0)),
            in_flight_rpcs: AtomicU64::new(0),
            backpressure_throttled: AtomicU64::new(0),
            backpressure_rejected: AtomicU64::new(0),
            routing_moved: AtomicU64::new(0),
            no_quorum: AtomicU64::new(0),
            dr_mirror_pending: AtomicU64::new(0),
            primary_fold_lag_entries: AtomicU64::new(0),
            primary_clock_skew_clamps: AtomicU64::new(0),
            primary_degraded: AtomicU64::new(0),
            primary_epoch: AtomicU64::new(0),
            primary_replicas: AtomicU64::new(0),
            host_stats: super::host_stats::HostStatsCollector::new(),
            dr: super::dr_metrics::DrMetrics::default(),
            partition_writes: super::partition_load::PartitionWriteTracker::default(),
        }
    }
}

impl ServerMetrics {
    /// Increments the in-flight RPC gauge.
    pub fn inc_in_flight_rpcs(&self) {
        self.in_flight_rpcs.fetch_add(1, Ordering::Relaxed);
    }

    /// Decrements the in-flight RPC gauge.
    pub fn dec_in_flight_rpcs(&self) {
        let mut cur = self.in_flight_rpcs.load(Ordering::Relaxed);
        while cur > 0 {
            match self.in_flight_rpcs.compare_exchange_weak(
                cur,
                cur - 1,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(next) => cur = next,
            }
        }
    }

    #[must_use]
    pub fn in_flight_rpcs(&self) -> u64 {
        self.in_flight_rpcs.load(Ordering::Relaxed)
    }

    /// Records an RPC completion (`ok` vs `error`).
    pub fn record_rpc(&self, method: RpcMethod, ok: bool) {
        let idx = method as usize;
        if ok {
            self.rpc_ok[idx].fetch_add(1, Ordering::Relaxed);
        } else {
            self.rpc_err[idx].fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Records a write RPC latency and completion counter.
    pub fn record_write(&self, method: RpcMethod, dur: Duration, ok: bool) {
        self.write_duration.observe(dur);
        self.record_rpc(method, ok);
    }

    /// Records a read RPC latency and completion counter.
    pub fn record_read(&self, method: RpcMethod, dur: Duration, ok: bool) {
        self.read_duration.observe(dur);
        self.record_rpc(method, ok);
    }

    #[must_use]
    pub fn rpc_count(&self, method: RpcMethod, ok: bool) -> u64 {
        let idx = method as usize;
        if ok {
            self.rpc_ok[idx].load(Ordering::Relaxed)
        } else {
            self.rpc_err[idx].load(Ordering::Relaxed)
        }
    }

    pub fn record_auth_denied(&self, reason: AuthDenyReason) {
        self.auth_denied[reason as usize].fetch_add(1, Ordering::Relaxed);
    }

    #[must_use]
    pub fn auth_denied_count(&self, reason: AuthDenyReason) -> u64 {
        self.auth_denied[reason as usize].load(Ordering::Relaxed)
    }

    pub fn record_failover(&self, kind: FailoverKind) {
        self.failover_takeovers[kind as usize].fetch_add(1, Ordering::Relaxed);
    }

    #[must_use]
    pub fn failover_count(&self, kind: FailoverKind) -> u64 {
        self.failover_takeovers[kind as usize].load(Ordering::Relaxed)
    }

    pub fn record_membership(&self, action: MembershipAction) {
        self.membership_transitions[action as usize].fetch_add(1, Ordering::Relaxed);
    }

    #[must_use]
    pub fn membership_count(&self, action: MembershipAction) -> u64 {
        self.membership_transitions[action as usize].load(Ordering::Relaxed)
    }

    pub fn record_object_store_op(&self, op: ObjectStoreOp, dur: Duration, ok: bool) {
        self.object_store_duration.observe(dur);
        let idx = op as usize;
        if ok {
            self.object_store_ok[idx].fetch_add(1, Ordering::Relaxed);
        } else {
            self.object_store_err[idx].fetch_add(1, Ordering::Relaxed);
        }
    }

    #[must_use]
    pub fn object_store_count(&self, op: ObjectStoreOp, ok: bool) -> u64 {
        let idx = op as usize;
        if ok {
            self.object_store_ok[idx].load(Ordering::Relaxed)
        } else {
            self.object_store_err[idx].load(Ordering::Relaxed)
        }
    }

    pub fn record_backpressure_throttled(&self) {
        self.backpressure_throttled.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_backpressure_rejected(&self) {
        self.backpressure_rejected.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_routing_moved(&self) {
        self.routing_moved.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_no_quorum(&self) {
        self.no_quorum.fetch_add(1, Ordering::Relaxed);
    }

    pub fn set_dr_mirror_pending(&self, pending: usize) {
        self.dr_mirror_pending.store(
            u64::try_from(pending).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
    }

    pub fn update_primary_partition(
        &self,
        degraded: bool,
        epoch: u64,
        replicas: u64,
        fold_lag_entries: u64,
    ) {
        let next = u64::from(degraded);
        let prev = self.primary_degraded.swap(next, Ordering::Relaxed);
        if prev == 0 && next == 1 && epoch > 1 {
            self.record_membership(MembershipAction::ShrinkDegraded);
        }
        self.primary_epoch.store(epoch, Ordering::Relaxed);
        self.primary_replicas.store(replicas, Ordering::Relaxed);
        self.primary_fold_lag_entries
            .store(fold_lag_entries, Ordering::Relaxed);
    }

    pub fn set_primary_clock_skew_clamps(&self, clamps: u64) {
        self.primary_clock_skew_clamps
            .store(clamps, Ordering::Relaxed);
    }
    #[must_use]
    pub fn primary_clock_skew_clamps(&self) -> u64 {
        self.primary_clock_skew_clamps.load(Ordering::Relaxed)
    }
    #[must_use]
    pub fn backpressure_throttled(&self) -> u64 {
        self.backpressure_throttled.load(Ordering::Relaxed)
    }
    #[must_use]
    pub fn backpressure_rejected(&self) -> u64 {
        self.backpressure_rejected.load(Ordering::Relaxed)
    }
    #[must_use]
    pub fn routing_moved(&self) -> u64 {
        self.routing_moved.load(Ordering::Relaxed)
    }
    #[must_use]
    pub fn no_quorum(&self) -> u64 {
        self.no_quorum.load(Ordering::Relaxed)
    }
    #[must_use]
    pub fn dr_mirror_pending(&self) -> u64 {
        self.dr_mirror_pending.load(Ordering::Relaxed)
    }
    #[must_use]
    pub fn primary_partition_cached(&self) -> (bool, u64, u64, u64) {
        (
            self.primary_degraded.load(Ordering::Relaxed) != 0,
            self.primary_epoch.load(Ordering::Relaxed),
            self.primary_replicas.load(Ordering::Relaxed),
            self.primary_fold_lag_entries.load(Ordering::Relaxed),
        )
    }
}
