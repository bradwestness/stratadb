//! Per-dispatcher state wrapper ([`ManagedDispatcher`]), RAII stream-worker lease guard
//! ([`WorkerLeaseGuard`]), and validated caller config ([`RequestedConsumeConfig`]).

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use strata_node::feed::{CompetingDispatcher, DispatchMode, DispatcherConfig};
use strata_substrate::LogPosition;
use tokio::sync::{Mutex, Notify};
use tonic::Status;

/// Maximum permitted `visibility_timeout_ms` (1 hour).
pub(crate) const MAX_VISIBILITY_TIMEOUT_MS: u32 = 3_600_000;

/// Maximum permitted `max_delivery_attempts` per record.
pub(crate) const MAX_DELIVERY_ATTEMPTS: u32 = 1_000;

/// Composite key identifying one competing-consumer dispatcher instance on this node.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct DispatcherKey {
    pub(crate) namespace: String,
    pub(crate) keyspace: String,
    pub(crate) consumer_group: String,
    pub(crate) partition_id: String,
}

/// Live server-managed wrapper around one [`CompetingDispatcher`].
pub(crate) struct ManagedDispatcher {
    pub(crate) dispatcher: Mutex<CompetingDispatcher>,
    pub(super) dlq_flush_lock: Mutex<()>,
    pub(crate) notify: Arc<Notify>,
    config: DispatcherConfig,
    pub(super) last_activity_ns: AtomicU64,
    last_known_tip: AtomicU64,
    last_known_epoch: AtomicU64,
    pub(super) active_workers: AtomicUsize,
    next_session_seq: AtomicU64,
}

impl ManagedDispatcher {
    pub(super) fn new(dispatcher: CompetingDispatcher, now_ns: u64) -> Self {
        let config = dispatcher.config().clone();
        Self {
            dispatcher: Mutex::new(dispatcher),
            dlq_flush_lock: Mutex::new(()),
            notify: Arc::new(Notify::new()),
            config,
            last_activity_ns: AtomicU64::new(now_ns),
            last_known_tip: AtomicU64::new(0),
            last_known_epoch: AtomicU64::new(0),
            active_workers: AtomicUsize::new(0),
            next_session_seq: AtomicU64::new(1),
        }
    }

    pub(crate) fn touch(&self, now_ns: u64) {
        self.last_activity_ns.store(now_ns, Ordering::Relaxed);
    }

    pub(crate) fn next_session_seq(&self) -> u64 {
        self.next_session_seq.fetch_add(1, Ordering::Relaxed)
    }

    pub(crate) fn record_tip(&self, epoch: u64, tip: LogPosition) {
        self.last_known_epoch.store(epoch, Ordering::Relaxed);
        self.last_known_tip.fetch_max(tip.0, Ordering::Relaxed);
    }

    pub(crate) fn last_known_tip(&self) -> LogPosition {
        LogPosition(self.last_known_tip.load(Ordering::Relaxed))
    }

    pub(crate) fn last_known_epoch(&self) -> u64 {
        self.last_known_epoch.load(Ordering::Relaxed)
    }

    pub(super) fn check_config_compat(
        &self,
        req_cfg: RequestedConsumeConfig,
    ) -> Result<(), Status> {
        if let Some(mode) = req_cfg.mode
            && mode != self.config.mode
        {
            return Err(Status::failed_precondition(format!(
                "consumer group already open in {:?} mode; conflicting {:?} requested",
                self.config.mode, mode
            )));
        }
        if req_cfg.visibility_timeout_ms != 0 {
            let requested = Duration::from_millis(u64::from(req_cfg.visibility_timeout_ms));
            if requested != self.config.visibility_timeout {
                return Err(Status::failed_precondition(format!(
                    "conflicting visibility_timeout_ms: active={}ms requested={}ms",
                    self.config.visibility_timeout.as_millis(),
                    req_cfg.visibility_timeout_ms
                )));
            }
        }
        if req_cfg.max_delivery_attempts != 0
            && req_cfg.max_delivery_attempts != self.config.max_delivery_attempts
        {
            return Err(Status::failed_precondition(format!(
                "conflicting max_delivery_attempts: active={} requested={}",
                self.config.max_delivery_attempts, req_cfg.max_delivery_attempts
            )));
        }
        Ok(())
    }
}

/// RAII guard keeping `active_workers > 0` from the moment a gRPC stream attaches inside
/// `DispatcherRegistry` until the stream exits, eliminating `evict_idle` split-brain races.
pub(crate) struct WorkerLeaseGuard {
    pub(super) managed: Arc<ManagedDispatcher>,
}

impl WorkerLeaseGuard {
    pub(crate) fn managed(&self) -> &Arc<ManagedDispatcher> {
        &self.managed
    }
}

impl Drop for WorkerLeaseGuard {
    fn drop(&mut self) {
        self.managed.active_workers.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Requested per-group configuration overrides supplied by a `Consume` caller.
#[derive(Clone, Copy, Debug)]
pub(crate) struct RequestedConsumeConfig {
    /// `None` means "unspecified (use default on create, accept existing on reuse)".
    pub(crate) mode: Option<DispatchMode>,
    pub(crate) visibility_timeout_ms: u32,
    pub(crate) max_delivery_attempts: u32,
}

impl RequestedConsumeConfig {
    pub(crate) fn validate(self) -> Result<(), Status> {
        if self.visibility_timeout_ms > MAX_VISIBILITY_TIMEOUT_MS {
            return Err(Status::invalid_argument(format!(
                "visibility_timeout_ms {} exceeds max {}",
                self.visibility_timeout_ms, MAX_VISIBILITY_TIMEOUT_MS
            )));
        }
        if self.max_delivery_attempts > MAX_DELIVERY_ATTEMPTS {
            return Err(Status::invalid_argument(format!(
                "max_delivery_attempts {} exceeds max {}",
                self.max_delivery_attempts, MAX_DELIVERY_ATTEMPTS
            )));
        }
        Ok(())
    }
}
