//! Live per-partition backpressure signal tracking and admission evaluation (`I12`).

use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use strata_node::backpressure::{
    BackpressureConfig, BackpressureConfigError, BackpressureDecision, BackpressureEvaluator,
    BackpressureSignals,
};
use strata_node::doc::PartitionDocumentStore;
use strata_substrate::MonoTime;

/// Thread-safe server backpressure state combining live background lag gauges with
/// owner memtable, fold age, and replica lag readings.
pub(crate) struct BackpressureState {
    evaluator: Mutex<BackpressureEvaluator>,
    upload_lag_ms: AtomicU64,
    retained_journal_bytes: AtomicU64,
    memtable_bytes: AtomicU64,
}

impl Default for BackpressureState {
    fn default() -> Self {
        Self {
            evaluator: Mutex::new(
                BackpressureEvaluator::new(BackpressureConfig::default())
                    .expect("default backpressure config is valid"),
            ),
            upload_lag_ms: AtomicU64::new(0),
            retained_journal_bytes: AtomicU64::new(0),
            memtable_bytes: AtomicU64::new(0),
        }
    }
}

impl BackpressureState {
    pub(crate) fn set_config(
        &self,
        config: BackpressureConfig,
    ) -> Result<(), BackpressureConfigError> {
        let next = BackpressureEvaluator::new(config)?;
        let mut guard = self
            .evaluator
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *guard = next;
        Ok(())
    }

    pub(crate) fn record_upload_lag(&self, lag: Duration) {
        let ms = u64::try_from(lag.as_millis()).unwrap_or(u64::MAX);
        self.upload_lag_ms.store(ms, Ordering::Relaxed);
    }

    pub(crate) fn record_retained_journal_bytes(&self, bytes: u64) {
        self.retained_journal_bytes.store(bytes, Ordering::Relaxed);
    }

    pub(crate) fn record_memtable_bytes(&self, bytes: u64) {
        self.memtable_bytes.store(bytes, Ordering::Relaxed);
    }

    pub(crate) fn memtable_bytes(&self) -> u64 {
        self.memtable_bytes.load(Ordering::Relaxed)
    }

    pub(crate) fn snapshot_gauges(&self) -> (u64, u64) {
        (
            self.upload_lag_ms.load(Ordering::Relaxed),
            self.retained_journal_bytes.load(Ordering::Relaxed),
        )
    }

    pub(crate) fn evaluate_store(
        &self,
        store: &PartitionDocumentStore,
        now: MonoTime,
    ) -> BackpressureDecision {
        let memtable_bytes = store.memtable_bytes();
        self.memtable_bytes.store(memtable_bytes, Ordering::Relaxed);
        let signals = BackpressureSignals {
            upload_lag: Duration::from_millis(self.upload_lag_ms.load(Ordering::Relaxed)),
            fold_age: store.fold_age(now),
            replica_lag: store.owner().replica_lag(now),
            memtable_bytes,
            retained_journal_bytes: self.retained_journal_bytes.load(Ordering::Relaxed),
        };
        let guard = self
            .evaluator
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.evaluate(&signals)
    }
}
