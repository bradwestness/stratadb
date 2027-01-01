//! Live per-partition backpressure signal tracking and admission evaluation (`I12`).

use std::collections::BTreeMap;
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
    partition_upload_lags: Mutex<BTreeMap<String, u64>>,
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
            partition_upload_lags: Mutex::new(BTreeMap::new()),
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

    /// Records the upload lag for `partition_id` and updates the aggregate node max cleanly
    /// (clearing when all partitions catch up or on partition eviction, `H3`).
    pub(crate) fn record_partition_upload_lag(&self, partition_id: &str, lag: Duration) {
        let ms = u64::try_from(lag.as_millis()).unwrap_or(u64::MAX);
        let mut map = self
            .partition_upload_lags
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if ms == 0 {
            map.remove(partition_id);
        } else {
            map.insert(partition_id.to_owned(), ms);
        }
        let max_ms = map.values().copied().max().unwrap_or(0);
        self.upload_lag_ms.store(max_ms, Ordering::Relaxed);
    }

    /// Removes any tracked upload lag for an unmounted or stepped-down partition.
    pub(crate) fn evict_partition_upload_lag(&self, partition_id: &str) {
        let mut map = self
            .partition_upload_lags
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if map.remove(partition_id).is_some() {
            let max_ms = map.values().copied().max().unwrap_or(0);
            self.upload_lag_ms.store(max_ms, Ordering::Relaxed);
        }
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

    /// Returns the currently tracked upload lag in milliseconds for `partition_id` (`0` if idle).
    #[must_use]
    pub(crate) fn partition_upload_lag_ms(&self, partition_id: &str) -> u64 {
        self.partition_upload_lags
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(partition_id)
            .copied()
            .unwrap_or(0)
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn h3_per_partition_upload_lag_tracks_max_and_clears_on_catchup_or_evict() {
        let bp = BackpressureState::default();
        bp.record_partition_upload_lag("p0", Duration::from_secs(3));
        bp.record_partition_upload_lag("p1", Duration::from_secs(8));
        assert_eq!(bp.snapshot_gauges().0, 8_000);

        // Clearing p1 drops aggregate max back to p0's lag.
        bp.record_partition_upload_lag("p1", Duration::ZERO);
        assert_eq!(bp.snapshot_gauges().0, 3_000);

        // Evicting p0 clears aggregate lag cleanly to 0 (no latching).
        bp.evict_partition_upload_lag("p0");
        assert_eq!(bp.snapshot_gauges().0, 0);
    }
}
