//! Deterministic brokerless competing-consumer dispatcher (`Consume` mode).
//!
//! Tails a single partition's commit log/archive once into a bounded in-memory window and
//! dispatches records concurrently across an arbitrary number of worker pods (`N >> partitions`)
//! with zero rebalance storms and zero external broker:
//! - [`DispatchMode::KeySticky`]: strict FIFO ordering per `group_depth` prefix (or per key),
//!   parallel across distinct keys/groups.
//! - [`DispatchMode::Unordered`]: maximum parallelism across all records (at-least-once).

pub mod bitmap;
mod leases;
pub mod state;
pub mod types;

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;

use strata_substrate::{Env, LogPosition, MonoTime, ObjectStore, VersionToken};

use crate::coord::PartitionHead;
use crate::repl::ReplicaState;

use super::reader::{FeedReadRequest, read_feed_batch};
use super::{FeedChange, FeedError, FeedItem, LineageEvent};

pub use bitmap::{AckTracker, MAX_ACK_BITMAP_BITS};
use leases::LeaseTable;
pub use state::{
    ConsumerWindowState, DeliveryCountEntry, DispatchMode, RecordId, load_consumer_window_state,
    save_consumer_window_state,
};
pub use types::{
    AckOutcome, DEFAULT_DISPATCH_WINDOW_SIZE, DEFAULT_VISIBILITY_TIMEOUT, DispatchMetricsSnapshot,
    DispatcherConfig, LeasedRecord, MAX_DISPATCH_WINDOW_SIZE, NackOutcome, PendingDeadLetter,
};

struct DispatcherScope {
    generation: NonZeroU64,
    namespace: String,
    keyspace: String,
    consumer_group: String,
    partition_id: String,
}

/// Deterministic competing-consumer dispatcher for one `(partition_id, consumer_group)`.
pub struct CompetingDispatcher {
    scope: DispatcherScope,
    config: DispatcherConfig,
    ack_tracker: AckTracker,
    delivery_counts: BTreeMap<RecordId, u32>,
    leases: LeaseTable,
    loaded_through: LogPosition,
    dlq_total: u64,
    lineage: Option<LineageEvent>,
    persisted_token: Option<VersionToken>,
    dirty: bool,
}

impl CompetingDispatcher {
    /// Opens or initializes a dispatcher by loading any persisted [`ConsumerWindowState`] from
    /// object storage so failover and KEDA scale-from-zero resume seamlessly.
    #[allow(clippy::too_many_arguments)]
    pub async fn open<S: ObjectStore>(
        store: &S,
        generation: NonZeroU64,
        namespace: impl Into<String>,
        keyspace: impl Into<String>,
        consumer_group: impl Into<String>,
        partition_id: impl Into<String>,
        config: DispatcherConfig,
    ) -> Result<Self, FeedError> {
        let scope = DispatcherScope {
            generation,
            namespace: namespace.into(),
            keyspace: keyspace.into(),
            consumer_group: consumer_group.into(),
            partition_id: partition_id.into(),
        };
        let config = config.normalized();
        let loaded = load_consumer_window_state(
            store,
            scope.generation,
            &scope.namespace,
            &scope.keyspace,
            &scope.consumer_group,
            &scope.partition_id,
        )
        .await?;
        let (state, token) = match loaded {
            Some((st, tok)) => (st, Some(tok)),
            None => (
                ConsumerWindowState {
                    partition_id: scope.partition_id.clone(),
                    ..ConsumerWindowState::default()
                },
                None,
            ),
        };
        Self::from_loaded_state(scope, config, &state, token)
    }

    fn from_loaded_state(
        scope: DispatcherScope,
        config: DispatcherConfig,
        state: &ConsumerWindowState,
        persisted_token: Option<VersionToken>,
    ) -> Result<Self, FeedError> {
        let ack_tracker = AckTracker::from_state(state)?;
        let delivery_counts = state.unacked_delivery_counts(&ack_tracker);
        let lineage = state.to_lineage(&scope.partition_id);
        let loaded_through = LogPosition(ack_tracker.acked_floor());
        let leases = LeaseTable::new(
            config.mode,
            config.group_depth,
            config.visibility_timeout,
            config.max_delivery_attempts,
        );
        Ok(Self {
            scope,
            config,
            ack_tracker,
            delivery_counts,
            leases,
            loaded_through,
            dlq_total: state.dlq_total,
            lineage,
            persisted_token,
            dirty: false,
        })
    }

    /// Reads committed entries from the partition's archive + live log into the bounded window.
    /// Continues through `seal_position` even if a seal marker was restored before draining.
    pub async fn ingest_from_log<E: Env>(
        &mut self,
        env: &E,
        head: Option<&PartitionHead>,
        replica: Option<&ReplicaState>,
    ) -> Result<usize, FeedError> {
        if self
            .lineage
            .as_ref()
            .is_some_and(|ev| self.loaded_through >= ev.seal_position)
        {
            return Ok(0);
        }
        let capacity = self.config.window_size.saturating_sub(self.leases.len());
        if capacity == 0 {
            return Ok(0);
        }
        let Some(next_pos) = self.loaded_through.0.checked_add(1) else {
            return Ok(0);
        };
        if !self.ack_tracker.within_bitmap_span(next_pos) {
            return Ok(0);
        }
        let req = FeedReadRequest {
            partition_id: &self.scope.partition_id,
            after_position: self.loaded_through,
            max_entries: capacity,
            feed_images: self.config.feed_images,
        };
        let batch = read_feed_batch(env, head, replica, &req).await?;
        let mut changes = Vec::new();
        let mut lineage = None;
        for item in batch.items {
            match item {
                FeedItem::Change(ch) => changes.push(ch),
                FeedItem::Lineage(ev) => lineage = Some(ev),
                FeedItem::Heartbeat(_) => {}
            }
        }
        self.ingest_changes(changes, batch.last_position, lineage)
    }

    /// Ingests an ordered sequence of committed [`FeedChange`] records up through `last_position`
    /// (shared by both `Full` log/archive readers and stateless `OblogOwner` frames).
    pub fn ingest_changes(
        &mut self,
        changes: Vec<FeedChange>,
        last_position: LogPosition,
        lineage: Option<LineageEvent>,
    ) -> Result<usize, FeedError> {
        let mut by_pos: BTreeMap<u64, Vec<FeedChange>> = BTreeMap::new();
        for ch in changes {
            if ch.cursor.position > self.loaded_through {
                by_pos.entry(ch.cursor.position.0).or_default().push(ch);
            }
        }
        let Some(mut pos) = self.loaded_through.0.checked_add(1) else {
            return Ok(0);
        };
        let mut added = 0usize;
        while pos <= last_position.0 {
            if let Some(gap_end) = self.try_fast_forward_gap(pos, last_position.0, &by_pos) {
                let Some(next) = gap_end.checked_add(1) else {
                    break;
                };
                pos = next;
                continue;
            }
            if !self.ack_tracker.within_bitmap_span(pos) {
                break;
            }
            let pos_changes = by_pos.remove(&pos).unwrap_or_default();
            added += self.ingest_single_position(pos, pos_changes)?;
            let Some(next) = pos.checked_add(1) else {
                break;
            };
            pos = next;
        }
        if let Some(ev) = lineage {
            let seal_pos = ev.seal_position.0;
            if self.ack_tracker.within_bitmap_span(seal_pos) {
                let _ = self
                    .ack_tracker
                    .register_position(seal_pos, BTreeSet::new());
            }
            self.loaded_through = self
                .loaded_through
                .max(LogPosition(self.ack_tracker.acked_floor()));
            self.lineage = Some(ev);
            self.dirty = true;
        }
        Ok(added)
    }

    fn try_fast_forward_gap(
        &mut self,
        pos: u64,
        last_pos: u64,
        by_pos: &BTreeMap<u64, Vec<FeedChange>>,
    ) -> Option<u64> {
        let next_data = by_pos.keys().next().copied();
        if next_data.is_some_and(|d| d <= pos) {
            return None;
        }
        let gap_end = next_data.map_or(last_pos, |d| d - 1).min(last_pos);
        if !self.ack_tracker.fast_forward_control_through(gap_end) {
            return None;
        }
        self.loaded_through = self.loaded_through.max(LogPosition(gap_end));
        self.dirty = true;
        Some(gap_end)
    }

    fn ingest_single_position(
        &mut self,
        pos: u64,
        pos_changes: Vec<FeedChange>,
    ) -> Result<usize, FeedError> {
        let op_indices: BTreeSet<u32> = pos_changes.iter().map(|c| c.op_index).collect();
        let floor_before = self.ack_tracker.acked_floor();
        self.ack_tracker.register_position(pos, op_indices)?;
        if self.ack_tracker.acked_floor() > floor_before {
            self.dirty = true;
        }
        let mut added = 0usize;
        for ch in pos_changes {
            let id = RecordId {
                position: ch.cursor.position.0,
                op_index: ch.op_index,
            };
            if !self.ack_tracker.is_acked(id) {
                let prior = self.delivery_counts.get(&id).copied().unwrap_or(0);
                added += usize::from(self.leases.insert(id, ch, prior));
            }
        }
        self.loaded_through = self
            .loaded_through
            .max(LogPosition(pos))
            .max(LogPosition(self.ack_tracker.acked_floor()));
        Ok(added)
    }

    /// Reclaims in-flight leases whose visibility timeout expired at `now`.
    pub fn reclaim_expired(&mut self, now: MonoTime) -> usize {
        self.leases.reclaim_expired(now, &self.delivery_counts)
    }

    /// Pulls up to `max_records` eligible records for `worker_id` at monotonic time `now`.
    pub fn pull(
        &mut self,
        worker_id: &str,
        max_records: usize,
        now: MonoTime,
    ) -> Vec<LeasedRecord> {
        let pulled = self
            .leases
            .pull(worker_id, max_records, now, &mut self.delivery_counts);
        if !pulled.is_empty() {
            self.dirty = true;
        }
        pulled
    }

    /// Acknowledges active deliveries owned by `worker_id`, advancing `acked_floor`.
    pub fn ack(&mut self, worker_id: &str, delivery_ids: &[u64]) -> Result<AckOutcome, FeedError> {
        let mut acked_count = 0usize;
        for &delivery_id in delivery_ids {
            let Some(id) = self.leases.take_owned_delivery(worker_id, delivery_id) else {
                continue;
            };
            self.complete_record(id)?;
            acked_count += 1;
        }
        Ok(AckOutcome {
            acked_count,
            acked_floor: self.ack_tracker.acked_floor(),
        })
    }

    /// Negatively acknowledges an active delivery; moves to pending DLQ on terminal or max attempts.
    pub fn nack(
        &mut self,
        worker_id: &str,
        delivery_id: u64,
        reason: &str,
        terminal: bool,
    ) -> NackOutcome {
        self.leases.nack(
            worker_id,
            delivery_id,
            reason,
            terminal,
            &self.delivery_counts,
        )
    }

    /// Extends the visibility timeout of active deliveries owned by `worker_id`.
    pub fn extend_lease(&mut self, worker_id: &str, delivery_ids: &[u64], now: MonoTime) -> usize {
        self.leases.extend_lease(worker_id, delivery_ids, now)
    }

    /// Returns the active dispatcher configuration.
    #[must_use]
    pub const fn config(&self) -> &DispatcherConfig {
        &self.config
    }
    /// Returns the remaining in-memory window slots available for log ingestion.
    #[must_use]
    pub fn remaining_window_capacity(&self) -> usize {
        self.config.window_size.saturating_sub(self.leases.len())
    }
    /// Releases specific in-flight deliveries owned by `worker_id` (e.g. rollback on persist error).
    pub fn release_deliveries(
        &mut self,
        worker_id: &str,
        delivery_ids: &[u64],
        count_as_failure: bool,
    ) -> usize {
        let released = self.leases.release_deliveries(
            worker_id,
            delivery_ids,
            count_as_failure,
            &mut self.delivery_counts,
        );
        if released > 0 && !count_as_failure {
            self.dirty = true;
        }
        released
    }
    /// Releases all in-flight leases held by `worker_id` immediately (disconnect or graceful drain).
    pub fn release_worker(&mut self, worker_id: &str, count_as_failure: bool) -> usize {
        let released =
            self.leases
                .release_worker(worker_id, count_as_failure, &mut self.delivery_counts);
        if released > 0 && !count_as_failure {
            self.dirty = true;
        }
        released
    }

    /// Lists all poison records awaiting durable persistence into `{ks}.deadletter.{consumer}`.
    #[must_use]
    pub fn pending_dead_letters(&self) -> Vec<PendingDeadLetter> {
        self.leases.pending_dead_letters()
    }

    /// Confirms that `record_id` has been durably persisted to `{ks}.deadletter.{consumer}`,
    /// advancing its ack bit and `acked_floor`.
    pub fn confirm_dead_lettered(&mut self, record_id: RecordId) -> Result<bool, FeedError> {
        if !self.leases.is_pending_dlq(record_id) {
            return Ok(false);
        }
        self.dlq_total = self.dlq_total.saturating_add(1);
        self.complete_record(record_id)?;
        Ok(true)
    }

    fn complete_record(&mut self, id: RecordId) -> Result<(), FeedError> {
        self.leases.evict(id);
        self.delivery_counts.remove(&id);
        let _ = self.ack_tracker.mark_acked(id)?;
        let floor = self.ack_tracker.acked_floor();
        self.loaded_through = self.loaded_through.max(LogPosition(floor));
        self.delivery_counts.retain(|rid, _| rid.position > floor);
        self.dirty = true;
        Ok(())
    }

    /// Builds the serializable [`ConsumerWindowState`] snapshot for object-store persistence.
    #[must_use]
    pub fn snapshot_state(&self) -> ConsumerWindowState {
        ConsumerWindowState::from_parts(
            &self.scope.partition_id,
            &self.ack_tracker,
            &self.delivery_counts,
            self.dlq_total,
            self.lineage.as_ref(),
        )
    }

    /// Persists dirty window state via CAS to object storage, reconciling any concurrent CAS
    /// merges back into local ack state, `delivery_counts`, `lineage`, and `loaded_through`.
    pub async fn persist<S: ObjectStore>(&mut self, store: &S) -> Result<bool, FeedError> {
        if !self.dirty {
            return Ok(false);
        }
        let state = self.snapshot_state();
        let (merged, tok) = save_consumer_window_state(
            store,
            self.scope.generation,
            &self.scope.namespace,
            &self.scope.keyspace,
            &self.scope.consumer_group,
            &state,
            self.persisted_token.clone(),
        )
        .await?;
        let merged_tracker = AckTracker::from_state(&merged)?;
        self.ack_tracker.merge_from(&merged_tracker)?;
        self.dlq_total = self.dlq_total.max(merged.dlq_total);
        self.reconcile_merged_metadata(&merged);
        self.persisted_token = Some(tok);
        let collapsed_ahead = self.ack_tracker.acked_floor() > merged.acked_floor
            || self.ack_tracker.acked_bitmap() != merged.acked_bitmap.as_slice()
            || self.ack_tracker.partial_acked_ops() != &merged.partial_acked_ops;
        self.dirty = collapsed_ahead;
        Ok(true)
    }

    fn reconcile_merged_metadata(&mut self, merged: &ConsumerWindowState) {
        if self.lineage.is_none() {
            self.lineage = merged.to_lineage(&self.scope.partition_id);
        }
        for entry in &merged.delivery_counts {
            let id = RecordId {
                position: entry.position,
                op_index: entry.op_index,
            };
            if !self.ack_tracker.is_acked(id) {
                let slot = self.delivery_counts.entry(id).or_insert(0);
                *slot = (*slot).max(entry.attempts);
                self.leases.promote_ready_if_exhausted(id, *slot);
            }
        }
        for id in self.leases.record_ids() {
            if self.ack_tracker.is_acked(id) {
                self.leases.evict(id);
                self.delivery_counts.remove(&id);
            }
        }
        let floor = self.ack_tracker.acked_floor();
        self.loaded_through = self.loaded_through.max(LogPosition(floor));
        self.delivery_counts.retain(|rid, _| rid.position > floor);
    }

    /// Returns the terminal [`LineageEvent`] once sealed AND every parent record is drained.
    #[must_use]
    pub fn drained_lineage(&self) -> Option<&LineageEvent> {
        let ev = self.lineage.as_ref()?;
        if self.leases.is_empty() && self.ack_tracker.acked_floor() >= ev.seal_position.0 {
            Some(ev)
        } else {
            None
        }
    }

    /// Computes KEDA-ready lag and health metrics against the partition's current `tip_position`.
    #[must_use]
    pub fn metrics(&self, tip_position: LogPosition) -> DispatchMetricsSnapshot {
        let effective_loaded = self.loaded_through.0.max(self.ack_tracker.acked_floor());
        let unloaded = tip_position.0.saturating_sub(effective_loaded);
        let lag_entries = (self.leases.len() as u64).saturating_add(unloaded);
        DispatchMetricsSnapshot {
            acked_floor: self.ack_tracker.acked_floor(),
            loaded_through: effective_loaded,
            tip_position: tip_position.0,
            lag_entries,
            in_flight: self.leases.in_flight_count(),
            pending_dead_letters: self.leases.pending_dlq_count(),
            window_buffered: self.leases.len(),
            dlq_total: self.dlq_total,
            sealed: self.lineage.is_some(),
            drained: self.drained_lineage().is_some(),
        }
    }
}
