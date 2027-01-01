//! Live server-backed scale-out change-feed processor wiring `EnsureConsumer`,
//! `{ks}.leases.{consumer}` lease/heartbeat records, `{ks}.deadletter.{consumer}` poison
//! persistence (`dl:{pid_hex}:{position}:{op_index}`), `StrataFeed::Checkpoint`, and live
//! dead-letter replay (`specs/client-behavior.md` §6).

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use strata_proto::validate::MAX_SUBSCRIBE_BATCH_SIZE;
use strata_substrate::MonoTime;

use crate::client::{ConsumerRegistration, StrataClient};
use crate::error::ClientError;
use crate::feed::{
    FeedChangeEvent, FeedItemEvent, FeedStartMode, FeedSubscription, OnPositionExpired,
};
use crate::processor::{
    ChangeFeedProcessor, FeedBatchRecord, PoisonChange, PoisonPolicy, ProcessorBatchOutcome,
};
use crate::processor_dlq::{persist_dead_letter_doc, replay_dead_letters_paginated};
use crate::processor_leases::{LeaseCoordinator, RebalanceReport};
use crate::types::KeyspaceRef;

struct CollectedBatch {
    records: Vec<FeedBatchRecord>,
    record_epochs: Vec<u64>,
    latest_cursors: BTreeMap<String, (u64, u64)>,
    pending_lineages: Vec<(String, Vec<String>)>,
}

/// Live server-backed change-feed processor coordinating consumer registration, `{ks}.leases.*`,
/// checkpoints, single-record poison isolation, transparent split lineage, and dead-letter replay.
pub struct LiveFeedProcessor {
    client: StrataClient,
    ks: KeyspaceRef,
    consumer_group: String,
    instance_id: String,
    inner: ChangeFeedProcessor,
    leases: LeaseCoordinator,
    registration: Option<ConsumerRegistration>,
    subscription: Option<FeedSubscription>,
    active_sub_mode: Option<(FeedStartMode, OnPositionExpired)>,
}

impl LiveFeedProcessor {
    /// Creates a live processor bound to `client` and `ks`.
    #[must_use]
    pub fn new(
        client: StrataClient,
        ks: KeyspaceRef,
        consumer_group: impl Into<String>,
        instance_id: impl Into<String>,
    ) -> Self {
        let group = consumer_group.into();
        let inst = instance_id.into();
        let default_lease_ks =
            KeyspaceRef::new(&ks.namespace, format!("{}.leases.{group}", ks.keyspace));
        let leases = LeaseCoordinator::new(client.clone(), default_lease_ks, inst.clone());
        Self {
            client,
            ks,
            inner: ChangeFeedProcessor::new(group.clone()),
            consumer_group: group,
            instance_id: inst,
            leases,
            registration: None,
            subscription: None,
            active_sub_mode: None,
        }
    }

    /// Returns this processor's configured `instance_id`.
    #[must_use]
    pub fn instance_id(&self) -> &str {
        &self.instance_id
    }

    /// Configures poison handling policy (`DeadLetter`, `Handler`, or `Stop`).
    #[must_use]
    pub fn with_policy(mut self, policy: PoisonPolicy) -> Self {
        self.inner = self.inner.with_policy(policy);
        self
    }

    /// Registers the user-supplied poison callback for `PoisonPolicy::Handler`.
    #[must_use]
    pub fn with_poison_handler<H>(mut self, handler: H) -> Self
    where
        H: FnMut(&PoisonChange) -> Result<(), String> + Send + 'static,
    {
        self.inner = self.inner.with_poison_handler(handler);
        self
    }

    /// Configures maximum handler attempts before isolating a record as poison.
    #[must_use]
    pub fn with_max_handler_attempts(mut self, attempts: u32) -> Self {
        self.inner = self.inner.with_max_handler_attempts(attempts);
        self
    }

    /// Calls `EnsureConsumer` (logging a warning when `recreated = true`, per `LS-07`), seeds
    /// initial partition leases in `{ks}.leases.{consumer}`, and returns the registration.
    pub async fn start(&mut self, principal: &str) -> Result<ConsumerRegistration, ClientError> {
        let reg = self
            .client
            .ensure_consumer(&self.ks, &self.consumer_group, principal)
            .await?;
        if reg.recreated {
            tracing::warn!(
                keyspace = %self.ks.keyspace,
                consumer_group = %self.consumer_group,
                "strata.client.feed.group_recreated"
            );
        }
        self.leases.set_lease_keyspace(KeyspaceRef::new(
            &self.ks.namespace,
            reg.lease_keyspace.clone(),
        ));
        self.registration = Some(reg.clone());
        if let Ok(table) = self.client.refresh_routing(&self.ks, None).await {
            let pids: Vec<String> = table
                .partitions
                .into_iter()
                .map(|p| p.partition_id)
                .collect();
            self.leases.seed_initial_leases(&pids).await?;
        }
        Ok(reg)
    }

    /// Runs one `{ks}.leases.{consumer}` heartbeat, monotonic 30s expiry check, lease renewal,
    /// deterministic 1-claim/1-steal rebalance cycle, and `("control", "replay")` check.
    ///
    /// `now` is a monotonic elapsed [`Duration`] since an arbitrary process-local origin.
    pub async fn rebalance_once(&mut self, now: Duration) -> Result<RebalanceReport, ClientError> {
        let now_ns = u64::try_from(now.as_nanos()).unwrap_or(u64::MAX);
        self.leases.rebalance_and_renew(MonoTime(now_ns)).await
    }

    /// Returns the set of partitions currently owned by this instance via `{ks}.leases.{consumer}`.
    #[must_use]
    pub fn owned_lease_partitions(&self) -> BTreeSet<String> {
        self.leases.owned_partitions()
    }

    /// If a `("control", "replay")` document is present in `{ks}.leases.{consumer}`, runs
    /// [`Self::replay_dead_letters_live`] and conditionally deletes the control document via CAS
    /// `if_version` once all dead letters replay cleanly (`failed == 0`).
    pub async fn check_and_run_control_replay<F>(
        &self,
        handler: F,
    ) -> Result<Option<(usize, usize)>, ClientError>
    where
        F: FnMut(&PoisonChange) -> Result<(), String>,
    {
        let Some(control_ver) = self.leases.get_replay_control_version().await? else {
            return Ok(None);
        };
        let (succeeded, failed) = self.replay_dead_letters_live(handler).await?;
        if failed == 0 {
            self.leases
                .clear_replay_control_if_version(control_ver)
                .await?;
        }
        Ok(Some((succeeded, failed)))
    }

    /// Records an opt-in `OnPositionExpired` restart gap on `partition_id`'s lease document.
    pub async fn record_position_expired_gap(
        &mut self,
        partition_id: &str,
        policy: OnPositionExpired,
        earliest_available: u64,
        latest_position: u64,
    ) -> Result<u64, ClientError> {
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX));
        self.leases
            .record_position_expired_gap(
                partition_id,
                policy,
                earliest_available,
                latest_position,
                now_ms,
            )
            .await
    }

    /// Gracefully stops this processor: closes active subscriptions, releases all owned leases
    /// (`owner = None` via CAS), and deletes `("instance", instance_id)` for instant takeover.
    pub async fn stop(&mut self) -> Result<usize, ClientError> {
        self.subscription = None;
        self.active_sub_mode = None;
        self.leases.release_all_gracefully().await
    }

    /// Pulls up to `max_events` change events from `StrataFeed::Subscribe`, runs single-record
    /// poison isolation, persists dead letters before checkpointing, checkpoints progress and
    /// owned leases, and applies split-lineage batches only after parent records commit safely.
    pub async fn poll_and_process<F>(
        &mut self,
        start_mode: FeedStartMode,
        on_expired: OnPositionExpired,
        max_events: usize,
        mut handler: F,
    ) -> Result<ProcessorBatchOutcome, ClientError>
    where
        F: FnMut(&FeedBatchRecord) -> Result<(), String>,
    {
        self.ensure_subscription(start_mode, on_expired, max_events)
            .await?;
        let batch = self.collect_poll_batch(max_events).await?;
        let outcome = match self
            .inner
            .process_batch_detailed(&batch.records, &mut handler)
        {
            Ok(outcome) => outcome,
            Err((err, failed_idx)) => {
                if let Some(failed) = batch.records.get(failed_idx) {
                    let _ = self
                        .leases
                        .record_delivery_attempt(
                            &failed.partition_id,
                            failed.position,
                            self.inner.max_handler_attempts,
                        )
                        .await;
                }
                self.checkpoint_completed_prefix(&batch.records, &batch.record_epochs, failed_idx)
                    .await;
                self.subscription = None;
                self.active_sub_mode = None;
                return Err(err);
            }
        };
        if self.inner.policy == PoisonPolicy::DeadLetter {
            for poison in &outcome.dead_lettered {
                if let Err(err) = self.persist_dead_letter(poison).await {
                    self.subscription = None;
                    self.active_sub_mode = None;
                    return Err(err);
                }
            }
        }
        if !batch.latest_cursors.is_empty() {
            let cursors: Vec<(String, u64, u64)> = batch
                .latest_cursors
                .iter()
                .map(|(pid, (epoch, pos))| (pid.clone(), *epoch, *pos))
                .collect();
            let _ = self
                .client
                .checkpoint(&self.ks, &self.consumer_group, &cursors)
                .await?;
            for (pid, (epoch, pos)) in batch.latest_cursors {
                let _ = self.leases.checkpoint_lease(&pid, epoch, pos).await;
            }
        }
        for (parent_pid, child_pids) in batch.pending_lineages {
            let _ = self
                .leases
                .apply_split_lineage(&parent_pid, &child_pids)
                .await?;
        }
        Ok(outcome)
    }

    async fn checkpoint_completed_prefix(
        &mut self,
        records: &[FeedBatchRecord],
        record_epochs: &[u64],
        failed_idx: usize,
    ) {
        let Some(failed) = records.get(failed_idx) else {
            return;
        };
        let mut safe: BTreeMap<String, (u64, u64)> = BTreeMap::new();
        for (rec, &epoch) in records[..failed_idx]
            .iter()
            .zip(&record_epochs[..failed_idx])
        {
            if rec.partition_id == failed.partition_id && rec.position >= failed.position {
                continue;
            }
            safe.insert(rec.partition_id.clone(), (epoch, rec.position));
        }
        if !safe.is_empty() {
            let cursors: Vec<(String, u64, u64)> = safe
                .iter()
                .map(|(pid, (epoch, pos))| (pid.clone(), *epoch, *pos))
                .collect();
            let _ = self
                .client
                .checkpoint(&self.ks, &self.consumer_group, &cursors)
                .await;
            for (pid, (epoch, pos)) in safe {
                let _ = self.leases.checkpoint_lease(&pid, epoch, pos).await;
            }
        }
    }

    async fn ensure_subscription(
        &mut self,
        start_mode: FeedStartMode,
        on_expired: OnPositionExpired,
        max_events: usize,
    ) -> Result<(), ClientError> {
        let reuse = self.subscription.is_some()
            && self
                .active_sub_mode
                .as_ref()
                .is_some_and(|(m, exp)| m == &start_mode && exp == &on_expired);
        if reuse {
            return Ok(());
        }
        let batch_size = u32::try_from(max_events.max(1))
            .unwrap_or(MAX_SUBSCRIBE_BATCH_SIZE)
            .clamp(1, MAX_SUBSCRIBE_BATCH_SIZE);
        let sub = self
            .client
            .subscribe(
                &self.ks,
                &self.consumer_group,
                start_mode.clone(),
                on_expired,
                batch_size,
            )
            .await?;
        self.subscription = Some(sub);
        self.active_sub_mode = Some((start_mode, on_expired));
        Ok(())
    }

    async fn collect_poll_batch(
        &mut self,
        max_events: usize,
    ) -> Result<CollectedBatch, ClientError> {
        let mut records = Vec::new();
        let mut record_epochs = Vec::new();
        let mut latest_cursors: BTreeMap<String, (u64, u64)> = BTreeMap::new();
        let mut pending_lineages = Vec::new();
        while records.len() < max_events {
            let Some(sub) = self.subscription.as_mut() else {
                break;
            };
            match sub.next_event().await {
                Ok(Some(FeedItemEvent::Change(ev))) => {
                    let epoch = if ev.position == 0 { 0 } else { ev.epoch.max(1) };
                    latest_cursors.insert(ev.partition_id.clone(), (epoch, ev.position));
                    record_epochs.push(epoch);
                    records.push(change_to_batch_record(ev));
                }
                Ok(Some(FeedItemEvent::Lineage {
                    partition_id,
                    split_at_position: _,
                    child_partition_ids,
                })) => {
                    latest_cursors.remove(&partition_id);
                    for child in &child_partition_ids {
                        latest_cursors.entry(child.clone()).or_insert((0, 0));
                    }
                    pending_lineages.push((partition_id, child_partition_ids));
                }
                Ok(Some(FeedItemEvent::Heartbeat {
                    partition_id,
                    epoch,
                    position,
                })) => {
                    if position > 0 {
                        latest_cursors.insert(partition_id, (epoch.max(1), position));
                    }
                    break;
                }
                Ok(None) => {
                    self.subscription = None;
                    self.active_sub_mode = None;
                    break;
                }
                Err(err) => {
                    self.subscription = None;
                    self.active_sub_mode = None;
                    return Err(err);
                }
            }
        }
        Ok(CollectedBatch {
            records,
            record_epochs,
            latest_cursors,
            pending_lineages,
        })
    }

    /// Persists a [`PoisonChange`] document into `{ks}.deadletter.{consumer}` using the
    /// deterministic spec idempotency key (`dl:{pid_hex}:{position}:{op_index}`).
    pub async fn persist_dead_letter(&self, poison: &PoisonChange) -> Result<(), ClientError> {
        persist_dead_letter_doc(&self.client, &self.deadletter_keyspace(), poison).await
    }

    /// Scans all pages of `{ks}.deadletter.{consumer}` in key order, invokes `handler` per
    /// record, deletes succeeded records with `if_version`, or increments `attempts` on failed
    /// records.
    pub async fn replay_dead_letters_live<F>(
        &self,
        handler: F,
    ) -> Result<(usize, usize), ClientError>
    where
        F: FnMut(&PoisonChange) -> Result<(), String>,
    {
        replay_dead_letters_paginated(&self.client, &self.deadletter_keyspace(), handler).await
    }

    /// Writes a heartbeat record for this processor instance to `{ks}.leases.{consumer}`.
    pub async fn write_instance_heartbeat(&self, _now_ms: u64) -> Result<(), ClientError> {
        let _ = self.leases.heartbeat_instance().await?;
        Ok(())
    }

    /// Returns the consumer group's `{ks}.leases.{consumer}` keyspace reference.
    #[must_use]
    pub fn lease_keyspace(&self) -> KeyspaceRef {
        let name = self.registration.as_ref().map_or_else(
            || format!("{}.leases.{}", self.ks.keyspace, self.consumer_group),
            |r| r.lease_keyspace.clone(),
        );
        KeyspaceRef::new(&self.ks.namespace, name)
    }

    /// Returns the consumer group's `{ks}.deadletter.{consumer}` keyspace reference.
    #[must_use]
    pub fn deadletter_keyspace(&self) -> KeyspaceRef {
        let name = self.registration.as_ref().map_or_else(
            || format!("{}.deadletter.{}", self.ks.keyspace, self.consumer_group),
            |r| r.deadletter_keyspace.clone(),
        );
        KeyspaceRef::new(&self.ks.namespace, name)
    }

    /// Returns buffered local dead letters from the inner processor.
    #[must_use]
    pub fn local_dead_letters(&self) -> &[PoisonChange] {
        self.inner.dead_letters()
    }
}

fn change_to_batch_record(ev: FeedChangeEvent) -> FeedBatchRecord {
    FeedBatchRecord {
        partition_id: ev.partition_id,
        position: ev.position,
        op_index: ev.op_index,
        source_key: ev.encoded_key,
        old_json: ev.old_json,
        new_json: ev.new_json,
        deserialization_error: None,
    }
}
