//! Live server-backed scale-out change-feed processor wiring `EnsureConsumer`,
//! `{ks}.leases.{consumer}` lease/heartbeat records, `{ks}.deadletter.{consumer}` poison
//! persistence (`dl:{pid_hex}:{position}:{op_index}`), `StrataFeed::Checkpoint`, and live
//! dead-letter replay (`specs/client-behavior.md` §6).

use std::collections::BTreeMap;

use bytes::Bytes;
use serde_json::json;
use strata_keys::KeyElement;
use strata_proto::validate::MAX_SUBSCRIBE_BATCH_SIZE;

use crate::client::{ConsumerRegistration, StrataClient};
use crate::error::ClientError;
use crate::feed::{
    FeedChangeEvent, FeedItemEvent, FeedStartMode, FeedSubscription, OnPositionExpired,
};
use crate::processor::{
    ChangeFeedProcessor, FeedBatchRecord, PoisonChange, PoisonPolicy, ProcessorBatchOutcome,
};
use crate::types::{DeleteOptions, KeyspaceRef, PutOptions, ScanOptions};

/// Live server-backed change-feed processor coordinating consumer registration, checkpoints,
/// single-record poison isolation, transparent split lineage, and dead-letter replay against a
/// live [`StrataClient`].
pub struct LiveFeedProcessor {
    client: StrataClient,
    ks: KeyspaceRef,
    consumer_group: String,
    instance_id: String,
    inner: ChangeFeedProcessor,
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
        Self {
            client,
            ks,
            inner: ChangeFeedProcessor::new(group.clone()),
            consumer_group: group,
            instance_id: instance_id.into(),
            registration: None,
            subscription: None,
            active_sub_mode: None,
        }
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

    /// Calls `EnsureConsumer` (logging a warning when `recreated = true`, per `LS-07`) and
    /// returns the provisioned lease & dead-letter keyspace names.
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
        self.registration = Some(reg.clone());
        Ok(reg)
    }

    /// Pulls up to `max_events` change events from `StrataFeed::Subscribe` (keeping the
    /// subscription alive across polls and following split lineage into child partitions),
    /// runs single-record poison isolation, persists dead letters before checkpointing,
    /// checkpoints progress via `StrataFeed::Checkpoint`, and returns the batch outcome.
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
        let (records, record_epochs, latest_cursors) = self.collect_poll_batch(max_events).await?;
        let outcome = match self.inner.process_batch_detailed(&records, &mut handler) {
            Ok(outcome) => outcome,
            Err((err, failed_idx)) => {
                self.checkpoint_completed_prefix(&records, &record_epochs, failed_idx)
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
        if !latest_cursors.is_empty() {
            let cursors: Vec<(String, u64, u64)> = latest_cursors
                .into_iter()
                .map(|(pid, (epoch, pos))| (pid, epoch, pos))
                .collect();
            let _ = self
                .client
                .checkpoint(&self.ks, &self.consumer_group, &cursors)
                .await?;
        }
        Ok(outcome)
    }

    async fn checkpoint_completed_prefix(
        &self,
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
                .into_iter()
                .map(|(pid, (epoch, pos))| (pid, epoch, pos))
                .collect();
            let _ = self
                .client
                .checkpoint(&self.ks, &self.consumer_group, &cursors)
                .await;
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
    ) -> Result<(Vec<FeedBatchRecord>, Vec<u64>, BTreeMap<String, (u64, u64)>), ClientError> {
        let mut records = Vec::new();
        let mut record_epochs = Vec::new();
        let mut latest_cursors: BTreeMap<String, (u64, u64)> = BTreeMap::new();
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
                    for child in child_partition_ids {
                        latest_cursors.entry(child).or_insert((0, 0));
                    }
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
        Ok((records, record_epochs, latest_cursors))
    }

    /// Persists a [`PoisonChange`] document into `{ks}.deadletter.{consumer}` using the
    /// deterministic spec idempotency key (`dl:{pid_hex}:{position}:{op_index}`).
    pub async fn persist_dead_letter(&self, poison: &PoisonChange) -> Result<(), ClientError> {
        let dl_ks = self.deadletter_keyspace();
        let key = vec![
            KeyElement::String(poison.source_key_hex.clone()),
            KeyElement::Int64(i64::try_from(poison.position).unwrap_or(i64::MAX)),
            KeyElement::Int64(i64::from(poison.op_index)),
        ];
        let body = serde_json::to_vec(poison).map_err(|e| ClientError::InvalidRequest {
            message: format!("serialize PoisonChange: {e}"),
        })?;
        self.client
            .put(
                &dl_ks,
                &key,
                Bytes::from(body),
                PutOptions {
                    idempotency_key: Some(poison.idempotency_key.clone()),
                    ..PutOptions::default()
                },
            )
            .await?;
        Ok(())
    }

    /// Scans all pages of `{ks}.deadletter.{consumer}` in key order, invokes `handler` per
    /// record, deletes succeeded records with `if_version`, or increments `attempts` on failed
    /// records.
    pub async fn replay_dead_letters_live<F>(
        &self,
        mut handler: F,
    ) -> Result<(usize, usize), ClientError>
    where
        F: FnMut(&PoisonChange) -> Result<(), String>,
    {
        let dl_ks = self.deadletter_keyspace();
        let mut succeeded = 0usize;
        let mut failed = 0usize;
        let mut page_token = Bytes::new();
        loop {
            let page = self
                .client
                .scan(
                    &dl_ks,
                    &strata_keys::KeyPattern::default(),
                    ScanOptions {
                        page_token: page_token.clone(),
                        ..ScanOptions::default()
                    },
                )
                .await?;
            for doc in page.documents {
                let mut poison: PoisonChange = doc.deserialize()?;
                match handler(&poison) {
                    Ok(()) => {
                        match self
                            .client
                            .delete(
                                &dl_ks,
                                &doc.key,
                                DeleteOptions {
                                    if_version: Some(doc.version),
                                    ..DeleteOptions::default()
                                },
                            )
                            .await
                        {
                            Ok(_) => succeeded += 1,
                            Err(
                                ClientError::VersionConflict { .. }
                                | ClientError::DocumentNotFound { .. },
                            ) => {}
                            Err(err) => return Err(err),
                        }
                    }
                    Err(msg) => {
                        poison.attempts = poison.attempts.saturating_add(1);
                        poison.error_message = msg;
                        let body = serde_json::to_vec(&poison).map_err(|e| {
                            ClientError::InvalidRequest {
                                message: format!("serialize PoisonChange: {e}"),
                            }
                        })?;
                        match self
                            .client
                            .put(
                                &dl_ks,
                                &doc.key,
                                Bytes::from(body),
                                PutOptions {
                                    if_version: Some(doc.version),
                                    ..PutOptions::default()
                                },
                            )
                            .await
                        {
                            Ok(_) => failed += 1,
                            Err(
                                ClientError::VersionConflict { .. }
                                | ClientError::DocumentNotFound { .. },
                            ) => {}
                            Err(err) => return Err(err),
                        }
                    }
                }
            }
            if page.next_page_token.is_empty() || page.next_page_token == page_token {
                break;
            }
            page_token = page.next_page_token;
        }
        Ok((succeeded, failed))
    }

    /// Writes a heartbeat record for this processor instance to `{ks}.leases.{consumer}`.
    pub async fn write_instance_heartbeat(&self, now_ms: u64) -> Result<(), ClientError> {
        let lease_ks = self.lease_keyspace();
        let body = serde_json::to_vec(&json!({
            "instanceId": self.instance_id,
            "consumerGroup": self.consumer_group,
            "heartbeatAtMs": now_ms,
        }))
        .map_err(|e| ClientError::InvalidRequest {
            message: e.to_string(),
        })?;
        self.client
            .put(
                &lease_ks,
                &[
                    KeyElement::String("instance".to_owned()),
                    KeyElement::String(self.instance_id.clone()),
                ],
                Bytes::from(body),
                PutOptions::default(),
            )
            .await?;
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
