//! Live pull-model change-feed subscription (`StrataFeed::Subscribe`), gap-free
//! `Snapshot -> Subscribe` handoff, portable `"v1.<base64url>"` [`CursorSet`] tokens,
//! concurrent multi-partition streaming (up to 16 in flight), transparent split lineage (`I8`),
//! `OnPositionExpired` policies, and automatic stream reopen on JWT expiry
//! (`AC-06`, `specs/client-behavior.md` §5).

mod replay;
mod worker;

use std::collections::{BTreeMap, VecDeque};

use bytes::Bytes;
use strata_keys::KeyElement;
use strata_node::feed::{CursorSet, LineageEvent};
use strata_proto::v1;
use strata_proto::validate::MAX_SUBSCRIBE_BATCH_SIZE;
use strata_substrate::LogPosition;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use crate::client::StrataClient;
use crate::error::ClientError;
use crate::types::{DocVersion, Document, KeyspaceRef};
use crate::wire::version_from_proto;

use self::replay::PartitionStartSpec;
use self::worker::{WorkerMsg, WorkerParams, run_partition_worker};

/// Maximum concurrent per-partition `Subscribe` streams in flight (`specs/client-behavior.md` §5).
pub const MAX_SUBSCRIBE_CONCURRENCY: usize = 16;

const WORKER_CHANNEL_CAPACITY: usize = 128;

/// Starting mode for [`StrataClient::subscribe`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FeedStartMode {
    /// Start at the current partition tip (`Subscribe(from_latest = true)`).
    Now,
    /// Start from the earliest retained log entry (`Subscribe(from_beginning = true)`).
    Beginning,
    /// Resume from a portable `"v1.<base64url>"` cursor token.
    FromCursor(String),
    /// Resume from persisted server checkpoints for `consumer_group`.
    FromCheckpoint,
}

/// Recovery policy when the server returns `OUT_OF_RANGE` (`POSITION_EXPIRED`, `PE-01`..`PE-06`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum OnPositionExpired {
    /// Stop the feed and surface [`ClientError::PositionExpired`] (default).
    #[default]
    Stop,
    /// Log a warning and reopen from the earliest retained position.
    RestartFromEarliest,
    /// Log a warning and reopen from the current partition tip.
    RestartFromNow,
}

/// One change event delivered by [`FeedSubscription::next_event`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FeedChangeEvent {
    pub partition_id: String,
    pub epoch: u64,
    pub position: u64,
    pub op_index: u32,
    pub key: Vec<KeyElement>,
    pub encoded_key: Bytes,
    pub committed_at_micros: i64,
    pub is_delete: bool,
    pub old_json: Option<Bytes>,
    pub new_json: Option<Bytes>,
    pub version: DocVersion,
}

/// One item yielded by [`FeedSubscription::next_event`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FeedItemEvent {
    Change(FeedChangeEvent),
    Heartbeat {
        partition_id: String,
        epoch: u64,
        position: u64,
    },
    /// Emitted only after updating internal [`CursorSet`] lineage; callers may ignore it.
    Lineage {
        partition_id: String,
        split_at_position: u64,
        child_partition_ids: Vec<String>,
    },
}

/// Result of [`StrataClient::snapshot_with_handoff`]: full partition documents plus a portable
/// `"v1.<base64url>"` [`CursorSet`] token ready for gap-free `Subscribe` handoff.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SnapshotHandoffResult {
    pub documents: Vec<Document>,
    pub cursor_token: String,
}

#[derive(Clone, Copy, Debug)]
struct PendingChangePos {
    position: u64,
    next_op_index: u32,
}

/// Live change-feed subscription supporting concurrent multi-partition streaming (up to 16 in
/// flight), automatic token-expiry reopen (`AC-06`), transparent split-lineage following (`I8`),
/// and gap-free handoff deduplication.
pub struct FeedSubscription {
    client: StrataClient,
    ks: KeyspaceRef,
    consumer_group: String,
    cursor_set: CursorSet,
    partition_epochs: BTreeMap<String, u64>,
    pending_positions: BTreeMap<String, PendingChangePos>,
    on_expired: OnPositionExpired,
    max_batch_size: u32,
    tx: mpsc::Sender<WorkerMsg>,
    rx: mpsc::Receiver<WorkerMsg>,
    workers: BTreeMap<String, JoinHandle<()>>,
    queued: VecDeque<(String, PartitionStartSpec, Option<String>)>,
    started: bool,
}

impl Drop for FeedSubscription {
    fn drop(&mut self) {
        self.abort_all_workers();
    }
}

impl FeedSubscription {
    /// Returns the current portable `"v1.<base64url>"` cursor token.
    pub fn cursor_token(&self) -> Result<String, ClientError> {
        self.cursor_set
            .encode_token()
            .map_err(|e| ClientError::Internal {
                message: format!("encode cursor token: {e}"),
            })
    }

    /// Returns `true` when `partition_id` still has active snapshot-handoff dedup segments.
    #[must_use]
    pub fn has_handoff(&self, partition_id: &str) -> bool {
        self.cursor_set.handoff.contains_key(partition_id)
    }

    /// Returns the current committed position for every tracked partition.
    #[must_use]
    pub fn partition_positions(&self) -> BTreeMap<String, u64> {
        self.cursor_set
            .partitions
            .iter()
            .map(|(pid, pos)| (pid.clone(), pos.0))
            .collect()
    }

    /// Receives the next filtered event across all active partition streams, transparently
    /// reopening on JWT expiry (`UNAUTHENTICATED`, `AC-06`), transitioning across split lineage
    /// (`I8`), and honoring [`OnPositionExpired`].
    pub async fn next_event(&mut self) -> Result<Option<FeedItemEvent>, ClientError> {
        if !self.started {
            self.started = true;
            self.fill_worker_slots();
        }
        loop {
            if self.workers.is_empty() && self.queued.is_empty() {
                return Ok(None);
            }
            let Some(msg) = self.rx.recv().await else {
                return Ok(None);
            };
            match msg {
                WorkerMsg::Item(item) => {
                    if let Some(ev) = self.process_proto_item(item).await {
                        return Ok(Some(ev));
                    }
                }
                WorkerMsg::PartitionReset { partition_id } => {
                    self.cursor_set.partitions.remove(&partition_id);
                    self.cursor_set.handoff.remove(&partition_id);
                    self.partition_epochs.remove(&partition_id);
                    self.pending_positions.remove(&partition_id);
                }
                WorkerMsg::Closed { partition_id } => {
                    self.workers.remove(&partition_id);
                    self.flush_pending_position(&partition_id);
                    self.fill_worker_slots();
                }
                WorkerMsg::Error { error } => {
                    self.abort_all_workers();
                    return Err(error);
                }
            }
        }
    }

    fn abort_all_workers(&mut self) {
        for (_, handle) in std::mem::take(&mut self.workers) {
            handle.abort();
        }
        self.queued.clear();
    }

    fn fill_worker_slots(&mut self) {
        while self.workers.len() < MAX_SUBSCRIBE_CONCURRENCY
            && let Some((partition_id, start_spec, initial_endpoint)) = self.queued.pop_front()
        {
            if self.workers.contains_key(&partition_id) {
                continue;
            }
            let params = WorkerParams {
                client: self.client.clone(),
                ks: self.ks.clone(),
                consumer_group: self.consumer_group.clone(),
                partition_id: partition_id.clone(),
                initial_endpoint,
                start_spec,
                on_expired: self.on_expired,
                max_batch_size: self.max_batch_size,
                tx: self.tx.clone(),
            };
            let handle = tokio::spawn(run_partition_worker(params));
            self.workers.insert(partition_id, handle);
        }
    }

    fn flush_pending_position(&mut self, partition_id: &str) {
        if let Some(pending) = self.pending_positions.remove(partition_id) {
            self.cursor_set
                .advance(partition_id, LogPosition(pending.position));
        }
    }

    async fn process_proto_item(&mut self, item: v1::SubscribeItem) -> Option<FeedItemEvent> {
        match item.item? {
            v1::subscribe_item::Item::Change(ch) => self.handle_change(ch),
            v1::subscribe_item::Item::Heartbeat(hb) => {
                if hb.epoch > 0 {
                    self.partition_epochs
                        .insert(hb.partition_id.clone(), hb.epoch);
                }
                if self
                    .pending_positions
                    .get(&hb.partition_id)
                    .is_some_and(|p| p.position <= hb.position)
                {
                    self.pending_positions.remove(&hb.partition_id);
                }
                self.cursor_set
                    .advance(&hb.partition_id, LogPosition(hb.position));
                Some(FeedItemEvent::Heartbeat {
                    partition_id: hb.partition_id,
                    epoch: hb.epoch,
                    position: hb.position,
                })
            }
            v1::subscribe_item::Item::Sealed(s) => {
                let lineage = LineageEvent {
                    partition_id: s.partition_id.clone(),
                    seal_position: LogPosition(s.split_at_position),
                    split_key: Bytes::new(),
                    child_partition_ids: s.child_partition_ids.clone(),
                };
                self.pending_positions.remove(&s.partition_id);
                self.cursor_set.apply_lineage(&lineage);
                if let Some(handle) = self.workers.remove(&s.partition_id) {
                    handle.abort();
                }
                let _ = self.client.refresh_routing(&self.ks, None).await;
                for child in &s.child_partition_ids {
                    if !self.workers.contains_key(child)
                        && !self.queued.iter().any(|(pid, _, _)| pid == child)
                    {
                        self.queued.push_back((
                            child.clone(),
                            PartitionStartSpec::Cursor {
                                position: 0,
                                epoch: 0,
                            },
                            None,
                        ));
                    }
                }
                self.fill_worker_slots();
                Some(FeedItemEvent::Lineage {
                    partition_id: s.partition_id,
                    split_at_position: s.split_at_position,
                    child_partition_ids: s.child_partition_ids,
                })
            }
        }
    }

    fn handle_change(&mut self, ch: v1::ChangeEvent) -> Option<FeedItemEvent> {
        let (pid, epoch, position) = ch.cursor.as_ref().map_or((String::new(), 0, 0), |c| {
            (c.partition_id.clone(), c.epoch, c.position)
        });
        if epoch > 0 {
            self.partition_epochs.insert(pid.clone(), epoch);
        }
        let op_index = self.advance_pending_op(&pid, position);
        let pos = LogPosition(position);
        let deliver = self.cursor_set.should_deliver(&pid, &ch.encoded_key, pos);
        if !deliver {
            return None;
        }
        Some(FeedItemEvent::Change(change_event_from_proto(ch, op_index)))
    }

    /// Defers `CursorSet::advance` until a strictly greater position arrives (or Heartbeat/Sealed)
    /// so all ops of a multi-op atomic batch evaluate `should_deliver` against intact handoff
    /// segments, and assigns a monotonic `op_index` per `(partition_id, position)`.
    fn advance_pending_op(&mut self, partition_id: &str, position: u64) -> u32 {
        match self.pending_positions.get_mut(partition_id) {
            Some(pending) if position == pending.position => {
                let idx = pending.next_op_index;
                pending.next_op_index = pending.next_op_index.saturating_add(1);
                idx
            }
            Some(pending) if position > pending.position => {
                let completed = pending.position;
                pending.position = position;
                pending.next_op_index = 1;
                self.cursor_set
                    .advance(partition_id, LogPosition(completed));
                0
            }
            Some(_) => 0,
            None => {
                self.pending_positions.insert(
                    partition_id.to_owned(),
                    PendingChangePos {
                        position,
                        next_op_index: 1,
                    },
                );
                0
            }
        }
    }
}

impl StrataClient {
    /// Opens a live change-feed [`FeedSubscription`] with portable cursor support, concurrent
    /// multi-partition streaming (up to 16 in flight), transparent split lineage,
    /// `OnPositionExpired` recovery, and automatic token-expiry reopen (`AC-06`).
    pub async fn subscribe(
        &self,
        ks: &KeyspaceRef,
        consumer_group: &str,
        start_mode: FeedStartMode,
        on_expired: OnPositionExpired,
        max_batch_size: u32,
    ) -> Result<FeedSubscription, ClientError> {
        let cursor_set = match &start_mode {
            FeedStartMode::FromCursor(tok) => {
                CursorSet::decode_token(tok).map_err(|e| ClientError::InvalidRequest {
                    message: format!("invalid cursor token: {e}"),
                })?
            }
            _ => CursorSet::new(),
        };
        let queued = self
            .build_initial_partition_queue(ks, &start_mode, &cursor_set)
            .await?;
        let (tx, rx) = mpsc::channel(WORKER_CHANNEL_CAPACITY);
        Ok(FeedSubscription {
            client: self.clone(),
            ks: ks.clone(),
            consumer_group: consumer_group.to_owned(),
            cursor_set,
            partition_epochs: BTreeMap::new(),
            pending_positions: BTreeMap::new(),
            on_expired,
            max_batch_size: max_batch_size.clamp(1, MAX_SUBSCRIBE_BATCH_SIZE),
            tx,
            rx,
            workers: BTreeMap::new(),
            queued,
            started: false,
        })
    }

    async fn build_initial_partition_queue(
        &self,
        ks: &KeyspaceRef,
        start_mode: &FeedStartMode,
        cursor_set: &CursorSet,
    ) -> Result<VecDeque<(String, PartitionStartSpec, Option<String>)>, ClientError> {
        if !cursor_set.partitions.is_empty() {
            if self.routing.read().await.get(ks).is_none() {
                let _ = self.refresh_routing(ks, None).await;
            }
            return Ok(cursor_set
                .partitions
                .iter()
                .map(|(pid, pos)| {
                    (
                        pid.clone(),
                        PartitionStartSpec::Cursor {
                            position: pos.0,
                            epoch: u64::from(pos.0 != 0),
                        },
                        None,
                    )
                })
                .collect());
        }
        let table = if matches!(start_mode, FeedStartMode::Beginning) {
            self.resolve_beginning_routing(ks).await?
        } else {
            self.refresh_routing(ks, None).await?
        };
        let base_spec = match start_mode {
            FeedStartMode::Now => PartitionStartSpec::Now,
            FeedStartMode::Beginning => PartitionStartSpec::Beginning,
            FeedStartMode::FromCheckpoint => PartitionStartSpec::FromCheckpoint,
            FeedStartMode::FromCursor(_) => PartitionStartSpec::Cursor {
                position: 0,
                epoch: 0,
            },
        };
        Ok(table
            .partitions
            .into_iter()
            .map(|p| {
                let ep = (!p.owner_addr.is_empty()).then_some(p.owner_addr);
                (p.partition_id, base_spec.clone(), ep)
            })
            .collect())
    }

    async fn resolve_beginning_routing(
        &self,
        ks: &KeyspaceRef,
    ) -> Result<crate::routing::CachedRoutingTable, ClientError> {
        match self.get_routing_version(ks, 1).await {
            Ok(v1_table) if !v1_table.partitions.is_empty() => Ok(v1_table),
            Ok(_)
            | Err(ClientError::KeyspaceNotFound { .. } | ClientError::DocumentNotFound { .. }) => {
                let latest = self.refresh_routing(ks, None).await?;
                let is_unsplit_root = latest.partitions.len() == 1
                    && latest.partitions[0].min_key.is_empty()
                    && latest.partitions[0].max_key.is_empty();
                if latest.routing_version <= 1 || is_unsplit_root {
                    Ok(latest)
                } else {
                    Err(ClientError::PositionExpired {
                        earliest_available: 0,
                    })
                }
            }
            Err(err) => Err(err),
        }
    }

    pub(crate) async fn record_feed_node_failure(&self, endpoint: &str) -> bool {
        self.routing.write().await.record_node_failure(endpoint)
    }
}

pub(crate) fn change_event_from_proto(ch: v1::ChangeEvent, op_index: u32) -> FeedChangeEvent {
    let cur = ch.cursor.unwrap_or_default();
    let (is_delete, old_json, new_json, version) = match ch.kind {
        Some(v1::change_event::Kind::Upsert(u)) => (
            false,
            u.old_json,
            Some(u.new_json),
            version_from_proto(u.version),
        ),
        Some(v1::change_event::Kind::Delete(d)) => {
            (true, Some(d.old_json), None, version_from_proto(d.version))
        }
        None => (false, None, None, DocVersion::default()),
    };
    let key = ch.key.map_or_default(|tk| {
        tk.components
            .into_iter()
            .filter_map(|kv| crate::wire::key_elem_from_proto(kv).ok())
            .collect()
    });
    FeedChangeEvent {
        partition_id: cur.partition_id,
        epoch: cur.epoch,
        position: cur.position,
        op_index,
        key,
        encoded_key: ch.encoded_key,
        committed_at_micros: ch.committed_at_micros,
        is_delete,
        old_json,
        new_json,
        version,
    }
}
