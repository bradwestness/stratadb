//! Degraded RF-1 upload-before-acknowledge (`A5`) and object-store archive fence
//! verification (`A6`).

use std::collections::BTreeMap;
use std::ops::RangeInclusive;

use bytes::Bytes;
use serde::Deserialize;
use strata_substrate::{
    Clock, Env, Epoch, LogEntry, LogPoint, LogPosition, MonoTime, ObjectPath, ObjectStore, PutMode,
    StoreError,
};

use crate::coord::error::MAX_COORD_JSON_BYTES;
use crate::coord::{CoordError, OwnerHistoryCursor, OwnerHistoryEntry, PartitionHead, load_head};

use super::error::ReplError;
use super::owner::PartitionOwner;
use super::quorum_recovery::is_active_full_same_epoch_owner;
use super::replica::ReplicaState;
use super::rpc::{
    DegradedSegment, MAX_ENTRIES_PER_RPC, MAX_REPL_RPC_BYTES, MAX_RPC_ENTRIES_WIRE_BYTES,
    degraded_segment_path, encode_rpc, validate_log_entry_record,
};

/// Resolves ordinary A5 recovery bounds once per upload epoch against pinned history.
#[derive(Default)]
pub(super) struct DegradedHistory(BTreeMap<Epoch, RetiredUploadLimit>);

#[derive(Clone, Copy, Default)]
pub(super) struct RetiredUploadLimit {
    first_position: Option<LogPosition>,
    acknowledged_end: Option<LogPosition>,
    next_barrier: Option<LogPosition>,
    abandoned: bool,
}

impl DegradedHistory {
    pub(super) async fn retained_end(
        &mut self,
        store: &impl ObjectStore,
        head: &PartitionHead,
        epoch: Epoch,
        end: LogPosition,
    ) -> Result<Option<LogPosition>, CoordError> {
        let limit = self.upload_limit(store, head, epoch).await?;
        Ok(limit.retained_end(end))
    }

    pub(super) async fn upload_limit(
        &mut self,
        store: &impl ObjectStore,
        head: &PartitionHead,
        epoch: Epoch,
    ) -> Result<RetiredUploadLimit, CoordError> {
        let limit = if let Some(limit) = self.0.get(&epoch) {
            *limit
        } else {
            let limit = RetiredUploadLimit::load(store, head, epoch).await?;
            self.0.insert(epoch, limit);
            limit
        };
        Ok(limit)
    }
}

impl RetiredUploadLimit {
    pub(super) const fn is_abandoned(self) -> bool {
        self.abandoned
    }

    pub(super) fn retained_end(self, end: LogPosition) -> Option<LogPosition> {
        (!self.abandoned).then(|| self.before_successor(end))
    }

    pub(super) fn copied_end(self, head: &PartitionHead, end: LogPosition) -> Option<LogPosition> {
        let floor = head.pending_archive_next_seq().checked_sub(1)?;
        self.abandoned
            .then(|| self.before_successor(end.min(LogPosition(floor))))
    }

    pub(super) fn committed_range(self) -> Option<RangeInclusive<LogPosition>> {
        let first = self.first_position?;
        // A later activation commits its preceding prefix, including any
        // surviving tail past the original owner's acknowledgement.
        let end = self.next_barrier.map_or_else(
            || self.acknowledged_end.unwrap_or(first),
            |next| LogPosition(next.0 - 1),
        );
        Some(first..=end)
    }

    fn before_successor(self, end: LogPosition) -> LogPosition {
        self.next_barrier
            .map_or(end, |barrier| end.min(LogPosition(barrier.0 - 1)))
    }

    async fn load(
        store: &impl ObjectStore,
        head: &PartitionHead,
        epoch: Epoch,
    ) -> Result<Self, CoordError> {
        let mut cursor = OwnerHistoryCursor::new(head)?;
        let mut limit = Self::default();
        if !limit.visit(head.owner_history.values().rev(), epoch) {
            while let Some(entries) = cursor.read_through(store, head, epoch).await? {
                if limit.visit(entries.iter().rev(), epoch) {
                    break;
                }
                tokio::task::yield_now().await;
            }
        }
        Ok(limit)
    }

    fn visit<'a>(
        &mut self,
        entries: impl Iterator<Item = &'a OwnerHistoryEntry>,
        epoch: Epoch,
    ) -> bool {
        for entry in entries {
            if entry.partition_epoch <= epoch {
                if entry.partition_epoch == epoch {
                    self.abandoned = entry.is_abandoned();
                    self.first_position = entry.first_position;
                    self.acknowledged_end = entry.last_position;
                }
                return true;
            }
            if let Some(barrier) = entry.first_position {
                self.next_barrier = Some(barrier);
            }
        }
        false
    }
}

impl PartitionOwner {
    /// Returns the most recent A5 head update attempt, including
    /// an attempt whose result has yet to be reconciled after cancellation.
    #[must_use]
    pub fn a5_attempt(&self) -> Option<(LogPosition, MonoTime)> {
        self.a5_attempt
            .map(|(point, started)| (point.position, started))
    }

    pub(super) fn record_a5_attempt<E: Env>(&mut self, env: &E, position: LogPosition) {
        let point = LogPoint {
            epoch: self.head.epoch,
            position,
        };
        // A conditional write can finish after its waiter is dropped. Keep the
        // first attempt's timestamp when recovery retries the same prefix.
        if self.a5_attempt.is_none_or(|(attempt, _)| attempt != point) {
            self.a5_attempt = Some((point, env.clock().now()));
        }
    }

    /// Publishes the uploaded prefix under the same head version that a takeover
    /// must supersede. A claimant using an earlier scan must lose its CAS.
    pub(super) async fn upload_and_acknowledge_degraded<E: Env>(
        &mut self,
        env: &E,
        position: LogPosition,
    ) -> Result<(), ReplError> {
        self.upload_and_verify_degraded(env, position).await?;
        if self.head.acknowledged_a5_position() != Some(position) {
            self.record_a5_attempt(env, position);
        }
        let generation = self.head.generation;
        let incarnation = self.head.owner_node_epoch;
        self.cas_same_epoch_head_update(
            env,
            |head| {
                head.generation == generation
                    && head.owner_node_epoch == incarnation
                    && head.acknowledged_a5_position() == Some(position)
            },
            |head, nonce| {
                if head.generation != generation || head.owner_node_epoch != incarnation {
                    return Err(CoordError::InvalidTransition(
                        "A5 acknowledgement belongs to a different owner incarnation".into(),
                    ));
                }
                head.next_acknowledge_a5(nonce, position)
            },
        )
        .await?;
        Ok(())
    }
}

#[derive(Deserialize)]
struct FenceEpochProbe {
    survivor_node: String,
    epoch: u64,
}

fn is_fence_path_for_node(prefix_slash: &str, path: &ObjectPath, node_id: &str) -> bool {
    let Some(name) = path.as_str().strip_prefix(prefix_slash) else {
        return false;
    };
    let Some(after_node) = name.strip_prefix(node_id) else {
        return false;
    };
    let Some(rest) = after_node.strip_prefix("-e") else {
        return false;
    };
    rest.len() == 42
        && rest.as_bytes()[20..22] == *b"-s"
        && rest.as_bytes()[..20].iter().all(u8::is_ascii_digit)
        && rest.as_bytes()[22..].iter().all(u8::is_ascii_digit)
}

/// Verifies that this degraded RF-1 owner still holds authoritative ownership in
/// `partitions/{pid}/head` and has not been fenced by an `A6` archive takeover object
/// under `partitions/{pid}/fences/{node_id}-*`.
pub(crate) async fn verify_degraded_authority<E: Env>(
    env: &E,
    head: &PartitionHead,
    node_id: &str,
    target_pos: LogPosition,
) -> Result<(), ReplError> {
    let store = env.primary_store();
    let (current, _) = match load_head(store, &head.partition_id).await {
        Ok(loaded) => loaded,
        Err(CoordError::Store(err)) => {
            return Err(ReplError::QuorumFailed {
                position: target_pos,
                reason: format!("degraded head verification failed: {err}"),
            });
        }
        Err(err) => return Err(ReplError::Coord(err)),
    };
    if !is_active_full_same_epoch_owner(&current, head.epoch, node_id) {
        return Err(ReplError::Fenced {
            promised_epoch: current.epoch.max(head.epoch),
        });
    }

    let fences_prefix = ObjectPath::parse(format!("partitions/{}/fences", head.partition_id))
        .map_err(|e| ReplError::Codec(format!("invalid fences prefix: {e}")))?;
    let fence_entries = store
        .list(Some(&fences_prefix), None)
        .await
        .map_err(|err| ReplError::QuorumFailed {
            position: target_pos,
            reason: format!("degraded fence list failed: {err}"),
        })?;

    let prefix_slash = format!("{}/", fences_prefix.as_str());
    let read_limit = (MAX_COORD_JSON_BYTES as u64).saturating_add(1);
    for meta in fence_entries {
        if !is_fence_path_for_node(&prefix_slash, &meta.path, node_id) {
            continue;
        }
        let obj = store
            .get(&meta.path, Some(0..read_limit))
            .await
            .map_err(|err| ReplError::QuorumFailed {
                position: target_pos,
                reason: format!("degraded fence read failed for {}: {err}", meta.path),
            })?;
        if obj.bytes.len() > MAX_COORD_JSON_BYTES {
            return Err(ReplError::Codec(format!(
                "archive fence object {} exceeds {MAX_COORD_JSON_BYTES} bytes",
                meta.path
            )));
        }
        let probe: FenceEpochProbe = serde_json::from_slice(&obj.bytes).map_err(|err| {
            ReplError::Codec(format!(
                "malformed archive fence object {}: {err}",
                meta.path
            ))
        })?;
        if probe.survivor_node != node_id {
            continue;
        }
        if probe.epoch > head.epoch.0 {
            return Err(ReplError::Fenced {
                promised_epoch: Epoch(probe.epoch),
            });
        }
    }
    Ok(())
}

/// Uploads all contiguous local entries in `(uploaded_pos + 1)..=target_pos` to object
/// storage in bounded chunks before advancing `*uploaded_pos` (`A5`).
pub(crate) async fn upload_degraded_range<E: Env>(
    env: &E,
    partition_id: &str,
    epoch: Epoch,
    local_replica: &ReplicaState,
    uploaded_pos: &mut LogPosition,
    target_pos: LogPosition,
) -> Result<(), ReplError> {
    let log = env.log_device().ok_or(ReplError::MissingLogDevice)?;
    while *uploaded_pos < target_pos {
        let next_pos = LogPosition(
            uploaded_pos
                .0
                .checked_add(1)
                .ok_or_else(|| ReplError::InvalidRequest("log position overflow".to_owned()))?,
        );
        let chunk = local_replica
            .read_degraded_slice(
                log,
                epoch,
                next_pos,
                target_pos,
                MAX_ENTRIES_PER_RPC,
                MAX_RPC_ENTRIES_WIRE_BYTES,
            )
            .await?;
        let Some(last_entry) = chunk.last() else {
            return Err(ReplError::InvalidRequest(format!(
                "missing local entries starting at pos {} through {}",
                next_pos.0, target_pos.0
            )));
        };
        let chunk_end = last_entry.position;
        upload_degraded_chunk(env, partition_id, epoch, &chunk).await?;
        *uploaded_pos = chunk_end;
    }
    Ok(())
}

async fn upload_degraded_chunk<E: Env>(
    env: &E,
    partition_id: &str,
    epoch: Epoch,
    entries: &[LogEntry],
) -> Result<(), ReplError> {
    let Some(first) = entries.first() else {
        return Ok(());
    };
    let last = entries.last().expect("non-empty entries");
    let path = degraded_segment_path(partition_id, epoch, first.position, last.position)?;
    let segment = DegradedSegment {
        partition_id: partition_id.to_owned(),
        epoch,
        entries: entries.to_vec(),
    };
    let body = encode_rpc(&segment)?;
    match env
        .primary_store()
        .put(&path, body.clone(), PutMode::Create)
        .await
    {
        Ok(_) => Ok(()),
        Err(StoreError::AlreadyExists(_) | StoreError::Indeterminate(_)) => {
            verify_existing_degraded_chunk(env, partition_id, epoch, &path, &body, last.position)
                .await
        }
        Err(err) => Err(ReplError::QuorumFailed {
            position: last.position,
            reason: format!("degraded upload failed: {err}"),
        }),
    }
}

async fn verify_existing_degraded_chunk<E: Env>(
    env: &E,
    partition_id: &str,
    epoch: Epoch,
    path: &ObjectPath,
    expected_body: &Bytes,
    last_pos: LogPosition,
) -> Result<(), ReplError> {
    let read_limit = (MAX_REPL_RPC_BYTES as u64).saturating_add(1);
    let obj = env
        .primary_store()
        .get(path, Some(0..read_limit))
        .await
        .map_err(|e| ReplError::QuorumFailed {
            position: last_pos,
            reason: format!("degraded upload verification failed: {e}"),
        })?;
    if obj.bytes == *expected_body {
        return Ok(());
    }
    let observed_epoch = load_head(env.primary_store(), partition_id)
        .await
        .map_or(epoch, |(head, _)| head.epoch.max(epoch));
    Err(ReplError::Fenced {
        promised_epoch: observed_epoch,
    })
}

fn parse_fixed_u64(part: &str, prefix: char, path: &ObjectPath) -> Result<u64, ReplError> {
    let digits = part
        .strip_prefix(prefix)
        .filter(|s| s.len() == 20 && s.bytes().all(|b| b.is_ascii_digit()))
        .ok_or_else(|| {
            ReplError::Codec(format!("malformed degraded segment filename in {path}"))
        })?;
    digits
        .parse::<u64>()
        .map_err(|e| ReplError::Codec(format!("invalid degraded segment number in {path}: {e}")))
}

/// Parses a degraded segment object path (`partitions/{pid}/degraded/e{ep}-s{start}-e{end}`).
pub(crate) fn parse_degraded_segment_path(
    prefix_slash: &str,
    path: &ObjectPath,
) -> Result<(Epoch, LogPosition, LogPosition), ReplError> {
    let name = path
        .as_str()
        .strip_prefix(prefix_slash)
        .ok_or_else(|| ReplError::Codec(format!("unexpected degraded segment path {path}")))?;
    let mut parts = name.split('-');
    let (Some(ep_part), Some(start_part), Some(end_part), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return Err(ReplError::Codec(format!(
            "malformed degraded segment path {path}"
        )));
    };
    let ep = parse_fixed_u64(ep_part, 'e', path)?;
    let start = parse_fixed_u64(start_part, 's', path)?;
    let end = parse_fixed_u64(end_part, 'e', path)?;
    if ep == 0 || start == 0 || start > end {
        return Err(ReplError::Codec(format!(
            "invalid degraded segment bounds in {path}: epoch={ep}, start={start}, end={end}"
        )));
    }
    Ok((Epoch(ep), LogPosition(start), LogPosition(end)))
}

/// Validates a decoded [`DegradedSegment`] against its path metadata and entry invariants.
pub(crate) fn validate_degraded_segment(
    seg: &DegradedSegment,
    partition_id: &str,
    expected_epoch: Epoch,
    start_pos: LogPosition,
    end_pos: LogPosition,
) -> Result<(), ReplError> {
    if seg.partition_id != partition_id {
        return Err(ReplError::Codec(format!(
            "degraded segment partition_id {:?} mismatches {partition_id:?}",
            seg.partition_id
        )));
    }
    if seg.epoch != expected_epoch {
        return Err(ReplError::Codec(format!(
            "degraded segment epoch {} mismatches path epoch {}",
            seg.epoch.0, expected_epoch.0
        )));
    }
    if seg.entries.is_empty() || seg.entries.len() > MAX_ENTRIES_PER_RPC {
        return Err(ReplError::Codec(format!(
            "degraded segment entry count {} out of bounds 1..={MAX_ENTRIES_PER_RPC}",
            seg.entries.len()
        )));
    }
    let mut expected_pos = start_pos.0;
    let mut min_epoch = Epoch(0);
    for entry in &seg.entries {
        if entry.position.0 != expected_pos {
            return Err(ReplError::Codec(format!(
                "non-contiguous degraded segment entry: expected pos {expected_pos}, got {}",
                entry.position.0
            )));
        }
        if entry.epoch.0 == 0 || entry.epoch < min_epoch || entry.epoch > expected_epoch {
            return Err(ReplError::Codec(format!(
                "invalid degraded entry epoch {} at pos {} (min {}, max {})",
                entry.epoch.0, entry.position.0, min_epoch.0, expected_epoch.0
            )));
        }
        validate_log_entry_record(entry)?;
        min_epoch = entry.epoch;
        expected_pos = expected_pos
            .checked_add(1)
            .ok_or_else(|| ReplError::Codec("degraded entry position overflow".to_owned()))?;
    }
    let last = seg.entries.last().expect("validated non-empty segment");
    if last.position != end_pos {
        return Err(ReplError::Codec(format!(
            "degraded segment end pos {} mismatches path end pos {}",
            last.position.0, end_pos.0
        )));
    }
    Ok(())
}
