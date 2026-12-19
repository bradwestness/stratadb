//! Immutable checkpoints preserve the evidence needed to trust archived upload epochs.

use std::borrow::Cow;
use std::num::NonZeroU64;

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use strata_substrate::{
    Epoch, LogPoint, LogPosition, ObjectPath, ObjectStore, PutMode, StoreError,
};

use crate::repl::crc32c;

use super::error::{
    CoordError, MAX_COORD_JSON_BYTES, coord_read_range, map_decode_validation_err,
    parse_coord_path, validate_segment_id,
};
use super::head::{MAX_OWNER_HISTORY, PartitionHead};
use super::metadata::{A5ArchiveMode, OwnerHistoryEntry};

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Checkpoint {
    #[serde(flatten)]
    payload: CheckpointPayload,
    checksum_crc32c: u32,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
struct CheckpointPayload {
    schema_version: u32,
    generation: u64,
    partition_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    previous: Option<ObjectPath>,
    entries: Vec<OwnerHistoryEntry>,
}

impl Checkpoint {
    fn decode(bytes: &Bytes, head: &PartitionHead, latest: Epoch) -> Result<Self, CoordError> {
        if bytes.len() > MAX_COORD_JSON_BYTES {
            return Err(CoordError::Codec(
                "owner history checkpoint is too large".into(),
            ));
        }
        let checkpoint: Self = serde_json::from_slice(bytes)
            .map_err(|err| CoordError::Codec(format!("decode owner history checkpoint: {err}")))?;
        checkpoint
            .payload
            .validate(head, latest)
            .map_err(map_decode_validation_err)?;
        if checkpoint.checksum_crc32c != checkpoint.payload.checksum()? {
            return Err(CoordError::Codec(
                "owner history checkpoint checksum mismatch".into(),
            ));
        }
        Ok(checkpoint)
    }
}

impl CheckpointPayload {
    fn checksum(&self) -> Result<u32, CoordError> {
        let bytes = serde_json::to_vec(self)
            .map_err(|err| CoordError::Codec(format!("encode owner history payload: {err}")))?;
        Ok(crc32c(&bytes))
    }

    fn validate(&self, head: &PartitionHead, latest: Epoch) -> Result<(), CoordError> {
        if self.schema_version != 1
            || self.generation != head.generation
            || self.partition_id != head.partition_id
            || self.entries.len() > MAX_OWNER_HISTORY
            || self.entries.last().map(|entry| entry.partition_epoch) != Some(latest)
        {
            return Err(CoordError::Codec(
                "owner history checkpoint identity or size mismatch".into(),
            ));
        }
        let mut previous = self
            .previous
            .as_ref()
            .map(|path| checkpoint_epoch(head, path))
            .transpose()?
            .unwrap_or(Epoch(0));
        for entry in &self.entries {
            if entry.partition_epoch <= previous {
                return Err(CoordError::Codec(
                    "owner history checkpoint epochs are not strictly increasing".into(),
                ));
            }
            entry.validate(entry.partition_epoch.0)?;
            head.validate_a5_history_mode(entry)?;
            previous = entry.partition_epoch;
        }
        Ok(())
    }
}

fn checkpoint_path(head: &PartitionHead, epoch: Epoch) -> Result<ObjectPath, CoordError> {
    validate_segment_id(&head.partition_id)?;
    parse_coord_path(format!(
        "gen-{}/partitions/{}/history/e-{:012}.json",
        head.generation, head.partition_id, epoch.0
    ))
}

fn checkpoint_epoch(head: &PartitionHead, path: &ObjectPath) -> Result<Epoch, CoordError> {
    let invalid =
        || CoordError::Codec(format!("invalid owner history checkpoint reference {path}"));
    let file = path.as_str().rsplit('/').next().ok_or_else(invalid)?;
    let epoch = file
        .strip_prefix("e-")
        .and_then(|number| number.strip_suffix(".json"))
        .and_then(|number| number.parse::<u64>().ok())
        .filter(|&epoch| epoch > 0)
        .map(Epoch)
        .ok_or_else(invalid)?;
    if *path != checkpoint_path(head, epoch)? {
        return Err(invalid());
    }
    Ok(epoch)
}

pub(super) fn validate_checkpoint_ref(head: &PartitionHead) -> Result<(), CoordError> {
    let latest = head
        .history_checkpoint
        .as_ref()
        .map(|path| checkpoint_epoch(head, path))
        .transpose()?;
    if head
        .staged_a5_checkpoint_epoch
        .is_some_and(|epoch| latest.is_none_or(|latest| epoch.get() > latest.0))
    {
        return Err(CoordError::Codec(
            "staged A5 checkpoint epoch is outside checkpointed history".into(),
        ));
    }
    if let Some(latest) = latest
        && head
            .owner_history
            .first_key_value()
            .is_none_or(|(&first, _)| first <= latest.0)
    {
        return Err(CoordError::Codec(
            "owner history checkpoint overlaps inline history".into(),
        ));
    }
    Ok(())
}

/// Walks one head snapshot's immutable checkpoints from newest to oldest.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct OwnerHistoryCursor {
    next: Option<ObjectPath>,
    earliest_activation: Option<LogPosition>,
}

impl OwnerHistoryCursor {
    pub(crate) fn new(head: &PartitionHead) -> Result<Self, CoordError> {
        validate_checkpoint_ref(head)?;
        Ok(Self {
            next: head.history_checkpoint.clone(),
            earliest_activation: validate_activation_order(
                head.owner_history.values().rev(),
                None,
            )?,
        })
    }

    /// Reads one checkpoint if it may contain the requested epoch or a newer one.
    /// A failed read leaves the cursor at the same checkpoint.
    pub(crate) async fn read_through<S: ObjectStore>(
        &mut self,
        store: &S,
        head: &PartitionHead,
        epoch: Epoch,
    ) -> Result<Option<Vec<OwnerHistoryEntry>>, CoordError> {
        let Some(path) = &self.next else {
            return Ok(None);
        };
        let latest = checkpoint_epoch(head, path)?;
        if latest < epoch {
            return Ok(None);
        }
        let object = store.get(path, Some(coord_read_range())).await?;
        let checkpoint = Checkpoint::decode(&object.bytes, head, latest)?.payload;
        self.earliest_activation =
            validate_activation_order(checkpoint.entries.iter().rev(), self.earliest_activation)?;
        self.next = checkpoint.previous;
        Ok(Some(checkpoint.entries))
    }
}

// Each page is visited from newest to oldest. Carry the last recorded position
// across pages, including those that contain only epochs without activation evidence.
fn validate_activation_order<'a>(
    entries: impl Iterator<Item = &'a OwnerHistoryEntry>,
    mut newer: Option<LogPosition>,
) -> Result<Option<LogPosition>, CoordError> {
    for older in entries.filter_map(|entry| entry.first_position) {
        if let Some(newer) = newer
            && older >= newer
        {
            return Err(CoordError::Codec(format!(
                "owner history activation positions must increase with epoch ({} >= {})",
                older.0, newer.0
            )));
        }
        newer = Some(older);
    }
    Ok(newer)
}

/// Finds one epoch in the head's inline history or its immutable checkpoint chain.
///
/// Epochs outside known history return `None`. Store failures, malformed checkpoints,
/// and broken chains surface as errors so callers can distinguish missing evidence.
pub async fn load_owner_history_entry<S: ObjectStore>(
    store: &S,
    head: &PartitionHead,
    epoch: Epoch,
) -> Result<Option<OwnerHistoryEntry>, CoordError> {
    let mut history = OwnerHistoryCursor::new(head)?;
    if let Some(entry) = head.owner_history.get(&epoch.0) {
        return Ok(Some(entry.clone()));
    }
    while let Some(entries) = history.read_through(store, head, epoch).await? {
        if let Some(entry) = entries
            .into_iter()
            .find(|entry| entry.partition_epoch == epoch)
        {
            return Ok(Some(entry));
        }
    }
    Ok(None)
}

impl PartitionHead {
    /// Determines whether a retained mutation could have committed through A5.
    ///
    /// Missing provenance is treated as possible A5.
    /// Returns `None` when the mutation predates the inline history and its
    /// provenance may depend on checkpointed epochs.
    #[must_use]
    pub fn inline_a5_commit(&self, point: LogPoint) -> Option<bool> {
        if self.history_checkpoint.is_some()
            && self
                .owner_history
                .first_key_value()
                .is_none_or(|(&epoch, _)| point.epoch.0 < epoch)
        {
            return None;
        }
        let mut evidence = A5Evidence::default();
        evidence.visit(self, self.owner_history.values().rev(), point);
        Some(evidence.requires_archive())
    }
}

/// Determines whether a retained mutation could have committed through A5,
/// including its first covering successor activation in checkpointed history.
pub async fn load_a5_commit<S: ObjectStore>(
    store: &S,
    head: &PartitionHead,
    point: LogPoint,
) -> Result<bool, CoordError> {
    if let Some(covered) = head.inline_a5_commit(point) {
        return Ok(covered);
    }
    let mut history = OwnerHistoryCursor::new(head)?;
    let mut evidence = A5Evidence::default();
    evidence.visit(head, head.owner_history.values().rev(), point);
    while let Some(entries) = history.read_through(store, head, point.epoch).await? {
        evidence.visit(head, entries.iter().rev(), point);
    }
    Ok(evidence.requires_archive())
}

#[derive(Default)]
struct A5Evidence {
    origin_excludes_a5: bool,
    successor_may_use_a5: bool,
}

impl A5Evidence {
    fn visit<'a>(
        &mut self,
        head: &PartitionHead,
        newest_first: impl Iterator<Item = &'a OwnerHistoryEntry>,
        point: LogPoint,
    ) {
        for entry in newest_first {
            if entry.partition_epoch <= point.epoch {
                // A missing watermark does not distinguish a replicated epoch
                // from a degraded epoch written by a pre-watermark owner.
                self.origin_excludes_a5 = entry.partition_epoch == point.epoch
                    && (entry.is_abandoned()
                        || entry
                            .first_position
                            .and(entry.last_position)
                            .is_some_and(|end| point.position > end));
                break;
            }
            if !entry.is_abandoned()
                && entry
                    .first_position
                    .is_none_or(|barrier| point.position < barrier)
            {
                // The earliest covering activation could have committed a predecessor tail.
                self.successor_may_use_a5 = entry.partition_epoch != head.epoch || head.degraded;
            }
        }
    }

    fn requires_archive(&self) -> bool {
        !self.origin_excludes_a5 || self.successor_may_use_a5
    }
}

/// Finds the highest retained incarnation for a node, including evicted entries.
pub(super) async fn max_owner_incarnation<S: ObjectStore>(
    store: &S,
    head: &PartitionHead,
    node_id: &str,
) -> Result<u64, CoordError> {
    let mut maximum = max_incarnation(head.owner_history.values(), node_id);
    let mut next = head.history_checkpoint.clone();
    while let Some(path) = next {
        let latest = checkpoint_epoch(head, &path)?;
        let object = store.get(&path, Some(coord_read_range())).await?;
        let checkpoint = Checkpoint::decode(&object.bytes, head, latest)?.payload;
        maximum = maximum.max(max_incarnation(&checkpoint.entries, node_id));
        next = checkpoint.previous;
    }
    Ok(maximum)
}

fn max_incarnation<'a>(
    entries: impl IntoIterator<Item = &'a OwnerHistoryEntry>,
    node_id: &str,
) -> u64 {
    entries
        .into_iter()
        .filter(|entry| entry.node_id == node_id)
        .map(|entry| entry.node_epoch)
        .max()
        .unwrap_or(0)
}

/// Writes any trimmed history before the conditional head update can reference it.
pub(super) async fn checkpoint_evicted_history<'a, S: ObjectStore>(
    store: &S,
    current: &PartitionHead,
    next: &'a PartitionHead,
) -> Result<Cow<'a, PartitionHead>, CoordError> {
    let Some(evicted) = validate_history_transition(current, next)? else {
        return Ok(with_checkpoint(
            next,
            current.history_checkpoint.clone(),
            current.staged_a5_checkpoint_epoch,
        ));
    };
    let latest = evicted.partition_epoch;
    let path = checkpoint_path(next, latest)?;
    let payload = CheckpointPayload {
        schema_version: 1,
        generation: next.generation,
        partition_id: next.partition_id.clone(),
        previous: current.history_checkpoint.clone(),
        entries: vec![evicted.clone()],
    };
    payload.validate(next, latest)?;
    let checkpoint = Checkpoint {
        checksum_crc32c: payload.checksum()?,
        payload,
    };
    create_checkpoint(store, next, &path, latest, &checkpoint).await?;
    let staged_epoch = current
        .staged_a5_checkpoint_epoch
        .or(NonZeroU64::new(latest.0).filter(|_| evicted.a5_archive_mode == A5ArchiveMode::Staged));
    Ok(with_checkpoint(next, Some(path), staged_epoch))
}

fn validate_history_transition<'a>(
    current: &'a PartitionHead,
    next: &PartitionHead,
) -> Result<Option<&'a OwnerHistoryEntry>, CoordError> {
    // Only a full history appending a new epoch may evict its oldest entry.
    // Competing proposals then write identical checkpoints for the same epoch.
    let evicted = (current.owner_history.len() == MAX_OWNER_HISTORY && next.epoch > current.epoch)
        .then(|| current.owner_history.values().next())
        .flatten();
    for (epoch, entry) in &current.owner_history {
        if evicted == Some(entry) && !next.owner_history.contains_key(epoch) {
            continue;
        }
        let retained = next.owner_history.get(epoch).is_some_and(|proposed| {
            proposed == entry
                || (*epoch == current.epoch.0
                    && updates_current_entry(current, next, entry, proposed))
        });
        if !retained {
            return Err(CoordError::InvalidTransition(format!(
                "head transition changed or omitted owner history for epoch {epoch}"
            )));
        }
    }
    if next
        .owner_history
        .keys()
        .any(|epoch| *epoch != next.epoch.0 && !current.owner_history.contains_key(epoch))
    {
        return Err(CoordError::InvalidTransition(
            "head transition inserted historical owner evidence".into(),
        ));
    }
    Ok(evicted)
}

fn updates_current_entry(
    current: &PartitionHead,
    next: &PartitionHead,
    entry: &OwnerHistoryEntry,
    proposed: &OwnerHistoryEntry,
) -> bool {
    if current.epoch != next.epoch {
        let mut abandoned = entry.clone();
        abandoned.mark_abandoned();
        return !current.activated && proposed == &abandoned;
    }
    if !current.activated && next.activated {
        return entry.allows_activation(proposed, next.degraded);
    }
    current.degraded
        && next.degraded
        && current.activated
        && next.activated
        && (entry.allows_a5_acknowledgement(proposed)
            || current.allows_a5_promotion(next, entry, proposed))
}

fn with_checkpoint(
    head: &PartitionHead,
    path: Option<ObjectPath>,
    staged_epoch: Option<NonZeroU64>,
) -> Cow<'_, PartitionHead> {
    if head.history_checkpoint == path && head.staged_a5_checkpoint_epoch == staged_epoch {
        return Cow::Borrowed(head);
    }
    // A caller can build its next transition from the prior proposal. The stored
    // head's checkpoint metadata remains authoritative in that case.
    let mut updated = head.clone();
    updated.history_checkpoint = path;
    updated.staged_a5_checkpoint_epoch = staged_epoch;
    Cow::Owned(updated)
}

async fn create_checkpoint<S: ObjectStore>(
    store: &S,
    head: &PartitionHead,
    path: &ObjectPath,
    latest: Epoch,
    checkpoint: &Checkpoint,
) -> Result<(), CoordError> {
    let body = serde_json::to_vec(checkpoint)
        .map(Bytes::from)
        .map_err(|err| CoordError::Codec(format!("encode owner history checkpoint: {err}")))?;
    if body.len() > MAX_COORD_JSON_BYTES {
        return Err(CoordError::Codec(
            "owner history checkpoint is too large".into(),
        ));
    }
    let ambiguous = match store.put(path, body, PutMode::Create).await {
        Ok(_) => return Ok(()),
        Err(StoreError::AlreadyExists(_) | StoreError::Precondition(_)) => None,
        Err(StoreError::Indeterminate(msg)) => Some(msg),
        Err(err) => return Err(err.into()),
    };
    let existing =
        store
            .get(path, Some(coord_read_range()))
            .await
            .map_err(|err| match ambiguous {
                Some(msg) => CoordError::AmbiguousWrite(format!(
                    "checkpoint {path} create was indeterminate: {msg}; read-back failed: {err}"
                )),
                None => err.into(),
            })?;
    if Checkpoint::decode(&existing.bytes, head, latest)? != *checkpoint {
        return Err(CoordError::InvalidTransition(format!(
            "owner history checkpoint {path} contains conflicting entries"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
