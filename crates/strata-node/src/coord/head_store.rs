//! Conditional object-store CAS operations for partition head records and `A6` archive fences
//! (`OS1`/`OS2`/`OS3`/`OS10`).

use std::ops::ControlFlow;

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use strata_substrate::{Epoch, ObjectPath, ObjectStore, PutMode, StoreError, VersionToken};

use crate::object_io::MetadataIo;

use super::error::{CoordError, MAX_COORD_JSON_BYTES, coord_read_range, validate_segment_id};
use super::head::{ArchiveFenceRef, PartitionHead, archive_fence_path, head_path};
use super::head_retirement::HeadRecord;
use super::owner_history::checkpoint_evicted_history;
use super::{PartitionState, TierProfile};

/// Result of a conditional CAS update on a partition head record.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HeadCasOutcome {
    /// The durably committed head and its token. The head can include a new checkpoint
    /// reference, so use this head for subsequent transitions.
    Committed {
        head: PartitionHead,
        token: VersionToken,
    },
    /// Another writer updated the head record concurrently; returns the latest authoritative state.
    Conflict {
        current: PartitionHead,
        token: VersionToken,
    },
}

/// Creates a brand-new partition head record via create-only put (`OS1`), resolving
/// `StoreError::Indeterminate` by verifying whether our exact `write_nonce` landed.
pub async fn create_head<S: ObjectStore>(
    store: &S,
    head: &PartitionHead,
) -> Result<VersionToken, CoordError> {
    if head.archived_journal_cut.is_some() {
        return Err(CoordError::InvalidTransition(
            "initial head cannot pin a journal cut".into(),
        ));
    }
    let path = head_path(&head.partition_id)?;
    let body = head.to_json_bytes()?;
    match store.put(&path, body, PutMode::Create).await {
        Ok(stored) => Ok(stored.token),
        Err(StoreError::AlreadyExists(_)) => {
            Err(CoordError::HeadAlreadyExists(head.partition_id.clone()))
        }
        Err(StoreError::Indeterminate(msg)) => match load_head(store, &head.partition_id).await {
            Ok((current, token)) => {
                if current == *head {
                    return Ok(token);
                }
                Err(CoordError::HeadAlreadyExists(head.partition_id.clone()))
            }
            Err(err @ (CoordError::Codec(_) | CoordError::InvalidId { .. })) => Err(err),
            Err(_) => Err(CoordError::AmbiguousWrite(msg)),
        },
        Err(err) => Err(CoordError::Store(err)),
    }
}

/// Loads and validates the current partition head record and its [`VersionToken`].
pub async fn load_head<S: ObjectStore>(
    store: &S,
    partition_id: &str,
) -> Result<(PartitionHead, VersionToken), CoordError> {
    load_head_with_mode(store, partition_id, MetadataIo::Direct).await
}

/// Loads the current head through the store's cancellable durable readback path.
pub async fn load_head_for_readback(
    store: &impl ObjectStore,
    partition_id: &str,
) -> Result<(PartitionHead, VersionToken), CoordError> {
    load_head_with_mode(store, partition_id, MetadataIo::Background).await
}

pub(crate) async fn load_head_with_mode(
    store: &impl ObjectStore,
    partition_id: &str,
    mode: MetadataIo,
) -> Result<(PartitionHead, VersionToken), CoordError> {
    let record = read_head_record(store, partition_id, mode).await?;
    let token = record.token().clone();
    Ok((record.head, token))
}

pub(super) async fn load_head_record<S: ObjectStore>(
    store: &S,
    partition_id: &str,
) -> Result<HeadRecord, CoordError> {
    read_head_record(store, partition_id, MetadataIo::Direct).await
}

async fn read_head_record(
    store: &impl ObjectStore,
    partition_id: &str,
    mode: MetadataIo,
) -> Result<HeadRecord, CoordError> {
    let path = head_path(partition_id)?;
    let obj = mode
        .get(store, &path, Some(coord_read_range()))
        .await
        .map_err(|err| match err {
            StoreError::NotFound(_) => CoordError::HeadNotFound(partition_id.to_owned()),
            other => CoordError::Store(other),
        })?;
    let record = HeadRecord::decode(obj)?;
    if record.head.partition_id != partition_id {
        return Err(CoordError::Codec(format!(
            "head partition_id {:?} does not match path {partition_id:?}",
            record.head.partition_id
        )));
    }
    Ok(record)
}

/// Conditionally updates a partition head record (`OS2`/`OS3`). Readback resolves
/// precondition conflicts and checks the attempted head and physical token after
/// an indeterminate write.
pub async fn cas_update_head<S: ObjectStore>(
    store: &S,
    expected_token: &VersionToken,
    next: &PartitionHead,
) -> Result<HeadCasOutcome, CoordError> {
    cas_update_head_checked(store, expected_token, next, async || Ok(())).await
}

/// Runs an authority check after all head preflight I/O and before submitting the CAS.
pub(crate) async fn cas_update_head_checked<S: ObjectStore, R: From<CoordError>>(
    store: &S,
    expected_token: &VersionToken,
    next: &PartitionHead,
    before_submit: impl AsyncFnOnce() -> Result<(), R>,
) -> Result<HeadCasOutcome, R> {
    match prepare_head_update(store, expected_token, next).await? {
        ControlFlow::Continue(update) => Box::pin(update.commit(store, before_submit)).await,
        ControlFlow::Break(conflict) => Ok(conflict),
    }
}

/// Verifies the base token and completes checkpoint I/O and head encoding before the CAS.
pub(super) async fn prepare_head_update<S: ObjectStore>(
    store: &S,
    expected_token: &VersionToken,
    next: &PartitionHead,
) -> Result<ControlFlow<HeadCasOutcome, PreparedHeadUpdate>, CoordError> {
    next.validate()?;
    let record = load_head_record(store, &next.partition_id).await?;
    let token = record.token().clone();
    if token != *expected_token {
        return Ok(ControlFlow::Break(HeadCasOutcome::Conflict {
            current: record.head,
            token,
        }));
    }
    validate_head_transition(&record.head, next)?;
    prepare_head_body(store, record, next)
        .await
        .map(ControlFlow::Continue)
}

pub(super) async fn prepare_head_body(
    store: &impl ObjectStore,
    record: HeadRecord,
    next: &PartitionHead,
) -> Result<PreparedHeadUpdate, CoordError> {
    let next = checkpoint_evicted_history(store, &record.head, next).await?;
    Ok(PreparedHeadUpdate {
        path: head_path(&next.partition_id)?,
        body: next.to_json_bytes()?,
        next: next.into_owned(),
        base: record,
    })
}

fn validate_head_transition(
    current: &PartitionHead,
    next: &PartitionHead,
) -> Result<(), CoordError> {
    validate_head_progress(current, next)?;
    if next.epoch > current.epoch && next.activated {
        return Err(CoordError::InvalidTransition(
            "a successor epoch must start unactivated".into(),
        ));
    }
    if next.epoch == current.epoch && current.activated && !next.activated {
        return Err(CoordError::InvalidTransition(
            "an activated epoch cannot become unactivated".into(),
        ));
    }
    validate_sealed_claim_transition(current, next)?;
    current.validate_shared_a5_transition(next)?;
    if current.retention_class != next.retention_class
        && (current.acknowledged_a5_position().is_some()
            || current.pending_archive_next_seq() > 1
            || current.sealed_recovery_required)
    {
        return Err(CoordError::InvalidTransition(
            "retention class must stay fixed while A5 archive recovery depends on it".into(),
        ));
    }
    validate_pending_archive_watermark(current, next)
}

fn validate_head_progress(current: &PartitionHead, next: &PartitionHead) -> Result<(), CoordError> {
    if next.revision <= current.revision {
        return Err(CoordError::InvalidTransition(
            "head transition must advance the revision".into(),
        ));
    }
    if current.generation != next.generation || next.epoch < current.epoch {
        return Err(CoordError::InvalidTransition(
            "head transition cannot change generation or regress epoch".into(),
        ));
    }
    if current.archived_journal_cut != next.archived_journal_cut {
        return Err(CoordError::InvalidTransition(
            "head transition must preserve its pinned journal cut".into(),
        ));
    }
    Ok(())
}

fn validate_sealed_claim_transition(
    current: &PartitionHead,
    next: &PartitionHead,
) -> Result<(), CoordError> {
    if !current.sealed_recovery_required {
        return Ok(());
    }
    if next.epoch == current.epoch {
        if (next.sealed_recovery_required || next.acknowledged_a5_position().is_some())
            && next.owner == current.owner
            && next.owner_node_epoch == current.owner_node_epoch
        {
            return Ok(());
        }
    } else if next.sealed_recovery_required
        && next.epoch.0 - 1 == current.epoch.0
        && next
            .owner_history
            .get(&current.epoch.0)
            .is_some_and(super::metadata::OwnerHistoryEntry::is_abandoned)
    {
        return Ok(());
    }
    Err(CoordError::SealedRecoveryRequired {
        epoch: current.epoch,
    })
}

fn validate_pending_archive_watermark(
    current: &PartitionHead,
    next: &PartitionHead,
) -> Result<(), CoordError> {
    if continues_a5_epoch(current, next)
        && current.acknowledged_a5_position() > next.acknowledged_a5_position()
    {
        return Err(CoordError::InvalidTransition(
            "same-epoch transition cannot lower the published A5 watermark".into(),
        ));
    }
    if !current.activated && next.activated && current.pending_archive_next_seq() > 1 {
        let barrier = next
            .owner_history
            .get(&next.epoch.0)
            .and_then(|entry| entry.first_position)
            .ok_or_else(|| {
                CoordError::InvalidTransition(
                    "activation must record its barrier for the pending A5 archive watermark"
                        .into(),
                )
            })?;
        return current.require_archive_barrier(barrier);
    }
    if next.tier_profile == TierProfile::Full {
        let required = if next.epoch > current.epoch {
            current
                .carry_archive_fence()?
                .map_or(1, |fence| fence.next_seq)
        } else {
            current.pending_archive_next_seq()
        };
        if !next.activated && next.pending_archive_next_seq().max(1) < required {
            return Err(CoordError::InvalidTransition(
                "an unactivated successor must preserve the pending A5 archive watermark".into(),
            ));
        }
    }
    Ok(())
}

fn continues_a5_epoch(current: &PartitionHead, next: &PartitionHead) -> bool {
    current.epoch == next.epoch
        && next.state == PartitionState::Active
        && next.tier_profile == TierProfile::Full
        && next.degraded
}

pub(super) struct PreparedHeadUpdate {
    path: ObjectPath,
    body: Bytes,
    next: PartitionHead,
    base: HeadRecord,
}

impl PreparedHeadUpdate {
    pub(super) async fn commit<S: ObjectStore, R: From<CoordError>>(
        self,
        store: &S,
        before_submit: impl AsyncFnOnce() -> Result<(), R>,
    ) -> Result<HeadCasOutcome, R> {
        let update = self.resolve(store).await?;
        before_submit().await?;
        Ok(update.submit(store).await?)
    }

    pub(super) async fn resolve<S: ObjectStore>(
        self,
        store: &S,
    ) -> Result<ResolvedHeadUpdate, CoordError> {
        self.base.before_update(store, &self.next).await?;
        Ok(ResolvedHeadUpdate(self))
    }
}

pub(super) struct ResolvedHeadUpdate(PreparedHeadUpdate);

impl ResolvedHeadUpdate {
    pub(super) async fn submit<S: ObjectStore>(
        self,
        store: &S,
    ) -> Result<HeadCasOutcome, CoordError> {
        let PreparedHeadUpdate {
            path,
            body,
            next,
            base,
        } = self.0;
        let expected_token = base.physical_token;
        match store
            .put(&path, body, PutMode::Update(expected_token.clone()))
            .await
        {
            Ok(stored) => Ok(HeadCasOutcome::Committed {
                head: next,
                token: stored.token,
            }),
            Err(StoreError::Precondition(conflict_path)) => {
                match load_head(store, &next.partition_id).await {
                    Ok((current, token)) => Ok(HeadCasOutcome::Conflict { current, token }),
                    Err(err @ (CoordError::Codec(_) | CoordError::InvalidId { .. })) => Err(err),
                    Err(err) => Err(CoordError::AmbiguousWrite(format!(
                        "precondition conflict on {conflict_path} could not be resolved: {err}"
                    ))),
                }
            }
            Err(StoreError::Indeterminate(msg)) => {
                resolve_indeterminate_head(store, &next, &expected_token, msg).await
            }
            Err(err) => Err(CoordError::Store(err)),
        }
    }
}

async fn resolve_indeterminate_head(
    store: &impl ObjectStore,
    next: &PartitionHead,
    expected_physical_token: &VersionToken,
    message: String,
) -> Result<HeadCasOutcome, CoordError> {
    match load_head_record(store, &next.partition_id).await {
        Ok(record) => {
            let token = record.token().clone();
            if record.head == *next {
                return Ok(HeadCasOutcome::Committed {
                    head: record.head,
                    token,
                });
            }
            if &record.physical_token != expected_physical_token {
                return Ok(HeadCasOutcome::Conflict {
                    current: record.head,
                    token,
                });
            }
            Err(CoordError::AmbiguousWrite(message))
        }
        Err(err @ (CoordError::Codec(_) | CoordError::InvalidId { .. })) => Err(err),
        Err(_) => Err(CoordError::AmbiguousWrite(message)),
    }
}

#[derive(Serialize, Deserialize)]
struct ArchiveFenceRecord {
    survivor_node: String,
    next_seq: u64,
    fenced_by: String,
    epoch: u64,
}

/// Places a create-only archive fence object for a dead degraded RF-1 survivor (`A6`).
pub async fn place_archive_fence<S: ObjectStore>(
    store: &S,
    partition_id: &str,
    fence: &ArchiveFenceRef,
    claimed_by: &str,
    new_epoch: Epoch,
) -> Result<(), CoordError> {
    validate_segment_id(claimed_by)?;
    let path = archive_fence_path(
        partition_id,
        &fence.survivor_node,
        new_epoch,
        fence.next_seq,
    )?;
    let record = ArchiveFenceRecord {
        survivor_node: fence.survivor_node.clone(),
        next_seq: fence.next_seq,
        fenced_by: claimed_by.to_owned(),
        epoch: new_epoch.0,
    };
    let encoded = serde_json::to_vec(&record)
        .map_err(|e| CoordError::Codec(format!("encode archive fence: {e}")))?;
    if encoded.len() > MAX_COORD_JSON_BYTES {
        return Err(CoordError::Codec(format!(
            "archive fence exceeds {MAX_COORD_JSON_BYTES} bytes"
        )));
    }
    let body = Bytes::from(encoded);
    match store.put(&path, body, PutMode::Create).await {
        Ok(_) => Ok(()),
        Err(StoreError::AlreadyExists(_)) => {
            verify_existing_archive_fence(store, &path, fence, new_epoch).await
        }
        Err(StoreError::Indeterminate(msg)) => {
            match verify_existing_archive_fence(store, &path, fence, new_epoch).await {
                Ok(()) => Ok(()),
                Err(err @ (CoordError::Codec(_) | CoordError::InvalidId { .. })) => Err(err),
                Err(_) => Err(CoordError::AmbiguousWrite(msg)),
            }
        }
        Err(err) => Err(CoordError::Store(err)),
    }
}

async fn verify_existing_archive_fence<S: ObjectStore>(
    store: &S,
    path: &ObjectPath,
    fence: &ArchiveFenceRef,
    new_epoch: Epoch,
) -> Result<(), CoordError> {
    let obj = store.get(path, Some(coord_read_range())).await?;
    if obj.bytes.len() > MAX_COORD_JSON_BYTES {
        return Err(CoordError::Codec(format!(
            "archive fence {path} exceeds {MAX_COORD_JSON_BYTES} bytes"
        )));
    }
    let existing: ArchiveFenceRecord = serde_json::from_slice(&obj.bytes)
        .map_err(|e| CoordError::Codec(format!("decode archive fence {path}: {e}")))?;
    if existing.survivor_node != fence.survivor_node
        || existing.next_seq != fence.next_seq
        || existing.epoch < new_epoch.0
    {
        return Err(CoordError::Codec(format!(
            "existing archive fence {path} mismatches expected ({}, seq={}, epoch>={})",
            fence.survivor_node, fence.next_seq, new_epoch.0
        )));
    }
    Ok(())
}
