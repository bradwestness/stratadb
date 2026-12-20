//! Merges original uploads and recovered copies from planned, sealed streams.

use std::collections::{BTreeMap, btree_map::Entry};

use strata_substrate::{LogDevice, LogEntry, LogPoint, LogPosition, LogReplayAnchor, ObjectStore};

use crate::archive::{
    ArchiveReadError, FencedReplayError, FencedReplayStep, ReplayError, TakeoverSnapshot,
};
use crate::repl::{ReplicaState, estimated_entry_wire_bytes};

use super::reclaimed_overlap::ReplayOverlap;
use super::replay_budget::CanonicalReadBudget;
use super::{
    FencedRecoverySource, FencedRestoreError, MAX_PLANNED_RESTORE_SLOTS, PLANNED_RESTORE_PASSES,
    ReplayBudget, VerifiedPrefix,
};

pub(in crate::repl) fn uses_planned_sources<S>(sources: &[FencedRecoverySource<'_, S>]) -> bool {
    sources.iter().any(|source| source.upload_epoch.is_some())
}

pub(super) async fn verify_prefix<'a, S: ObjectStore>(
    snapshot: &'a TakeoverSnapshot<'a, S>,
    sources: &[FencedRecoverySource<'a, S>],
    local: &ReplicaState,
    log: &impl LogDevice,
    anchor: LogPoint,
) -> Result<VerifiedPrefix, FencedRestoreError> {
    let mut candidates = BTreeMap::new();
    let mut budget = ReplayBudget::default();
    let canonical_slots = reserve_sealed_slots(sources)?;
    let mut remaining_slots = canonical_slots;
    let attachment = scan(
        snapshot,
        sources,
        ReplayOverlap::new(snapshot, local, log).await?,
        anchor,
        &mut remaining_slots,
        conflict,
        async |entry| {
            match candidates.entry(entry.position) {
                Entry::Vacant(slot) => {
                    budget.add(estimated_entry_wire_bytes(&entry))?;
                    slot.insert(entry);
                }
                Entry::Occupied(slot) if slot.get() == &entry => {}
                Entry::Occupied(_) => return Err(conflict(entry.position)),
            }
            Ok(())
        },
    )
    .await?;
    let second_pass_slots = canonical_slots - remaining_slots;
    let remaining_slots =
        remaining_slots
            .checked_sub(second_pass_slots)
            .ok_or(FencedReplayError::Replay(ReplayError::Archive(
                ArchiveReadError::SlotReadLimit,
            )))?;
    let mut through = anchor;
    let mut entries = Vec::with_capacity(candidates.len());
    for entry in candidates.into_values() {
        if through.position.0.checked_add(1) != Some(entry.position.0) {
            return Err(FencedRestoreError::IncompleteRange {
                required: LogPosition(entry.position.0 - 1),
                actual: through.position,
            });
        }
        through = LogPoint {
            position: entry.position,
            epoch: entry.epoch,
        };
        entries.push(entry);
    }
    for source in sources {
        source.verify_range_end(through)?;
    }
    Ok(VerifiedPrefix {
        anchor,
        through,
        entries,
        canonical_reads: CanonicalReadBudget::new(Some(remaining_slots)).into(),
        second_pass_slots,
        attachment,
        checkpoint_plan: snapshot.checkpoint_plan.clone(),
    })
}

/// Read every seal again and compare candidates before staging the merged prefix.
pub(super) async fn verify_second_pass<'a, S: ObjectStore>(
    snapshot: &'a TakeoverSnapshot<'a, S>,
    sources: &[FencedRecoverySource<'a, S>],
    local: &ReplicaState,
    log: &impl LogDevice,
    prefix: &VerifiedPrefix,
) -> Result<Option<LogReplayAnchor>, FencedRestoreError> {
    let VerifiedPrefix {
        anchor,
        ref entries,
        ..
    } = *prefix;
    let mut remaining_slots = prefix.second_pass_slots;
    let mut seen = vec![false; entries.len()];
    let attachment = scan(
        snapshot,
        sources,
        ReplayOverlap::new(snapshot, local, log).await?,
        anchor,
        &mut remaining_slots,
        |_| FencedRestoreError::ReplayChanged,
        async |entry| {
            let offset = entry.position.0 - anchor.position.0 - 1;
            let index = usize::try_from(offset).map_err(|_| FencedRestoreError::ReplayChanged)?;
            if entries.get(index) != Some(&entry) {
                return Err(FencedRestoreError::ReplayChanged);
            }
            seen[index] = true;
            Ok(())
        },
    )
    .await?;
    if seen.contains(&false) {
        return Err(FencedRestoreError::ReplayChanged);
    }
    if attachment != prefix.attachment {
        return Err(crate::repl::ReplError::ReplayAnchorChanged.into());
    }
    Ok(attachment)
}

async fn scan<'a, S: ObjectStore>(
    snapshot: &'a TakeoverSnapshot<'a, S>,
    sources: &[FencedRecoverySource<'a, S>],
    mut overlap: ReplayOverlap<'a, '_, S, impl LogDevice>,
    anchor: LogPoint,
    remaining_slots: &mut u64,
    conflict: impl Fn(LogPosition) -> FencedRestoreError,
    mut visit: impl AsyncFnMut(LogEntry) -> Result<(), FencedRestoreError>,
) -> Result<Option<LogReplayAnchor>, FencedRestoreError> {
    for source in sources {
        let epoch = source
            .upload_epoch
            .ok_or(FencedRestoreError::InvalidTakeover)?;
        let mut replay = source.open(snapshot, anchor).await?;
        loop {
            match replay
                .next_checking_overlap(Some(epoch), async |_| true)
                .await?
            {
                FencedReplayStep::Entry(entry) if entry.position <= anchor.position => {
                    if !overlap.matches(&entry, remaining_slots).await? {
                        return Err(conflict(entry.position));
                    }
                }
                FencedReplayStep::Entry(entry) => visit(entry).await?,
                FencedReplayStep::Continue => tokio::task::yield_now().await,
                FencedReplayStep::Complete { .. } => break,
            }
        }
    }
    overlap.finish(remaining_slots).await
}

fn reserve_sealed_slots<S: ObjectStore>(
    sources: &[FencedRecoverySource<'_, S>],
) -> Result<u64, FencedReplayError> {
    // Reserve both sealed scans, including their fences, before any canonical reads.
    let mut remaining = MAX_PLANNED_RESTORE_SLOTS;
    for source in sources {
        let slots = source
            .cursor
            .sealed_slot_count()
            .ok_or(FencedReplayError::Unsealed)?;
        remaining = remaining
            .checked_sub(slots.saturating_mul(PLANNED_RESTORE_PASSES))
            .ok_or(FencedReplayError::Read(ArchiveReadError::SlotReadLimit))?;
    }
    Ok(remaining)
}

fn conflict(position: LogPosition) -> FencedRestoreError {
    FencedReplayError::Replay(ReplayError::JournalChain(position)).into()
}
