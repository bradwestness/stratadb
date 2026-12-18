//! Merges original uploads and recovered copies from planned, sealed streams.

use std::collections::{BTreeMap, btree_map::Entry};

use strata_substrate::{LogEntry, LogPoint, LogPosition, ObjectStore};

use crate::archive::{FencedReplayError, FencedReplayStep, ReplayError, TakeoverSnapshot};
use crate::repl::{ReplicaState, estimated_entry_wire_bytes};

use super::{FencedRecoverySource, FencedRestoreError, ReplayBudget, VerifiedPrefix};

pub(super) fn uses_planned_sources<S>(sources: &[FencedRecoverySource<'_, S>]) -> bool {
    sources.iter().any(|source| source.upload_epoch.is_some())
}

pub(super) async fn verify_prefix<'a, S: ObjectStore>(
    snapshot: &'a TakeoverSnapshot<'a, S>,
    sources: &[FencedRecoverySource<'a, S>],
    local: &ReplicaState,
    anchor: LogPoint,
) -> Result<VerifiedPrefix, FencedRestoreError> {
    let mut candidates = BTreeMap::new();
    let mut budget = ReplayBudget::default();
    scan(snapshot, sources, anchor, async |entry| {
        if entry.position <= anchor.position {
            return if local.matches_entry(&entry).await {
                Ok(())
            } else {
                Err(conflict(entry.position))
            };
        }
        match candidates.entry(entry.position) {
            Entry::Vacant(slot) => {
                budget.add(estimated_entry_wire_bytes(&entry))?;
                slot.insert(entry);
            }
            Entry::Occupied(slot) if slot.get() == &entry => {}
            Entry::Occupied(_) => return Err(conflict(entry.position)),
        }
        Ok(())
    })
    .await?;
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
    })
}

/// Read every seal again and compare candidates before staging the merged prefix.
pub(super) async fn verify_second_pass<'a, S: ObjectStore>(
    snapshot: &'a TakeoverSnapshot<'a, S>,
    sources: &[FencedRecoverySource<'a, S>],
    local: &ReplicaState,
    anchor: LogPoint,
    entries: &[LogEntry],
) -> Result<(), FencedRestoreError> {
    let mut seen = vec![false; entries.len()];
    scan(snapshot, sources, anchor, async |entry| {
        if entry.position <= anchor.position {
            return if local.matches_entry(&entry).await {
                Ok(())
            } else {
                Err(FencedRestoreError::ReplayChanged)
            };
        }
        let offset = entry.position.0 - anchor.position.0 - 1;
        let index = usize::try_from(offset).map_err(|_| FencedRestoreError::ReplayChanged)?;
        if entries.get(index) != Some(&entry) {
            return Err(FencedRestoreError::ReplayChanged);
        }
        seen[index] = true;
        Ok(())
    })
    .await?;
    if seen.contains(&false) {
        return Err(FencedRestoreError::ReplayChanged);
    }
    Ok(())
}

async fn scan<'a, S: ObjectStore>(
    snapshot: &'a TakeoverSnapshot<'a, S>,
    sources: &[FencedRecoverySource<'a, S>],
    anchor: LogPoint,
    mut visit: impl AsyncFnMut(LogEntry) -> Result<(), FencedRestoreError>,
) -> Result<(), FencedRestoreError> {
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
                FencedReplayStep::Entry(entry) => visit(entry).await?,
                FencedReplayStep::Continue => tokio::task::yield_now().await,
                FencedReplayStep::Complete { .. } => break,
            }
        }
    }
    Ok(())
}

fn conflict(position: LogPosition) -> FencedRestoreError {
    FencedReplayError::Replay(ReplayError::JournalChain(position)).into()
}
