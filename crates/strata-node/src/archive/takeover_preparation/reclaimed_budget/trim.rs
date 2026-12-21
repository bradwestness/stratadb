//! Verifies the bounded replay suffix and selects the exact live watermark it covers.

use std::collections::{BTreeMap, BTreeSet};

use strata_substrate::{
    Epoch, LogEntry, LogPoint, LogPosition, ObjectPath, ObjectStore, VersionToken,
};

use crate::archive::recovery_plan::Range;
use crate::archive::{
    ArchiveIncarnation, ArchivePartition, ArchiveReadError, FencedReplayError, SealedPlanError,
    TakeoverSnapshot, segment_path_in,
};
use crate::coord::{PartitionHead, RetentionClass};
use crate::repl::{FencedRestoreError, MAX_PLANNED_RESTORE_SLOTS, PLANNED_RESTORE_PASSES};

use super::{
    ClaimSuffix, ReclaimedBudget, SlotWalk, SuffixBudget, TakeoverPreparationError, Terminal,
    discover_classes, slot_budget,
};

/// Budgets the stream a same-boot shared shrink will carry into protected recovery.
pub(crate) async fn verify_quorum_trim_replay_budget(
    snapshot: &TakeoverSnapshot<'_, impl ObjectStore>,
    barrier: LogPosition,
    tip: LogPoint,
    restart_floor: LogPoint,
    cut: LogPosition,
    scan_reads: u64,
    reserved: u64,
) -> Result<(), FencedRestoreError> {
    let head = snapshot.head();
    if tip.epoch != head.epoch || tip.position < barrier {
        return Err(FencedRestoreError::UnarchivedQuorumTip(tip));
    }
    require_trim_class(snapshot, head.epoch, head.retention_class)?;
    let anchor = std::cmp::max_by_key(
        restart_floor,
        LogPoint {
            position: barrier,
            epoch: head.epoch,
        },
        |point| point.position,
    );
    // The checkpoint is at least as recent as the retained quorum barrier.
    // Older incarnations cannot contribute to its suffix. Charge the current
    // physical stream from slot one, since a shrink can reuse this uploader.
    let range = Range {
        incarnation: ArchiveIncarnation {
            node_id: head.owner.clone(),
            node_epoch: head.owner_node_epoch,
        },
        epoch: head.epoch,
        barrier,
        through: None,
    };
    // Leave room for the shrink's barrier in addition to the terminal slot.
    let reserved = slot_budget(reserved, PLANNED_RESTORE_PASSES)?;
    let mut scan = SlotWalk {
        budget: ReclaimedBudget { cut, scan_reads },
        remaining: MAX_PLANNED_RESTORE_SLOTS - reserved,
        previous: None,
        read_pending_trim_frames: false,
    };
    let mut retained = SuffixBudget::default();
    let mut covered = LogPosition(barrier.0.saturating_sub(1));
    let terminal = scan
        .inspect(snapshot, anchor, &range, head.retention_class, |entry| {
            if entry.epoch == head.epoch && covered.0.checked_add(1) == Some(entry.position.0) {
                covered = entry.position;
            }
            retained
                .charge(anchor, entry)
                .map_err(FencedRestoreError::from)
        })
        .await?;
    // The empty slot can become the shrink barrier only after every retained
    // quorum record has landed. Queued or uncommitted entries may need more slots.
    if covered >= tip.position && matches!(terminal, Terminal::Gap(_)) {
        Ok(())
    } else {
        Err(FencedRestoreError::UnarchivedQuorumTip(tip))
    }
}

/// Charges the current stream lengths and overlap rereads without fencing the live uploader.
pub(crate) async fn verify_trim_replay_budget(
    snapshot: &TakeoverSnapshot<'_, impl ObjectStore>,
    anchor: LogPoint,
    cut: LogPosition,
    scan_reads: u64,
    reserved: u64,
    historical_classes: BTreeMap<Epoch, BTreeSet<RetentionClass>>,
) -> Result<TrimReplay, FencedRestoreError> {
    let mut scan = SlotWalk {
        budget: ReclaimedBudget { cut, scan_reads },
        remaining: MAX_PLANNED_RESTORE_SLOTS - slot_budget(0, reserved)?,
        previous: None,
        read_pending_trim_frames: snapshot.head().uses_shared_a5()
            && snapshot.follows_acknowledgements(),
    };
    let (discovery, classes) = discover_classes(snapshot, anchor, historical_classes).await?;
    let requirements = discovery
        .required_uploads()
        .ok_or(TakeoverPreparationError::Incomplete)?;
    let mut retained = SuffixBudget::default();
    let shared = snapshot.head().uses_shared_a5();
    let mut suffix = ClaimSuffix::default();
    let mut live_gap = None;
    for (range, requirement) in discovery.planner().ranges().iter().rev().zip(requirements) {
        for class in classes.select(&requirement, shared)? {
            let terminal = scan
                .inspect_trim(snapshot, anchor, range, class, &mut retained, &mut suffix)
                .await?;
            if shared && range.epoch == snapshot.head().epoch {
                live_gap = active_gap(snapshot.head(), terminal)?;
            }
        }
    }
    // All physical scans are complete. An acknowledgement-only successor can
    // use the accumulated suffix if its entire watermark is already covered.
    let observed = snapshot
        .observe_current()
        .await
        .map_err(SealedPlanError::from)?;
    let watermark = shared
        .then(|| {
            observed
                .0
                .acknowledged_a5_position()
                .ok_or(FencedRestoreError::MissingA5Watermark)
        })
        .transpose()?;
    let suffix = suffix.finish_trim(anchor.position, watermark)?;
    Ok(TrimReplay {
        suffix,
        observed,
        live_gap,
    })
}

impl SlotWalk {
    async fn inspect_trim(
        &mut self,
        snapshot: &TakeoverSnapshot<'_, impl ObjectStore>,
        anchor: LogPoint,
        range: &Range,
        class: RetentionClass,
        retained: &mut SuffixBudget,
        suffix: &mut ClaimSuffix,
    ) -> Result<Terminal, FencedRestoreError> {
        require_trim_class(snapshot, range.epoch, class)?;
        self.inspect(snapshot, anchor, range, class, |entry| {
            if snapshot.head().uses_shared_a5() {
                suffix.record(anchor.position, LogPosition(u64::MAX), entry)?;
            }
            retained
                .charge(anchor, entry)
                .map_err(FencedRestoreError::from)
        })
        .await
    }
}

fn require_trim_class(
    snapshot: &TakeoverSnapshot<'_, impl ObjectStore>,
    epoch: Epoch,
    class: RetentionClass,
) -> Result<(), TakeoverPreparationError> {
    if snapshot
        .checkpoint_retention
        .is_some_and(|policy| !policy.allows(epoch, class))
    {
        return Err(TakeoverPreparationError::UnknownRetentionClass(epoch));
    }
    Ok(())
}

fn active_gap(
    head: &PartitionHead,
    terminal: Terminal,
) -> Result<Option<ObjectPath>, FencedRestoreError> {
    let Terminal::Gap(sequence) = terminal else {
        return Ok(None);
    };
    let partition = ArchivePartition::parse(&head.partition_id).ok_or_else(|| {
        SealedPlanError::from(FencedReplayError::from(ArchiveReadError::PartitionId))
    })?;
    segment_path_in(
        Some(&partition),
        head.generation,
        head.retention_class,
        &head.owner,
        head.owner_node_epoch,
        sequence,
    )
    .map(Some)
    .map_err(|error| SealedPlanError::from(FencedReplayError::from(error)).into())
}

impl ClaimSuffix {
    fn finish_trim(
        mut self,
        floor: LogPosition,
        watermark: Option<LogPosition>,
    ) -> Result<Vec<LogEntry>, FencedRestoreError> {
        if let Some(through) = watermark
            && let Some(after) = through.0.checked_add(1)
        {
            self.entries.split_off(&LogPosition(after));
        }
        // Only unique positions in (floor, through] remain in the map.
        if let Some(through) = watermark
            && self.entries.len() as u64 != through.0.saturating_sub(floor.0)
        {
            return Err(FencedRestoreError::ArchiveFenceCoverage(through));
        }
        Ok(self.entries.into_values().collect())
    }
}

pub(crate) struct TrimReplay {
    pub(crate) suffix: Vec<LogEntry>,
    pub(crate) observed: (PartitionHead, VersionToken),
    pub(crate) live_gap: Option<ObjectPath>,
}
