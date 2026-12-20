//! Verifies the bounded replay suffix and selects the exact live watermark it covers.

use std::collections::{BTreeMap, BTreeSet};

use strata_substrate::{
    Epoch, LogEntry, LogPoint, LogPosition, ObjectPath, ObjectStore, VersionToken,
};

use crate::archive::recovery_plan::Range;
use crate::archive::{
    ArchivePartition, ArchiveReadError, FencedReplayError, SealedPlanError, TakeoverSnapshot,
    segment_path_in,
};
use crate::coord::{PartitionHead, RetentionClass};
use crate::repl::{FencedRestoreError, MAX_PLANNED_RESTORE_SLOTS};

use super::{
    ClaimSuffix, ReclaimedBudget, SlotWalk, SuffixBudget, TakeoverPreparationError, Terminal,
    discover_classes, slot_budget,
};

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
        if snapshot
            .checkpoint_retention
            .is_some_and(|policy| !policy.allows(range.epoch, class))
        {
            return Err(TakeoverPreparationError::UnknownRetentionClass(range.epoch).into());
        }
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
