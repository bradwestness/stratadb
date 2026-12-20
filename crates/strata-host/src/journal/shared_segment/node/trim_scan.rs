//! Read-only trim verification against a captured confirmed boundary.

use std::cell::Cell;
use std::collections::{BTreeMap, VecDeque};
use std::fs::Metadata;
use std::num::NonZeroU64;
use std::sync::{Arc, RwLock, Weak};

use strata_substrate::{LogError, LogPoint, LogPosition};

use crate::journal::segment_names::active_name;

use super::super::active_scan::visit_prefix;
use super::super::directory::{LockedDirectory, PinnedDirectory, same_file_version, same_inode};
use super::super::promises::PromiseStore;
use super::super::trim::{PlanError, PlanFrontiers, plan_oldest, verify_surviving_suffix};
use super::super::{
    JournalBase, JournalBases, SealedFoldTarget, SealedSegment, SegmentRecord, open_segment_file,
    segment_io,
};
use super::{JournalTrimPlan, NodeJournal, SealedVersion, sealed_history_poisoned};

pub(in crate::journal::shared_segment) struct TrimSnapshot {
    journal: PinnedDirectory,
    owner: Weak<LockedDirectory>,
    first: SealedVersion,
    sealed: Arc<RwLock<VecDeque<SealedVersion>>>,
    rewrite_revision: u64,
    pub(in crate::journal::shared_segment) allow_appends: bool,
    active: NonZeroU64,
    version: Metadata,
    corrupt_sealed: Cell<Option<NonZeroU64>>,
    failed_active_read: Cell<bool>,
    promises: PromiseStore,
    promise_revision: u64,
    failed_promise_read: Cell<bool>,
    pub(super) committed: Option<JournalBases>,
}

impl NodeJournal {
    pub(in crate::journal::shared_segment) fn trim_snapshot(
        &self,
        max_retained_segments: usize,
    ) -> Result<Option<TrimSnapshot>, LogError> {
        self.check_writable()?;
        let sealed = self.sealed.read().map_err(|_| sealed_history_poisoned())?;
        let Some(first) = sealed.front() else {
            return Ok(None);
        };
        let retained_count = sealed.len() - 1;
        if retained_count > max_retained_segments {
            return Err(LogError::Io(format!(
                "shared journal trim retained-segment budget exceeded: {retained_count} exceeds {max_retained_segments}"
            )));
        }
        let current = self.current()?;
        let version = current.segment.confirmed_version()?.clone();
        Ok(Some(TrimSnapshot {
            version,
            journal: self.journal.pin_reader()?,
            owner: Arc::downgrade(&self.journal),
            first: first.clone(),
            sealed: Arc::clone(&self.sealed),
            rewrite_revision: self.rewrite_revision,
            allow_appends: false,
            active: current.sequence,
            corrupt_sealed: Cell::default(),
            failed_active_read: Cell::default(),
            promises: self.promises.try_clone()?,
            promise_revision: self.promise_revision,
            failed_promise_read: Cell::default(),
            committed: self.trimmed_bases()?.cloned(),
        }))
    }

    pub(in crate::journal::shared_segment) fn trim_snapshot_is_current<T>(
        &self,
        snapshot: &TrimSnapshot,
        scanned: &Result<T, LogError>,
    ) -> Result<bool, LogError> {
        let sealed = self.sealed.read().map_err(|_| sealed_history_poisoned())?;
        // Rotation only verifies the prefix it just sealed. Corruption in a
        // retained sealed file survives changes to the rest of the snapshot.
        if let (Err(LogError::Corrupt(_)), Some(sequence)) =
            (scanned, snapshot.corrupt_sealed.get())
        {
            return Ok(sealed
                .binary_search_by_key(&sequence, |sealed| sealed.sequence)
                .is_ok());
        }
        let current = self.current()?;
        let version = current.segment.confirmed_version()?;
        let replay_corrupt = snapshot.has_replay_corruption(scanned);
        // Promise reads can race with atomic replacement. A verified replay
        // error still holds when metadata changed without rewriting history.
        if (self.promise_revision != snapshot.promise_revision && !replay_corrupt)
            || self.rewrite_revision != snapshot.rewrite_revision
            || sealed.front().map(|sealed| sealed.sequence) != Some(snapshot.first.sequence)
        {
            return Ok(false);
        }
        if current.sequence == snapshot.active {
            return Ok(snapshot.accepts_active_version(version));
        }
        // Rotation can supersede a failed active-file read. A replay error
        // reported after reading the complete snapshot still holds when the
        // writer confirmed only append progress.
        let usable = scanned.is_ok() || replay_corrupt;
        Ok(usable && snapshot.allow_appends && current.sequence > snapshot.active)
    }
}

impl TrimSnapshot {
    fn has_replay_corruption<T>(&self, scanned: &Result<T, LogError>) -> bool {
        self.allow_appends
            && matches!(scanned, Err(LogError::Corrupt(_)))
            && !self.failed_active_read.get()
            && !self.failed_promise_read.get()
    }

    pub(in crate::journal::shared_segment) fn plan(
        &self,
        frontiers: &BTreeMap<u64, LogPoint>,
        check: &dyn Fn() -> Result<(), LogError>,
    ) -> Result<Option<JournalTrimPlan>, LogError> {
        self.plan_bases(PlanFrontiers::Retained(frontiers), check)
            .map(|bases| {
                bases.map(|bases| JournalTrimPlan {
                    journal: self.owner.clone(),
                    segment: self.first.version.clone(),
                    bases,
                })
            })
    }

    pub(in crate::journal::shared_segment) fn fold_targets(
        &self,
        applied: &BTreeMap<u64, LogPoint>,
        check: &dyn Fn() -> Result<(), LogError>,
    ) -> Result<Option<JournalBases>, LogError> {
        self.plan_bases(PlanFrontiers::Applied(applied), check)
    }

    pub(in crate::journal::shared_segment) fn sealed_fold_target(
        &self,
        slot: u64,
        applied: &BTreeMap<u64, LogPoint>,
        folded_through: LogPosition,
        check: &dyn Fn() -> Result<(), LogError>,
    ) -> Result<Option<SealedFoldTarget>, LogError> {
        self.journal.verify_path()?;
        for sequence in self.first.sequence.get()..self.active.get() {
            check()?;
            let sealed = self.sealed_version(sequence)?;
            let segment = self.read_sealed(&sealed, Ok)?;
            let point = fold_point_after(&segment, slot, folded_through, check)
                .map_err(|error| self.record_sealed_error(sealed.sequence, error))?;
            let Some(point) = point else {
                continue;
            };
            if segment
                .index()
                .extents()
                .iter()
                .any(|extent| extent.partition_id != slot)
                || !applied.get(&slot).is_some_and(|tip| {
                    point == *tip || (point.position < tip.position && point.epoch <= tip.epoch)
                })
            {
                return Ok(None);
            }
            let base = JournalBase {
                point,
                checkpoint: None,
            };
            let bases = JournalBases::new(sealed.sequence, BTreeMap::from([(slot, base)]))?;
            let surviving = verify_surviving_suffix(
                &bases,
                self.committed.as_ref(),
                applied,
                |visit| self.visit_from(sequence + 1, visit, check),
                |visit| self.visit_records(true, visit, check),
            )?;
            return Ok(surviving
                .filter(|slots| slots.binary_search(&slot).is_ok())
                .map(|_| SealedFoldTarget::Ready(point)));
        }
        Ok(Some(SealedFoldTarget::NoCandidate))
    }

    fn fold_targets_survive(
        &self,
        oldest: &SealedSegment,
        bases: &JournalBases,
        applied: &BTreeMap<u64, LogPoint>,
        check: &dyn Fn() -> Result<(), LogError>,
    ) -> Result<bool, LogError> {
        let Some(surviving) = verify_surviving_suffix(
            bases,
            self.committed.as_ref(),
            applied,
            |visit| self.visit_records(false, visit, check),
            |visit| self.visit_records(true, visit, check),
        )?
        else {
            return Ok(false);
        };
        Ok(oldest.index().extents().iter().all(|extent| {
            let slot = extent.partition_id;
            bases.partitions().get(&slot).is_some_and(|base| {
                base.point.position.0 == 0 || surviving.binary_search(&slot).is_ok()
            })
        }))
    }

    fn plan_bases(
        &self,
        frontiers: PlanFrontiers<'_>,
        check: &dyn Fn() -> Result<(), LogError>,
    ) -> Result<Option<JournalBases>, LogError> {
        check()?;
        self.journal.verify_path()?;
        let oldest = self.read_sealed(&self.first, Ok)?;
        let plan = plan_oldest(
            self.first.sequence,
            &oldest,
            frontiers,
            self.committed.as_ref(),
            |slot| {
                check()?;
                self.promises
                    .load_from(&self.journal, slot)
                    .inspect_err(|_| self.failed_promise_read.set(true))
            },
            |visit| self.visit_records(false, visit, check),
            check,
        )
        .map_err(|error| match error {
            PlanError::SealedPrefix(error) => self.record_sealed_error(self.first.sequence, error),
            PlanError::Other(error) => error,
        })?;
        self.journal.verify_path()?;
        self.first
            .verify_path(self.journal.path())
            .map_err(|error| self.record_sealed_error(self.first.sequence, error))?;
        if let (PlanFrontiers::Applied(applied), Some(bases)) = (frontiers, &plan)
            && !self.fold_targets_survive(&oldest, bases, applied, check)?
        {
            return Ok(None);
        }
        Ok(plan)
    }

    pub(super) fn visit_records(
        &self,
        include_oldest: bool,
        visit: &mut dyn FnMut(SegmentRecord) -> Result<(), LogError>,
        check: &dyn Fn() -> Result<(), LogError>,
    ) -> Result<(), LogError> {
        let start = self.first.sequence.get() + u64::from(!include_oldest);
        self.visit_from(start, visit, check)
    }

    fn sealed_version(&self, sequence: u64) -> Result<SealedVersion, LogError> {
        self.find_sealed_version(sequence)?.ok_or_else(|| {
            LogError::Corrupt(format!("missing confirmed sealed sequence {sequence}"))
        })
    }

    fn read_sealed<T>(
        &self,
        sealed: &SealedVersion,
        read: impl FnOnce(SealedSegment) -> Result<T, LogError>,
    ) -> Result<T, LogError> {
        sealed
            .open(self.journal.path())
            .and_then(read)
            .map_err(|error| self.record_sealed_error(sealed.sequence, error))
    }

    fn record_sealed_error(&self, sequence: NonZeroU64, error: LogError) -> LogError {
        if matches!(error, LogError::Corrupt(_)) {
            self.corrupt_sealed.set(Some(sequence));
        }
        error
    }

    fn find_sealed_version(&self, sequence: u64) -> Result<Option<SealedVersion>, LogError> {
        let sealed = self.sealed.read().map_err(|_| sealed_history_poisoned())?;
        Ok(sealed
            .binary_search_by_key(&sequence, |sealed| sealed.sequence.get())
            .ok()
            .and_then(|index| sealed.get(index))
            .cloned())
    }

    fn accepts_active_version(&self, version: &Metadata) -> bool {
        same_file_version(&self.version, version)
            || (self.is_live_active_inode(version) && version.len() > self.version.len())
    }

    fn is_live_active_inode(&self, version: &Metadata) -> bool {
        self.allow_appends && version.is_file() && same_inode(&self.version, version)
    }

    fn visit_from(
        &self,
        start: u64,
        visit: &mut dyn FnMut(SegmentRecord) -> Result<(), LogError>,
        check: &dyn Fn() -> Result<(), LogError>,
    ) -> Result<(), LogError> {
        let mut checked_visit = |record| {
            check()?;
            visit(record)
        };
        // Sequences are consecutive under the directory lock. Rotation can
        // supersede the captured active file, which the writer checks before
        // accepting either a result or an error from this scan.
        for sequence in start..self.active.get() {
            check()?;
            let sealed = self.sealed_version(sequence)?;
            self.read_sealed(&sealed, |segment| {
                segment.visit_records(&mut checked_visit)?;
                sealed.verify_path(self.journal.path())
            })?;
        }
        check()?;
        self.visit_active(checked_visit)
    }

    fn visit_active(
        &self,
        visit: impl FnMut(SegmentRecord) -> Result<(), LogError>,
    ) -> Result<(), LogError> {
        let active = self.open_active();
        if self.allow_appends
            && active.is_err()
            && let Some(sealed) = self.find_sealed_version(self.active.get())?
        {
            return self.read_sealed(&sealed, |mut segment| {
                visit_prefix(&mut segment.file, self.version.len(), visit)?;
                sealed.verify_path(self.journal.path())
            });
        }
        let result = active.and_then(|mut file| visit_prefix(&mut file, self.version.len(), visit));
        if result.is_err() {
            self.failed_active_read.set(true);
        }
        result
    }

    fn open_active(&self) -> Result<std::fs::File, LogError> {
        let file = open_segment_file(&self.journal.path().join(active_name(self.active)))?;
        let version = file.metadata().map_err(|err| segment_io(&err))?;
        // A buffered append can change timestamps before extending the file.
        // Read only the captured prefix. In queue order, the writer verifies
        // the durable file version and accepts only confirmed append progress.
        let can_read_prefix = same_file_version(&self.version, &version)
            || (self.is_live_active_inode(&version) && version.len() >= self.version.len());
        if !can_read_prefix {
            return Err(LogError::Corrupt(
                "active journal changed during trim verification".into(),
            ));
        }
        Ok(file)
    }
}

fn fold_point_after(
    segment: &SealedSegment,
    slot: u64,
    folded_through: LogPosition,
    check: &dyn Fn() -> Result<(), LogError>,
) -> Result<Option<LogPoint>, LogError> {
    // The index can rule out advancement. A high indexed position can have
    // been truncated, so only a record scan can establish an exact endpoint.
    if !segment
        .index()
        .extents()
        .iter()
        .any(|extent| extent.partition_id == slot && extent.max_position > folded_through)
    {
        return Ok(None);
    }
    let mut point = None;
    segment.visit_records(|record| {
        check()?;
        if record.partition_id() == slot {
            match record {
                SegmentRecord::Entry(entry) => {
                    point = Some(LogPoint {
                        position: entry.entry.position,
                        epoch: entry.entry.epoch,
                    });
                }
                SegmentRecord::Control(control) => point = Some(control.point),
                SegmentRecord::Checkpoint(_) => {}
            }
        }
        Ok(())
    })?;
    Ok(point.filter(|point| point.position > folded_through))
}

#[cfg(all(test, target_os = "linux"))]
mod tests;
