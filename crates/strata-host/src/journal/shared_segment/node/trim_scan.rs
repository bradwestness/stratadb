//! Read-only trim verification against a captured confirmed boundary.

use std::collections::BTreeMap;
use std::fs::Metadata;
use std::num::NonZeroU64;
use std::sync::{Arc, Weak};

use strata_substrate::{LogError, LogPoint, LogPosition};

use crate::journal::segment_names::active_name;

use super::super::active_scan::visit_prefix;
use super::super::directory::{LockedDirectory, PinnedDirectory, same_file_version};
use super::super::promises::PromiseStore;
use super::super::trim::{PlanFrontiers, plan_oldest, verify_surviving_suffix};
use super::super::{
    JournalBase, JournalBases, SealedFoldTarget, SealedSegment, SegmentRecord, open_segment_file,
    segment_io,
};
use super::{JournalTrimPlan, NodeJournal, SealedVersion};

pub(in crate::journal::shared_segment) struct TrimSnapshot {
    journal: PinnedDirectory,
    owner: Weak<LockedDirectory>,
    first: SealedVersion,
    retained: Vec<SealedVersion>,
    active: NonZeroU64,
    version: Metadata,
    promises: PromiseStore,
    promise_revision: u64,
    pub(super) committed: Option<JournalBases>,
}

impl NodeJournal {
    pub(in crate::journal::shared_segment) fn trim_snapshot(
        &self,
        max_retained_segments: usize,
    ) -> Result<Option<TrimSnapshot>, LogError> {
        self.check_writable()?;
        let Some(first) = self.sealed.front() else {
            return Ok(None);
        };
        let retained_count = self.sealed.len() - 1;
        if retained_count > max_retained_segments {
            return Err(LogError::Io(format!(
                "shared journal trim retained-segment budget exceeded: {retained_count} exceeds {max_retained_segments}"
            )));
        }
        let current = self.current()?;
        let version = current.segment.confirmed_version()?.clone();
        let mut retained = Vec::new();
        retained
            .try_reserve_exact(retained_count)
            .map_err(|error| {
                LogError::Io(format!("track retained journal segment versions: {error}"))
            })?;
        retained.extend(self.sealed.iter().skip(1).cloned());
        Ok(Some(TrimSnapshot {
            version,
            journal: self.journal.pin_reader()?,
            owner: Arc::downgrade(&self.journal),
            first: first.clone(),
            retained,
            active: current.sequence,
            promises: self.promises.try_clone()?,
            promise_revision: self.promise_revision,
            committed: self.trimmed_bases()?.cloned(),
        }))
    }

    pub(in crate::journal::shared_segment) fn trim_snapshot_is_current(
        &self,
        snapshot: &TrimSnapshot,
    ) -> Result<bool, LogError> {
        let current = self.current()?;
        let version = current.segment.confirmed_version()?;
        // Promise reads check file versions and can race with atomic
        // replacement during a scan. Recheck against the writer's revision.
        if self.promise_revision != snapshot.promise_revision
            || self.sealed.front().map(|sealed| sealed.sequence) != Some(snapshot.first.sequence)
            || current.sequence != snapshot.active
            || current.segment.record_bytes().end != snapshot.version.len()
        {
            return Ok(false);
        }
        Ok(same_file_version(&snapshot.version, version))
    }
}

impl TrimSnapshot {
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
        for (index, sealed) in std::iter::once(&self.first)
            .chain(&self.retained)
            .enumerate()
        {
            check()?;
            let segment = sealed.open(self.journal.path())?;
            let Some(point) = fold_point_after(&segment, slot, folded_through, check)? else {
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
                |visit| self.visit_from(self.retained[index..].iter(), visit, check),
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
        let oldest = self.first.open(self.journal.path())?;
        let plan = plan_oldest(
            self.first.sequence,
            &oldest,
            frontiers,
            self.committed.as_ref(),
            |slot| {
                check()?;
                self.promises.load_from(&self.journal, slot)
            },
            |visit| self.visit_records(false, visit, check),
            check,
        )?;
        self.journal.verify_path()?;
        self.first.verify_path(self.journal.path())?;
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
        let oldest = include_oldest.then_some(&self.first);
        self.visit_from(oldest.into_iter().chain(&self.retained), visit, check)
    }

    fn visit_from<'a>(
        &self,
        sealed: impl IntoIterator<Item = &'a SealedVersion>,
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
        for sealed in sealed {
            check()?;
            let segment = sealed.open(self.journal.path())?;
            segment.visit_records(&mut checked_visit)?;
            sealed.verify_path(self.journal.path())?;
        }
        check()?;
        let mut file = open_segment_file(&self.journal.path().join(active_name(self.active)))?;
        let version = file.metadata().map_err(|err| segment_io(&err))?;
        if !same_file_version(&self.version, &version) {
            return Err(LogError::Corrupt(
                "active journal changed during trim verification".into(),
            ));
        }
        visit_prefix(&mut file, self.version.len(), checked_visit)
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
mod tests {
    use strata_node::repl::LogRecord;
    use strata_substrate::{Epoch, LogEntry};

    use super::super::super::{JournalEntry, write_sealed_segment};
    use super::*;

    #[test]
    fn covered_fold_boundary_needs_only_the_sealed_index() {
        let dir = tempfile::tempdir().unwrap();
        let point = LogPoint {
            position: LogPosition(1),
            epoch: Epoch(1),
        };
        let record = SegmentRecord::Entry(JournalEntry {
            partition_id: 7,
            prev_epoch: Epoch(0),
            entry: LogEntry {
                position: point.position,
                epoch: point.epoch,
                payload: LogRecord::Barrier { epoch: point.epoch }.encode().unwrap(),
            },
        });
        let sequence = NonZeroU64::MIN;
        write_sealed_segment(dir.path(), sequence, [record], 1024).unwrap();
        let segment = SealedSegment::open(dir.path(), sequence).unwrap();
        assert_eq!(
            fold_point_after(&segment, 7, point.position, &|| panic!(
                "read covered records"
            ))
            .unwrap(),
            None
        );
        assert_eq!(
            fold_point_after(&segment, 7, LogPosition(0), &|| Ok(())).unwrap(),
            Some(point)
        );
    }
}
