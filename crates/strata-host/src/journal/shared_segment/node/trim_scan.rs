//! Read-only trim verification against a captured confirmed boundary.

use std::collections::BTreeMap;
use std::fs::Metadata;
use std::num::NonZeroU64;
use std::sync::{Arc, Weak};

use strata_substrate::{LogError, LogPoint};

use crate::journal::segment_names::active_name;

use super::super::active_scan::visit_prefix;
use super::super::directory::{LockedDirectory, PinnedDirectory, same_file_version};
use super::super::promises::PromiseStore;
use super::super::trim::plan_oldest;
use super::super::{JournalBases, SegmentRecord, open_segment_file, segment_io};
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
        Ok(plan.map(|bases| JournalTrimPlan {
            journal: self.owner.clone(),
            segment: self.first.version.clone(),
            bases,
        }))
    }

    pub(super) fn visit_records(
        &self,
        include_oldest: bool,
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
        let oldest = include_oldest.then_some(&self.first);
        for sealed in oldest.into_iter().chain(&self.retained) {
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
