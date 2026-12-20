//! Commits the oldest eligible cut before removing its sealed segment.

#[cfg(all(test, target_os = "linux"))]
mod tests;

use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::num::NonZeroU64;

use strata_substrate::{LogError, LogPoint};

use crate::journal::segment_io::sync_dir;

use super::super::bases::{Coverage, CoveredBases, confirm_trim_marker};
use super::super::directory::{LockedDirectory, same_file_version};
use super::super::segment_path;
use super::super::trim::verify_surviving_suffix;
use super::trim_scan::TrimSnapshot;
use super::{
    JournalBases, JournalTrimPlan, NodeJournal, sealed_history_poisoned, validate_trim_promises,
};

pub(in crate::journal::shared_segment) struct PreparedTrim {
    pub plan: JournalTrimPlan,
    pub uses_cut: Vec<u64>,
}

impl NodeJournal {
    /// Reclaims one oldest sealed segment and persists its replay bases.
    ///
    /// Supply authoritative per-partition retention points covering archived,
    /// folded records beyond the idempotency window. Returns `None` if the boundary
    /// is unavailable or a committed context table requires new context for the cut.
    /// Use [`Self::reclaim_oldest_with_context`] to supply it. Reopen after any error
    /// during publication or removal.
    pub fn reclaim_oldest(
        &mut self,
        frontiers: &BTreeMap<u64, LogPoint>,
    ) -> Result<Option<NonZeroU64>, LogError> {
        self.reclaim_with(frontiers, None, remove_retired_segment)
    }

    /// Reclaims the exact planned segment and commits its per-partition replay context.
    ///
    /// Attach verified context to every nonzero base in the output of
    /// [`Self::plan_oldest_trim_with_context`]. Returns `None` if the plan or its retention
    /// proof no longer matches. Context and replay points become durable together
    /// before any sealed records are removed. A successful cut requires context for
    /// later nonzero bases, even when this cut has only zero bases.
    pub fn reclaim_oldest_with_context(
        &mut self,
        frontiers: &BTreeMap<u64, LogPoint>,
        plan: &JournalTrimPlan,
    ) -> Result<Option<NonZeroU64>, LogError> {
        self.reclaim_with(frontiers, Some(plan), remove_retired_segment)
    }

    fn reclaim_with(
        &mut self,
        frontiers: &BTreeMap<u64, LogPoint>,
        expected: Option<&JournalTrimPlan>,
        remove: impl FnOnce(&LockedDirectory, NonZeroU64) -> Result<(), LogError>,
    ) -> Result<Option<NonZeroU64>, LogError> {
        let Some(snapshot) = self.trim_snapshot(usize::MAX)? else {
            return Ok(None);
        };
        let check = || Ok(());
        let Some(prepared) = snapshot.prepare_cut(frontiers, expected, &check)? else {
            return Ok(None);
        };
        self.commit_cut(&prepared, &check, remove).map(Some)
    }

    pub(in crate::journal::shared_segment) fn commit_live_cut(
        &mut self,
        prepared: &PreparedTrim,
        check: &dyn Fn() -> Result<(), LogError>,
    ) -> Result<NonZeroU64, LogError> {
        self.commit_cut(prepared, check, remove_retired_segment)
    }

    pub(in crate::journal::shared_segment) fn preserves_other_trim_bases(
        &self,
        bases: &JournalBases,
        target: u64,
    ) -> Result<bool, LogError> {
        let committed = self.trimmed_bases()?;
        Ok(bases.partitions().iter().all(|(&slot, base)| {
            slot == target
                || committed.is_some_and(|table| {
                    table.partitions().get(&slot) == Some(base)
                        && table.replay_context(slot) == bases.replay_context(slot)
                })
        }))
    }

    fn commit_cut(
        &mut self,
        prepared: &PreparedTrim,
        check: &dyn Fn() -> Result<(), LogError>,
        remove: impl FnOnce(&LockedDirectory, NonZeroU64) -> Result<(), LogError>,
    ) -> Result<NonZeroU64, LogError> {
        let plan = &prepared.plan;
        let sequence = plan.bases.sealed_through();
        validate_trim_promises(&self.journal, &self.promises, &plan.bases, check)?;
        self.verify_trim_segments(check)?;
        let active = self.current()?;
        active.segment.confirmed_version()?;
        let suffix_through = active.sequence;
        check()?;
        self.bases.save(
            &self.journal,
            CoveredBases {
                table: plan.bases.clone(),
                coverage: Coverage::Committed { suffix_through },
            },
        )?;

        // Publication authorizes deletion on reopen. Hold the directory lock
        // and discard the active handle on any uncertain cleanup.
        let active = self.active.take();
        confirm_trim_marker(&self.journal)?;
        remove(&self.journal, sequence)?;
        self.sealed
            .write()
            .map_err(|_| sealed_history_poisoned())?
            .pop_front();
        self.active = active;
        Ok(sequence)
    }

    pub(in crate::journal::shared_segment) fn verify_trim_segments(
        &self,
        check: &dyn Fn() -> Result<(), LogError>,
    ) -> Result<(), LogError> {
        self.journal.verify_path()?;
        // Recheck every sealed file, including any confirmed suffix that rolled
        // after the scan, before changing the durable replay boundary.
        for sealed in &*self.sealed.read().map_err(|_| sealed_history_poisoned())? {
            check()?;
            sealed.verify_path(self.journal.path())?;
        }
        Ok(())
    }
}

impl TrimSnapshot {
    pub(in crate::journal::shared_segment) fn prepare_cut(
        &self,
        frontiers: &BTreeMap<u64, LogPoint>,
        expected: Option<&JournalTrimPlan>,
        check: &dyn Fn() -> Result<(), LogError>,
    ) -> Result<Option<PreparedTrim>, LogError> {
        let Some(mut plan) = self.plan(frontiers, check)? else {
            return Ok(None);
        };
        if let Some(expected) = expected
            && !bind_replay_context(&mut plan, expected)
        {
            return Ok(None);
        }
        let Some(uses_cut) = verify_surviving_suffix(
            &plan.bases,
            self.committed.as_ref(),
            frontiers,
            |visit| self.visit_records(false, visit, check),
            |visit| self.visit_records(true, visit, check),
        )?
        else {
            return Ok(None);
        };
        if plan.bases.requires_replay_context() && !plan.bases.covers_replay_contexts() {
            return Ok(None);
        }
        Ok(Some(PreparedTrim { plan, uses_cut }))
    }
}

fn bind_replay_context(plan: &mut JournalTrimPlan, expected: &JournalTrimPlan) -> bool {
    if !expected.journal.ptr_eq(&plan.journal)
        || !same_file_version(&expected.segment, &plan.segment)
        || expected.bases.sealed_through() != plan.bases.sealed_through()
        || expected.bases.partitions() != plan.bases.partitions()
        || !expected.bases.preserves_carried_contexts(&plan.bases)
        || !expected.bases.covers_replay_contexts()
    {
        return false;
    }
    plan.bases = expected.bases.clone();
    plan.bases.require_replay_context();
    true
}

pub(super) fn remove_retired_segment(
    journal: &LockedDirectory,
    sequence: NonZeroU64,
) -> Result<(), LogError> {
    journal.verify_path()?;
    let path = segment_path(journal.path(), sequence);
    match fs::remove_file(&path) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => {
            return Err(LogError::Io(format!(
                "reclaim sealed journal sequence {sequence} in {}: {error}",
                journal.original_path().display()
            )));
        }
    }
    sync_dir(journal.path())?;
    journal.verify_path()
}
