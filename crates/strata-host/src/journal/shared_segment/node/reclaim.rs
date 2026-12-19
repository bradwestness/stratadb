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
use super::super::directory::LockedDirectory;
use super::super::segment_path;
use super::super::trim::verify_surviving_suffix;
use super::NodeJournal;

impl NodeJournal {
    /// Reclaims one oldest sealed segment and persists its replay bases.
    ///
    /// Supply authoritative per-partition retention points covering archived,
    /// folded records beyond the idempotency window. An unavailable boundary
    /// returns `None`. Reopen after any error during publication or removal.
    pub fn reclaim_oldest(
        &mut self,
        frontiers: &BTreeMap<u64, LogPoint>,
    ) -> Result<Option<NonZeroU64>, LogError> {
        self.reclaim_with(frontiers, remove_retired_segment)
    }

    fn reclaim_with(
        &mut self,
        frontiers: &BTreeMap<u64, LogPoint>,
        remove: impl FnOnce(&LockedDirectory, NonZeroU64) -> Result<(), LogError>,
    ) -> Result<Option<NonZeroU64>, LogError> {
        let Some(table) = self.plan_oldest_trim(frontiers)? else {
            return Ok(None);
        };
        if !verify_surviving_suffix(
            &table,
            self.trimmed_bases()?,
            frontiers,
            |visit| self.visit_trim_records(1, visit),
            |visit| self.visit_trim_records(0, visit),
        )? {
            return Ok(None);
        }
        let sequence = table.sealed_through();
        let suffix_through = self.current()?.sequence;
        self.bases.save(
            &self.journal,
            CoveredBases {
                table,
                coverage: Coverage::Committed { suffix_through },
            },
        )?;

        // Publication authorizes deletion on reopen. Hold the directory lock
        // and discard the active handle on any uncertain cleanup.
        let active = self.active.take();
        confirm_trim_marker(&self.journal)?;
        remove(&self.journal, sequence)?;
        self.sealed.remove(0);
        self.active = active;
        Ok(Some(sequence))
    }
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
