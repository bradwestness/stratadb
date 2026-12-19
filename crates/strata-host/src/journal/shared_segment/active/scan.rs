//! Reads active records and latches confirmed physical corruption.

use std::fs::Metadata;
use std::sync::atomic::{AtomicBool, Ordering};

use strata_substrate::LogError;

use super::super::active_scan::ActiveRecords;
use super::{ActiveSegment, SegmentRecord, verify_version};

impl ActiveSegment {
    /// Visits confirmed active records in physical order.
    /// Publish replayed state only after the visit succeeds.
    pub fn visit_records(
        &mut self,
        mut visit: impl FnMut(SegmentRecord) -> Result<(), LogError>,
    ) -> Result<(), LogError> {
        let end = self.contents.synced.len();
        let read_error = |error: &LogError| latch_corruption(&self.faulted, error);
        ActiveRecords::new(&mut self.contents.file, end)
            .inspect_err(read_error)?
            .try_for_each(|record| visit(record.inspect_err(read_error)?))
    }

    pub(in crate::journal::shared_segment) fn confirmed_version(
        &self,
    ) -> Result<&Metadata, LogError> {
        let synced = &self.contents.synced;
        let verified = match self.boundary.read() {
            Ok(Some(end)) if end == synced.len() => verify_version(&self.path, synced),
            Ok(_) => Err(LogError::Corrupt("confirmed-end marker disagrees".into())),
            Err(error) => Err(error),
        };
        verified.inspect_err(|error| latch_corruption(&self.faulted, error))?;
        Ok(synced)
    }
}

fn latch_corruption(faulted: &AtomicBool, error: &LogError) {
    if matches!(error, LogError::Corrupt(_)) {
        faulted.store(true, Ordering::Relaxed);
    }
}
