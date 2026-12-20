//! Confirmed identities for each retained sealed segment.

use std::fs::{self, Metadata};
use std::num::NonZeroU64;
use std::path::Path;

use strata_substrate::LogError;

use super::super::directory::same_file_version;
use super::{SealedSegment, segment_io, segment_path};

#[derive(Clone)]
pub(super) struct SealedVersion {
    pub(super) sequence: NonZeroU64,
    pub(super) version: Metadata,
}

impl SealedVersion {
    pub(super) fn open(&self, directory: &Path) -> Result<SealedSegment, LogError> {
        let segment = SealedSegment::open(directory, self.sequence)?;
        let opened = segment.file.metadata().map_err(|err| segment_io(&err))?;
        self.verify(&opened)?;
        Ok(segment)
    }

    pub(super) fn verify_path(&self, directory: &Path) -> Result<(), LogError> {
        let current = fs::symlink_metadata(segment_path(directory, self.sequence))
            .map_err(|err| segment_io(&err))?;
        self.verify(&current)
    }

    fn verify(&self, current: &Metadata) -> Result<(), LogError> {
        if !same_file_version(&self.version, current) {
            return Err(LogError::Corrupt(format!(
                "sealed segment changed since confirmation: sequence {}",
                self.sequence
            )));
        }
        Ok(())
    }
}

pub(super) fn sealed_history_poisoned() -> LogError {
    LogError::Io("confirmed sealed journal history lock is poisoned".into())
}
