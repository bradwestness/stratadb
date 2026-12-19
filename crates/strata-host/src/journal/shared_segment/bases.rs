//! Atomically publishes the recovery bases for a sealed prefix of the journal.

mod codec;

#[cfg(all(test, target_os = "linux"))]
mod tests;

use std::collections::BTreeMap;
use std::fs::{self, Metadata, OpenOptions};
use std::io::{self, Read, Write};
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};

use strata_substrate::{LogError, LogPoint, LogRecoveryCheckpoint};
use thiserror::Error;

use crate::journal::segment_io::{sync_dir, write_temp};
use crate::journal::segment_names::BASES_FILE;

use super::directory::{LockedDirectory, same_file_version};
use super::open_segment_file;
use super::record::read_exact;
use super::staging::Staging;

/// State needed to resume replay for a partition after a sealed prefix.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct JournalBase {
    /// The partition's last log point at the end of the covered prefix.
    pub point: LogPoint,
    /// The latest recovery checkpoint at that boundary, if one survives.
    pub checkpoint: Option<LogRecoveryCheckpoint>,
}

/// A snapshot of partition bases at one physical boundary in the shared journal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JournalBases {
    sealed_through: NonZeroU64,
    partitions: BTreeMap<u64, JournalBase>,
}

pub(super) const MAX_BASE_PARTITIONS: usize = 65_536;

/// Failure to prepare a shared journal base table.
#[derive(Debug, Error)]
pub enum SaveBasesError {
    /// The requested sequence is outside the journal's sealed range.
    #[error("shared journal sequence {sequence} is not sealed")]
    UnsealedBoundary {
        /// The requested inclusive boundary.
        sequence: NonZeroU64,
    },
    /// The journal or publication failed.
    #[error(transparent)]
    Journal(#[from] LogError),
}

impl JournalBases {
    /// Builds a table for a sealed sequence and its preceding segments.
    ///
    /// The caller establishes each partition's base by processing the covered
    /// records in journal order, including resets and truncations.
    pub fn new(
        sealed_through: NonZeroU64,
        partitions: BTreeMap<u64, JournalBase>,
    ) -> Result<Self, LogError> {
        if sealed_through.get() == u64::MAX {
            return Err(codec::invalid("sealed sequence leaves no successor"));
        }
        if partitions.len() > MAX_BASE_PARTITIONS {
            return Err(codec::invalid("too many partition rows"));
        }
        if partitions.values().any(|base| !valid_point(base.point)) {
            return Err(codec::invalid("invalid partition base point"));
        }
        Ok(Self {
            sealed_through,
            partitions,
        })
    }

    /// Inclusive sequence boundary covered by this table.
    #[must_use]
    pub const fn sealed_through(&self) -> NonZeroU64 {
        self.sealed_through
    }

    /// Bases indexed by numeric partition slot.
    #[must_use]
    pub const fn partitions(&self) -> &BTreeMap<u64, JournalBase> {
        &self.partitions
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct CoveredBases {
    pub(super) first_sealed: NonZeroU64,
    pub(super) table: JournalBases,
}

impl CoveredBases {
    // The discovered canonical sequences are sorted and unique.
    pub(super) fn validate_layout(&self, sealed: &[NonZeroU64]) -> Result<(), LogError> {
        let boundary = self.table.sealed_through();
        let boundary_index = sealed
            .binary_search(&boundary)
            .map_err(|_| codec::invalid(&format!("missing sealed sequence {boundary}")))?;
        if sealed.first() != Some(&self.first_sealed) {
            return Err(codec::invalid(&format!(
                "sealed range must start at first sealed sequence {}",
                self.first_sealed
            )));
        }
        // The boundary can only be this far from the first entry if every
        // intervening sequence is present.
        if boundary_index as u64 != boundary.get() - self.first_sealed.get() {
            return Err(codec::invalid(
                "sequence gap within the covered sealed range",
            ));
        }
        Ok(())
    }
}

fn valid_point(point: LogPoint) -> bool {
    (point.position.0 == 0) == (point.epoch.0 == 0)
}

pub(super) struct BaseStore {
    path: PathBuf,
    published: Option<Published>,
    faulted: bool,
}

struct Published {
    version: Metadata,
    bases: CoveredBases,
}

impl BaseStore {
    pub(super) fn open(journal: &LockedDirectory) -> Result<Self, LogError> {
        let path = journal.path().join(BASES_FILE);
        let published = file_version(&path)?
            .map(|version| read_published(journal, &path, version))
            .transpose()?;
        let store = Self {
            path,
            published,
            faulted: false,
        };
        store.load(journal)?;
        Ok(store)
    }

    pub(super) fn check_healthy(&self) -> Result<(), LogError> {
        if self.faulted {
            return Err(LogError::Io(
                "reopen node journal after an uncertain bases update".into(),
            ));
        }
        Ok(())
    }

    pub(super) fn load(
        &self,
        journal: &LockedDirectory,
    ) -> Result<Option<&CoveredBases>, LogError> {
        self.check_healthy()?;
        journal.verify_path()?;
        let current = file_version(&self.path)?;
        match (&self.published, &current) {
            (Some(published), Some(current)) if same_file_version(&published.version, current) => {
                Ok(Some(&published.bases))
            }
            (None, None) => Ok(None),
            _ => Err(codec::invalid("file changed after opening the journal")),
        }
    }

    pub(super) fn require_restore_sequence(
        &self,
        journal: &LockedDirectory,
        sequence: NonZeroU64,
    ) -> Result<(), LogError> {
        if let Some(bases) = self.load(journal)?
            && sequence < bases.first_sealed
        {
            return Err(LogError::Io(format!(
                "cannot restore shared journal sequence {sequence} before the first sealed sequence {} recorded in {BASES_FILE}",
                bases.first_sealed
            )));
        }
        Ok(())
    }

    pub(super) fn require_uncovered_sequence(
        &self,
        journal: &LockedDirectory,
        sequence: NonZeroU64,
    ) -> Result<(), LogError> {
        if let Some(bases) = self.load(journal)?
            && sequence <= bases.table.sealed_through()
        {
            return Err(LogError::Io(format!(
                "shared journal sequence {sequence} must follow sealed boundary {} recorded in {BASES_FILE}",
                bases.table.sealed_through()
            )));
        }
        Ok(())
    }

    pub(super) fn save(
        &mut self,
        journal: &LockedDirectory,
        bases: CoveredBases,
    ) -> Result<(), LogError> {
        self.save_with(journal, bases, publish)
    }

    fn save_with(
        &mut self,
        journal: &LockedDirectory,
        bases: CoveredBases,
        publish: impl FnOnce(&LockedDirectory, &Path, &[u8]) -> Result<Metadata, LogError>,
    ) -> Result<(), LogError> {
        if let Some(previous) = self.load(journal)? {
            if previous == &bases {
                return Ok(());
            }
            if previous.table.sealed_through() >= bases.table.sealed_through() {
                return Err(LogError::Io(
                    "shared journal bases must advance the sealed boundary".into(),
                ));
            }
        }
        let bytes = codec::encode(&bases);
        self.faulted = true;
        let version = publish(journal, &self.path, &bytes)?;
        self.published = Some(Published { version, bases });
        self.faulted = false;
        Ok(())
    }
}

fn read_published(
    journal: &LockedDirectory,
    path: &Path,
    version: Metadata,
) -> Result<Published, LogError> {
    let mut file = open_segment_file(path)?;
    let len = codec::file_len(version.len())?;
    let mut bytes = vec![0; len];
    read_exact(&mut file, &mut bytes, "shared journal bases")?;
    let mut extra = [0];
    if file.read(&mut extra).map_err(|error| bases_io(&error))? != 0 {
        return Err(codec::invalid("unexpected bytes after table"));
    }
    let bases = codec::decode(&bytes)?;
    // An interrupted publication may be visible before its directory sync.
    file.sync_all().map_err(|error| bases_io(&error))?;
    sync_dir(journal.path())?;
    let observed = file.metadata().map_err(|error| bases_io(&error))?;
    if !same_file_version(&version, &observed) {
        return Err(codec::invalid("file changed while being read"));
    }
    Ok(Published { version, bases })
}

fn file_version(path: &Path) -> Result<Option<Metadata>, LogError> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_file() => Ok(Some(metadata)),
        Ok(_) => Err(codec::invalid("expected a regular file")),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(bases_io(&error)),
    }
}

fn publish(journal: &LockedDirectory, path: &Path, bytes: &[u8]) -> Result<Metadata, LogError> {
    let staging = Staging::open(journal.path())?;
    staging.reconcile(journal)?;
    let (file, ()) = write_temp(
        OpenOptions::new().write(true).create_new(true),
        staging.path(),
        |file| {
            file.write_all(bytes)
                .and_then(|()| file.sync_all())
                .map_err(|error| bases_io(&error))
        },
    )?;
    staging.replace(journal, &file, path)
}

fn bases_io(error: &io::Error) -> LogError {
    LogError::Io(format!("shared journal {BASES_FILE}: {error}"))
}
