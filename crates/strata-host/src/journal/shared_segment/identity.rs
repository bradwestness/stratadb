//! Binds a numeric journal slot to the server's authoritative partition name.

use std::fs::{self, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

use strata_substrate::LogError;

use crate::journal::crc32c::crc32c;
use crate::journal::segment_io::{sync_dir, write_temp};
use crate::journal::segment_names::{is_partition_binding_name, partition_binding_name};

use super::directory::{LockedDirectory, same_file_version};
use super::open_segment_file;
use super::provision::Ancestry;
use super::record::read_exact;
use super::staging::Staging;
use super::writer::seal_file;

const MAGIC: &[u8; 8] = b"STNJID01";
const MAX_NAME_BYTES: usize = 255;

pub(super) struct PartitionIdentity {
    name: String,
    file_name: String,
    bytes: Vec<u8>,
}

impl PartitionIdentity {
    pub(super) fn new(partition_id: u64, name: &str) -> Result<Self, LogError> {
        if name.is_empty() || name.len() > MAX_NAME_BYTES {
            return Err(LogError::Io(
                "invalid shared journal partition name length".into(),
            ));
        }
        let mut bytes = Vec::with_capacity(20 + name.len());
        bytes.extend_from_slice(MAGIC);
        bytes.extend_from_slice(&partition_id.to_le_bytes());
        bytes.extend_from_slice(name.as_bytes());
        bytes.extend_from_slice(&crc32c(&bytes).to_le_bytes());
        Ok(Self {
            name: name.to_owned(),
            file_name: partition_binding_name(partition_id),
            bytes,
        })
    }

    pub(super) fn confirm(&self, journal: &LockedDirectory) -> Result<bool, LogError> {
        let path = self.path(journal);
        match fs::symlink_metadata(&path) {
            Ok(_) => self.confirm_present(journal, &path),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(error) => Err(identity_io(&error)),
        }
    }

    fn confirm_present(&self, journal: &LockedDirectory, path: &Path) -> Result<bool, LogError> {
        let mut file = open_segment_file(path)?;
        let version = file.metadata().map_err(|error| identity_io(&error))?;
        if version.len() != self.bytes.len() as u64 {
            return Err(self.mismatch());
        }
        let mut actual = vec![0; self.bytes.len()];
        read_exact(&mut file, &mut actual, "shared journal partition identity")?;
        let mut extra = [0];
        if actual != self.bytes || file.read(&mut extra).map_err(|error| identity_io(&error))? != 0
        {
            return Err(self.mismatch());
        }
        file.sync_all().map_err(|error| identity_io(&error))?;
        sync_dir(journal.path())?;
        let current = fs::symlink_metadata(path).map_err(|error| identity_io(&error))?;
        if !same_file_version(&version, &current) {
            return Err(LogError::Corrupt(
                "journal partition binding changed".into(),
            ));
        }
        journal.verify_path()?;
        Ok(true)
    }

    pub(super) fn publish(
        &self,
        journal: &LockedDirectory,
        ancestry: &Ancestry,
    ) -> Result<(), LogError> {
        let staging = Staging::open(journal.path())?;
        staging.reconcile(journal)?;
        let (file, ()) = write_temp(
            OpenOptions::new().write(true).create_new(true),
            staging.path(),
            |file| {
                file.write_all(&self.bytes)
                    .and_then(|()| seal_file(file))
                    .map_err(|error| identity_io(&error))
            },
        )?;
        staging.verify_path(journal.path())?;
        ancestry.verify()?;
        journal.link_name(&file, &self.file_name)?;
        staging.reconcile(journal)?;
        if !self.confirm(journal)? {
            return Err(LogError::Corrupt(
                "published journal partition binding is missing".into(),
            ));
        }
        Ok(())
    }

    fn path(&self, journal: &LockedDirectory) -> PathBuf {
        journal.path().join(&self.file_name)
    }

    fn mismatch(&self) -> LogError {
        LogError::Corrupt(format!(
            "journal partition binding does not match {:?}",
            self.name
        ))
    }
}

pub(super) fn has_published_bindings(journal: &LockedDirectory) -> Result<bool, LogError> {
    let entries = fs::read_dir(journal.path()).map_err(|error| identity_io(&error))?;
    for entry in entries {
        let entry = entry.map_err(|error| identity_io(&error))?;
        if entry
            .file_name()
            .to_str()
            .is_some_and(is_partition_binding_name)
        {
            return Ok(true);
        }
    }
    Ok(false)
}

pub(super) fn has_partition_binding(
    journal: &LockedDirectory,
    partition_id: u64,
) -> Result<bool, LogError> {
    match fs::symlink_metadata(journal.path().join(partition_binding_name(partition_id))) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(identity_io(&error)),
    }
}

fn identity_io(error: &io::Error) -> LogError {
    LogError::Io(format!("access shared journal partition identity: {error}"))
}
