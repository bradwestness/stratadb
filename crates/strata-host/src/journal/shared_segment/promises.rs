//! Durable monotonic replica promises stored independently of segment rotation.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
#[cfg(target_os = "linux")]
use std::os::unix::fs::DirBuilderExt;
use std::path::{Path, PathBuf};

use bytes::Buf;
use strata_substrate::{Epoch, LogError, LogPoint, LogPosition, ReplicaMeta};

use crate::journal::crc32c::crc32c;
#[cfg(target_os = "linux")]
use crate::journal::segment_io::sync_dir;
use crate::journal::segment_io::write_temp;

#[cfg(target_os = "linux")]
use super::directory::descriptor_path;
use super::directory::{LockedDirectory, PinnedDirectory, same_file_version, same_inode};
use super::open_segment_file;
use super::record::read_exact;
use super::staging::Staging;

const DIRECTORY: &str = "promises";
const MAGIC: &[u8; 8] = b"STNJPM01";
const CHECKSUM_OFFSET: usize = 40;
const FILE_BYTES: usize = 44;

pub(super) struct PromiseStore {
    directory: File,
    anchored: PathBuf,
    faulted: bool,
}

#[derive(Clone, Copy)]
pub(super) enum PromiseDirectory {
    CreateIfMissing,
    RequireExisting,
}

impl PromiseStore {
    #[cfg(target_os = "linux")]
    pub(super) fn open(
        journal: &LockedDirectory,
        policy: PromiseDirectory,
    ) -> Result<Self, LogError> {
        use rustix::fs::{Mode, OFlags, open};
        use rustix::io::Errno;

        let original = journal.path().join(DIRECTORY);
        if matches!(policy, PromiseDirectory::CreateIfMissing) {
            match fs::DirBuilder::new().mode(0o700).create(&original) {
                Ok(()) => {}
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
                Err(error) => return Err(promise_io(&error)),
            }
        }
        let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
        let directory = match open(&original, flags, Mode::empty()) {
            Ok(fd) => File::from(fd),
            Err(Errno::NOENT | Errno::NOTDIR | Errno::LOOP) => {
                return Err(LogError::Corrupt(format!(
                    "expected a replica promise directory at {}",
                    journal.original_path().join(DIRECTORY).display()
                )));
            }
            Err(error) => return Err(promise_io(&error.into())),
        };
        let store = Self {
            anchored: descriptor_path(&directory),
            directory,
            faulted: false,
        };
        // The parent entry may have been created by a prior interrupted open.
        store
            .directory
            .sync_all()
            .map_err(|error| promise_io(&error))?;
        sync_dir(journal.path())?;
        store.verify_directory(journal.pinned())?;
        Ok(store)
    }

    #[cfg(not(target_os = "linux"))]
    pub(super) fn open(
        _journal: &LockedDirectory,
        _policy: PromiseDirectory,
    ) -> Result<Self, LogError> {
        Err(super::directory::unsupported())
    }

    pub(super) fn try_clone(&self) -> Result<Self, LogError> {
        let directory = self
            .directory
            .try_clone()
            .map_err(|error| promise_io(&error))?;
        // The existing descriptor path belongs to the original File, so pin
        // this reader to its own descriptor.
        #[cfg(target_os = "linux")]
        let anchored = descriptor_path(&directory);
        #[cfg(not(target_os = "linux"))]
        let anchored = self.anchored.clone();
        Ok(Self {
            directory,
            anchored,
            faulted: self.faulted,
        })
    }

    pub(super) fn check_healthy(&self) -> Result<(), LogError> {
        if self.faulted {
            return Err(LogError::Io(
                "reopen node journal after an uncertain replica promise".into(),
            ));
        }
        Ok(())
    }

    pub(super) fn load(
        &self,
        journal: &LockedDirectory,
        partition_id: u64,
    ) -> Result<Option<ReplicaMeta>, LogError> {
        self.load_from(journal.pinned(), partition_id)
    }

    pub(super) fn load_from(
        &self,
        journal: &PinnedDirectory,
        partition_id: u64,
    ) -> Result<Option<ReplicaMeta>, LogError> {
        self.check_healthy()?;
        self.verify_directory(journal)?;
        let path = self.path(partition_id);
        let metadata = match fs::symlink_metadata(&path) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(promise_io(&error)),
        };
        let record = read_promise(&path, &metadata, partition_id)?;
        self.verify_directory(journal)?;
        Ok(Some(record))
    }

    pub(super) fn save(
        &mut self,
        journal: &LockedDirectory,
        partition_id: u64,
        incoming: &ReplicaMeta,
    ) -> Result<(), LogError> {
        self.save_with(journal, partition_id, incoming, Self::publish)
    }

    fn save_with(
        &mut self,
        journal: &LockedDirectory,
        partition_id: u64,
        incoming: &ReplicaMeta,
        publish: impl FnOnce(&Self, &LockedDirectory, u64, &ReplicaMeta) -> Result<(), LogError>,
    ) -> Result<(), LogError> {
        let current = self.load(journal, partition_id)?;
        let Some(merged) = ReplicaMeta::merge_monotonic(current.as_ref(), incoming) else {
            return Ok(());
        };
        self.faulted = true;
        publish(self, journal, partition_id, &merged)?;
        self.faulted = false;
        Ok(())
    }

    fn publish(
        &self,
        journal: &LockedDirectory,
        partition_id: u64,
        metadata: &ReplicaMeta,
    ) -> Result<(), LogError> {
        let staging = Staging::open(journal.path())?;
        staging.reconcile(journal)?;
        let record = encode(partition_id, metadata);
        let (file, ()) = write_temp(
            OpenOptions::new().write(true).create_new(true),
            staging.path(),
            |file| {
                file.write_all(&record)
                    .and_then(|()| file.sync_all())
                    .map_err(|error| promise_io(&error))
            },
        )?;
        self.verify_directory(journal.pinned())?;
        staging.replace(journal, &file, &self.path(partition_id))?;
        self.verify_directory(journal.pinned())
    }

    fn verify_directory(&self, journal: &PinnedDirectory) -> Result<(), LogError> {
        journal.verify_path()?;
        let pinned = self
            .directory
            .metadata()
            .map_err(|error| promise_io(&error))?;
        let current = fs::symlink_metadata(journal.path().join(DIRECTORY))
            .map_err(|error| promise_io(&error))?;
        if !current.is_dir() || !same_inode(&pinned, &current) {
            return Err(LogError::Corrupt(
                "replica promise directory was replaced".into(),
            ));
        }
        Ok(())
    }

    fn path(&self, partition_id: u64) -> PathBuf {
        self.anchored.join(format!("{partition_id:020}.bin"))
    }
}

fn read_promise(
    path: &Path,
    expected: &fs::Metadata,
    partition_id: u64,
) -> Result<ReplicaMeta, LogError> {
    let mut file = open_segment_file(path)?;
    let mut raw = [0; FILE_BYTES];
    read_exact(&mut file, &mut raw, "replica promise")?;
    let mut extra = [0];
    if file.read(&mut extra).map_err(|error| promise_io(&error))? != 0 {
        return Err(invalid_promise());
    }
    let current = fs::symlink_metadata(path).map_err(|error| promise_io(&error))?;
    let read = file.metadata().map_err(|error| promise_io(&error))?;
    if !same_file_version(expected, &current) || !same_file_version(expected, &read) {
        return Err(LogError::Corrupt(
            "replica promise changed while being read".into(),
        ));
    }
    decode(&raw, partition_id)
}

fn encode(partition_id: u64, metadata: &ReplicaMeta) -> [u8; FILE_BYTES] {
    let mut raw = [0; FILE_BYTES];
    raw[..8].copy_from_slice(MAGIC);
    let fields = [
        partition_id,
        metadata.promised_epoch.0,
        metadata.min_witness_point.position.0,
        metadata.min_witness_point.epoch.0,
    ];
    for (slot, field) in raw[8..CHECKSUM_OFFSET]
        .as_chunks_mut::<8>()
        .0
        .iter_mut()
        .zip(fields)
    {
        slot.copy_from_slice(&field.to_le_bytes());
    }
    let checksum = crc32c(&raw[..CHECKSUM_OFFSET]);
    raw[CHECKSUM_OFFSET..].copy_from_slice(&checksum.to_le_bytes());
    raw
}

fn decode(raw: &[u8; FILE_BYTES], partition_id: u64) -> Result<ReplicaMeta, LogError> {
    let (mut fields, mut checksum) = raw.split_at(CHECKSUM_OFFSET);
    if checksum.get_u32_le() != crc32c(fields)
        || fields.get_u64_le() != u64::from_le_bytes(*MAGIC)
        || fields.get_u64_le() != partition_id
    {
        return Err(invalid_promise());
    }
    Ok(ReplicaMeta {
        promised_epoch: Epoch(fields.get_u64_le()),
        min_witness_point: LogPoint {
            position: LogPosition(fields.get_u64_le()),
            epoch: Epoch(fields.get_u64_le()),
        },
    })
}

fn invalid_promise() -> LogError {
    LogError::Corrupt("invalid replica promise record".into())
}

fn promise_io(error: &io::Error) -> LogError {
    LogError::Io(format!("access replica promise: {error}"))
}

#[cfg(all(test, target_os = "linux"))]
mod tests;
