//! Persists the boundary through which active appends have been confirmed.

use std::fs::{self, OpenOptions};
use std::io::{self, Read, Write};
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};

use bytes::Buf;
use strata_substrate::LogError;

use crate::journal::crc32c::crc32c;
use crate::journal::segment_io::write_temp;
use crate::journal::segment_names::confirmed_end_name;

use super::directory::LockedDirectory;
use super::header::HEADER_BYTES;
use super::open_segment_file;
use super::record::read_exact;
use super::staging::Staging;

const MAGIC: &[u8; 8] = b"STNJEND1";
const CHECKSUM_OFFSET: usize = 24;
const MARKER_BYTES: usize = 28;

pub(super) struct ConfirmedEnd {
    sequence: NonZeroU64,
    path: PathBuf,
}

impl ConfirmedEnd {
    pub(super) fn new(dir: &Path, sequence: NonZeroU64) -> Self {
        Self {
            sequence,
            path: dir.join(confirmed_end_name(sequence)),
        }
    }

    pub(super) fn read(&self) -> Result<Option<u64>, LogError> {
        match fs::symlink_metadata(&self.path) {
            Ok(_) => self.read_marker().map(Some),
            Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(err) => Err(marker_io(&err)),
        }
    }

    fn read_marker(&self) -> Result<u64, LogError> {
        let mut file = open_segment_file(&self.path)?;
        let mut raw = [0; MARKER_BYTES];
        read_exact(&mut file, &mut raw, "active journal confirmed-end marker")?;
        let mut extra = [0];
        if file.read(&mut extra).map_err(|err| marker_io(&err))? != 0 {
            return Err(invalid_marker());
        }
        let (mut fields, mut checksum) = raw.split_at(CHECKSUM_OFFSET);
        if fields.get_u64_le() != u64::from_le_bytes(*MAGIC)
            || fields.get_u64_le() != self.sequence.get()
            || checksum.get_u32_le() != crc32c(&raw[..CHECKSUM_OFFSET])
        {
            return Err(invalid_marker());
        }
        let offset = fields.get_u64_le();
        if offset < HEADER_BYTES as u64 {
            return Err(invalid_marker());
        }
        Ok(offset)
    }

    pub(super) fn initialize(
        &self,
        journal: &LockedDirectory,
        staging: &Staging,
        confirmed: Option<u64>,
    ) -> Result<(), LogError> {
        let empty_end = HEADER_BYTES as u64;
        if confirmed.is_some_and(|end| end != empty_end) {
            return Err(LogError::Corrupt(
                "confirmed active journal is missing".into(),
            ));
        }
        // Publish the empty marker again if an earlier create left it visible
        // but returned an error before confirming its directory entry.
        self.publish(journal, staging, empty_end)
    }

    /// Publishes an offset only after the active file has been synced through it.
    pub(super) fn publish(
        &self,
        journal: &LockedDirectory,
        staging: &Staging,
        offset: u64,
    ) -> Result<(), LogError> {
        let mut raw = [0; MARKER_BYTES];
        raw[..8].copy_from_slice(MAGIC);
        raw[8..16].copy_from_slice(&self.sequence.get().to_le_bytes());
        raw[16..CHECKSUM_OFFSET].copy_from_slice(&offset.to_le_bytes());
        let checksum = crc32c(&raw[..CHECKSUM_OFFSET]);
        raw[CHECKSUM_OFFSET..].copy_from_slice(&checksum.to_le_bytes());

        let (marker, ()) = write_temp(
            OpenOptions::new().write(true).create_new(true),
            staging.path(),
            |file| {
                file.write_all(&raw)
                    .and_then(|()| file.sync_all())
                    .map_err(|err| marker_io(&err))
            },
        )?;
        staging.replace(journal, &marker, &self.path)?;
        Ok(())
    }
}

fn invalid_marker() -> LogError {
    LogError::Corrupt("invalid active journal confirmed-end marker".into())
}

fn marker_io(error: &io::Error) -> LogError {
    LogError::Io(format!("active journal confirmed-end marker: {error}"))
}
