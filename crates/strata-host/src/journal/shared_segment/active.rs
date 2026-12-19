//! Durable append and torn-tail recovery for the current shared journal segment.

use std::fs::{self, File, Metadata, OpenOptions};
use std::io::{self, BufWriter, Seek, SeekFrom, Write};
use std::num::NonZeroU64;
use std::ops::Range;
use std::path::{Path, PathBuf};

use bytes::Bytes;
use strata_substrate::LogError;

use crate::journal::segment_io::{sync_dir, write_temp};
use crate::journal::segment_names::{active_name, confirmed_end_name, parse_active_sequence};

use super::active_scan::visit_prefix;
use super::confirmed_end::ConfirmedEnd;
use super::directory::{LockedDirectory, same_file_version, same_inode};
use super::header::{HEADER_BYTES, encode_active_header, read_active_header};
use super::staging::Staging;
use super::{SegmentRecord, open_segment, segment_path};

/// A writable shared journal segment, held under the journal directory lock.
pub struct ActiveSegment {
    file: File,
    journal: LockedDirectory,
    path: PathBuf,
    synced: Metadata,
    staging: Staging,
    boundary: ConfirmedEnd,
    limit: u64,
    discarded_tail_bytes: u64,
    faulted: bool,
}

impl ActiveSegment {
    /// Opens or creates the active segment in a durably provisioned journal directory.
    ///
    /// If provisioning creates the journal directory or any of its ancestors, the
    /// provisioner must sync each new directory's parent before opening the segment.
    /// Reopen validates the confirmed prefix and removes bytes beyond it.
    /// The directory has one active segment at a time. Requesting a different unsealed
    /// sequence returns [`LogError::OutOfOrder`] with the existing and requested sequences.
    /// Publication requires Linux with procfs, hard links, durable directory sync,
    /// and crash-atomic marker replacement from staging into the journal directory.
    /// After a crash during replacement, the canonical name must resolve to either
    /// the previous durable marker or the newly synced marker.
    /// The filesystem and storage stack must preserve the synced confirmed prefix
    /// across crashes or power loss during later appends and recovery truncation,
    /// even when those operations touch a sector that contains confirmed bytes.
    pub fn open(
        dir: impl AsRef<Path>,
        sequence: NonZeroU64,
        max_record_bytes: u64,
    ) -> Result<Self, LogError> {
        let limit = (HEADER_BYTES as u64)
            .checked_add(max_record_bytes)
            .ok_or_else(|| LogError::Io("active journal segment size limit overflow".into()))?;
        let journal = LockedDirectory::open(dir.as_ref())?;
        journal.require_shared_segments()?;
        require_current_sequence(&journal, sequence)?;
        let path = journal.path().join(active_name(sequence));
        let staging = Staging::open(journal.path())?;
        staging.reconcile()?;
        let boundary = ConfirmedEnd::new(journal.path(), sequence);
        let (file, synced, discarded_tail_bytes) =
            open_active_file(&journal, &staging, &path, sequence, &boundary, limit)?;
        Ok(Self {
            file,
            journal,
            path,
            synced,
            staging,
            boundary,
            limit,
            discarded_tail_bytes,
            faulted: false,
        })
    }

    /// Byte range containing the confirmed record prefix.
    #[must_use]
    pub fn record_bytes(&self) -> Range<u64> {
        (HEADER_BYTES as u64)..self.synced.len()
    }

    /// Bytes removed from the unconfirmed tail when this segment was opened.
    #[must_use]
    pub const fn discarded_tail_bytes(&self) -> u64 {
        self.discarded_tail_bytes
    }

    /// Syncs a batch of inline records and durably publishes its confirmed end.
    ///
    /// On a write or sync error, reopen the segment before another append.
    pub fn append(&mut self, records: &[SegmentRecord]) -> Result<(), LogError> {
        self.append_with_sync(records, File::sync_data)
    }

    fn append_with_sync(
        &mut self,
        records: &[SegmentRecord],
        sync: impl FnOnce(&File) -> io::Result<()>,
    ) -> Result<(), LogError> {
        if self.faulted {
            return Err(LogError::Io(
                "reopen active journal after an uncertain append".into(),
            ));
        }
        if records.is_empty() {
            return Ok(());
        }
        let (frames, end) = encode_batch(records, self.synced.len(), self.limit)?;
        verify_version(&self.path, &self.synced)?;
        self.journal.verify_path()?;
        self.faulted = true;
        self.file
            .seek(SeekFrom::Start(self.synced.len()))
            .map_err(|err| active_io(&err))?;
        write_batch(&mut self.file, &frames).map_err(|err| active_io(&err))?;
        sync(&self.file).map_err(|err| active_io(&err))?;
        let synced = self.file.metadata().map_err(|err| active_io(&err))?;
        verify_length(&self.path, &synced, end)?;
        self.boundary.publish(&self.journal, &self.staging, end)?;
        verify_version(&self.path, &synced)?;
        self.synced = synced;
        self.faulted = false;
        Ok(())
    }

    /// Visits confirmed active records in physical order.
    /// Publish replayed state only after the visit succeeds.
    pub fn visit_records(
        &mut self,
        visit: impl FnMut(SegmentRecord) -> Result<(), LogError>,
    ) -> Result<(), LogError> {
        visit_prefix(&mut self.file, self.synced.len(), visit)
    }
}

fn recover(
    journal: &LockedDirectory,
    path: &Path,
    sequence: NonZeroU64,
    confirmed: u64,
    limit: u64,
) -> Result<(File, Metadata, u64), LogError> {
    let mut file = open_segment(path, true)?;
    let original = file.metadata().map_err(|err| active_io(&err))?;
    let len = original.len();
    validate_prefix(&mut file, sequence, len, confirmed, limit)?;
    verify_version(path, &original)?;
    journal.verify_path()?;
    if len > confirmed {
        // A failed writeback can leave complete frames in cache. Only the
        // published boundary establishes which bytes may survive recovery.
        file.set_len(confirmed).map_err(|err| active_io(&err))?;
    }
    file.sync_all().map_err(|err| active_io(&err))?;
    let synced = file.metadata().map_err(|err| active_io(&err))?;
    sync_dir(journal.path())?;
    verify_length(path, &synced, confirmed)?;
    journal.verify_path()?;
    Ok((file, synced, len - confirmed))
}

fn validate_prefix(
    file: &mut File,
    sequence: NonZeroU64,
    len: u64,
    confirmed: u64,
    limit: u64,
) -> Result<(), LogError> {
    if len < confirmed {
        return Err(LogError::Corrupt(
            "active journal is shorter than its confirmed end".into(),
        ));
    }
    if confirmed > limit {
        return Err(LogError::Io(
            "confirmed active journal prefix exceeds its configured limit".into(),
        ));
    }
    read_active_header(file, sequence)?;
    visit_prefix(file, confirmed, |_| Ok(()))
}

fn require_current_sequence(
    journal: &LockedDirectory,
    sequence: NonZeroU64,
) -> Result<(), LogError> {
    let active = find_active_sequence(journal)?;
    let sealed_path = segment_path(journal.path(), sequence);
    match fs::symlink_metadata(&sealed_path) {
        Ok(_) => {
            return Err(LogError::Io(format!(
                "journal sequence {sequence} is sealed"
            )));
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        Err(err) => return Err(active_io(&err)),
    }
    if let Some(active) = active.filter(|active| *active != sequence) {
        return Err(LogError::OutOfOrder {
            expected: active.get(),
            actual: sequence.get(),
        });
    }
    Ok(())
}

fn find_active_sequence(journal: &LockedDirectory) -> Result<Option<NonZeroU64>, LogError> {
    let mut active = None;
    let entries = fs::read_dir(journal.path()).map_err(|err| active_io(&err))?;
    for entry in entries {
        let entry = entry.map_err(|err| active_io(&err))?;
        let filename = entry.file_name();
        let Some(id) = filename.to_str().and_then(parse_active_sequence) else {
            continue;
        };
        let sequence = NonZeroU64::new(id)
            .ok_or_else(|| LogError::Corrupt("zero sequence in active journal filename".into()))?;
        if filename != active_name(sequence).as_str()
            && filename != confirmed_end_name(sequence).as_str()
        {
            return Err(LogError::Corrupt(format!(
                "noncanonical active journal filename {}",
                entry.path().display()
            )));
        }
        if active
            .replace(sequence)
            .is_some_and(|previous| previous != sequence)
        {
            return Err(LogError::Corrupt(
                "shared journal has multiple active sequences".into(),
            ));
        }
    }
    Ok(active)
}

fn open_active_file(
    journal: &LockedDirectory,
    staging: &Staging,
    path: &Path,
    sequence: NonZeroU64,
    boundary: &ConfirmedEnd,
    limit: u64,
) -> Result<(File, Metadata, u64), LogError> {
    let confirmed = boundary.read()?;
    match fs::symlink_metadata(path) {
        Ok(_) => {
            let confirmed = confirmed.ok_or_else(|| {
                LogError::Corrupt("active journal confirmed-end marker is missing".into())
            })?;
            recover(journal, path, sequence, confirmed, limit)
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            boundary.initialize(journal, staging, confirmed)?;
            create(journal, staging, path, sequence)
        }
        Err(err) => Err(active_io(&err)),
    }
}

fn create(
    journal: &LockedDirectory,
    staging: &Staging,
    path: &Path,
    sequence: NonZeroU64,
) -> Result<(File, Metadata, u64), LogError> {
    let (file, ()) = write_temp(
        OpenOptions::new().read(true).write(true).create_new(true),
        staging.path(),
        |file| {
            file.write_all(&encode_active_header(sequence))
                .and_then(|()| file.sync_all())
                .map_err(|err| active_io(&err))
        },
    )?;
    journal.verify_path()?;
    staging.verify_path(journal.path())?;
    let linked = journal.link_name(&file, &active_name(sequence));
    let expected = file.metadata().map_err(|err| active_io(&err))?;
    let current = fs::symlink_metadata(path).map_err(|err| active_io(&err));
    if !current.is_ok_and(|meta| same_inode(&expected, &meta)) {
        linked?;
        return Err(segment_changed());
    }
    staging.reconcile()?;
    let synced = file.metadata().map_err(|err| active_io(&err))?;
    sync_dir(journal.path())?;
    verify_length(path, &synced, HEADER_BYTES as u64)?;
    journal.verify_path()?;
    Ok((file, synced, 0))
}

fn encode_batch(
    records: &[SegmentRecord],
    mut end: u64,
    limit: u64,
) -> Result<(Vec<Bytes>, u64), LogError> {
    let mut frames = Vec::new();
    for record in records {
        let encoded = record.encode()?;
        end = end
            .checked_add(encoded.len() as u64)
            .filter(|end| *end <= limit)
            .ok_or_else(|| {
                LogError::Io("active journal segment has reached its size limit".into())
            })?;
        frames.push(encoded);
    }
    Ok((frames, end))
}

fn write_batch(file: &mut File, frames: &[Bytes]) -> io::Result<()> {
    let mut writer = BufWriter::new(file);
    for frame in frames {
        writer.write_all(frame)?;
    }
    writer.flush()
}

fn verify_length(path: &Path, metadata: &Metadata, len: u64) -> Result<(), LogError> {
    if metadata.len() != len {
        return Err(segment_changed());
    }
    verify_version(path, metadata)
}

fn verify_version(path: &Path, expected: &Metadata) -> Result<(), LogError> {
    let actual = fs::symlink_metadata(path).map_err(|err| active_io(&err))?;
    if !same_file_version(expected, &actual) {
        return Err(segment_changed());
    }
    Ok(())
}

fn segment_changed() -> LogError {
    LogError::Corrupt("active journal segment changed during a locked operation".into())
}

fn active_io(error: &io::Error) -> LogError {
    LogError::Io(format!("active journal segment: {error}"))
}

#[cfg(all(test, target_os = "linux"))]
mod tests;
