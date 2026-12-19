//! Durable append and torn-tail recovery for the current shared journal segment.

use std::fs::{self, File, Metadata, OpenOptions};
use std::io::{self, BufWriter, Seek, SeekFrom, Write};
use std::num::NonZeroU64;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use bytes::Bytes;
use strata_substrate::LogError;

use crate::journal::segment_io::{sync_dir, write_temp};
use crate::journal::segment_names::{active_name, confirmed_end_name, parse_active_sequence};
use crate::journal::shared_format::MAX_CHECKED_EXTENTS;

use super::active_scan::visit_prefix;
use super::bases::BaseStore;
use super::confirmed_end::ConfirmedEnd;
use super::directory::{LockedDirectory, same_file_version, same_inode};
use super::header::{HEADER_BYTES, encode_active_header, read_active_header};
use super::rotation::require_no_split;
use super::staging::Staging;
use super::{SegmentRecord, open_segment, segment_path};

/// A writable shared journal segment, held under the journal directory lock.
pub struct ActiveSegment {
    journal: Arc<LockedDirectory>,
    path: PathBuf,
    staging: Staging,
    boundary: ConfirmedEnd,
    contents: ActiveContents,
    limit: u64,
    faulted: bool,
}

struct ActiveContents {
    file: File,
    synced: Metadata,
    discarded_tail_bytes: u64,
    runs: RecordRuns,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct RecordRuns {
    last_partition: Option<u64>,
    count: usize,
}

impl RecordRuns {
    fn observe(&mut self, partition: u64) {
        if self.last_partition.replace(partition) != Some(partition) {
            self.count = self.count.saturating_add(1);
        }
    }

    fn check_limit(self) -> Result<(), PrepareError> {
        if self.count > MAX_CHECKED_EXTENTS {
            return Err(PrepareError::Capacity(
                "active journal segment has reached its extent limit",
            ));
        }
        Ok(())
    }
}

impl ActiveSegment {
    /// Opens or creates the active segment in a durably provisioned journal directory.
    ///
    /// If provisioning creates the journal directory or any of its ancestors, the
    /// provisioner must sync each new directory's parent before opening the segment.
    /// Reopen validates the confirmed prefix and removes bytes beyond it.
    /// The directory has one active segment at a time. Requesting a different unsealed
    /// sequence returns [`LogError::OutOfOrder`] with the existing and requested sequences.
    /// The requested sequence must follow any sealed boundary recorded in `bases.bin`,
    /// and the entire covered sealed range must exist.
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
        let journal = Arc::new(LockedDirectory::open(dir.as_ref())?);
        let mut bases = BaseStore::open(&journal)?;
        Self::open_locked(journal, &mut bases, sequence, max_record_bytes)
    }

    pub(super) fn open_locked(
        journal: Arc<LockedDirectory>,
        bases: &mut BaseStore,
        sequence: NonZeroU64,
        limit: u64,
    ) -> Result<Self, LogError> {
        require_no_split(journal.path())?;
        if let Some(covered) = bases.load(&journal)? {
            let sealed = journal.shared_sequences(covered.trim_boundary())?;
            covered.validate_active(&journal, &sealed, sequence)?;
        } else {
            journal.require_shared_segments(None)?;
        }
        require_current_sequence(&journal, sequence)?;
        bases.require_uncovered_sequence(&journal, sequence)?;
        let path = journal.path().join(active_name(sequence));
        let staging = Staging::open(journal.path())?;
        staging.reconcile(&journal)?;
        let boundary = ConfirmedEnd::new(journal.path(), sequence);
        let contents = open_active_file(&journal, &staging, &path, sequence, &boundary, limit)?;
        bases.advance_suffix(&journal, sequence)?;
        Ok(Self {
            journal,
            path,
            staging,
            boundary,
            contents,
            limit,
            faulted: false,
        })
    }

    /// Byte range containing the confirmed record prefix.
    #[must_use]
    pub fn record_bytes(&self) -> Range<u64> {
        (HEADER_BYTES as u64)..self.contents.synced.len()
    }

    /// Bytes removed from the unconfirmed tail when this segment was opened.
    #[must_use]
    pub const fn discarded_tail_bytes(&self) -> u64 {
        self.contents.discarded_tail_bytes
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
        let batch = self.prepare(records)?;
        self.write_prepared(&batch, sync)
    }

    pub(super) fn check_writable(&self) -> Result<(), LogError> {
        if self.faulted {
            return Err(LogError::Io(
                "reopen active journal after an uncertain append".into(),
            ));
        }
        Ok(())
    }

    pub(super) fn prepare(&self, records: &[SegmentRecord]) -> Result<EncodedBatch, PrepareError> {
        self.check_writable()?;
        encode_batch(
            records,
            self.contents.synced.len(),
            self.limit,
            self.contents.runs,
        )
    }

    pub(super) fn prepare_empty(
        records: &[SegmentRecord],
        limit: u64,
    ) -> Result<EncodedBatch, PrepareError> {
        encode_batch(records, HEADER_BYTES as u64, limit, RecordRuns::default())
    }

    pub(super) fn write_prepared(
        &mut self,
        batch: &EncodedBatch,
        sync: impl FnOnce(&File) -> io::Result<()>,
    ) -> Result<(), LogError> {
        if batch.frames.is_empty() {
            return Ok(());
        }
        let contents = &mut self.contents;
        let start = contents.synced.len();
        if start != batch.start {
            return Err(segment_changed());
        }
        verify_version(&self.path, &contents.synced)?;
        self.journal.verify_path()?;
        self.faulted = true;
        contents
            .file
            .seek(SeekFrom::Start(start))
            .map_err(|err| active_io(&err))?;
        write_batch(&mut contents.file, &batch.frames).map_err(|err| active_io(&err))?;
        sync(&contents.file).map_err(|err| active_io(&err))?;
        let synced = contents.file.metadata().map_err(|err| active_io(&err))?;
        verify_length(&self.path, &synced, batch.end)?;
        self.boundary
            .publish(&self.journal, &self.staging, batch.end)?;
        verify_version(&self.path, &synced)?;
        contents.synced = synced;
        contents.runs = batch.runs;
        self.faulted = false;
        Ok(())
    }

    /// Visits confirmed active records in physical order.
    /// Publish replayed state only after the visit succeeds.
    pub fn visit_records(
        &mut self,
        visit: impl FnMut(SegmentRecord) -> Result<(), LogError>,
    ) -> Result<(), LogError> {
        visit_prefix(&mut self.contents.file, self.contents.synced.len(), visit)
    }

    pub(super) fn visit_records_read_only(
        &self,
        visit: impl FnMut(SegmentRecord) -> Result<(), LogError>,
    ) -> Result<(), LogError> {
        let synced = &self.contents.synced;
        let mut file = open_segment(&self.path, false)?;
        if !same_file_version(synced, &file.metadata().map_err(|err| active_io(&err))?) {
            return Err(segment_changed());
        }
        visit_prefix(&mut file, synced.len(), visit)?;
        verify_version(&self.path, synced)
    }
}

fn recover(
    journal: &LockedDirectory,
    path: &Path,
    sequence: NonZeroU64,
    confirmed: u64,
    limit: u64,
) -> Result<ActiveContents, LogError> {
    let mut file = open_segment(path, true)?;
    let original = file.metadata().map_err(|err| active_io(&err))?;
    let len = original.len();
    let runs = validate_prefix(&mut file, sequence, len, confirmed, limit)?;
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
    Ok(ActiveContents {
        file,
        synced,
        discarded_tail_bytes: len - confirmed,
        runs,
    })
}

fn validate_prefix(
    file: &mut File,
    sequence: NonZeroU64,
    len: u64,
    confirmed: u64,
    limit: u64,
) -> Result<RecordRuns, LogError> {
    if len < confirmed {
        return Err(LogError::Corrupt(
            "active journal is shorter than its confirmed end".into(),
        ));
    }
    if confirmed.saturating_sub(HEADER_BYTES as u64) > limit {
        return Err(LogError::Io(
            "confirmed active journal prefix exceeds its configured limit".into(),
        ));
    }
    read_active_header(file, sequence)?;
    let mut runs = RecordRuns::default();
    visit_prefix(file, confirmed, |record| {
        runs.observe(record.partition_id());
        Ok(())
    })?;
    Ok(runs)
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

pub(super) fn find_active_sequence(
    journal: &LockedDirectory,
) -> Result<Option<NonZeroU64>, LogError> {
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
) -> Result<ActiveContents, LogError> {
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
) -> Result<ActiveContents, LogError> {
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
    staging.reconcile(journal)?;
    let synced = file.metadata().map_err(|err| active_io(&err))?;
    sync_dir(journal.path())?;
    verify_length(path, &synced, HEADER_BYTES as u64)?;
    journal.verify_path()?;
    Ok(ActiveContents {
        file,
        synced,
        discarded_tail_bytes: 0,
        runs: RecordRuns::default(),
    })
}

pub(super) struct EncodedBatch {
    frames: Vec<Bytes>,
    start: u64,
    end: u64,
    runs: RecordRuns,
}

pub(super) enum PrepareError {
    Capacity(&'static str),
    Log(LogError),
}

impl From<LogError> for PrepareError {
    fn from(error: LogError) -> Self {
        Self::Log(error)
    }
}

impl From<PrepareError> for LogError {
    fn from(error: PrepareError) -> Self {
        match error {
            PrepareError::Capacity(message) => Self::Io(message.into()),
            PrepareError::Log(error) => error,
        }
    }
}

fn encode_batch(
    records: &[SegmentRecord],
    start: u64,
    limit: u64,
    mut runs: RecordRuns,
) -> Result<EncodedBatch, PrepareError> {
    let mut end = start;
    let mut frames = Vec::new();
    for record in records {
        runs.observe(record.partition_id());
        runs.check_limit()?;
        let encoded = record.encode()?;
        end = end
            .checked_add(encoded.len() as u64)
            .filter(|end| *end - HEADER_BYTES as u64 <= limit)
            .ok_or(PrepareError::Capacity(
                "active journal segment has reached its size limit",
            ))?;
        frames.push(encoded);
    }
    Ok(EncodedBatch {
        frames,
        start,
        end,
        runs,
    })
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
