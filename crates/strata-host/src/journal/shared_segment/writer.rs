//! Writes and atomically publishes a complete immutable segment.

use std::fs::{self, File, OpenOptions};
use std::io::{self, BufWriter, Read, Seek, SeekFrom, Write};
use std::num::NonZeroU64;
use std::path::Path;

use sha2::{Digest, Sha256};
use strata_substrate::LogError;
use thiserror::Error;

use crate::journal::segment_io::{sync_dir, write_temp};
use crate::journal::shared_format::{JournalExtent, MAX_CHECKED_EXTENTS, SegmentIndex};

use super::bases::BaseStore;
use super::confirmed_end::ConfirmedEnd;
use super::directory::{LockedDirectory, same_file_version, same_inode};
use super::header::{HEADER_BYTES, encode_header};
use super::record::read_exact;
use super::rotation::{
    require_no_split, require_standalone_restore, restore_end, retire_marker, rotation_mismatch,
};
use super::staging::Staging;
use super::{SegmentRecord, open_segment_file, segment_path};

/// Failure to publish a sealed shared segment.
#[derive(Debug, Error)]
pub enum SealedWriteError {
    /// The write did not publish a new segment.
    #[error(transparent)]
    BeforePublication(#[from] LogError),
    /// The final name may be visible, and publication could not be confirmed.
    #[error("sealed segment publication is indeterminate: {source}")]
    Indeterminate {
        /// Verifies the attempted segment and retries durable publication.
        publication: PendingSealedSegment,
        /// The publication confirmation failure.
        #[source]
        source: LogError,
    },
}

/// The expected contents of a sealed segment with indeterminate publication.
#[derive(Debug)]
pub struct PendingSealedSegment {
    sequence: NonZeroU64,
    contents: Box<PublicationContents>,
    synced_file: File,
    directory: File,
    staging: Staging,
}

#[derive(Debug)]
struct PublicationContents {
    len: u64,
    digest: [u8; 32],
    expected_end: Option<u64>,
}

impl PendingSealedSegment {
    /// Verifies the exact attempted contents, syncs the original journal directory,
    /// and confirms the committed suffix watermark.
    ///
    /// Pass the directory supplied to [`write_sealed_segment`]. A failure leaves this
    /// handle usable for another confirmation attempt.
    pub fn confirm(&self, dir: impl AsRef<Path>) -> Result<(), LogError> {
        self.confirm_with_sync(dir.as_ref(), sync_dir)
    }

    pub(super) fn confirm_with_sync(
        &self,
        dir: &Path,
        sync: impl FnOnce(&Path) -> Result<(), LogError>,
    ) -> Result<(), LogError> {
        let journal = LockedDirectory::open(dir)?;
        require_no_split(journal.path())?;
        if !journal.matches(&self.directory)? {
            return Err(publication_mismatch());
        }
        let mut bases = BaseStore::open(&journal)?;
        require_standalone_restore(&journal, &bases, self.sequence)?;
        let cut = bases.trim_boundary(&journal)?;
        journal.require_shared_segments(cut)?;
        let path = segment_path(journal.path(), self.sequence);
        self.finish(&journal, &path, cut, sync)?;
        self.complete_restore(&journal, &mut bases)
    }

    fn complete_restore(
        &self,
        journal: &LockedDirectory,
        bases: &mut BaseStore,
    ) -> Result<(), LogError> {
        let marker = ConfirmedEnd::new(journal.path(), self.sequence);
        let end = restore_end(journal, bases, self.sequence, &marker)?;
        if end.is_some() && end != self.contents.expected_end {
            return Err(rotation_mismatch());
        }
        bases.advance_suffix(journal, self.sequence)?;
        end.map_or(Ok(()), |end| {
            retire_marker(journal, &marker, self.sequence, end)
        })
    }

    fn finish(
        &self,
        journal: &LockedDirectory,
        path: &Path,
        cut: Option<NonZeroU64>,
        sync: impl FnOnce(&Path) -> Result<(), LogError>,
    ) -> Result<(), LogError> {
        verify_path_identity(&self.synced_file, path)?;
        self.staging.reconcile(journal)?;
        // Unlinking staging changes the file's metadata. Retain the version checked
        // after cleanup so a later write cannot be mistaken for the version we synced.
        let verified = self.verify_contents(path)?;
        self.synced_file
            .sync_all()
            .map_err(|err| confirmation_io(&err))?;
        sync(journal.path())?;
        journal.require_shared_segments(cut)?;
        verify_file_version(&verified, path)?;
        journal.verify_path()
    }

    fn verify_contents(&self, path: &Path) -> Result<fs::Metadata, LogError> {
        let mut file = open_segment_file(path)?;
        let metadata = file.metadata().map_err(|err| confirmation_io(&err))?;
        verify_identity(&self.synced_file, &metadata)?;
        if metadata.len() != self.contents.len || !metadata.permissions().readonly() {
            return Err(publication_mismatch());
        }
        let mut header = [0; HEADER_BYTES];
        read_exact(&mut file, &mut header, "shared segment header")?;
        let mut body = SegmentBody {
            out: &mut io::sink(),
            digest: Sha256::new(),
        };
        let body_len = self.contents.len - HEADER_BYTES as u64;
        let read =
            io::copy(&mut file.take(body_len), &mut body).map_err(|err| confirmation_io(&err))?;
        body.digest.update(header);
        let actual: [u8; 32] = body.digest.finalize().into();
        if read != body_len || actual != self.contents.digest {
            return Err(publication_mismatch());
        }
        verify_file_version(&metadata, path)?;
        Ok(metadata)
    }
}

fn verify_identity(file: &File, current: &fs::Metadata) -> Result<(), LogError> {
    let original = file.metadata().map_err(|err| confirmation_io(&err))?;
    if !current.is_file() || !same_inode(&original, current) {
        return Err(publication_mismatch());
    }
    Ok(())
}

fn verify_path_identity(file: &File, path: &Path) -> Result<(), LogError> {
    verify_identity(file, &path_metadata(path)?)
}

fn verify_file_version(verified: &fs::Metadata, path: &Path) -> Result<(), LogError> {
    if !same_file_version(verified, &path_metadata(path)?) {
        return Err(publication_mismatch());
    }
    Ok(())
}

fn path_metadata(path: &Path) -> Result<fs::Metadata, LogError> {
    fs::symlink_metadata(path).map_err(|err| confirmation_io(&err))
}

fn confirmation_io(err: &io::Error) -> LogError {
    LogError::Io(format!("confirm sealed segment publication: {err}"))
}

fn publication_mismatch() -> LogError {
    LogError::Corrupt("shared segment does not match the attempted publication".into())
}

/// Writes a sealed shared segment into an existing journal directory.
///
/// Records are streamed into a private staging file. The complete file is made read-only,
/// synced, and linked by descriptor before staging cleanup and directory sync. An existing
/// sealed or active sequence is never replaced. Under the journal directory lock, the
/// writer rejects any sequence below the first sealed sequence in a published base table.
/// If the table records a committed trim, the suffix watermark is advanced as needed
/// after syncing the sealed segment and before acknowledging publication.
/// Extending that watermark requires a consecutive sealed suffix and prior rotation
/// of any earlier active segment.
/// To restore a required sequence with only a confirmed-end marker, supply independently
/// verified records that end at its offset. The writer retires the marker after publication.
/// Publication requires Linux with procfs, directory sync, and filesystem hard links.
/// `max_record_bytes` bounds the record area that the caller assigns to this segment.
pub fn write_sealed_segment(
    dir: impl AsRef<Path>,
    sequence: NonZeroU64,
    records: impl IntoIterator<Item = SegmentRecord>,
    max_record_bytes: u64,
) -> Result<(), SealedWriteError> {
    write_with_sync(dir.as_ref(), sequence, records, max_record_bytes, sync_dir)
}

pub(super) fn write_with_sync(
    dir: &Path,
    sequence: NonZeroU64,
    records: impl IntoIterator<Item = SegmentRecord>,
    max_record_bytes: u64,
    sync: impl FnOnce(&Path) -> Result<(), LogError>,
) -> Result<(), SealedWriteError> {
    write_with_link(
        dir,
        sequence,
        records,
        max_record_bytes,
        sync,
        LockedDirectory::link,
    )
}

pub(super) fn write_with_link(
    dir: &Path,
    sequence: NonZeroU64,
    records: impl IntoIterator<Item = SegmentRecord>,
    max_record_bytes: u64,
    sync: impl FnOnce(&Path) -> Result<(), LogError>,
    link: impl FnOnce(&LockedDirectory, &File, NonZeroU64) -> Result<(), LogError>,
) -> Result<(), SealedWriteError> {
    let journal = LockedDirectory::open(dir)?;
    require_no_split(journal.path())?;
    let mut bases = BaseStore::open(&journal)?;
    let marker = ConfirmedEnd::new(journal.path(), sequence);
    let publication = write_locked(
        &journal,
        SealedTarget {
            sequence,
            cut: bases.trim_boundary(&journal)?,
        },
        records.into_iter().map(Ok),
        max_record_bytes,
        || {
            require_standalone_restore(&journal, &bases, sequence)?;
            restore_end(&journal, &bases, sequence, &marker)
        },
        sync,
        link,
    )?;
    publication
        .complete_restore(&journal, &mut bases)
        .map_err(|source| SealedWriteError::Indeterminate {
            publication,
            source,
        })
}

#[derive(Clone, Copy)]
pub(super) struct SealedTarget {
    pub(super) sequence: NonZeroU64,
    pub(super) cut: Option<NonZeroU64>,
}

pub(super) fn write_locked(
    journal: &LockedDirectory,
    target: SealedTarget,
    records: impl IntoIterator<Item = Result<SegmentRecord, LogError>>,
    max_record_bytes: u64,
    check_source: impl Fn() -> Result<Option<u64>, LogError>,
    sync: impl FnOnce(&Path) -> Result<(), LogError>,
    link: impl FnOnce(&LockedDirectory, &File, NonZeroU64) -> Result<(), LogError>,
) -> Result<PendingSealedSegment, SealedWriteError> {
    let SealedTarget { sequence, cut } = target;
    let directory = journal.pin()?;
    let path = segment_path(journal.path(), sequence);
    journal.require_shared_segments(cut)?;
    let staging = Staging::open(journal.path())?;
    staging.reconcile(journal)?;
    require_absent(&path)?;
    let expected_end = check_source()?;
    let (synced_file, contents) = write_temp(
        OpenOptions::new().write(true).create_new(true),
        staging.path(),
        |file| {
            let written = write_contents(file, sequence, records, max_record_bytes, expected_end)?;
            seal_file(file).map_err(|err| write_io(&err))?;
            Ok(written)
        },
    )?;
    let publication = PendingSealedSegment {
        sequence,
        contents: Box::new(contents),
        synced_file,
        directory,
        staging,
    };
    if let Err(error) = preflight_link(journal, &publication, &path, cut, check_source) {
        publication.staging.reconcile(journal)?;
        return Err(error.into());
    }
    let result = match link(journal, &publication.synced_file, sequence) {
        Err(source) if verify_path_identity(&publication.synced_file, &path).is_err() => {
            Err(source)
        }
        _ => publication.finish(journal, &path, cut, sync),
    };
    match result {
        Ok(()) => Ok(publication),
        Err(source) => Err(SealedWriteError::Indeterminate {
            publication,
            source,
        }),
    }
}

fn preflight_link(
    journal: &LockedDirectory,
    publication: &PendingSealedSegment,
    path: &Path,
    cut: Option<NonZeroU64>,
    check_source: impl FnOnce() -> Result<Option<u64>, LogError>,
) -> Result<(), LogError> {
    let staging = &publication.staging;
    staging.verify_path(journal.path())?;
    verify_path_identity(&publication.synced_file, staging.path())?;
    journal.verify_path()?;
    journal.require_shared_segments(cut)?;
    require_absent(path)?;
    if check_source()? != publication.contents.expected_end {
        return Err(rotation_mismatch());
    }
    Ok(())
}

pub(super) fn seal_file(file: &File) -> io::Result<()> {
    let mut permissions = file.metadata()?.permissions();
    permissions.set_readonly(true);
    file.set_permissions(permissions)?;
    file.sync_all()
}

fn write_io(err: &io::Error) -> LogError {
    LogError::Io(format!("write sealed segment: {err}"))
}

fn write_contents(
    file: &mut (impl Write + Seek),
    sequence: NonZeroU64,
    records: impl IntoIterator<Item = Result<SegmentRecord, LogError>>,
    max_record_bytes: u64,
    expected_end: Option<u64>,
) -> Result<PublicationContents, LogError> {
    let mut out = BufWriter::new(file);
    out.seek(SeekFrom::Start(HEADER_BYTES as u64))
        .map_err(|err| write_io(&err))?;
    let mut body = SegmentBody {
        out: &mut out,
        digest: Sha256::new(),
    };
    let mut index = ExtentTable::new(max_record_bytes);
    for record in records {
        let record = record?;
        let encoded = record.encode()?;
        index.include(&record, &encoded)?;
        body.write_all(&encoded).map_err(|err| write_io(&err))?;
    }
    if expected_end.is_some_and(|end| end != index.offset) {
        return Err(rotation_mismatch());
    }
    let index_checksum = index.finish()?.write_checksummed(&mut body)?;
    // Hash the header last so records can be streamed before the index checksum is known.
    let header = encode_header(sequence, index_checksum);
    body.digest.update(header);
    let digest = body.digest.finalize().into();
    let len = out.stream_position().map_err(|err| write_io(&err))?;
    out.seek(SeekFrom::Start(0)).map_err(|err| write_io(&err))?;
    out.write_all(&header).map_err(|err| write_io(&err))?;
    out.flush().map_err(|err| write_io(&err))?;
    Ok(PublicationContents {
        len,
        digest,
        expected_end,
    })
}

struct SegmentBody<'a, W> {
    out: &'a mut W,
    digest: Sha256,
}

impl<W: Write> Write for SegmentBody<'_, W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let written = self.out.write(buf)?;
        self.digest.update(&buf[..written]);
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.out.flush()
    }
}

struct ExtentTable {
    extents: Vec<JournalExtent>,
    digests: Vec<[u8; 32]>,
    digest: Sha256,
    offset: u64,
    max_record_bytes: u64,
}

impl ExtentTable {
    fn new(max_record_bytes: u64) -> Self {
        Self {
            extents: Vec::new(),
            digests: Vec::new(),
            digest: Sha256::new(),
            offset: HEADER_BYTES as u64,
            max_record_bytes,
        }
    }

    fn include(&mut self, record: &SegmentRecord, encoded: &[u8]) -> Result<(), LogError> {
        let end = self
            .offset
            .checked_add(encoded.len() as u64)
            .filter(|end| *end - HEADER_BYTES as u64 <= self.max_record_bytes)
            .ok_or_else(|| {
                LogError::Corrupt("shared segment record area exceeds its size limit".into())
            })?;
        let position = record.position();
        let partition_id = record.partition_id();
        if let Some(last) = self
            .extents
            .last_mut()
            .filter(|last| last.partition_id == partition_id)
        {
            last.min_position = last.min_position.min(position);
            last.max_position = last.max_position.max(position);
            last.byte_len = end - last.byte_offset;
        } else {
            if self.extents.len() >= MAX_CHECKED_EXTENTS {
                return Err(LogError::Io(
                    "shared segment has reached its extent limit. \
                     For pre-upgrade active journals, use seal_active_segment_split"
                        .into(),
                ));
            }
            if !self.extents.is_empty() {
                self.digests.push(self.digest.finalize_reset().into());
            }
            self.extents.push(JournalExtent {
                partition_id,
                min_position: position,
                max_position: position,
                byte_offset: self.offset,
                byte_len: encoded.len() as u64,
            });
        }
        self.digest.update(encoded);
        self.offset = end;
        Ok(())
    }

    fn finish(mut self) -> Result<SegmentIndex, LogError> {
        if !self.extents.is_empty() {
            self.digests.push(self.digest.finalize().into());
        }
        SegmentIndex::with_digests(
            (HEADER_BYTES as u64)..self.offset,
            self.extents,
            self.digests,
        )
    }
}

fn require_absent(path: &Path) -> Result<(), LogError> {
    match fs::symlink_metadata(path) {
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(LogError::Io(format!(
            "check shared segment {}: {err}",
            path.display()
        ))),
        Ok(_) => Err(LogError::Io(format!(
            "shared segment {} already exists",
            path.display()
        ))),
    }
}

#[cfg(all(test, not(target_os = "linux")))]
#[test]
fn unsupported_publication_does_not_touch_the_directory() {
    let dir = tempfile::tempdir().unwrap();
    assert!(matches!(
        write_sealed_segment(dir.path(), NonZeroU64::MIN, [], 0),
        Err(SealedWriteError::BeforePublication(LogError::Io(message)))
            if message.contains("requires Linux descriptor-bound")
    ));
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
}
