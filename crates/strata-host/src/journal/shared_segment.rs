//! Active and sealed segments of the node-wide journal.

mod active;
mod active_scan;
mod bases;
mod confirmed_end;
mod directory;
mod header;
mod identity;
mod node;
mod partition;
mod promises;
mod provision;
mod record;
mod rotation;
mod staging;
mod trim;
mod writer;

#[cfg(all(test, target_os = "linux"))]
mod tests;

use std::fs::{self, File, Metadata};
use std::io::{self, BufReader, Read, Seek, SeekFrom};
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};

use sha2::{Digest, Sha256};
use strata_substrate::{LogError, LogPoint, LogPosition};

use super::segment_io::sync_dir;
use super::shared_format::{JournalExtent, SegmentIndex};
use directory::{LockedDirectory, same_file_version};
use staging::Staging;

pub use active::ActiveSegment;
pub use bases::{JournalBase, JournalBases, SaveBasesError};
pub use node::{JournalTrimPlan, NodeJournal};
pub use partition::{
    JournalTrimGuard, JournalTrimmer, OldestFoldTargets, PartitionJournal, PartitionJournals,
    SealedFoldTarget, SegmentRollWatch,
};
pub use record::{JournalEntry, SegmentRecord};
pub use rotation::{seal_active_segment, seal_active_segment_split};
pub use writer::{PendingSealedSegment, SealedWriteError, write_sealed_segment};

use header::{HEADER_BYTES, read_header};

/// An immutable shared segment with its index loaded from the footer.
pub struct SealedSegment {
    file: File,
    index: SegmentIndex,
}

impl SealedSegment {
    /// Opens a visible sealed segment by sequence without scanning its journal records.
    /// This is a visibility-only operation. Use [`Self::open_for_recovery`] before replaying
    /// state that will be published as durable.
    pub fn open(dir: impl AsRef<Path>, sequence: NonZeroU64) -> Result<Self, LogError> {
        let dir = dir.as_ref();
        rotation::require_no_split(dir)?;
        let path = segment_path(dir, sequence);
        let segment = Self::read_index(open_segment_file(&path)?, sequence)?;
        rotation::require_no_split(dir)?;
        Ok(segment)
    }

    /// Establishes durability of a sealed segment's final name before recovery replay.
    ///
    /// This acquires the journal directory lock, reconciles interrupted staging, and validates
    /// the sealed index without scanning records. If the sequence still has an active file or
    /// confirmed-end marker, finish rotation before recovering it as sealed.
    /// Requires Linux with procfs and directory sync.
    /// Callers must also successfully visit the required partition before publishing replayed state.
    pub fn open_for_recovery(
        dir: impl AsRef<Path>,
        sequence: NonZeroU64,
    ) -> Result<Self, LogError> {
        Self::recover_with_sync(dir.as_ref(), sequence, sync_dir)
    }

    fn recover_with_sync(
        dir: &Path,
        sequence: NonZeroU64,
        sync: impl FnOnce(&Path) -> Result<(), LogError>,
    ) -> Result<Self, LogError> {
        let journal = LockedDirectory::open(dir)?;
        let mut bases = bases::BaseStore::open(&journal)?;
        rotation::require_standalone_restore(&journal, &bases, sequence)?;
        let cut = bases.trim_boundary(&journal)?;
        journal.require_shared_segments(cut)?;
        rotation::require_sealed_recovery(&journal, sequence)?;
        Staging::open(journal.path())?.reconcile(&journal)?;
        let (segment, _) = Self::recover_locked(&journal, sequence, sync)?;
        journal.require_shared_segments(cut)?;
        bases.advance_suffix(&journal, sequence)?;
        Ok(segment)
    }

    fn recover_locked(
        journal: &LockedDirectory,
        sequence: NonZeroU64,
        sync: impl FnOnce(&Path) -> Result<(), LogError>,
    ) -> Result<(Self, Metadata), LogError> {
        rotation::require_sealed_recovery(journal, sequence)?;
        let path = segment_path(journal.path(), sequence);
        let file = open_segment_file(&path)?;
        let before = file.metadata().map_err(|err| segment_io(&err))?;
        let segment = Self::read_index(file, sequence)?;
        segment.file.sync_all().map_err(|err| segment_io(&err))?;
        sync(journal.path())?;
        if !same_file_version(
            &before,
            &fs::symlink_metadata(path).map_err(|err| segment_io(&err))?,
        ) {
            return Err(LogError::Corrupt(
                "sealed segment changed during recovery open".into(),
            ));
        }
        journal.verify_path()?;
        Ok((segment, before))
    }

    fn read_index(mut file: File, sequence: NonZeroU64) -> Result<Self, LogError> {
        let index_checksum = read_header(&mut file, sequence)?;
        let index =
            SegmentIndex::read_checked(&mut file, HEADER_BYTES as u64, Some(index_checksum))?;
        Ok(Self { file, index })
    }

    /// Returns the physical runs and position bounds of the sealed records.
    #[must_use]
    pub const fn index(&self) -> &SegmentIndex {
        &self.index
    }

    /// Visits one partition's records in journal order.
    ///
    /// For durable recovery, open with [`Self::open_for_recovery`], replay into private state,
    /// and publish that state only after this method succeeds.
    pub fn visit_partition(
        &mut self,
        partition_id: u64,
        mut visit: impl FnMut(SegmentRecord) -> Result<(), LogError>,
    ) -> Result<(), LogError> {
        for (extent, digest) in self.index.checked_extents()? {
            if extent.partition_id == partition_id {
                visit_extent(&mut self.file, extent, digest, &mut visit)?;
            }
        }
        Ok(())
    }

    fn visit_records(
        &self,
        mut visit: impl FnMut(SegmentRecord) -> Result<(), LogError>,
    ) -> Result<(), LogError> {
        self.visit_records_with_offsets(|_, record| visit(record))
    }

    fn visit_records_with_offsets(
        &self,
        mut visit: impl FnMut(u64, SegmentRecord) -> Result<(), LogError>,
    ) -> Result<(), LogError> {
        for (extent, digest) in self.index.checked_extents()? {
            visit_extent_with_offsets(&self.file, extent, digest, &mut visit)?;
        }
        Ok(())
    }

    fn entry_point_before(
        &self,
        partition_id: u64,
        position: LogPosition,
        before: u64,
        check: &dyn Fn() -> Result<(), LogError>,
    ) -> Result<Option<LogPoint>, LogError> {
        // The outer scanner's BufReader may have read ahead. Save its underlying
        // file cursor so it can resume after this lookup without losing those bytes.
        let mut file = &self.file;
        let resume = file.stream_position().map_err(|err| segment_io(&err))?;
        let point = self.find_entry_point(partition_id, position, before, check);
        let restored = file.seek(SeekFrom::Start(resume));
        let point = point?;
        restored.map_err(|err| segment_io(&err))?;
        Ok(point)
    }

    fn find_entry_point(
        &self,
        partition_id: u64,
        position: LogPosition,
        before: u64,
        check: &dyn Fn() -> Result<(), LogError>,
    ) -> Result<Option<LogPoint>, LogError> {
        for extent in self.index.extents().iter().rev() {
            if extent.byte_offset >= before
                || extent.partition_id != partition_id
                || !(extent.min_position..=extent.max_position).contains(&position)
            {
                continue;
            }
            // The outer scan verifies complete extents and their digests.
            let byte_len = extent.byte_len.min(before - extent.byte_offset);
            let mut source = extent_source(&self.file, extent.byte_offset, byte_len)?;
            let mut point = None;
            visit_extent_records(&mut source, extent, byte_len, &mut |_, record| {
                check()?;
                if let SegmentRecord::Entry(entry) = record
                    && entry.entry.position == position
                {
                    point = Some(LogPoint {
                        position,
                        epoch: entry.entry.epoch,
                    });
                }
                Ok(())
            })?;
            if point.is_some() {
                return Ok(point);
            }
        }
        Ok(None)
    }
}

fn visit_extent(
    file: &mut File,
    extent: &JournalExtent,
    digest: &[u8; 32],
    visit: &mut impl FnMut(SegmentRecord) -> Result<(), LogError>,
) -> Result<(), LogError> {
    visit_extent_with_offsets(file, extent, digest, &mut |_, record| visit(record))
}

fn visit_extent_with_offsets(
    file: &File,
    extent: &JournalExtent,
    digest: &[u8; 32],
    visit: &mut impl FnMut(u64, SegmentRecord) -> Result<(), LogError>,
) -> Result<(), LogError> {
    let mut records = ExtentReader {
        source: extent_source(file, extent.byte_offset, extent.byte_len)?,
        digest: Sha256::new(),
    };
    let mut min = extent.max_position;
    let mut max = extent.min_position;
    visit_extent_records(
        &mut records,
        extent,
        extent.byte_len,
        &mut |offset, record| {
            min = min.min(record.position());
            max = max.max(record.position());
            visit(offset, record)
        },
    )?;
    if min != extent.min_position || max != extent.max_position {
        return Err(LogError::Corrupt(
            "STJX extent position bounds are not exact".into(),
        ));
    }
    let actual: [u8; 32] = records.digest.finalize().into();
    if &actual != digest {
        return Err(LogError::Corrupt("STJX extent digest mismatch".into()));
    }
    Ok(())
}

fn extent_source(
    mut file: &File,
    offset: u64,
    byte_len: u64,
) -> Result<BufReader<io::Take<&File>>, LogError> {
    file.seek(SeekFrom::Start(offset))
        .map_err(|err| LogError::Io(format!("seek shared segment extent: {err}")))?;
    Ok(BufReader::new(file.take(byte_len)))
}

fn visit_extent_records(
    source: &mut impl Read,
    extent: &JournalExtent,
    byte_len: u64,
    visit: &mut impl FnMut(u64, SegmentRecord) -> Result<(), LogError>,
) -> Result<(), LogError> {
    let mut remaining = byte_len;
    while remaining > 0 {
        let (record, consumed) = SegmentRecord::read(source, remaining)?;
        if record.partition_id() != extent.partition_id
            || !(extent.min_position..=extent.max_position).contains(&record.position())
        {
            return Err(LogError::Corrupt(
                "record does not match its STJX extent".into(),
            ));
        }
        visit(extent.byte_offset + (byte_len - remaining), record)?;
        remaining -= consumed;
    }
    Ok(())
}

struct ExtentReader<R> {
    source: R,
    digest: Sha256,
}

impl<R: Read> Read for ExtentReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let read = self.source.read(buf)?;
        self.digest.update(&buf[..read]);
        Ok(read)
    }
}

fn segment_path(dir: &Path, sequence: NonZeroU64) -> PathBuf {
    dir.join(segment_name(sequence))
}

fn segment_name(sequence: NonZeroU64) -> String {
    format!("seg-{sequence:012}.log")
}

fn open_segment_file(path: &Path) -> Result<File, LogError> {
    open_segment(path, false)
}

fn open_segment(path: &Path, writable: bool) -> Result<File, LogError> {
    let metadata = fs::symlink_metadata(path)
        .map_err(|err| LogError::Io(format!("inspect shared segment {}: {err}", path.display())))?;
    if !metadata.is_file() {
        return Err(LogError::Corrupt(format!(
            "expected a regular segment file at {}",
            path.display()
        )));
    }
    #[cfg(target_os = "linux")]
    let opened = {
        use rustix::fs::{Mode, OFlags, open};
        let access = if writable {
            OFlags::RDWR
        } else {
            OFlags::RDONLY
        };
        open(
            path,
            access | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK,
            Mode::empty(),
        )
        .map(File::from)
        .map_err(io::Error::from)
    };
    #[cfg(not(target_os = "linux"))]
    let opened = fs::OpenOptions::new().read(true).write(writable).open(path);
    let file = opened
        .map_err(|err| LogError::Io(format!("open shared segment {}: {err}", path.display())))?;
    if !file.metadata().map_err(|err| segment_io(&err))?.is_file() {
        return Err(LogError::Corrupt(format!(
            "expected a regular segment file at {}",
            path.display()
        )));
    }
    Ok(file)
}

fn segment_io(err: &io::Error) -> LogError {
    LogError::Io(format!("access sealed segment: {err}"))
}
