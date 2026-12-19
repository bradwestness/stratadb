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
mod writer;

#[cfg(all(test, target_os = "linux"))]
mod tests;

use std::fs::{self, File};
use std::io::{self, BufReader, Read, Seek, SeekFrom};
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};

use sha2::{Digest, Sha256};
use strata_substrate::LogError;

use super::segment_io::sync_dir;
use super::shared_format::{JournalExtent, SegmentIndex};
use directory::{LockedDirectory, same_file_version};
use staging::Staging;

pub use active::ActiveSegment;
pub use bases::{JournalBase, JournalBases, SaveBasesError};
pub use node::NodeJournal;
pub use partition::{PartitionJournal, PartitionJournals};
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
        journal.require_shared_segments()?;
        rotation::require_sealed_recovery(&journal, sequence)?;
        Staging::open(journal.path())?.reconcile(&journal)?;
        let segment = Self::recover_locked(&journal, sequence, sync)?;
        journal.require_shared_segments()?;
        Ok(segment)
    }

    fn recover_locked(
        journal: &LockedDirectory,
        sequence: NonZeroU64,
        sync: impl FnOnce(&Path) -> Result<(), LogError>,
    ) -> Result<Self, LogError> {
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
        Ok(segment)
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
}

fn visit_extent(
    file: &mut File,
    extent: &JournalExtent,
    digest: &[u8; 32],
    visit: &mut impl FnMut(SegmentRecord) -> Result<(), LogError>,
) -> Result<(), LogError> {
    file.seek(SeekFrom::Start(extent.byte_offset))
        .map_err(|err| LogError::Io(format!("seek shared segment extent: {err}")))?;
    let mut records = ExtentReader {
        source: BufReader::new(file.take(extent.byte_len)),
        digest: Sha256::new(),
    };
    let mut remaining = extent.byte_len;
    let mut min = extent.max_position;
    let mut max = extent.min_position;
    while remaining > 0 {
        let (record, consumed) = SegmentRecord::read(&mut records, remaining)?;
        let position = record.position();
        if record.partition_id() != extent.partition_id
            || position < extent.min_position
            || position > extent.max_position
        {
            return Err(LogError::Corrupt(
                "record does not match its STJX extent".into(),
            ));
        }
        min = min.min(position);
        max = max.max(position);
        visit(record)?;
        remaining -= consumed;
    }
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
