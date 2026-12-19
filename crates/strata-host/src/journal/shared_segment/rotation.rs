//! Seals an active segment and retires its files only after confirming the durable copy.

use std::fs::{self, File, Metadata};
use std::io::{self, Read, Seek, SeekFrom};
use std::num::NonZeroU64;
use std::ops::Range;
use std::path::{Path, PathBuf};

use strata_substrate::LogError;

use crate::journal::segment_io::sync_dir;
use crate::journal::segment_names::{active_name, confirmed_end_name};

use super::active::find_active_sequence;
use super::active_scan::ActiveRecords;
use super::bases::{BaseStore, Coverage};
use super::confirmed_end::ConfirmedEnd;
use super::directory::{LockedDirectory, same_file_version};
use super::header::{HEADER_BYTES, read_active_header};
use super::staging::Staging;
use super::writer::{SealedTarget, write_locked};
use super::{SealedSegment, SealedWriteError, open_segment_file, segment_path, visit_extent};

mod split;
pub(super) use split::require_no_split;
pub use split::seal_active_segment_split;

const RECORD_START: u64 = HEADER_BYTES as u64;

/// Seals the confirmed records of an active segment under the journal directory lock.
///
/// Drop the active writer before calling this function. This operation is safe to retry
/// after interrupted publication or cleanup. If the sealed name already exists, recovery
/// validates it and any remaining active files before completing retirement. The caller
/// can open a new active writer after this operation succeeds.
/// New sealed copies must follow any sealed boundary recorded in `bases.bin`.
/// If a pre-upgrade active prefix exceeds the sealed extent limit, this returns
/// [`LogError::Io`]. Use [`seal_active_segment_split`] with a reserved range of sequences.
///
/// The journal directory and filesystem prerequisites of
/// [the active writer](super::ActiveSegment::open) apply.
pub fn seal_active_segment(
    dir: impl AsRef<Path>,
    sequence: NonZeroU64,
    max_record_bytes: u64,
) -> Result<(), LogError> {
    let journal = LockedDirectory::open(dir.as_ref())?;
    let mut bases = BaseStore::open(&journal)?;
    seal_locked(
        &journal,
        &mut bases,
        sequence,
        max_record_bytes,
        None,
        sync_dir,
    )
    .map(|_| ())
}

pub(super) fn require_standalone_restore(
    journal: &LockedDirectory,
    bases: &BaseStore,
    sequence: NonZeroU64,
) -> Result<(), LogError> {
    bases.require_restore_sequence(journal, sequence)?;
    let Some(covered) = bases.load(journal)? else {
        return Ok(());
    };
    let Coverage::Committed { suffix_through } = covered.coverage else {
        return Ok(());
    };
    // Filling an already required sequence can repair an incomplete restore.
    if sequence <= suffix_through {
        return Ok(());
    }
    if let Some(active) = find_active_sequence(journal)?.filter(|id| *id < sequence) {
        return Err(LogError::Io(format!(
            "finish rotation of shared journal sequence {active} before extending the sealed suffix"
        )));
    }
    let mut sealed = journal.shared_sequences(covered.trim_boundary())?;
    sealed.truncate(sealed.partition_point(|id| *id <= sequence));
    covered.validate_sealed_with(&mut sealed, sequence)
}

pub(super) fn restore_end(
    journal: &LockedDirectory,
    bases: &BaseStore,
    sequence: NonZeroU64,
    marker: &ConfirmedEnd,
) -> Result<Option<u64>, LogError> {
    if inspect(&journal.path().join(active_name(sequence)))?.is_some() {
        return Err(LogError::Io(format!(
            "shared journal sequence {sequence} already has an active file"
        )));
    }
    let end = marker.read()?;
    if end.is_some()
        && !bases.load(journal)?.is_some_and(|table| {
            matches!(table.coverage, Coverage::Committed { suffix_through }
                if sequence > table.table.sealed_through() && sequence <= suffix_through)
        })
    {
        return Err(LogError::Io(format!(
            "shared journal sequence {sequence} already has a confirmed-end marker"
        )));
    }
    Ok(end)
}

pub(super) fn require_sealed_recovery(
    journal: &LockedDirectory,
    sequence: NonZeroU64,
) -> Result<(), LogError> {
    let path = journal.path();
    require_no_split(path)?;
    if inspect(&path.join(active_name(sequence)))?.is_some()
        || inspect(&path.join(confirmed_end_name(sequence)))?.is_some()
    {
        return Err(LogError::Io(format!(
            "finish rotation of shared journal sequence {sequence} before sealed recovery"
        )));
    }
    Ok(())
}

pub(super) fn seal_locked(
    journal: &LockedDirectory,
    bases: &mut BaseStore,
    sequence: NonZeroU64,
    max_record_bytes: u64,
    expected_active: Option<&Metadata>,
    sync_source: impl FnOnce(&Path) -> Result<(), LogError>,
) -> Result<Metadata, LogError> {
    require_no_split(journal.path())?;
    bases.require_restore_sequence(journal, sequence)?;
    let cut = bases.trim_boundary(journal)?;
    let sealed_path = segment_path(journal.path(), sequence);
    let published = inspect(&sealed_path)?.is_some();
    require_rotation_sequence(journal, bases, sequence, published)?;

    let marker = ConfirmedEnd::new(journal.path(), sequence);
    let end = marker.read()?;
    let mut source = ActiveSource::prepare(journal, sequence, end)?;
    require_confirmed_source(source.as_ref(), expected_active)?;
    validate_rotation_layout(journal, bases, source.as_ref().map(|_| sequence))?;
    if !published {
        let source = source
            .as_mut()
            .ok_or_else(|| missing_active(sequence, end))?;
        source.confirm(journal, &marker, sync_source)?;
        source.publish(
            journal,
            SealedTarget { sequence, cut },
            RECORD_START..source.end,
            max_record_bytes,
            &marker,
        )?;
    }
    let sealed = SealedCopy::open(sealed_path, sequence, end, max_record_bytes)?;
    retire(journal, bases, sealed, source, &marker, sequence, end)
}

fn require_confirmed_source(
    source: Option<&ActiveSource>,
    expected: Option<&Metadata>,
) -> Result<(), LogError> {
    if let Some(expected) = expected
        && !source.is_some_and(|source| {
            same_file_version(expected, &source.version) && source.end == expected.len()
        })
    {
        return Err(rotation_mismatch());
    }
    Ok(())
}

fn validate_rotation_layout(
    journal: &LockedDirectory,
    bases: &BaseStore,
    replacement: Option<NonZeroU64>,
) -> Result<(), LogError> {
    let Some(covered) = bases
        .load(journal)?
        .filter(|table| table.trim_boundary().is_some())
    else {
        return journal.require_shared_segments(None);
    };
    let mut sealed = journal.shared_sequences(covered.trim_boundary())?;
    if let Some(sequence) = replacement {
        covered.validate_sealed_with(&mut sealed, sequence)?;
    } else {
        covered.validate_layout(&sealed)?;
    }
    covered.validate_suffix(journal, &sealed, find_active_sequence(journal)?)
}

fn require_rotation_sequence(
    journal: &LockedDirectory,
    bases: &BaseStore,
    sequence: NonZeroU64,
    published: bool,
) -> Result<(), LogError> {
    let active = find_active_sequence(journal)?;
    if published {
        return Ok(());
    }
    if let Some(active) = active.filter(|active| *active != sequence) {
        return Err(LogError::OutOfOrder {
            expected: active.get(),
            actual: sequence.get(),
        });
    }
    bases.require_uncovered_sequence(journal, sequence)
}

fn missing_active(sequence: NonZeroU64, end: Option<u64>) -> LogError {
    if end.is_some_and(|offset| offset > RECORD_START) {
        return LogError::Corrupt("confirmed active journal is missing".into());
    }
    LogError::Io(format!(
        "active journal sequence {sequence} has no segment to seal"
    ))
}

struct ActiveSource {
    path: PathBuf,
    file: File,
    version: Metadata,
    end: u64,
}

impl ActiveSource {
    fn prepare(
        journal: &LockedDirectory,
        sequence: NonZeroU64,
        confirmed: Option<u64>,
    ) -> Result<Option<Self>, LogError> {
        // Removing a staging hard link can change the active or sealed inode's ctime.
        // Reconcile before capturing either file version, even if the active file is gone.
        Staging::open(journal.path())?.reconcile(journal)?;
        let path = journal.path().join(active_name(sequence));
        if inspect(&path)?.is_none() {
            return Ok(None);
        }
        let end = confirmed.ok_or_else(|| {
            LogError::Corrupt("active journal confirmed-end marker is missing".into())
        })?;
        let mut file = open_segment_file(&path)?;
        let version = file.metadata().map_err(|err| rotation_io(&err))?;
        if version.len() < end {
            return Err(LogError::Corrupt(
                "active journal is shorter than its confirmed end".into(),
            ));
        }
        read_active_header(&mut file, sequence)?;
        verify_version(&path, &version)?;
        Ok(Some(Self {
            path,
            file,
            version,
            end,
        }))
    }

    fn confirm(
        &self,
        journal: &LockedDirectory,
        marker: &ConfirmedEnd,
        sync: impl FnOnce(&Path) -> Result<(), LogError>,
    ) -> Result<(), LogError> {
        // The marker inode is synced before rename. Persist its visible name before any
        // sealed link can survive a crash, even if the appender died after the rename.
        sync(journal.path())?;
        journal.verify_path()?;
        verify_version(&self.path, &self.version)?;
        verify_marker(marker, Some(self.end))
    }

    fn publish(
        &mut self,
        journal: &LockedDirectory,
        target: SealedTarget,
        range: Range<u64>,
        max_record_bytes: u64,
        marker: &ConfirmedEnd,
    ) -> Result<(), LogError> {
        let Self {
            path,
            file,
            version,
            end,
        } = self;
        require_record_limit(*end, max_record_bytes)?;
        let record_end = RECORD_START + (range.end - range.start);
        write_locked(
            journal,
            target,
            ActiveRecords::range(file, range.start, range.end)?,
            max_record_bytes,
            || {
                verify_version(path, version)?;
                verify_marker(marker, Some(*end))?;
                Ok(Some(record_end))
            },
            sync_dir,
            LockedDirectory::link,
        )
        .map(|_| ())
        .map_err(|error| match error {
            SealedWriteError::BeforePublication(source)
            | SealedWriteError::Indeterminate { source, .. } => source,
        })
    }

    fn compare(&mut self, sealed: &mut File, range: Range<u64>) -> Result<(), LogError> {
        self.file
            .seek(SeekFrom::Start(range.start))
            .map_err(|err| rotation_io(&err))?;
        sealed
            .seek(SeekFrom::Start(RECORD_START))
            .map_err(|err| rotation_io(&err))?;
        compare_bytes(
            &mut self.file,
            sealed,
            range.end - range.start,
            rotation_mismatch,
        )
    }

    fn retire(self, journal: &LockedDirectory) -> Result<(), LogError> {
        verify_version(&self.path, &self.version)?;
        fs::remove_file(&self.path).map_err(|err| rotation_io(&err))?;
        sync_dir(journal.path())
    }
}

struct SealedCopy {
    segment: SealedSegment,
    path: PathBuf,
    version: Metadata,
}

impl SealedCopy {
    fn open(
        path: PathBuf,
        sequence: NonZeroU64,
        end: Option<u64>,
        max_record_bytes: u64,
    ) -> Result<Self, LogError> {
        let file = open_segment_file(&path)?;
        let version = file.metadata().map_err(|err| rotation_io(&err))?;
        let mut segment = SealedSegment::read_index(file, sequence)?;
        let record_end = segment.index.record_bytes().end;
        require_record_limit(record_end, max_record_bytes)?;
        if end.is_some_and(|expected| expected != record_end) || !version.permissions().readonly() {
            return Err(rotation_mismatch());
        }
        for (extent, digest) in segment.index.checked_extents()? {
            visit_extent(&mut segment.file, extent, digest, &mut |_| Ok(()))?;
        }
        Ok(Self {
            segment,
            path,
            version,
        })
    }

    fn confirm(&self, journal: &LockedDirectory) -> Result<(), LogError> {
        self.verify_path()?;
        self.segment
            .file
            .sync_all()
            .map_err(|err| rotation_io(&err))?;
        sync_dir(journal.path())?;
        self.verify_path()?;
        journal.verify_path()
    }

    fn verify_path(&self) -> Result<(), LogError> {
        verify_version(&self.path, &self.version)
    }
}

fn retire(
    journal: &LockedDirectory,
    bases: &mut BaseStore,
    mut sealed: SealedCopy,
    mut source: Option<ActiveSource>,
    marker: &ConfirmedEnd,
    sequence: NonZeroU64,
    end: Option<u64>,
) -> Result<Metadata, LogError> {
    if let Some(source) = &mut source {
        source.compare(&mut sealed.segment.file, RECORD_START..source.end)?;
    }
    sealed.confirm(journal)?;
    bases.advance_suffix(journal, sequence)?;
    retire_active(journal, source, marker, sequence, end)?;
    sealed.verify_path()?;
    journal.verify_path()?;
    Ok(sealed.version)
}

fn retire_active(
    journal: &LockedDirectory,
    source: Option<ActiveSource>,
    marker: &ConfirmedEnd,
    sequence: NonZeroU64,
    end: Option<u64>,
) -> Result<(), LogError> {
    verify_marker(marker, end)?;
    if let Some(source) = source {
        source.retire(journal)?;
    }
    // The active file's removal must be durable before removing its marker.
    if let Some(end) = end {
        retire_marker(journal, marker, sequence, end)?;
    }
    journal.verify_path()
}

pub(super) fn retire_marker(
    journal: &LockedDirectory,
    marker: &ConfirmedEnd,
    sequence: NonZeroU64,
    end: u64,
) -> Result<(), LogError> {
    verify_marker(marker, Some(end))?;
    let path = journal.path().join(confirmed_end_name(sequence));
    fs::remove_file(path).map_err(|err| rotation_io(&err))?;
    sync_dir(journal.path())?;
    journal.verify_path()
}

fn compare_bytes(
    left: &mut File,
    right: &mut File,
    mut remaining: u64,
    mismatch: impl Fn() -> LogError,
) -> Result<(), LogError> {
    let mut a = [0; 8192];
    let mut b = [0; 8192];
    while remaining != 0 {
        let len = usize::try_from(remaining.min(a.len() as u64)).map_err(|_| mismatch())?;
        left.read_exact(&mut a[..len])
            .map_err(|err| rotation_io(&err))?;
        right
            .read_exact(&mut b[..len])
            .map_err(|err| rotation_io(&err))?;
        if a[..len] != b[..len] {
            return Err(mismatch());
        }
        remaining -= len as u64;
    }
    Ok(())
}

fn require_record_limit(end: u64, max_record_bytes: u64) -> Result<(), LogError> {
    if end.saturating_sub(HEADER_BYTES as u64) > max_record_bytes {
        return Err(LogError::Io(
            "shared segment record area exceeds its size limit".into(),
        ));
    }
    Ok(())
}

fn verify_marker(marker: &ConfirmedEnd, expected: Option<u64>) -> Result<(), LogError> {
    if marker.read()? != expected {
        return Err(rotation_mismatch());
    }
    Ok(())
}

fn verify_version(path: &Path, version: &Metadata) -> Result<(), LogError> {
    let current = inspect(path)?.ok_or_else(rotation_mismatch)?;
    if !same_file_version(version, &current) {
        return Err(rotation_mismatch());
    }
    Ok(())
}

fn inspect(path: &Path) -> Result<Option<Metadata>, LogError> {
    match fs::symlink_metadata(path) {
        Ok(metadata) => Ok(Some(metadata)),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(rotation_io(&err)),
    }
}

pub(super) fn rotation_mismatch() -> LogError {
    LogError::Corrupt("sealed journal does not match the active confirmed prefix".into())
}

fn rotation_io(error: &io::Error) -> LogError {
    LogError::Io(format!("rotate shared journal segment: {error}"))
}

#[cfg(all(test, target_os = "linux"))]
mod tests;
