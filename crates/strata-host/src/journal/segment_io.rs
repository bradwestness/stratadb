//! Atomic segment file creation, directory locking, header reads, and `fsync` helpers.

use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{self, Read, Write};
#[cfg(unix)]
use std::io::{BufRead, BufReader};
#[cfg(not(unix))]
use std::io::{Seek, SeekFrom};
use std::path::{Path, PathBuf};

#[cfg(unix)]
use sha2::{Digest, Sha256};
use strata_substrate::LogError;

use super::codec::{JournalOp, encode_batch_frame, encode_snapshot_frames};
use super::header::{SEGMENT_HEADER_LEN, SegmentHeader};
#[cfg(unix)]
use super::replay::ValidatedSegment;
use super::state::JournalState;

const DIR_LOCK_FILE: &str = ".journal.lock";

/// Distinguishes failures occurring before `fs::rename` (safe to ignore/retry on the old active
/// segment) from post-rename failures where the new segment is already live on disk (writer must
/// fault so it never keeps appending to a superseded segment).
#[derive(Debug)]
pub(crate) enum AtomicSegmentError {
    PreRename(LogError),
    PostRename(LogError),
}

impl AtomicSegmentError {
    pub(crate) fn into_log_error(self) -> LogError {
        match self {
            Self::PreRename(err) | Self::PostRename(err) => err,
        }
    }
}

pub(crate) fn segment_path(dir: &Path, segment_id: u64) -> PathBuf {
    dir.join(format!("seg-{segment_id:020}.log"))
}

pub(crate) fn segment_tmp_path(dir: &Path, segment_id: u64) -> PathBuf {
    dir.join(format!("seg-{segment_id:020}.log.tmp"))
}

/// Acquires an exclusive, non-blocking lock on `.journal.lock` inside `dir`.
pub(crate) fn acquire_dir_lock(dir: &Path) -> Result<File, LogError> {
    let lock_path = dir.join(DIR_LOCK_FILE);
    let file = OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(&lock_path)
        .map_err(|e| LogError::Io(format!("open journal lock {}: {e}", lock_path.display())))?;
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(TryLockError::WouldBlock) => Err(LogError::Io(format!(
            "journal directory {} is already locked by another instance",
            dir.display()
        ))),
        Err(TryLockError::Error(err)) => Err(LogError::Io(format!(
            "lock journal directory {}: {err}",
            dir.display()
        ))),
    }
}

/// Reads and validates only the fixed-size [`SegmentHeader`] at the start of `path`.
pub(crate) fn read_segment_header(path: &Path) -> Result<SegmentHeader, LogError> {
    let mut file = File::open(path)
        .map_err(|e| LogError::Io(format!("open segment {}: {e}", path.display())))?;
    let mut buf = [0_u8; SEGMENT_HEADER_LEN];
    if let Err(err) = file.read_exact(&mut buf) {
        if err.kind() == io::ErrorKind::UnexpectedEof {
            return Err(LogError::Corrupt(format!(
                "segment header truncated in {}",
                path.display()
            )));
        }
        return Err(LogError::Io(format!(
            "read segment header {}: {err}",
            path.display()
        )));
    }
    SegmentHeader::decode(&buf)
}

/// Atomically creates and durably syncs a new segment file, returning it positioned at EOF.
pub(crate) fn write_atomic_segment(
    dir: &Path,
    header: &SegmentHeader,
    initial_frames: &[Vec<u8>],
) -> Result<(File, u64), AtomicSegmentError> {
    let encoded_header = header.encode();
    let tmp_path = segment_tmp_path(dir, header.segment_id);
    let final_path = segment_path(dir, header.segment_id);
    write_segment_file(dir, &tmp_path, &final_path, |tmp| {
        tmp.write_all(&encoded_header)?;
        for frame in initial_frames {
            tmp.write_all(frame)?;
        }
        Ok(encoded_header.len() as u64
            + initial_frames
                .iter()
                .fold(0_u64, |acc, frame| acc.saturating_add(frame.len() as u64)))
    })
}

/// Rewrites the validated byte prefix into independently synced storage.
#[cfg(unix)]
pub(crate) fn replace_replayed_segment(
    dir: &Path,
    active_path: &Path,
    verified: ValidatedSegment,
) -> Result<File, LogError> {
    let source = File::open(active_path).map_err(|err| {
        LogError::Io(format!(
            "open recovered segment {}: {err}",
            active_path.display()
        ))
    })?;
    let tmp_path = active_path.with_extension("tmp");
    write_segment_file(dir, &tmp_path, active_path, |tmp| {
        copy_replayed_prefix(source, tmp, verified)
    })
    .map(|(file, _len)| file)
    .map_err(AtomicSegmentError::into_log_error)
}

#[cfg(unix)]
fn copy_replayed_prefix(
    source: File,
    tmp: &mut File,
    verified: ValidatedSegment,
) -> io::Result<u64> {
    // Read through the page cache to preserve the exact bytes validated by
    // replay. A filesystem copy could clone blocks with stale disk contents.
    let mut reader = BufReader::new(source.take(verified.len));
    let mut digest = Sha256::new();
    loop {
        let chunk = reader.fill_buf()?;
        if chunk.is_empty() {
            break;
        }
        tmp.write_all(chunk)?;
        digest.update(chunk);
        let copied = chunk.len();
        reader.consume(copied);
    }
    if reader.get_ref().limit() != 0 {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "short recovered segment",
        ));
    }
    let copied: [u8; 32] = digest.finalize().into();
    if copied != verified.digest {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "verified segment bytes changed during recovery",
        ));
    }
    Ok(verified.len)
}

fn write_segment_file(
    dir: &Path,
    tmp_path: &Path,
    final_path: &Path,
    write: impl FnOnce(&mut File) -> io::Result<u64>,
) -> Result<(File, u64), AtomicSegmentError> {
    let mut tmp = OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(true)
        .open(tmp_path)
        .map_err(|e| {
            AtomicSegmentError::PreRename(LogError::Io(format!(
                "create temp segment {}: {e}",
                tmp_path.display()
            )))
        })?;

    let len = match write(&mut tmp).and_then(|len| tmp.sync_data().map(|()| len)) {
        Ok(len) => len,
        Err(err) => {
            drop(tmp);
            let _ = fs::remove_file(tmp_path);
            return Err(AtomicSegmentError::PreRename(LogError::Io(format!(
                "write temp segment {}: {err}",
                tmp_path.display()
            ))));
        }
    };

    #[cfg(unix)]
    {
        // Keep `tmp` open across rename so we already hold a valid read/write handle positioned
        // at EOF (`len`), avoiding fallible post-rename open/seek syscalls.
        if let Err(err) = fs::rename(tmp_path, final_path) {
            drop(tmp);
            let _ = fs::remove_file(tmp_path);
            return Err(AtomicSegmentError::PreRename(LogError::Io(format!(
                "rename segment {}: {err}",
                final_path.display()
            ))));
        }
        sync_dir(dir).map_err(AtomicSegmentError::PostRename)?;
        Ok((tmp, len))
    }

    #[cfg(not(unix))]
    {
        drop(tmp);
        if let Err(err) = fs::rename(tmp_path, final_path) {
            let _ = fs::remove_file(tmp_path);
            return Err(AtomicSegmentError::PreRename(LogError::Io(format!(
                "rename segment {}: {err}",
                final_path.display()
            ))));
        }
        sync_dir(dir).map_err(AtomicSegmentError::PostRename)?;
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(final_path)
            .map_err(|e| {
                AtomicSegmentError::PostRename(LogError::Io(format!(
                    "open segment {}: {e}",
                    final_path.display()
                )))
            })?;
        file.seek(SeekFrom::Start(len)).map_err(|e| {
            AtomicSegmentError::PostRename(LogError::Io(format!(
                "seek segment {}: {e}",
                final_path.display()
            )))
        })?;
        Ok((file, len))
    }
}

/// Persists directory metadata after atomic segment renames or unlinks.
pub(crate) fn sync_dir(dir: &Path) -> Result<(), LogError> {
    #[cfg(unix)]
    {
        let handle = File::open(dir)
            .map_err(|e| LogError::Io(format!("open dir {} for sync: {e}", dir.display())))?;
        handle
            .sync_all()
            .map_err(|e| LogError::Io(format!("sync dir {}: {e}", dir.display())))?;
    }
    #[cfg(not(unix))]
    {
        let _ = dir;
    }
    Ok(())
}

/// Atomically writes a multi-frame snapshot segment capturing all live entries in `state`.
pub(crate) fn write_snapshot_segment(
    dir: &Path,
    segment_id: u64,
    state: &JournalState,
    max_frame_bytes: usize,
    max_batch_bytes: usize,
) -> Result<(File, u64, u64), AtomicSegmentError> {
    let live = state.live_entries();
    let mut frames = encode_snapshot_frames(&live, max_frame_bytes, max_batch_bytes)
        .map_err(AtomicSegmentError::PreRename)?;
    if let Some(checkpoint) = state.checkpoint {
        frames.push(
            encode_batch_frame(
                &[JournalOp::RecoveryCheckpoint(checkpoint)],
                max_frame_bytes,
            )
            .map_err(AtomicSegmentError::PreRename)?,
        );
    }
    let snapshot_bytes = frames
        .iter()
        .fold(0_u64, |acc, f| acc.saturating_add(f.len() as u64));
    let header = SegmentHeader {
        segment_id,
        is_snapshot: true,
        base: state.base,
        last_position: state.snapshot_header_last_position(),
        trimmed_before: state.trimmed_before,
        meta: state.meta.clone(),
        snapshot_bytes,
    };
    let (file, len) = write_atomic_segment(dir, &header, &frames)?;
    Ok((file, len, len))
}
