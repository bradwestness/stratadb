//! Crash recovery orchestration and segment discovery for [`super::FormattedJournal`].

use std::fs::{self, File, OpenOptions};
use std::io::{Seek, SeekFrom};
use std::path::{Path, PathBuf};

use strata_substrate::{LogError, LogPoint, LogPosition};

use super::header::SegmentHeader;
use super::replay::{ValidatedSegment, replay_segment};
#[cfg(unix)]
use super::segment_io::replace_replayed_segment as open_replayed_segment;
use super::segment_io::{
    AtomicSegmentError, acquire_dir_lock, read_segment_header, sync_dir, write_atomic_segment,
};
use super::segment_names::{is_partition_binding_name, parse_active_sequence, parse_segment_id};
use super::state::JournalState;

/// Summary of actions taken when opening and recovering a [`super::FormattedJournal`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RecoveryStats {
    /// Number of segment files replayed during open.
    pub segments_replayed: u64,
    /// Number of CRC32C-verified commit batch frames replayed.
    pub frames_replayed: u64,
    /// Number of trailing torn/incomplete bytes truncated from the active segment.
    pub torn_tail_bytes_truncated: u64,
    /// Number of obsolete pre-snapshot segments or stale `.tmp` files removed.
    pub obsolete_files_removed: u64,
}

pub(crate) struct RecoveredJournal {
    pub state: JournalState,
    pub active_segment_id: u64,
    pub active_file: File,
    pub active_len: u64,
    pub segment_ids: Vec<u64>,
    pub total_disk_bytes: u64,
    pub stats: RecoveryStats,
}

/// Opens or creates a journal directory and replays all live segments from the latest snapshot.
///
/// Returns `(recovered, dir_lock)` where `dir_lock` must remain held for the lifetime of the
/// [`super::FormattedJournal`] (released only after the writer thread joins).
pub(crate) fn open_and_recover(
    dir: &Path,
    max_frame_bytes: usize,
) -> Result<(RecoveredJournal, File), LogError> {
    open_with_recovery_sync(dir, max_frame_bytes, open_replayed_segment)
}

fn open_with_recovery_sync(
    dir: &Path,
    max_frame_bytes: usize,
    persist: impl FnOnce(&Path, &Path, ValidatedSegment) -> Result<File, LogError>,
) -> Result<(RecoveredJournal, File), LogError> {
    fs::create_dir_all(dir)
        .map_err(|e| LogError::Io(format!("create journal dir {}: {e}", dir.display())))?;
    let dir_lock = acquire_dir_lock(dir)?;

    let mut stats = RecoveryStats::default();
    let discovered = discover_segments(dir)?;
    let segments = discovered.segments;
    let stale_tmps = discovered.stale_tmps;

    if segments.is_empty() {
        let header = SegmentHeader {
            segment_id: 1,
            is_snapshot: true,
            base: LogPoint::default(),
            last_position: LogPosition(0),
            trimmed_before: LogPosition(0),
            meta: None,
            snapshot_bytes: 0,
        };
        let (active_file, active_len) =
            write_atomic_segment(dir, &header, &[]).map_err(AtomicSegmentError::into_log_error)?;
        remove_obsolete_files(dir, &[], &stale_tmps, &mut stats)?;
        return Ok((
            RecoveredJournal {
                state: JournalState::default(),
                active_segment_id: 1,
                active_file,
                active_len,
                segment_ids: vec![1],
                total_disk_bytes: active_len,
                stats,
            },
            dir_lock,
        ));
    }

    let (start_idx, start_header) = locate_latest_snapshot(&segments)?;
    for (id, path) in &segments[..start_idx] {
        read_segment_header(path, *id)?;
    }
    let live_segments = &segments[start_idx..];
    let ReplayedSegments {
        state,
        total_disk_bytes,
        active,
    } = replay_live_segments(live_segments, &start_header, max_frame_bytes, &mut stats)?;
    let &(active_segment_id, ref active_path) = live_segments
        .last()
        .ok_or_else(|| LogError::Corrupt("no live segments after discovery".to_owned()))?;
    let active_file = open_active_segment(
        dir,
        active_path,
        active,
        state.checkpoint.is_some(),
        || remove_obsolete_files(dir, &segments[..start_idx], &stale_tmps, &mut stats),
        persist,
    )?;

    Ok((
        RecoveredJournal {
            state,
            active_segment_id,
            active_file,
            active_len: active.len,
            segment_ids: live_segments.iter().map(|(id, _)| *id).collect(),
            total_disk_bytes,
            stats,
        },
        dir_lock,
    ))
}

fn open_active_segment(
    dir: &Path,
    path: &Path,
    verified: ValidatedSegment,
    has_checkpoint: bool,
    reclaim_obsolete: impl FnOnce() -> Result<(), LogError>,
    persist: impl FnOnce(&Path, &Path, ValidatedSegment) -> Result<File, LogError>,
) -> Result<File, LogError> {
    if has_checkpoint {
        if !cfg!(unix) {
            return Err(LogError::Io(
                "durable recovery checkpoints require Unix directory sync".into(),
            ));
        }
        // Make the verified snapshot's name durable before deleting predecessors.
        // Reclaim their space before allocating the recovered active segment.
        sync_dir(dir)?;
        reclaim_obsolete()?;
        return persist(dir, path, verified);
    }
    let file = open_in_place(path, verified.len)?;
    reclaim_obsolete()?;
    Ok(file)
}

struct ReplayedSegments {
    state: JournalState,
    total_disk_bytes: u64,
    active: ValidatedSegment,
}

fn replay_live_segments(
    live_segments: &[(u64, PathBuf)],
    start_header: &SegmentHeader,
    max_frame_bytes: usize,
    stats: &mut RecoveryStats,
) -> Result<ReplayedSegments, LogError> {
    for pair in live_segments.windows(2) {
        if pair[0].0.checked_add(1) != Some(pair[1].0) {
            return Err(LogError::Corrupt(format!(
                "missing journal segment between {} and {}",
                pair[0].0, pair[1].0
            )));
        }
    }

    let mut journal_state = JournalState::from_header(start_header);
    let mut total_disk_bytes = 0_u64;
    let mut active = None;

    for (idx, (segment_id, path)) in live_segments.iter().enumerate() {
        let is_first_live = idx == 0;
        let is_latest = idx + 1 == live_segments.len();
        let segment = replay_segment(
            *segment_id,
            path,
            is_first_live,
            is_latest,
            max_frame_bytes,
            &mut journal_state,
            stats,
        )?;
        total_disk_bytes = total_disk_bytes.saturating_add(segment.len);
        if is_latest {
            active = Some(segment);
        }
    }

    Ok(ReplayedSegments {
        state: journal_state,
        total_disk_bytes,
        active: active.ok_or_else(|| LogError::Corrupt("no active segment replayed".to_owned()))?,
    })
}

#[cfg(not(unix))]
fn open_replayed_segment(
    _dir: &Path,
    _path: &Path,
    _segment: ValidatedSegment,
) -> Result<File, LogError> {
    Err(LogError::Io(
        "durable recovery checkpoints require Unix directory sync".into(),
    ))
}

fn open_in_place(path: &Path, len: u64) -> Result<File, LogError> {
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .map_err(|err| LogError::Io(format!("open recovered segment {}: {err}", path.display())))?;
    file.seek(SeekFrom::Start(len))
        .map_err(|err| LogError::Io(format!("seek recovered segment: {err}")))?;
    Ok(file)
}

struct DiscoveredFiles {
    segments: Vec<(u64, PathBuf)>,
    stale_tmps: Vec<PathBuf>,
}

fn discover_segments(dir: &Path) -> Result<DiscoveredFiles, LogError> {
    let entries = fs::read_dir(dir)
        .map_err(|e| LogError::Io(format!("read journal dir {}: {e}", dir.display())))?;
    let mut segments = Vec::new();
    let mut stale_tmps = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|e| LogError::Io(format!("dir entry: {e}")))?;
        let path = entry.path();
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if parse_active_sequence(name).is_some() || is_partition_binding_name(name) {
            return Err(LogError::Corrupt(format!(
                "shared journal artifact in legacy journal: {}",
                path.display()
            )));
        }
        if Path::new(name)
            .extension()
            .is_some_and(|ext| ext.eq_ignore_ascii_case("tmp"))
        {
            stale_tmps.push(path);
            continue;
        }
        if let Some(id) = parse_segment_id(name) {
            segments.push((id, path));
        }
    }
    segments.sort_by_key(|(id, _)| *id);
    if let Some(pair) = segments.windows(2).find(|pair| pair[0].0 == pair[1].0) {
        return Err(LogError::Corrupt(format!(
            "duplicate segment sequence {} in {}",
            pair[0].0,
            dir.display()
        )));
    }
    Ok(DiscoveredFiles {
        segments,
        stale_tmps,
    })
}

fn remove_obsolete_files(
    dir: &Path,
    obsolete_segments: &[(u64, PathBuf)],
    stale_tmps: &[PathBuf],
    stats: &mut RecoveryStats,
) -> Result<(), LogError> {
    let mut removed_any = false;
    for (_, path) in obsolete_segments {
        if fs::remove_file(path).is_ok() {
            stats.obsolete_files_removed += 1;
            removed_any = true;
        }
    }
    for path in stale_tmps {
        if fs::remove_file(path).is_ok() {
            stats.obsolete_files_removed += 1;
            removed_any = true;
        }
    }
    if removed_any {
        sync_dir(dir)?;
    }
    Ok(())
}

fn locate_latest_snapshot(segments: &[(u64, PathBuf)]) -> Result<(usize, SegmentHeader), LogError> {
    for (idx, (segment_id, path)) in segments.iter().enumerate().rev() {
        let header = read_segment_header(path, *segment_id)?;
        if header.is_snapshot {
            return Ok((idx, header));
        }
    }
    Err(LogError::Corrupt(
        "journal contains no snapshot segment header".to_owned(),
    ))
}

#[cfg(all(test, unix))]
mod tests {
    use std::fs::OpenOptions;
    use std::io::{Seek, SeekFrom, Write};
    use std::os::unix::fs::MetadataExt;

    use bytes::Bytes;
    use strata_substrate::{Epoch, LogEntry, LogRecoveryCheckpoint};

    use super::super::codec::{JournalOp, encode_batch_frame};
    use super::super::segment_io::segment_path;
    use super::*;

    #[test]
    fn duplicate_snapshot_sequences_preserve_both_files() {
        let dir = tempfile::tempdir().unwrap();
        let (mut original, lock) = open_and_recover(dir.path(), 1024).unwrap();
        let canonical = segment_path(dir.path(), 1);
        let alternate = dir.path().join("seg-1.log");
        fs::copy(&canonical, &alternate).unwrap();
        let entry = committed_entry_frame(1024);
        original.active_file.write_all(&entry).unwrap();
        original.active_file.sync_data().unwrap();
        drop((original, lock));
        let before = [&canonical, &alternate].map(|path| fs::read(path).unwrap());
        assert!(matches!(
            open_and_recover(dir.path(), 1024),
            Err(LogError::Corrupt(message)) if message.contains("duplicate segment sequence 1")
        ));
        assert_eq!(
            [&canonical, &alternate].map(|path| fs::read(path).unwrap()),
            before
        );
    }

    #[test]
    fn checkpoint_written_before_sync_is_not_exposed_when_recovery_sync_fails() {
        let dir = tempfile::tempdir().unwrap();
        let max_frame_bytes = 1024;
        let (mut original, lock) = open_and_recover(dir.path(), max_frame_bytes).unwrap();
        let original_inode = original.active_file.metadata().unwrap().ino();
        let entry = committed_entry_frame(max_frame_bytes);
        original.active_file.write_all(&entry).unwrap();
        original.active_file.sync_data().unwrap();
        let checkpoint = LogRecoveryCheckpoint {
            point: LogPoint {
                position: LogPosition(1),
                epoch: Epoch(1),
            },
            digest: [7; 32],
        };
        let frame = encode_batch_frame(
            &[JournalOp::RecoveryCheckpoint(checkpoint)],
            max_frame_bytes,
        )
        .unwrap();
        let expected_len = original.active_len + (entry.len() + frame.len()) as u64;
        original.active_file.write_all(&frame).unwrap();
        drop(original);
        drop(lock);

        let attempted_sync = open_with_recovery_sync(
            dir.path(),
            max_frame_bytes,
            |recovered_dir, path, verified| {
                assert_eq!(recovered_dir, dir.path());
                assert_eq!(path, segment_path(dir.path(), 1));
                assert_eq!(verified.len, expected_len);
                assert_eq!(fs::metadata(path).unwrap().len(), expected_len);
                Err(LogError::Io("injected recovery sync failure".into()))
            },
        );
        assert!(
            matches!(attempted_sync, Err(LogError::Io(msg)) if msg == "injected recovery sync failure")
        );
        let (recovered, _lock) = open_and_recover(dir.path(), max_frame_bytes).unwrap();
        assert_eq!(recovered.state.checkpoint, Some(checkpoint));
        assert_ne!(
            recovered.active_file.metadata().unwrap().ino(),
            original_inode
        );
    }

    #[test]
    fn changed_source_bytes_are_rejected_before_replacing_the_active_segment() {
        let dir = tempfile::tempdir().unwrap();
        let (mut original, lock) = open_and_recover(dir.path(), 1024).unwrap();
        let original_inode = original.active_file.metadata().unwrap().ino();
        original.active_file.write_all(&checkpoint_frame()).unwrap();
        drop(original);
        drop(lock);
        let result = open_with_recovery_sync(dir.path(), 1024, |dir, path, verified| {
            let mut original = OpenOptions::new().write(true).open(path).unwrap();
            original.seek(SeekFrom::Start(0)).unwrap();
            original.write_all(b"BAD!").unwrap();
            open_replayed_segment(dir, path, verified)
        });
        assert!(matches!(
            result, Err(LogError::Io(err)) if err.contains("verified segment bytes changed")
        ));
        assert_eq!(
            fs::metadata(segment_path(dir.path(), 1)).unwrap().ino(),
            original_inode
        );
    }

    #[test]
    fn reopen_reclaims_obsolete_segments_and_preserves_the_discovered_filename() {
        let dir = tempfile::tempdir().unwrap();
        let (original, lock) = open_and_recover(dir.path(), 1024).unwrap();
        drop(original);
        drop(lock);
        let checkpoint = checkpoint_frame();
        let header = SegmentHeader {
            segment_id: 2,
            is_snapshot: true,
            base: LogPoint::default(),
            last_position: LogPosition(0),
            trimmed_before: LogPosition(0),
            meta: None,
            snapshot_bytes: checkpoint.len() as u64,
        };
        write_atomic_segment(dir.path(), &header, &[checkpoint]).unwrap();
        let canonical = segment_path(dir.path(), 2);
        let active = dir.path().join("seg-2.log");
        fs::rename(&canonical, &active).unwrap();
        let (recovered, lock) = open_with_recovery_sync(dir.path(), 1024, |dir, path, verified| {
            assert_eq!(path, active);
            assert!(!segment_path(dir, 1).exists());
            open_replayed_segment(dir, path, verified)
        })
        .unwrap();
        assert_eq!(recovered.active_segment_id, 2);
        assert!(!canonical.exists());
        drop(recovered);
        drop(lock);
        assert_eq!(
            open_and_recover(dir.path(), 1024)
                .unwrap()
                .0
                .active_segment_id,
            2
        );
    }

    #[test]
    fn checkpoint_free_reopen_does_not_allocate_a_replacement() {
        let dir = tempfile::tempdir().unwrap();
        let (original, lock) = open_and_recover(dir.path(), 1024).unwrap();
        let inode = original.active_file.metadata().unwrap().ino();
        drop(original);
        drop(lock);
        let (recovered, _lock) = open_with_recovery_sync(dir.path(), 1024, |_, _, _| {
            Err(LogError::Io(
                "injected out of space allocating a replacement".into(),
            ))
        })
        .unwrap();
        assert_eq!(recovered.active_file.metadata().unwrap().ino(), inode);
    }

    fn committed_entry_frame(max_frame_bytes: usize) -> Vec<u8> {
        encode_batch_frame(
            &[JournalOp::Append {
                truncate_after: None,
                entries: vec![LogEntry {
                    position: LogPosition(1),
                    epoch: Epoch(1),
                    payload: Bytes::from_static(b"committed"),
                }],
            }],
            max_frame_bytes,
        )
        .unwrap()
    }

    fn checkpoint_frame() -> Vec<u8> {
        encode_batch_frame(
            &[JournalOp::RecoveryCheckpoint(LogRecoveryCheckpoint {
                point: LogPoint {
                    position: LogPosition(1),
                    epoch: Epoch(1),
                },
                digest: [7; 32],
            })],
            1024,
        )
        .unwrap()
    }
}
