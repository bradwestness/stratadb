//! Crash recovery orchestration and segment discovery for [`super::FormattedJournal`].

use std::fs::{self, File, OpenOptions};
use std::io::{Seek, SeekFrom};
use std::path::{Path, PathBuf};

use strata_substrate::{LogError, LogPoint, LogPosition};

use super::header::SegmentHeader;
use super::replay::replay_segment;
use super::segment_io::{
    AtomicSegmentError, acquire_dir_lock, read_segment_header, sync_dir, write_atomic_segment,
};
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
    let live_segments = &segments[start_idx..];
    for pair in live_segments.windows(2) {
        if pair[0].0.checked_add(1) != Some(pair[1].0) {
            return Err(LogError::Corrupt(format!(
                "missing journal segment between {} and {}",
                pair[0].0, pair[1].0
            )));
        }
    }

    let mut journal_state = JournalState::from_header(&start_header);
    let mut total_disk_bytes = 0_u64;
    let mut active_len = 0_u64;

    for (idx, (segment_id, path)) in live_segments.iter().enumerate() {
        let is_first_live = idx == 0;
        let is_latest = idx + 1 == live_segments.len();
        let valid_len = replay_segment(
            *segment_id,
            path,
            is_first_live,
            is_latest,
            max_frame_bytes,
            &mut journal_state,
            &mut stats,
        )?;
        total_disk_bytes = total_disk_bytes.saturating_add(valid_len);
        if is_latest {
            active_len = valid_len;
        }
    }

    let &(active_segment_id, ref active_path) = live_segments
        .last()
        .ok_or_else(|| LogError::Corrupt("no live segments after discovery".to_owned()))?;
    let mut active_file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(active_path)
        .map_err(|e| {
            LogError::Io(format!(
                "open active segment {}: {e}",
                active_path.display()
            ))
        })?;
    active_file
        .seek(SeekFrom::Start(active_len))
        .map_err(|e| LogError::Io(format!("seek active segment: {e}")))?;

    // Only unlink obsolete pre-snapshot segments and stale `.tmp` files after all live
    // segments have passed contiguity and replay verification.
    remove_obsolete_files(dir, &segments[..start_idx], &stale_tmps, &mut stats)?;

    Ok((
        RecoveredJournal {
            state: journal_state,
            active_segment_id,
            active_file,
            active_len,
            segment_ids: live_segments.iter().map(|(id, _)| *id).collect(),
            total_disk_bytes,
            stats,
        },
        dir_lock,
    ))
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

fn parse_segment_id(name: &str) -> Option<u64> {
    let middle = name.strip_prefix("seg-")?.strip_suffix(".log")?;
    middle.parse::<u64>().ok()
}

fn locate_latest_snapshot(segments: &[(u64, PathBuf)]) -> Result<(usize, SegmentHeader), LogError> {
    for (idx, (segment_id, path)) in segments.iter().enumerate().rev() {
        let header = read_segment_header(path)?;
        if header.segment_id != *segment_id {
            return Err(LogError::Corrupt(format!(
                "segment {} header id mismatch: {}",
                path.display(),
                header.segment_id
            )));
        }
        if header.is_snapshot {
            return Ok((idx, header));
        }
    }
    Err(LogError::Corrupt(
        "journal contains no snapshot segment header".to_owned(),
    ))
}
