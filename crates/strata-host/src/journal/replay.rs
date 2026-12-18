//! Streaming per-segment frame replay, snapshot boundary enforcement, and torn-tail verification.

use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom};
use std::ops::Range;
use std::path::Path;

#[cfg(unix)]
use sha2::{Digest, Sha256};
use strata_substrate::LogError;

use super::codec::{
    FRAME_HEADER_LEN, FRAME_MAGIC, FRAME_TRAILER_LEN, FrameDecodeError, JournalOp,
    decode_frame_body, decode_frame_header,
};
use super::header::{SEGMENT_HEADER_LEN, SegmentHeader};
use super::recovery::RecoveryStats;
use super::state::JournalState;

const SCAN_CHUNK_BYTES: usize = 64 * 1024;

#[derive(Clone, Copy)]
pub(crate) struct ValidatedSegment {
    pub len: u64,
    #[cfg(unix)]
    pub digest: [u8; 32],
}

/// Streams and validates all CRC32C-framed records in a single journal segment file.
///
/// Enforces immutable snapshot boundaries (`SegmentHeader::snapshot_bytes`), verifies
/// continuation segment headers against `journal_state`, rejects fatal CRC-verified headers
/// and mid-log corruption, and truncates genuine torn tails on the latest segment.
pub(crate) fn replay_segment(
    segment_id: u64,
    path: &Path,
    is_first_live: bool,
    is_latest: bool,
    max_frame_bytes: usize,
    journal_state: &mut JournalState,
    stats: &mut RecoveryStats,
) -> Result<ValidatedSegment, LogError> {
    let mut file = File::open(path)
        .map_err(|e| LogError::Io(format!("open segment {}: {e}", path.display())))?;
    let file_len = file
        .metadata()
        .map_err(|e| LogError::Io(format!("stat segment {}: {e}", path.display())))?
        .len();

    let header_bytes = read_header_bytes(&mut file, path)?;
    let header = SegmentHeader::decode(&header_bytes)?;
    validate_segment_header(&header, segment_id, path, is_first_live, journal_state)?;

    let snapshot_end = compute_snapshot_end(&header, file_len, path)?;
    let mut offset = SEGMENT_HEADER_LEN as u64;
    let mut frame_buf = Vec::new();
    #[cfg(unix)]
    let mut digest = {
        let mut digest = Sha256::new();
        digest.update(header_bytes);
        digest
    };

    while offset < file_len {
        let remaining = file_len - offset;
        match read_next_frame(&mut file, path, remaining, max_frame_bytes, &mut frame_buf)? {
            Ok((ops, total_len)) => {
                let next_offset = offset.saturating_add(total_len);
                apply_replayed_frame(journal_state, &ops, path, offset..next_offset, snapshot_end)?;
                #[cfg(unix)]
                digest.update(&frame_buf);
                offset = next_offset;
                stats.frames_replayed += 1;
            }
            Err(err) => {
                handle_frame_error(
                    path,
                    &mut file,
                    FramePosition {
                        file_len,
                        offset,
                        snapshot_end,
                        is_latest,
                    },
                    max_frame_bytes,
                    err,
                )?;
                let torn_bytes = file_len - offset;
                stats.torn_tail_bytes_truncated =
                    stats.torn_tail_bytes_truncated.saturating_add(torn_bytes);
                break;
            }
        }
    }

    if header.is_snapshot && offset < snapshot_end {
        return Err(LogError::Corrupt(format!(
            "snapshot segment {} ended before snapshot_bytes ({offset} < {snapshot_end})",
            path.display()
        )));
    }

    stats.segments_replayed += 1;
    Ok(ValidatedSegment {
        len: offset,
        #[cfg(unix)]
        digest: digest.finalize().into(),
    })
}

fn apply_replayed_frame(
    journal_state: &mut JournalState,
    ops: &[JournalOp],
    path: &Path,
    frame: Range<u64>,
    snapshot_end: u64,
) -> Result<(), LogError> {
    let offset = frame.start;
    if offset < snapshot_end && frame.end > snapshot_end {
        return Err(LogError::Corrupt(format!(
            "snapshot frame crosses snapshot_bytes boundary in {} at offset {offset}",
            path.display()
        )));
    }
    for op in ops {
        journal_state.apply_op(op).map_err(|err| {
            LogError::Corrupt(format!(
                "inconsistent operation in segment {} at offset {offset}: {err}",
                path.display()
            ))
        })?;
    }
    Ok(())
}

fn read_header_bytes(file: &mut File, path: &Path) -> Result<[u8; SEGMENT_HEADER_LEN], LogError> {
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
    Ok(buf)
}

fn validate_segment_header(
    header: &SegmentHeader,
    segment_id: u64,
    path: &Path,
    is_first_live: bool,
    journal_state: &JournalState,
) -> Result<(), LogError> {
    if header.segment_id != segment_id {
        return Err(LogError::Corrupt(format!(
            "segment {} header id mismatch: {}",
            path.display(),
            header.segment_id
        )));
    }
    if is_first_live && !header.is_snapshot {
        return Err(LogError::Corrupt(format!(
            "expected snapshot header at start of replay in {}",
            path.display()
        )));
    }
    if !is_first_live && header.is_snapshot {
        return Err(LogError::Corrupt(format!(
            "unexpected snapshot segment {} after start of replay",
            path.display()
        )));
    }
    if !header.is_snapshot
        && (header.base != journal_state.base
            || header.last_position != journal_state.last_position
            || header.trimmed_before != journal_state.trimmed_before
            || header.meta != journal_state.meta)
    {
        return Err(LogError::Corrupt(format!(
            "continuation segment {} header state mismatch with replayed state",
            path.display()
        )));
    }
    Ok(())
}

fn compute_snapshot_end(
    header: &SegmentHeader,
    file_len: u64,
    path: &Path,
) -> Result<u64, LogError> {
    if !header.is_snapshot {
        return Ok(SEGMENT_HEADER_LEN as u64);
    }
    let end = (SEGMENT_HEADER_LEN as u64)
        .checked_add(header.snapshot_bytes)
        .ok_or_else(|| {
            LogError::Corrupt(format!(
                "snapshot_bytes overflow in segment {}",
                path.display()
            ))
        })?;
    if file_len < end {
        return Err(LogError::Corrupt(format!(
            "snapshot segment {} truncated before snapshot_bytes ({file_len} < {end})",
            path.display()
        )));
    }
    Ok(end)
}

fn read_next_frame(
    file: &mut File,
    path: &Path,
    remaining: u64,
    max_frame_bytes: usize,
    frame_buf: &mut Vec<u8>,
) -> Result<Result<(Vec<JournalOp>, u64), FrameDecodeError>, LogError> {
    if remaining < FRAME_HEADER_LEN as u64 {
        return Ok(Err(FrameDecodeError::Truncated));
    }
    let mut hdr_buf = [0_u8; FRAME_HEADER_LEN];
    if let Err(err) = file.read_exact(&mut hdr_buf) {
        if err.kind() == io::ErrorKind::UnexpectedEof {
            return Ok(Err(FrameDecodeError::Truncated));
        }
        return Err(LogError::Io(format!(
            "read frame header {}: {err}",
            path.display()
        )));
    }
    let body_len = match decode_frame_header(&hdr_buf, max_frame_bytes) {
        Ok(len) => len,
        Err(err) => return Ok(Err(err)),
    };
    let total_usize = FRAME_HEADER_LEN + body_len + FRAME_TRAILER_LEN;
    let total_len = total_usize as u64;
    if remaining < total_len {
        return Ok(Err(FrameDecodeError::Truncated));
    }
    frame_buf.resize(total_usize, 0);
    frame_buf[..FRAME_HEADER_LEN].copy_from_slice(&hdr_buf);
    if let Err(err) = file.read_exact(&mut frame_buf[FRAME_HEADER_LEN..]) {
        if err.kind() == io::ErrorKind::UnexpectedEof {
            return Ok(Err(FrameDecodeError::Truncated));
        }
        return Err(LogError::Io(format!(
            "read frame body {}: {err}",
            path.display()
        )));
    }
    match decode_frame_body(&frame_buf[..total_usize], body_len) {
        Ok(ops) => Ok(Ok((ops, total_len))),
        Err(err) => Ok(Err(err)),
    }
}

#[derive(Clone, Copy)]
struct FramePosition {
    file_len: u64,
    offset: u64,
    snapshot_end: u64,
    is_latest: bool,
}

fn handle_frame_error(
    path: &Path,
    file: &mut File,
    position: FramePosition,
    max_frame_bytes: usize,
    err: FrameDecodeError,
) -> Result<(), LogError> {
    let FramePosition {
        file_len,
        offset,
        snapshot_end,
        is_latest,
    } = position;
    if offset < snapshot_end {
        return Err(LogError::Corrupt(format!(
            "corrupt snapshot payload in {} at offset {offset}: {err:?}",
            path.display()
        )));
    }
    if !is_latest {
        return Err(LogError::Corrupt(format!(
            "corrupt sealed segment {} at offset {offset}: {err:?}",
            path.display()
        )));
    }
    match err {
        FrameDecodeError::Fatal(reason) => Err(LogError::Corrupt(format!(
            "fatal frame in {} at offset {offset}: {reason}",
            path.display()
        ))),
        FrameDecodeError::Truncated => Ok(()),
        FrameDecodeError::CorruptBody {
            next_offset,
            reason,
        } => {
            let frame_end = offset.saturating_add(next_offset as u64);
            if frame_end < file_len {
                return Err(LogError::Corrupt(format!(
                    "mid-log frame corruption in {} at offset {offset}: {reason}",
                    path.display()
                )));
            }
            Ok(())
        }
        FrameDecodeError::InvalidHeader(reason) => {
            if has_valid_frame_after_in_file(
                file,
                path,
                file_len,
                offset.saturating_add(1),
                max_frame_bytes,
            )? {
                return Err(LogError::Corrupt(format!(
                    "mid-log header corruption in {} at offset {offset}: {reason}",
                    path.display()
                )));
            }
            Ok(())
        }
    }?;
    truncate_torn_tail(path, offset)
}

/// Scans `file` starting at `start` in bounded chunks to detect whether any intact,
/// CRC32C-verified frame follows corrupt bytes (distinguishing mid-log corruption from a torn tail).
///
/// Enforces a cumulative candidate-body verification budget so crafted payloads containing many
/// CRC32C-valid `STFR` headers cannot trigger quadratic I/O or CPU amplification. If the budget is
/// exhausted, fails safe by returning `Ok(true)` so recovery rejects the ambiguous corrupt segment
/// instead of silently truncating it.
fn has_valid_frame_after_in_file(
    file: &mut File,
    path: &Path,
    file_len: u64,
    start: u64,
    max_frame_bytes: usize,
) -> Result<bool, LogError> {
    if start.saturating_add(FRAME_HEADER_LEN as u64) > file_len {
        return Ok(false);
    }

    let tail_len = file_len.saturating_sub(start);
    let mut ctx = ScanCtx {
        file,
        path,
        file_len,
        max_frame_bytes,
        frame_buf: Vec::new(),
        remaining_verify_budget: tail_len.saturating_mul(2).max(SCAN_CHUNK_BYTES as u64),
    };
    let mut chunk_buf = vec![0_u8; SCAN_CHUNK_BYTES];
    let mut chunk_pos = start;

    while chunk_pos.saturating_add(FRAME_HEADER_LEN as u64) <= file_len {
        let to_read = usize::try_from((file_len - chunk_pos).min(SCAN_CHUNK_BYTES as u64))
            .unwrap_or(SCAN_CHUNK_BYTES);
        ctx.file
            .seek(SeekFrom::Start(chunk_pos))
            .and_then(|_| ctx.file.read_exact(&mut chunk_buf[..to_read]))
            .map_err(|e| LogError::Io(format!("scan segment {}: {e}", ctx.path.display())))?;

        if ctx.scan_chunk(chunk_pos, &chunk_buf[..to_read])? {
            return Ok(true);
        }

        if to_read < SCAN_CHUNK_BYTES {
            break;
        }
        chunk_pos = chunk_pos.saturating_add((to_read - (FRAME_HEADER_LEN - 1)) as u64);
    }

    Ok(false)
}

struct ScanCtx<'a> {
    file: &'a mut File,
    path: &'a Path,
    file_len: u64,
    max_frame_bytes: usize,
    frame_buf: Vec<u8>,
    remaining_verify_budget: u64,
}

impl ScanCtx<'_> {
    fn scan_chunk(&mut self, chunk_pos: u64, window: &[u8]) -> Result<bool, LogError> {
        for i in 0..=window.len() - FRAME_HEADER_LEN {
            if window[i..i + 4] != FRAME_MAGIC {
                continue;
            }
            let Ok(hdr) = <[u8; FRAME_HEADER_LEN]>::try_from(&window[i..i + FRAME_HEADER_LEN])
            else {
                continue;
            };
            match decode_frame_header(&hdr, self.max_frame_bytes) {
                Err(FrameDecodeError::Fatal(_)) => return Ok(true),
                Err(_) => {}
                Ok(body_len) => {
                    let total_usize = FRAME_HEADER_LEN + body_len + FRAME_TRAILER_LEN;
                    let candidate_pos = chunk_pos.saturating_add(i as u64);
                    if candidate_pos
                        .checked_add(total_usize as u64)
                        .is_some_and(|end| end <= self.file_len)
                    {
                        let verify_cost = total_usize as u64;
                        if verify_cost > self.remaining_verify_budget {
                            return Ok(true);
                        }
                        self.remaining_verify_budget -= verify_cost;
                        self.frame_buf.resize(total_usize, 0);
                        self.frame_buf[..FRAME_HEADER_LEN].copy_from_slice(&hdr);
                        self.file
                            .seek(SeekFrom::Start(candidate_pos + FRAME_HEADER_LEN as u64))
                            .and_then(|_| {
                                self.file
                                    .read_exact(&mut self.frame_buf[FRAME_HEADER_LEN..])
                            })
                            .map_err(|e| {
                                LogError::Io(format!(
                                    "verify candidate {}: {e}",
                                    self.path.display()
                                ))
                            })?;
                        if matches!(
                            decode_frame_body(&self.frame_buf[..total_usize], body_len),
                            Ok(_) | Err(FrameDecodeError::Fatal(_))
                        ) {
                            return Ok(true);
                        }
                    }
                }
            }
        }
        Ok(false)
    }
}

fn truncate_torn_tail(path: &Path, valid_len: u64) -> Result<(), LogError> {
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .map_err(|e| {
            LogError::Io(format!(
                "open {} for torn-tail truncation: {e}",
                path.display()
            ))
        })?;
    file.set_len(valid_len)
        .and_then(|()| file.sync_data())
        .map_err(|e| LogError::Io(format!("truncate torn tail {}: {e}", path.display())))
}

#[cfg(test)]
#[path = "replay_tests.rs"]
mod tests;
