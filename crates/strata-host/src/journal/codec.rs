//! CRC32C-framed `CommitBatch` binary encoding and decoding for [`super::FormattedJournal`].

use bytes::Bytes;
use strata_substrate::{
    Epoch, LogEntry, LogError, LogPoint, LogPosition, LogRecoveryCheckpoint, ReplicaMeta,
};

use super::crc32c::crc32c;

pub(crate) const FRAME_MAGIC: [u8; 4] = *b"STFR";
pub(crate) const FRAME_HEADER_LEN: usize = 16;
pub(crate) const FRAME_TRAILER_LEN: usize = 4;
const RECORD_TYPE_COMMIT_BATCH: u8 = 1;

const OP_TAG_APPEND: u8 = 1;
const OP_TAG_RESET: u8 = 2;
const OP_TAG_TRIM_BEFORE: u8 = 3;
const OP_TAG_SAVE_META: u8 = 4;
const OP_TAG_RECOVERY_CHECKPOINT: u8 = 5;

/// Durable mutation operation packed inside a `CommitBatch` frame.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum JournalOp {
    Append {
        truncate_after: Option<LogPosition>,
        entries: Vec<LogEntry>,
    },
    Reset(LogPoint),
    TrimBefore(LogPosition),
    SaveMeta(ReplicaMeta),
    RecoveryCheckpoint(LogRecoveryCheckpoint),
}

/// Result of attempting to decode one CRC32C-framed record from a segment buffer.
#[derive(Debug)]
pub(crate) enum FrameDecodeError {
    /// Incomplete frame header or body at EOF.
    Truncated,
    /// Invalid frame magic or header CRC32C (potentially a torn tail if no valid frame follows).
    InvalidHeader(String),
    /// Frame magic and header CRC32C both validated, and either the header metadata is unsupported
    /// or exceeds configured bounds (unknown `record_type`, `body_len > max_frame_bytes`, overflow)
    /// or the full-frame body CRC32C also validated while batch body decoding failed.
    /// Must NEVER be silently truncated as a torn tail.
    Fatal(String),
    /// Frame header CRC was valid (so `next_offset` is known), but body CRC32C failed.
    CorruptBody { next_offset: usize, reason: String },
}

/// Encodes all live snapshot entries into one or more CRC32C-framed `CommitBatch` frames,
/// each bounded by `max_frame_bytes` (targeting `max_batch_bytes.min(max_frame_bytes)` per frame).
pub(crate) fn encode_snapshot_frames(
    live: &[LogEntry],
    max_frame_bytes: usize,
    max_batch_bytes: usize,
) -> Result<Vec<Vec<u8>>, LogError> {
    // Single-op Append batch body overhead: op_count(4) + tag(1) + has_trunc(1) + trunc(8) + count(4) = 18.
    const APPEND_BODY_OVERHEAD: usize = 18;
    // Per-entry overhead: position(8) + epoch(8) + payload_len(4) = 20.
    const ENTRY_OVERHEAD: usize = 20;

    if live.is_empty() {
        return Ok(Vec::new());
    }

    let target_body_bytes = max_batch_bytes.min(max_frame_bytes);
    let mut frames = Vec::new();
    let mut chunk = Vec::new();
    let mut chunk_body_bytes = APPEND_BODY_OVERHEAD;

    for entry in live {
        let entry_bytes = ENTRY_OVERHEAD.saturating_add(entry.payload.len());
        if !chunk.is_empty() && chunk_body_bytes.saturating_add(entry_bytes) > target_body_bytes {
            let op = JournalOp::Append {
                truncate_after: None,
                entries: std::mem::take(&mut chunk),
            };
            frames.push(encode_batch_frame(&[op], max_frame_bytes)?);
            chunk_body_bytes = APPEND_BODY_OVERHEAD;
        }
        chunk_body_bytes = chunk_body_bytes.saturating_add(entry_bytes);
        chunk.push(entry.clone());
    }
    if !chunk.is_empty() {
        let op = JournalOp::Append {
            truncate_after: None,
            entries: chunk,
        };
        frames.push(encode_batch_frame(&[op], max_frame_bytes)?);
    }
    Ok(frames)
}

/// Encodes one or more coalesced operations into a single CRC32C-framed `CommitBatch`.
pub(crate) fn encode_batch_frame(
    ops: &[JournalOp],
    max_frame_bytes: usize,
) -> Result<Vec<u8>, LogError> {
    let mut body = Vec::new();
    let op_count = u32::try_from(ops.len())
        .map_err(|_| LogError::Io("commit batch op count exceeds u32".to_owned()))?;
    body.extend_from_slice(&op_count.to_le_bytes());

    for op in ops {
        encode_op(op, &mut body)?;
    }

    if body.len() > max_frame_bytes {
        return Err(LogError::Io(format!(
            "encoded batch body ({} bytes) exceeds max_frame_bytes ({max_frame_bytes})",
            body.len()
        )));
    }
    let body_len = u32::try_from(body.len())
        .map_err(|_| LogError::Io("commit batch body exceeds u32".to_owned()))?;

    let mut frame = Vec::with_capacity(FRAME_HEADER_LEN + body.len() + FRAME_TRAILER_LEN);
    frame.extend_from_slice(&FRAME_MAGIC);
    frame.extend_from_slice(&body_len.to_le_bytes());
    frame.push(RECORD_TYPE_COMMIT_BATCH);
    frame.extend_from_slice(&[0_u8; 3]);
    let header_crc = crc32c(&frame[0..12]);
    frame.extend_from_slice(&header_crc.to_le_bytes());
    frame.extend_from_slice(&body);
    let body_crc = crc32c(&frame);
    frame.extend_from_slice(&body_crc.to_le_bytes());
    Ok(frame)
}

fn encode_op(op: &JournalOp, out: &mut Vec<u8>) -> Result<(), LogError> {
    match op {
        JournalOp::Append {
            truncate_after,
            entries,
        } => {
            out.push(OP_TAG_APPEND);
            if let Some(pos) = truncate_after {
                out.push(1);
                out.extend_from_slice(&pos.0.to_le_bytes());
            } else {
                out.push(0);
                out.extend_from_slice(&0_u64.to_le_bytes());
            }
            let count = u32::try_from(entries.len())
                .map_err(|_| LogError::Io("append entry count exceeds u32".to_owned()))?;
            out.extend_from_slice(&count.to_le_bytes());
            for entry in entries {
                let payload_len = u32::try_from(entry.payload.len())
                    .map_err(|_| LogError::Io("entry payload length exceeds u32".to_owned()))?;
                out.extend_from_slice(&entry.position.0.to_le_bytes());
                out.extend_from_slice(&entry.epoch.0.to_le_bytes());
                out.extend_from_slice(&payload_len.to_le_bytes());
                out.extend_from_slice(&entry.payload);
            }
        }
        JournalOp::Reset(base) => {
            out.push(OP_TAG_RESET);
            out.extend_from_slice(&base.position.0.to_le_bytes());
            out.extend_from_slice(&base.epoch.0.to_le_bytes());
        }
        JournalOp::TrimBefore(pos) => {
            out.push(OP_TAG_TRIM_BEFORE);
            out.extend_from_slice(&pos.0.to_le_bytes());
        }
        JournalOp::SaveMeta(meta) => {
            out.push(OP_TAG_SAVE_META);
            out.extend_from_slice(&meta.promised_epoch.0.to_le_bytes());
            out.extend_from_slice(&meta.min_witness_point.position.0.to_le_bytes());
            out.extend_from_slice(&meta.min_witness_point.epoch.0.to_le_bytes());
        }
        JournalOp::RecoveryCheckpoint(checkpoint) => {
            out.push(OP_TAG_RECOVERY_CHECKPOINT);
            out.extend_from_slice(&checkpoint.point.position.0.to_le_bytes());
            out.extend_from_slice(&checkpoint.point.epoch.0.to_le_bytes());
            out.extend_from_slice(&checkpoint.digest);
        }
    }
    Ok(())
}

/// Validates a 16-byte frame header and returns the verified `body_len`.
///
/// Errors detected *before* header CRC32C passes return [`FrameDecodeError::InvalidHeader`];
/// errors detected *after* both `FRAME_MAGIC` and header CRC32C validate return
/// [`FrameDecodeError::Fatal`] so intact frames are never silently truncated as torn tails.
pub(crate) fn decode_frame_header(
    header: &[u8; FRAME_HEADER_LEN],
    max_frame_bytes: usize,
) -> Result<usize, FrameDecodeError> {
    if header[0..4] != FRAME_MAGIC {
        return Err(FrameDecodeError::InvalidHeader(
            "frame magic mismatch".to_owned(),
        ));
    }
    let stored_hdr_crc = u32::from_le_bytes([header[12], header[13], header[14], header[15]]);
    let computed_hdr_crc = crc32c(&header[0..12]);
    if stored_hdr_crc != computed_hdr_crc {
        return Err(FrameDecodeError::InvalidHeader(format!(
            "frame header CRC32C mismatch: stored={stored_hdr_crc:#010x}, computed={computed_hdr_crc:#010x}"
        )));
    }
    let record_type = header[8];
    if record_type != RECORD_TYPE_COMMIT_BATCH {
        return Err(FrameDecodeError::Fatal(format!(
            "unknown frame record_type {record_type}"
        )));
    }
    let body_len = u32::from_le_bytes([header[4], header[5], header[6], header[7]]) as usize;
    if body_len > max_frame_bytes {
        return Err(FrameDecodeError::Fatal(format!(
            "frame body_len {body_len} exceeds max_frame_bytes {max_frame_bytes}"
        )));
    }
    FRAME_HEADER_LEN
        .checked_add(body_len)
        .and_then(|n| n.checked_add(FRAME_TRAILER_LEN))
        .ok_or_else(|| FrameDecodeError::Fatal("frame length overflow".to_owned()))?;
    Ok(body_len)
}

/// Validates the body CRC32C and decodes operations for a complete frame buffer whose
/// 16-byte header has already passed [`decode_frame_header`].
pub(crate) fn decode_frame_body(
    frame: &[u8],
    body_len: usize,
) -> Result<Vec<JournalOp>, FrameDecodeError> {
    let body_end = FRAME_HEADER_LEN + body_len;
    let total_len = body_end + FRAME_TRAILER_LEN;
    if frame.len() < total_len {
        return Err(FrameDecodeError::Truncated);
    }
    let stored_body_crc = u32::from_le_bytes([
        frame[body_end],
        frame[body_end + 1],
        frame[body_end + 2],
        frame[body_end + 3],
    ]);
    let computed_body_crc = crc32c(&frame[..body_end]);
    if stored_body_crc != computed_body_crc {
        return Err(FrameDecodeError::CorruptBody {
            next_offset: total_len,
            reason: format!(
                "frame body CRC32C mismatch: stored={stored_body_crc:#010x}, computed={computed_body_crc:#010x}"
            ),
        });
    }

    let body = &frame[FRAME_HEADER_LEN..body_end];
    decode_batch_body(body).map_err(FrameDecodeError::Fatal)
}

/// Decodes one `CommitBatch` frame starting at `offset`, returning `(ops, next_offset)`.
#[cfg(test)]
pub(crate) fn decode_batch_frame(
    buf: &[u8],
    offset: usize,
    max_frame_bytes: usize,
) -> Result<(Vec<JournalOp>, usize), FrameDecodeError> {
    let remaining = buf.len().saturating_sub(offset);
    if remaining < FRAME_HEADER_LEN {
        return Err(FrameDecodeError::Truncated);
    }
    let header: [u8; FRAME_HEADER_LEN] = buf[offset..offset + FRAME_HEADER_LEN]
        .try_into()
        .map_err(|_| FrameDecodeError::Truncated)?;
    let body_len = decode_frame_header(&header, max_frame_bytes)?;
    let total_len = FRAME_HEADER_LEN + body_len + FRAME_TRAILER_LEN;
    if remaining < total_len {
        return Err(FrameDecodeError::Truncated);
    }
    let ops =
        decode_frame_body(&buf[offset..offset + total_len], body_len).map_err(|err| match err {
            FrameDecodeError::CorruptBody {
                next_offset,
                reason,
            } => FrameDecodeError::CorruptBody {
                next_offset: offset + next_offset,
                reason,
            },
            other => other,
        })?;
    Ok((ops, offset + total_len))
}

fn decode_batch_body(body: &[u8]) -> Result<Vec<JournalOp>, String> {
    let mut cursor = Cursor::new(body);
    let op_count = cursor.read_u32()? as usize;
    let mut ops = Vec::with_capacity(op_count.min(1024));
    for _ in 0..op_count {
        ops.push(decode_op(&mut cursor)?);
    }
    if !cursor.is_eof() {
        return Err("trailing bytes inside commit batch body".to_owned());
    }
    Ok(ops)
}

fn decode_op(cursor: &mut Cursor<'_>) -> Result<JournalOp, String> {
    match cursor.read_u8()? {
        OP_TAG_APPEND => decode_append(cursor),
        OP_TAG_RESET => Ok(JournalOp::Reset(cursor.read_point()?)),
        OP_TAG_TRIM_BEFORE => Ok(JournalOp::TrimBefore(LogPosition(cursor.read_u64()?))),
        OP_TAG_SAVE_META => Ok(JournalOp::SaveMeta(ReplicaMeta {
            promised_epoch: Epoch(cursor.read_u64()?),
            min_witness_point: cursor.read_point()?,
        })),
        OP_TAG_RECOVERY_CHECKPOINT => Ok(JournalOp::RecoveryCheckpoint(LogRecoveryCheckpoint {
            point: cursor.read_point()?,
            digest: cursor.read_array()?,
        })),
        other => Err(format!("unknown journal op tag {other}")),
    }
}

fn decode_append(cursor: &mut Cursor<'_>) -> Result<JournalOp, String> {
    let has_trunc = cursor.read_u8()?;
    let trunc_pos = cursor.read_u64()?;
    let truncate_after = match has_trunc {
        0 => None,
        1 => Some(LogPosition(trunc_pos)),
        other => return Err(format!("invalid truncate flag {other}")),
    };
    let entry_count = cursor.read_u32()? as usize;
    let mut entries = Vec::with_capacity(entry_count.min(1024));
    for _ in 0..entry_count {
        let position = LogPosition(cursor.read_u64()?);
        let epoch = Epoch(cursor.read_u64()?);
        let payload_len = cursor.read_u32()? as usize;
        let payload = Bytes::copy_from_slice(cursor.read_bytes(payload_len)?);
        entries.push(LogEntry {
            position,
            epoch,
            payload,
        });
    }
    Ok(JournalOp::Append {
        truncate_after,
        entries,
    })
}

struct Cursor<'a> {
    data: &'a [u8],
}

impl<'a> Cursor<'a> {
    const fn new(data: &'a [u8]) -> Self {
        Self { data }
    }

    const fn is_eof(&self) -> bool {
        self.data.is_empty()
    }

    fn read_bytes(&mut self, len: usize) -> Result<&'a [u8], String> {
        let (slice, remaining) = self
            .data
            .split_at_checked(len)
            .ok_or("unexpected EOF in batch body")?;
        self.data = remaining;
        Ok(slice)
    }

    fn read_u8(&mut self) -> Result<u8, String> {
        Ok(u8::from_le_bytes(self.read_array()?))
    }

    fn read_u32(&mut self) -> Result<u32, String> {
        Ok(u32::from_le_bytes(self.read_array()?))
    }

    fn read_point(&mut self) -> Result<LogPoint, String> {
        Ok(LogPoint {
            position: LogPosition(self.read_u64()?),
            epoch: Epoch(self.read_u64()?),
        })
    }

    fn read_u64(&mut self) -> Result<u64, String> {
        Ok(u64::from_le_bytes(self.read_array()?))
    }

    fn read_array<const N: usize>(&mut self) -> Result<[u8; N], String> {
        self.read_bytes(N)?
            .try_into()
            .map_err(|_| "invalid field length".into())
    }
}
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn batch_frame_roundtrip_and_corruption_classification() {
        let ops = vec![
            JournalOp::Append {
                truncate_after: Some(LogPosition(1)),
                entries: vec![LogEntry {
                    position: LogPosition(2),
                    epoch: Epoch(3),
                    payload: Bytes::from_static(b"hello-world"),
                }],
            },
            JournalOp::SaveMeta(ReplicaMeta {
                promised_epoch: Epoch(4),
                min_witness_point: LogPoint {
                    position: LogPosition(3),
                    epoch: Epoch(4),
                },
            }),
            JournalOp::TrimBefore(LogPosition(2)),
            JournalOp::Reset(LogPoint {
                position: LogPosition(10),
                epoch: Epoch(5),
            }),
        ];
        let encoded = encode_batch_frame(&ops, 1024 * 1024).expect("encode");
        let (decoded, next) = decode_batch_frame(&encoded, 0, 1024 * 1024).expect("decode");
        assert_eq!(decoded, ops);
        assert_eq!(next, encoded.len());

        assert!(matches!(
            decode_batch_frame(&encoded[..encoded.len() - 3], 0, 1024 * 1024),
            Err(FrameDecodeError::Truncated)
        ));

        let mut corrupt_body = encoded.clone();
        corrupt_body[FRAME_HEADER_LEN + 2] ^= 0xFF;
        assert!(matches!(
            decode_batch_frame(&corrupt_body, 0, 1024 * 1024),
            Err(FrameDecodeError::CorruptBody { next_offset, .. }) if next_offset == encoded.len()
        ));

        let mut corrupt_header = encoded.clone();
        corrupt_header[5] ^= 0x01;
        assert!(matches!(
            decode_batch_frame(&corrupt_header, 0, 1024 * 1024),
            Err(FrameDecodeError::InvalidHeader(_))
        ));

        // CRC-verified frame exceeding max_frame_bytes must return Fatal (not InvalidHeader).
        assert!(matches!(
            decode_batch_frame(&encoded, 0, 4),
            Err(FrameDecodeError::Fatal(_))
        ));

        // CRC-verified frame with unknown record_type must return Fatal (not InvalidHeader).
        let mut unknown_type = encoded.clone();
        unknown_type[8] = 99;
        let new_hdr_crc = crc32c(&unknown_type[0..12]);
        unknown_type[12..16].copy_from_slice(&new_hdr_crc.to_le_bytes());
        assert!(matches!(
            decode_batch_frame(&unknown_type, 0, 1024 * 1024),
            Err(FrameDecodeError::Fatal(_))
        ));

        // Dual-CRC32C-verified frame with unknown JournalOp tag must return Fatal (not CorruptBody).
        let mut unknown_op = encoded;
        let body_end = unknown_op.len() - FRAME_TRAILER_LEN;
        unknown_op[FRAME_HEADER_LEN + 4] = 99;
        let new_body_crc = crc32c(&unknown_op[..body_end]);
        unknown_op[body_end..].copy_from_slice(&new_body_crc.to_le_bytes());
        assert!(matches!(
            decode_batch_frame(&unknown_op, 0, 1024 * 1024),
            Err(FrameDecodeError::Fatal(_))
        ));
    }

    #[test]
    fn encode_snapshot_frames_chunks_large_live_sets_within_max_frame_bytes() {
        let entries: Vec<LogEntry> = (1..=10_u64)
            .map(|pos| LogEntry {
                position: LogPosition(pos),
                epoch: Epoch(1),
                payload: Bytes::from(vec![b'k'; 80]),
            })
            .collect();
        // Each entry is 100 bytes; max_frame_bytes=256 fits at most 2 entries per frame.
        let frames = encode_snapshot_frames(&entries, 256, 256).expect("encode snapshot frames");
        assert!(
            frames.len() >= 5,
            "expected chunked frames, got {}",
            frames.len()
        );
        let mut recovered = Vec::new();
        for frame in &frames {
            let (ops, next) = decode_batch_frame(frame, 0, 256).expect("decode chunk");
            assert_eq!(next, frame.len());
            for op in ops {
                if let JournalOp::Append { entries: chunk, .. } = op {
                    recovered.extend(chunk);
                }
            }
        }
        assert_eq!(recovered, entries);
    }
}
