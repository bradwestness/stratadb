//! Canonical zero-re-encode binary log entry frame (`STLE`, `specs/formats.md` §3.1).
//!
//! Layout (`60` bytes header + trailer overhead):
//! - `0..4`   magic `"STLE"`
//! - `4`      version (`1` or `3`)
//! - `5`      kind (`1=Write, 2=Barrier, 3=Seal, 4=Noop, 5=ProfileSeal`)
//! - `6..8`   flags (`u16` LE; bit 0 = zstd compressed, bit 1 = staged A5 journal frame)
//! - `8..16`  `partition_id` (`u64` LE)
//! - `16..24` `epoch` (`u64` LE)
//! - `24..32` `position` (`u64` LE)
//! - `32..40` `hlc_us` (`u64` LE)
//! - `40..48` `prev_epoch` (`u64` LE)
//! - `48..52` `payload_len` (`u32` LE, `<= MAX_LOG_RECORD_BYTES`)
//! - `52..56` `header_crc32c` (`u32` LE over bytes `0..52`)
//! - `56..56+N` payload bytes
//! - `56+N..60+N` `payload_crc32c` (`u32` LE over payload bytes)

use bytes::{BufMut, Bytes, BytesMut};
use strata_substrate::{Epoch, LogEntry, LogPosition};

use super::error::ReplError;
use super::rpc::{LogRecord, MAX_LOG_RECORD_BYTES, validate_log_entry_record};
use crate::doc::DocLogRecord;

/// 4-byte magic prefix for canonical StrataDB log entry frames.
pub const STLE_MAGIC: [u8; 4] = *b"STLE";

/// Canonical `STLE` frame format version 1.
pub const STLE_VERSION_V1: u8 = 1;

/// STLE framing for the full-profile journal record payload (format version 3).
pub const STLE_VERSION_JOURNAL: u8 = 3;

/// Fixed `STLE` header size in bytes (including `header_crc32c`).
pub const STLE_HEADER_LEN: usize = 56;

/// Fixed `STLE` trailing `payload_crc32c` size in bytes.
pub const STLE_TRAILER_LEN: usize = 4;

/// Bit flag indicating zstd-compressed payload bytes.
pub const STLE_FLAG_ZSTD: u16 = 0x0001;

/// Version 3 frame whose visibility requires the upload epoch's published A5 watermark.
pub const STLE_FLAG_STAGED_A5: u16 = 0x0002;

const STLE_ZSTD_LEVEL: i32 = 3;
const STLE_ZSTD_WINDOW_LOG_MAX: u32 = 22;

fn validate_flags(version: u8, flags: u16) -> Result<(), ReplError> {
    let allowed = match version {
        STLE_VERSION_V1 => STLE_FLAG_ZSTD,
        STLE_VERSION_JOURNAL => STLE_FLAG_ZSTD | STLE_FLAG_STAGED_A5,
        _ => 0,
    };
    if flags & !allowed == 0 {
        return Ok(());
    }
    Err(ReplError::Codec(format!(
        "unsupported STLE flags 0x{flags:04x}"
    )))
}

fn compress_stle_payload(payload: &[u8]) -> Result<Vec<u8>, ReplError> {
    let compressed = zstd::bulk::compress(payload, STLE_ZSTD_LEVEL)
        .map_err(|e| ReplError::Codec(format!("STLE zstd compress failed: {e}")))?;
    if compressed.len() > MAX_LOG_RECORD_BYTES {
        return Err(ReplError::Codec(format!(
            "compressed STLE payload ({} bytes) exceeds limit {MAX_LOG_RECORD_BYTES}",
            compressed.len()
        )));
    }
    Ok(compressed)
}

fn decompress_stle_payload(compressed: &[u8]) -> Result<Bytes, ReplError> {
    use std::io::Read as _;

    let frame_len = zstd::zstd_safe::find_frame_compressed_size(compressed)
        .map_err(|_| ReplError::Codec("invalid STLE zstd frame".to_owned()))?;
    if frame_len != compressed.len() {
        return Err(ReplError::Codec(
            "trailing bytes after STLE zstd frame".to_owned(),
        ));
    }
    let mut decoder = zstd::stream::read::Decoder::new(compressed)
        .map_err(|e| ReplError::Codec(format!("init STLE zstd decompressor: {e}")))?;
    decoder
        .window_log_max(STLE_ZSTD_WINDOW_LOG_MAX)
        .map_err(|e| ReplError::Codec(format!("configure STLE zstd window: {e}")))?;
    let initial_cap = compressed.len().saturating_mul(2).min(64 * 1024);
    let mut raw = Vec::with_capacity(initial_cap);
    let limit = (MAX_LOG_RECORD_BYTES as u64).saturating_add(1);
    decoder
        .take(limit)
        .read_to_end(&mut raw)
        .map_err(|e| ReplError::Codec(format!("STLE zstd decompress failed: {e}")))?;
    if raw.len() > MAX_LOG_RECORD_BYTES {
        return Err(ReplError::Codec(format!(
            "decompressed STLE payload ({} bytes) exceeds limit {MAX_LOG_RECORD_BYTES}",
            raw.len()
        )));
    }
    raw.shrink_to_fit();
    Ok(Bytes::from(raw))
}

/// Logical entry kind carried in an `STLE` frame (`specs/formats.md` §3.1).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum StleKind {
    Write = 1,
    Barrier = 2,
    Seal = 3,
    Noop = 4,
    ProfileSeal = 5,
}

impl StleKind {
    /// Decodes a wire kind byte.
    pub fn from_byte(byte: u8) -> Result<Self, ReplError> {
        match byte {
            1 => Ok(Self::Write),
            2 => Ok(Self::Barrier),
            3 => Ok(Self::Seal),
            4 => Ok(Self::Noop),
            5 => Ok(Self::ProfileSeal),
            other => Err(ReplError::Codec(format!("unknown STLE kind {other}"))),
        }
    }
}

/// Decoded fixed header of a canonical `STLE` log entry frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StleHeader {
    pub version: u8,
    pub kind: StleKind,
    pub flags: u16,
    pub partition_id: u64,
    pub epoch: Epoch,
    pub position: LogPosition,
    pub hlc_us: u64,
    pub prev_epoch: Epoch,
}

/// Decoded zero-copy `STLE` frame.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StleFrame {
    pub header: StleHeader,
    pub payload: Bytes,
}

/// Computes the Castagnoli CRC32C checksum (`0x1EDC6F41` / reflected `0x82F63B78`) in pure Rust.
#[must_use]
pub fn crc32c(data: &[u8]) -> u32 {
    let mut crc = !0_u32;
    for &byte in data {
        let idx = ((crc ^ u32::from(byte)) & 0xFF) as usize;
        crc = (crc >> 8) ^ CRC32C_TABLE[idx];
    }
    !crc
}

const CRC32C_TABLE: [u32; 256] = build_crc32c_table();

const fn build_crc32c_table() -> [u32; 256] {
    const POLY: u32 = 0x82F6_3B78;
    let mut table = [0_u32; 256];
    let mut i = 0_u32;
    while i < 256 {
        let mut crc = i;
        let mut bit = 0;
        while bit < 8 {
            crc = if crc & 1 != 0 {
                (crc >> 1) ^ POLY
            } else {
                crc >> 1
            };
            bit += 1;
        }
        table[i as usize] = crc;
        i += 1;
    }
    table
}

/// Encodes `(header, payload)` into a canonical `STLE` binary frame with header and payload CRC32C.
pub fn encode_stle(header: &StleHeader, payload: &[u8]) -> Result<Bytes, ReplError> {
    if !matches!(header.version, STLE_VERSION_V1 | STLE_VERSION_JOURNAL) {
        return Err(ReplError::Codec(format!(
            "unsupported STLE version {}",
            header.version
        )));
    }
    validate_flags(header.version, header.flags)?;
    if header.epoch.0 == 0 || header.position.0 == 0 {
        return Err(ReplError::Codec(format!(
            "STLE epoch ({}) and position ({}) must be >= 1",
            header.epoch.0, header.position.0
        )));
    }
    if payload.len() > MAX_LOG_RECORD_BYTES {
        return Err(ReplError::Codec(format!(
            "STLE payload ({} bytes) exceeds limit {MAX_LOG_RECORD_BYTES}",
            payload.len()
        )));
    }
    let compressed_buf;
    let wire_payload: &[u8] = if header.flags & STLE_FLAG_ZSTD != 0 {
        compressed_buf = compress_stle_payload(payload)?;
        &compressed_buf
    } else {
        payload
    };
    let payload_len = u32::try_from(wire_payload.len())
        .map_err(|_| ReplError::Codec("STLE payload length exceeds u32".to_owned()))?;

    let mut buf = BytesMut::with_capacity(STLE_HEADER_LEN + wire_payload.len() + STLE_TRAILER_LEN);
    buf.put_slice(&STLE_MAGIC);
    buf.put_u8(header.version);
    buf.put_u8(header.kind as u8);
    buf.put_u16_le(header.flags);
    buf.put_u64_le(header.partition_id);
    buf.put_u64_le(header.epoch.0);
    buf.put_u64_le(header.position.0);
    buf.put_u64_le(header.hlc_us);
    buf.put_u64_le(header.prev_epoch.0);
    buf.put_u32_le(payload_len);
    let header_crc = crc32c(&buf[..52]);
    buf.put_u32_le(header_crc);
    buf.put_slice(wire_payload);
    buf.put_u32_le(crc32c(wire_payload));
    Ok(buf.freeze())
}

/// Validates and decodes a canonical `STLE` binary frame, returning a view of its payload
/// (transparently decompressing when [`STLE_FLAG_ZSTD`] is set).
/// Version 3 also validates the embedded full-profile journal record against the header.
pub fn decode_stle(raw: &Bytes) -> Result<StleFrame, ReplError> {
    if raw.len() < STLE_HEADER_LEN + STLE_TRAILER_LEN {
        return Err(ReplError::Codec(format!(
            "truncated STLE frame ({} bytes)",
            raw.len()
        )));
    }
    let (header, payload_len) = decode_stle_header(&raw[..STLE_HEADER_LEN])?;
    let expected_total = STLE_HEADER_LEN + payload_len + STLE_TRAILER_LEN;
    if raw.len() != expected_total {
        return Err(ReplError::Codec(format!(
            "STLE frame length {} does not match expected {expected_total}",
            raw.len()
        )));
    }
    let payload_end = STLE_HEADER_LEN + payload_len;
    let wire_payload = raw.slice(STLE_HEADER_LEN..payload_end);
    let expected_payload_crc = read_u32_le(&raw[payload_end..payload_end + STLE_TRAILER_LEN]);
    let actual_payload_crc = crc32c(&wire_payload);
    if expected_payload_crc != actual_payload_crc {
        return Err(ReplError::Codec(format!(
            "STLE payload CRC32C mismatch: expected 0x{expected_payload_crc:08x}, got 0x{actual_payload_crc:08x}"
        )));
    }
    let payload = if header.flags & STLE_FLAG_ZSTD != 0 {
        decompress_stle_payload(&wire_payload)?
    } else {
        wire_payload
    };
    let frame = StleFrame { header, payload };
    if header.version == STLE_VERSION_JOURNAL {
        validate_journal_frame(&frame)?;
    }
    Ok(frame)
}

/// Checks a fixed-size STLE header and returns its bounded payload length.
/// The caller must still validate the complete frame with [`decode_stle`].
pub fn decode_stle_header(raw: &[u8]) -> Result<(StleHeader, usize), ReplError> {
    if raw.len() != STLE_HEADER_LEN {
        return Err(ReplError::Codec("invalid STLE header length".to_owned()));
    }
    if raw[..4] != STLE_MAGIC {
        return Err(ReplError::Codec("invalid STLE magic".to_owned()));
    }
    let expected_header_crc = read_u32_le(&raw[52..56]);
    let actual_header_crc = crc32c(&raw[0..52]);
    if expected_header_crc != actual_header_crc {
        return Err(ReplError::Codec(format!(
            "STLE header CRC32C mismatch: expected 0x{expected_header_crc:08x}, got 0x{actual_header_crc:08x}"
        )));
    }
    let version = raw[4];
    if !matches!(version, STLE_VERSION_V1 | STLE_VERSION_JOURNAL) {
        return Err(ReplError::Codec(format!(
            "unsupported STLE version {version}"
        )));
    }
    let kind = StleKind::from_byte(raw[5])?;
    let flags = u16::from_le_bytes([raw[6], raw[7]]);
    validate_flags(version, flags)?;
    let partition_id = read_u64_le(&raw[8..16]);
    let epoch = Epoch(read_u64_le(&raw[16..24]));
    let position = LogPosition(read_u64_le(&raw[24..32]));
    let hlc_us = read_u64_le(&raw[32..40]);
    let prev_epoch = Epoch(read_u64_le(&raw[40..48]));
    let payload_len = read_u32_le(&raw[48..52]) as usize;
    if epoch.0 == 0 || position.0 == 0 {
        return Err(ReplError::Codec(format!(
            "STLE epoch ({}) and position ({}) must be >= 1",
            epoch.0, position.0
        )));
    }
    if payload_len > MAX_LOG_RECORD_BYTES {
        return Err(ReplError::Codec(format!(
            "STLE payload_len ({payload_len}) exceeds limit {MAX_LOG_RECORD_BYTES}"
        )));
    }
    Ok((
        StleHeader {
            version,
            kind,
            flags,
            partition_id,
            epoch,
            position,
            hlc_us,
            prev_epoch,
        },
        payload_len,
    ))
}

fn validate_journal_frame(frame: &StleFrame) -> Result<(), ReplError> {
    let header = frame.header;
    let entry = LogEntry {
        position: header.position,
        epoch: header.epoch,
        payload: frame.payload.clone(),
    };
    let (kind, hlc_us) = journal_metadata(&entry)?;
    if header.kind != kind {
        return Err(ReplError::Codec(
            "STLE kind disagrees with journal record".to_owned(),
        ));
    }
    if header.hlc_us != hlc_us {
        return Err(ReplError::Codec(
            "STLE HLC disagrees with journal record".to_owned(),
        ));
    }
    Ok(())
}

pub(super) fn journal_metadata(entry: &LogEntry) -> Result<(StleKind, u64), ReplError> {
    match validate_log_entry_record(entry)? {
        LogRecord::Barrier { .. } | LogRecord::SplitChildBarrier { .. } => {
            Ok((StleKind::Barrier, 0))
        }
        LogRecord::Seal { .. } => Ok((StleKind::Seal, 0)),
        LogRecord::ProfileSeal { .. } => Ok((StleKind::ProfileSeal, 0)),
        LogRecord::Data { payload } => {
            let record = DocLogRecord::decode(&payload)
                .map_err(|err| ReplError::Codec(format!("invalid STLE journal document: {err}")))?;
            let hlc_us = u64::try_from(record.updated_at_micros).map_err(|_| {
                ReplError::Codec("negative STLE journal document timestamp".to_owned())
            })?;
            Ok((StleKind::Write, hlc_us))
        }
    }
}

/// Builds an STLE v3 header for an existing full-profile journal entry.
pub fn journal_frame_header(
    entry: &LogEntry,
    partition_id: u64,
    prev_epoch: Epoch,
) -> Result<StleHeader, ReplError> {
    let (kind, hlc_us) = journal_metadata(entry)?;
    Ok(StleHeader {
        version: STLE_VERSION_JOURNAL,
        kind,
        flags: 0,
        partition_id,
        epoch: entry.epoch,
        position: entry.position,
        prev_epoch,
        hlc_us,
    })
}

/// Wraps a [`LogEntry`] as a canonical `STLE` binary frame for zero-re-encode replication/archiving.
pub fn stle_from_log_entry(
    partition_id: u64,
    kind: StleKind,
    prev_epoch: Epoch,
    hlc_us: u64,
    entry: &LogEntry,
) -> Result<Bytes, ReplError> {
    let header = StleHeader {
        version: STLE_VERSION_V1,
        kind,
        flags: 0,
        partition_id,
        epoch: entry.epoch,
        position: entry.position,
        hlc_us,
        prev_epoch,
    };
    encode_stle(&header, &entry.payload)
}

/// Decodes a canonical `STLE` frame back into `(StleHeader, LogEntry)` without copying payload bytes.
pub fn stle_to_log_entry(raw: &Bytes) -> Result<(StleHeader, LogEntry), ReplError> {
    let frame = decode_stle(raw)?;
    Ok((
        frame.header,
        LogEntry {
            position: frame.header.position,
            epoch: frame.header.epoch,
            payload: frame.payload,
        },
    ))
}

fn read_u32_le(slice: &[u8]) -> u32 {
    u32::from_le_bytes([slice[0], slice[1], slice[2], slice[3]])
}

fn read_u64_le(slice: &[u8]) -> u64 {
    u64::from_le_bytes([
        slice[0], slice[1], slice[2], slice[3], slice[4], slice[5], slice[6], slice[7],
    ])
}

#[cfg(test)]
mod tests;
