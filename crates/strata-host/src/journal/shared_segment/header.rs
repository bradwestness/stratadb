//! Identifies a shared segment and its sealing state independently of its footer.

use std::io::Read;
use std::num::NonZeroU64;

use bytes::Buf;
use strata_substrate::LogError;

use crate::journal::crc32c::crc32c;
use crate::journal::segment_io::SHARED_SEGMENT_MAGIC;

use super::record::read_exact;

const VERSION: u16 = 1;
const FLAG_SEALED: u16 = 1;
const INDEX_CHECKSUM_OFFSET: usize = 20;
const RESERVED_OFFSET: usize = 24;
const CHECKSUM_OFFSET: usize = 28;

pub(super) const HEADER_BYTES: usize = 32;

pub(super) fn encode_header(sequence: NonZeroU64, index_checksum: u32) -> [u8; HEADER_BYTES] {
    encode(sequence, FLAG_SEALED, index_checksum)
}

pub(super) fn encode_active_header(sequence: NonZeroU64) -> [u8; HEADER_BYTES] {
    encode(sequence, 0, 0)
}

fn encode(sequence: NonZeroU64, flags: u16, index_checksum: u32) -> [u8; HEADER_BYTES] {
    let mut raw = [0; HEADER_BYTES];
    raw[..8].copy_from_slice(&SHARED_SEGMENT_MAGIC);
    raw[8..10].copy_from_slice(&VERSION.to_le_bytes());
    raw[10..12].copy_from_slice(&flags.to_le_bytes());
    raw[12..20].copy_from_slice(&sequence.get().to_le_bytes());
    raw[INDEX_CHECKSUM_OFFSET..RESERVED_OFFSET].copy_from_slice(&index_checksum.to_le_bytes());
    let checksum = crc32c(&raw[..CHECKSUM_OFFSET]);
    raw[CHECKSUM_OFFSET..].copy_from_slice(&checksum.to_le_bytes());
    raw
}

pub(super) fn read_header(source: &mut impl Read, sequence: NonZeroU64) -> Result<u32, LogError> {
    read(source, sequence, FLAG_SEALED)
}

pub(super) fn read_active_header(
    source: &mut impl Read,
    sequence: NonZeroU64,
) -> Result<(), LogError> {
    let index_checksum = read(source, sequence, 0)?;
    if index_checksum != 0 {
        return Err(LogError::Corrupt(
            "active journal header has an index checksum".into(),
        ));
    }
    Ok(())
}

fn read(source: &mut impl Read, sequence: NonZeroU64, flags: u16) -> Result<u32, LogError> {
    let mut raw = [0; HEADER_BYTES];
    read_exact(source, &mut raw, "shared segment header")?;
    if raw[..8] != SHARED_SEGMENT_MAGIC {
        return corrupt("invalid magic");
    }
    if (&raw[CHECKSUM_OFFSET..]).get_u32_le() != crc32c(&raw[..CHECKSUM_OFFSET]) {
        return corrupt("CRC32C mismatch");
    }
    let mut fields = &raw[8..RESERVED_OFFSET];
    if fields.get_u16_le() != VERSION || fields.get_u16_le() != flags {
        return corrupt("unsupported version or sealing state");
    }
    if fields.get_u64_le() != sequence.get() || raw[RESERVED_OFFSET..CHECKSUM_OFFSET] != [0; 4] {
        return corrupt("invalid sequence or reserved fields");
    }
    Ok(fields.get_u32_le())
}

fn corrupt(reason: &str) -> Result<u32, LogError> {
    Err(LogError::Corrupt(format!(
        "shared segment header: {reason}"
    )))
}
