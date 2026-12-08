//! Self-describing, CRC32C-protected segment header for [`super::FormattedJournal`].

use strata_substrate::{Epoch, LogError, LogPoint, LogPosition, ReplicaMeta};

use super::crc32c::crc32c;

pub(crate) const SEGMENT_MAGIC: [u8; 8] = *b"STJRNL01";
pub(crate) const SEGMENT_VERSION: u16 = 1;
pub(crate) const FLAG_SNAPSHOT: u16 = 0x0001;
pub(crate) const SEGMENT_HEADER_LEN: usize = 92;

/// Fixed 92-byte CRC32C-protected header at the start of every journal segment file.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SegmentHeader {
    pub segment_id: u64,
    pub is_snapshot: bool,
    pub base: LogPoint,
    pub last_position: LogPosition,
    pub trimmed_before: LogPosition,
    pub meta: Option<ReplicaMeta>,
    /// Exact byte length of the atomically-committed initial snapshot payload
    /// immediately following this header (`0` for non-snapshot or empty snapshot segments).
    pub snapshot_bytes: u64,
}

impl SegmentHeader {
    #[must_use]
    pub(crate) fn encode(&self) -> [u8; SEGMENT_HEADER_LEN] {
        let mut out = [0_u8; SEGMENT_HEADER_LEN];
        let flags = if self.is_snapshot { FLAG_SNAPSHOT } else { 0 };
        let (has_meta, promised_epoch, witness_pos, witness_epoch) = match &self.meta {
            Some(meta) => (
                1_u8,
                meta.promised_epoch.0,
                meta.min_witness_point.position.0,
                meta.min_witness_point.epoch.0,
            ),
            None => (0_u8, 0_u64, 0_u64, 0_u64),
        };
        out[0..8].copy_from_slice(&SEGMENT_MAGIC);
        out[8..10].copy_from_slice(&SEGMENT_VERSION.to_le_bytes());
        out[10..12].copy_from_slice(&flags.to_le_bytes());
        out[12..20].copy_from_slice(&self.segment_id.to_le_bytes());
        out[20..28].copy_from_slice(&self.base.position.0.to_le_bytes());
        out[28..36].copy_from_slice(&self.base.epoch.0.to_le_bytes());
        out[36..44].copy_from_slice(&self.last_position.0.to_le_bytes());
        out[44..52].copy_from_slice(&self.trimmed_before.0.to_le_bytes());
        out[52] = has_meta;
        out[56..64].copy_from_slice(&promised_epoch.to_le_bytes());
        out[64..72].copy_from_slice(&witness_pos.to_le_bytes());
        out[72..80].copy_from_slice(&witness_epoch.to_le_bytes());
        out[80..88].copy_from_slice(&self.snapshot_bytes.to_le_bytes());
        let checksum = crc32c(&out[0..88]);
        out[88..92].copy_from_slice(&checksum.to_le_bytes());
        out
    }

    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, LogError> {
        if bytes.len() < SEGMENT_HEADER_LEN {
            return Err(LogError::Corrupt(format!(
                "segment header truncated: {} < {SEGMENT_HEADER_LEN}",
                bytes.len()
            )));
        }
        let header = &bytes[..SEGMENT_HEADER_LEN];
        if header[0..8] != SEGMENT_MAGIC {
            return Err(LogError::Corrupt("invalid segment header magic".to_owned()));
        }
        let stored_crc = read_u32(header, 88)?;
        let computed_crc = crc32c(&header[0..88]);
        if stored_crc != computed_crc {
            return Err(LogError::Corrupt(format!(
                "segment header CRC32C mismatch: stored={stored_crc:#010x}, computed={computed_crc:#010x}"
            )));
        }
        let version = read_u16(header, 8)?;
        if version != SEGMENT_VERSION {
            return Err(LogError::Corrupt(format!(
                "unsupported segment version {version}"
            )));
        }
        let flags = read_u16(header, 10)?;
        if (flags & !FLAG_SNAPSHOT) != 0 {
            return Err(LogError::Corrupt(format!(
                "unknown segment header flags {flags:#06x}"
            )));
        }
        let has_meta = header[52];
        if has_meta > 1 {
            return Err(LogError::Corrupt(format!(
                "invalid has_meta flag {has_meta}"
            )));
        }
        let is_snapshot = (flags & FLAG_SNAPSHOT) != 0;
        let snapshot_bytes = read_u64(header, 80)?;
        if !is_snapshot && snapshot_bytes != 0 {
            return Err(LogError::Corrupt(format!(
                "non-snapshot segment has non-zero snapshot_bytes {snapshot_bytes}"
            )));
        }
        let promised_epoch = read_u64(header, 56)?;
        let min_witness_position = read_u64(header, 64)?;
        let min_witness_epoch = read_u64(header, 72)?;
        Ok(Self {
            segment_id: read_u64(header, 12)?,
            is_snapshot,
            base: LogPoint {
                position: LogPosition(read_u64(header, 20)?),
                epoch: Epoch(read_u64(header, 28)?),
            },
            last_position: LogPosition(read_u64(header, 36)?),
            trimmed_before: LogPosition(read_u64(header, 44)?),
            meta: (has_meta == 1).then_some(ReplicaMeta {
                promised_epoch: Epoch(promised_epoch),
                min_witness_point: LogPoint {
                    position: LogPosition(min_witness_position),
                    epoch: Epoch(min_witness_epoch),
                },
            }),
            snapshot_bytes,
        })
    }
}

fn read_u16(slice: &[u8], offset: usize) -> Result<u16, LogError> {
    let bytes: [u8; 2] = slice
        .get(offset..offset + 2)
        .and_then(|s| s.try_into().ok())
        .ok_or_else(|| LogError::Corrupt("truncated u16".to_owned()))?;
    Ok(u16::from_le_bytes(bytes))
}

fn read_u32(slice: &[u8], offset: usize) -> Result<u32, LogError> {
    let bytes: [u8; 4] = slice
        .get(offset..offset + 4)
        .and_then(|s| s.try_into().ok())
        .ok_or_else(|| LogError::Corrupt("truncated u32".to_owned()))?;
    Ok(u32::from_le_bytes(bytes))
}

fn read_u64(slice: &[u8], offset: usize) -> Result<u64, LogError> {
    let bytes: [u8; 8] = slice
        .get(offset..offset + 8)
        .and_then(|s| s.try_into().ok())
        .ok_or_else(|| LogError::Corrupt("truncated u64".to_owned()))?;
    Ok(u64::from_le_bytes(bytes))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn segment_header_roundtrip_and_crc_detection() {
        let header = SegmentHeader {
            segment_id: 42,
            is_snapshot: true,
            base: LogPoint {
                position: LogPosition(100),
                epoch: Epoch(5),
            },
            last_position: LogPosition(120),
            trimmed_before: LogPosition(110),
            meta: Some(ReplicaMeta {
                promised_epoch: Epoch(9),
                min_witness_point: LogPoint {
                    position: LogPosition(115),
                    epoch: Epoch(8),
                },
            }),
            snapshot_bytes: 4096,
        };
        let mut raw = header.encode();
        assert_eq!(SegmentHeader::decode(&raw).expect("decode"), header);

        raw[25] ^= 0x01;
        assert!(matches!(
            SegmentHeader::decode(&raw),
            Err(LogError::Corrupt(_))
        ));

        let bad_continuation = SegmentHeader {
            is_snapshot: false,
            snapshot_bytes: 128,
            ..header
        };
        assert!(matches!(
            SegmentHeader::decode(&bad_continuation.encode()),
            Err(LogError::Corrupt(_))
        ));
    }
}
