//! Fixed-width STJC reset and truncate records.

use bytes::Buf;
use strata_substrate::{Epoch, LogError, LogPoint, LogPosition};

use crate::journal::crc32c::crc32c;

const MAGIC: [u8; 4] = *b"STJC";
const VERSION: u8 = 1;
const CHECKSUM_OFFSET: usize = 44;

/// Encoded length of one journal control record.
pub const CONTROL_RECORD_BYTES: usize = 48;

/// Operation applied to one partition while replaying the shared journal.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum ControlKind {
    /// Discards the existing log and establishes a new base point.
    Reset = 1,
    /// Discards entries after the keep-through point.
    Truncate = 2,
}

/// An inline journal control record over one partition's log.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ControlRecord {
    pub kind: ControlKind,
    pub partition_id: u64,
    pub epoch: Epoch,
    /// New base for a reset or last retained point for a truncate.
    pub point: LogPoint,
}

impl ControlRecord {
    /// Encodes the record and its checksum.
    pub fn encode(self) -> Result<[u8; CONTROL_RECORD_BYTES], LogError> {
        self.validate()?;
        let mut raw = [0; CONTROL_RECORD_BYTES];
        raw[..4].copy_from_slice(&MAGIC);
        raw[4] = VERSION;
        raw[5] = self.kind as u8;
        raw[8..16].copy_from_slice(&self.partition_id.to_le_bytes());
        raw[16..24].copy_from_slice(&self.epoch.0.to_le_bytes());
        raw[24..32].copy_from_slice(&self.point.position.0.to_le_bytes());
        raw[32..40].copy_from_slice(&self.point.epoch.0.to_le_bytes());
        let checksum = crc32c(&raw[..CHECKSUM_OFFSET]);
        raw[CHECKSUM_OFFSET..].copy_from_slice(&checksum.to_le_bytes());
        Ok(raw)
    }

    /// Decodes an exact 48-byte record. A partial record must be handled by the segment reader.
    pub fn decode(bytes: &[u8]) -> Result<Self, LogError> {
        let raw: &[u8; CONTROL_RECORD_BYTES] = bytes
            .try_into()
            .map_err(|_| corrupt("expected a 48-byte record"))?;
        if raw[..4] != MAGIC {
            return Err(corrupt("invalid magic"));
        }
        if (&raw[CHECKSUM_OFFSET..]).get_u32_le() != crc32c(&raw[..CHECKSUM_OFFSET]) {
            return Err(corrupt("CRC32C mismatch"));
        }
        if raw[4] != VERSION || raw[6..8] != [0; 2] || raw[40..44] != [0; 4] {
            return Err(corrupt("unsupported version or reserved fields"));
        }
        let kind = match raw[5] {
            1 => ControlKind::Reset,
            2 => ControlKind::Truncate,
            _ => return Err(corrupt("unknown control kind")),
        };
        let mut fields = &raw[8..40];
        let record = Self {
            kind,
            partition_id: fields.get_u64_le(),
            epoch: Epoch(fields.get_u64_le()),
            point: LogPoint {
                position: LogPosition(fields.get_u64_le()),
                epoch: Epoch(fields.get_u64_le()),
            },
        };
        record.validate()?;
        Ok(record)
    }

    fn validate(self) -> Result<(), LogError> {
        let empty_position = self.point.position == LogPosition(0);
        let empty_epoch = self.point.epoch == Epoch(0);
        if empty_position != empty_epoch || self.point.epoch > self.epoch {
            return Err(corrupt("invalid boundary point for control epoch"));
        }
        Ok(())
    }
}

fn corrupt(reason: &str) -> LogError {
    LogError::Corrupt(format!("STJC {reason}"))
}

#[cfg(test)]
mod tests;
