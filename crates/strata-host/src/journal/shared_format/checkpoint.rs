//! Fixed-width STJK advisory recovery checkpoints for the shared journal.

use bytes::Buf;
use strata_substrate::{Epoch, LogError, LogPoint, LogPosition, LogRecoveryCheckpoint};

use crate::journal::crc32c::crc32c;

pub(in crate::journal) const CHECKPOINT_MAGIC: [u8; 4] = *b"STJK";
const VERSION: u8 = 1;
const CHECKSUM_OFFSET: usize = 64;

/// Encoded length of one journal recovery checkpoint.
pub const CHECKPOINT_RECORD_BYTES: usize = 68;

/// An advisory recovery checkpoint belonging to one partition.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CheckpointRecord {
    pub partition_id: u64,
    pub checkpoint: LogRecoveryCheckpoint,
}

impl CheckpointRecord {
    /// Encodes the checkpoint and its checksum.
    #[must_use]
    pub fn encode(self) -> [u8; CHECKPOINT_RECORD_BYTES] {
        let mut raw = [0; CHECKPOINT_RECORD_BYTES];
        raw[..4].copy_from_slice(&CHECKPOINT_MAGIC);
        raw[4] = VERSION;
        raw[8..16].copy_from_slice(&self.partition_id.to_le_bytes());
        raw[16..24].copy_from_slice(&self.checkpoint.point.position.0.to_le_bytes());
        raw[24..32].copy_from_slice(&self.checkpoint.point.epoch.0.to_le_bytes());
        raw[32..CHECKSUM_OFFSET].copy_from_slice(&self.checkpoint.digest);
        let checksum = crc32c(&raw[..CHECKSUM_OFFSET]);
        raw[CHECKSUM_OFFSET..].copy_from_slice(&checksum.to_le_bytes());
        raw
    }

    /// Decodes one exact checkpoint frame.
    pub fn decode(bytes: &[u8]) -> Result<Self, LogError> {
        let raw: &[u8; CHECKPOINT_RECORD_BYTES] = bytes
            .try_into()
            .map_err(|_| corrupt("expected a 68-byte record"))?;
        if raw[..4] != CHECKPOINT_MAGIC {
            return Err(corrupt("invalid magic"));
        }
        if (&raw[CHECKSUM_OFFSET..]).get_u32_le() != crc32c(&raw[..CHECKSUM_OFFSET]) {
            return Err(corrupt("CRC32C mismatch"));
        }
        if raw[4] != VERSION || raw[5..8] != [0; 3] {
            return Err(corrupt("unsupported version or reserved fields"));
        }

        let mut fields = &raw[8..CHECKSUM_OFFSET];
        let partition_id = fields.get_u64_le();
        let point = LogPoint {
            position: LogPosition(fields.get_u64_le()),
            epoch: Epoch(fields.get_u64_le()),
        };
        let mut digest = [0; 32];
        digest.copy_from_slice(fields);
        Ok(Self {
            partition_id,
            checkpoint: LogRecoveryCheckpoint { point, digest },
        })
    }
}

fn corrupt(reason: &str) -> LogError {
    LogError::Corrupt(format!("STJK {reason}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checkpoint_round_trips_and_rejects_malformed_records() {
        let record = CheckpointRecord {
            partition_id: u64::MAX,
            checkpoint: LogRecoveryCheckpoint {
                point: LogPoint {
                    position: LogPosition(5),
                    epoch: Epoch(3),
                },
                digest: [0x7a; 32],
            },
        };
        let mut frame = record.encode();
        assert_eq!(CheckpointRecord::decode(&frame).unwrap(), record);
        assert!(CheckpointRecord::decode(&frame[..67]).is_err());

        frame[37] ^= 1;
        assert!(matches!(
            CheckpointRecord::decode(&frame),
            Err(LogError::Corrupt(message)) if message.contains("CRC32C mismatch")
        ));
        frame[7] = 1;
        let checksum = crc32c(&frame[..CHECKSUM_OFFSET]);
        frame[CHECKSUM_OFFSET..].copy_from_slice(&checksum.to_le_bytes());
        assert!(matches!(
            CheckpointRecord::decode(&frame),
            Err(LogError::Corrupt(message)) if message.contains("version or reserved")
        ));
    }
}
