use bytes::{Buf, BufMut, Bytes, BytesMut};
use serde::{Deserialize, Serialize};

use super::ArchiveError;
use crate::repl::crc32c;

const MAGIC: &[u8; 4] = b"STFN";
const VERSION_WORD: u32 = 1;
const LEN: usize = 44;

/// Tombstone stored at the first unallocated sequence of a fenced node incarnation.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct SegmentFence {
    pub fenced_node_epoch: u64,
    pub sequence: u64,
    pub fenced_by_epoch: u64,
    pub created_at_ms: u64,
}

impl SegmentFence {
    /// Encodes a v1 fence.
    ///
    /// # Errors
    ///
    /// Returns an error if either epoch or the sequence is zero.
    pub fn encode(self) -> Result<Bytes, ArchiveError> {
        self.validate()?;
        let mut buf = BytesMut::with_capacity(LEN);
        buf.put_slice(MAGIC);
        buf.put_u32_le(VERSION_WORD);
        buf.put_u64_le(self.fenced_node_epoch);
        buf.put_u64_le(self.sequence);
        buf.put_u64_le(self.fenced_by_epoch);
        buf.put_u64_le(self.created_at_ms);
        let crc = crc32c(&buf);
        buf.put_u32_le(crc);
        Ok(buf.freeze())
    }

    /// Validates and decodes a v1 fence.
    ///
    /// # Errors
    ///
    /// Returns an error if the length, magic, version, reserved bytes, checksum, or IDs are invalid.
    pub fn decode(raw: &[u8]) -> Result<Self, ArchiveError> {
        if raw.len() != LEN || &raw[..4] != MAGIC {
            return Err(ArchiveError::Format("invalid STFN length or magic"));
        }
        let (mut body, mut checksum) = raw.split_at(LEN - 4);
        if crc32c(body) != checksum.get_u32_le() {
            return Err(ArchiveError::Format("STFN checksum mismatch"));
        }
        body.advance(4);
        if body.get_u32_le() != VERSION_WORD {
            return Err(ArchiveError::Format(
                "unsupported STFN version or reserved bytes",
            ));
        }
        let fence = Self {
            fenced_node_epoch: body.get_u64_le(),
            sequence: body.get_u64_le(),
            fenced_by_epoch: body.get_u64_le(),
            created_at_ms: body.get_u64_le(),
        };
        fence.validate()?;
        Ok(fence)
    }

    fn validate(self) -> Result<(), ArchiveError> {
        if self.fenced_node_epoch == 0 || self.sequence == 0 || self.fenced_by_epoch == 0 {
            return Err(ArchiveError::Format("zero STFN epoch or sequence"));
        }
        Ok(())
    }
}
