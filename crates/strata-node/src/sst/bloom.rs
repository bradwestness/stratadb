//! Deterministic 10-bit, seven-probe filters over full stored keys.

use bytes::Bytes;
use sha2::{Digest, Sha256};

use super::{SstError, wire};

const BITS_PER_KEY: usize = 10;
const PROBES: u64 = 7;

#[derive(Clone, Copy)]
pub(super) struct KeyHash {
    first: u64,
    stride: u64,
}

impl KeyHash {
    pub(super) fn new(key: &[u8]) -> Self {
        let digest = Sha256::digest(key);
        let first = u64::from_le_bytes(std::array::from_fn(|index| digest[index]));
        let stride = u64::from_le_bytes(std::array::from_fn(|index| digest[8 + index])) | 1;
        Self { first, stride }
    }

    fn indices(self, bits: usize) -> impl Iterator<Item = (usize, u8)> {
        (0..PROBES).map(move |probe| {
            let bit = self.first.wrapping_add(probe.wrapping_mul(self.stride)) % (bits as u64);
            // The modulus is at most the bit length of this process's filter.
            let bit = usize::try_from(bit).unwrap_or_default();
            (bit / 8, 1 << (bit % 8))
        })
    }
}

pub(super) struct Bloom {
    bit_len: usize,
    bytes: Bytes,
}

impl Bloom {
    pub(super) fn encoded_len(key_count: usize) -> Result<usize, SstError> {
        Ok(len_for_keys(key_count)?.div_ceil(8) + wire::CRC_BYTES)
    }

    pub(super) fn append(hashes: &[KeyHash], output: &mut Vec<u8>) -> Result<u32, SstError> {
        let bit_len = len_for_keys(hashes.len())?;
        let start = output.len();
        output.resize(start + bit_len.div_ceil(8), 0);
        for &hash in hashes {
            for (byte, mask) in hash.indices(bit_len) {
                output[start + byte] |= mask;
            }
        }
        Ok(wire::append_checksum(output, start))
    }

    pub(super) fn decode(
        section: Bytes,
        key_count: usize,
        checksum: u32,
    ) -> Result<Self, SstError> {
        let bytes = wire::checked_section(section, "filter", Some(checksum))?;
        let bit_len = len_for_keys(key_count)?;
        if bytes.len() != bit_len.div_ceil(8) {
            return Err(SstError::Format("filter does not match the key count"));
        }
        Ok(Self { bit_len, bytes })
    }

    pub(super) fn may_contain(&self, key: &[u8]) -> bool {
        KeyHash::new(key)
            .indices(self.bit_len)
            .all(|(byte, mask)| self.bytes[byte] & mask != 0)
    }
}

fn len_for_keys(key_count: usize) -> Result<usize, SstError> {
    key_count
        .checked_mul(BITS_PER_KEY)
        .filter(|&bits| bits != 0)
        .ok_or(SstError::Format("invalid filter key count"))
}
