//! Canonical ULIDs for immutable table object names.

use rand::RngCore;
use strata_substrate::{Clock, Env};

use super::SstStoreError;

const ALPHABET: &[u8; 32] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";

pub(super) fn allocate(env: &impl Env) -> Result<String, SstStoreError> {
    let timestamp_ms = env.clock().wall().0 / 1_000;
    let timestamp = timestamp_ms.to_be_bytes();
    if timestamp[..2] != [0; 2] {
        return Err(SstStoreError::TimeOverflow);
    }
    let mut bytes = [0; 16];
    bytes[..6].copy_from_slice(&timestamp[2..]);
    env.with_rng(|rng| rng.fill_bytes(&mut bytes[6..]));
    Ok(encode(bytes))
}

pub(super) fn is_valid(id: &str) -> bool {
    id.len() == 26
        && matches!(id.as_bytes().first(), Some(b'0'..=b'7'))
        && id.bytes().all(|byte| ALPHABET.contains(&byte))
}

fn encode(bytes: [u8; 16]) -> String {
    let mut value = u128::from_be_bytes(bytes);
    let mut output = [0; 26];
    for digit in output.iter_mut().rev() {
        *digit = ALPHABET[(value & 31) as usize];
        value >>= 5;
    }
    output.into_iter().map(char::from).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_ulid_encodes_all_128_bits() {
        assert_eq!(encode([0; 16]), "00000000000000000000000000");
        assert_eq!(encode([255; 16]), "7ZZZZZZZZZZZZZZZZZZZZZZZZZ");
        let mut timestamp_only = [0; 16];
        timestamp_only[5] = 1;
        assert_eq!(encode(timestamp_only), "00000000010000000000000000");
    }
}
