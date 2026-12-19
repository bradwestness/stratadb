//! Canonical JSON form for a bounded full stored key.

use bytes::Bytes;
use serde::{Deserialize, Deserializer, Serializer, de::Error as _};
use strata_keys::MAX_ENCODED_KEY_BYTES;

const HEX: &[u8; 16] = b"0123456789abcdef";

pub(super) fn valid(key: &[u8]) -> bool {
    valid_len(key.len())
}

pub(super) fn serialize<S: Serializer>(key: &Bytes, serializer: S) -> Result<S::Ok, S::Error> {
    let mut out = String::with_capacity(key.len() * 2);
    for &byte in key {
        out.push(char::from(HEX[usize::from(byte >> 4)]));
        out.push(char::from(HEX[usize::from(byte & 15)]));
    }
    serializer.serialize_str(&out)
}

pub(super) fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Bytes, D::Error> {
    let key = String::deserialize(deserializer)?;
    if !key.len().is_multiple_of(2) || !valid_len(key.len() / 2) {
        return Err(D::Error::custom("invalid SST key length"));
    }
    key.as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| {
            nibble(pair[0])
                .zip(nibble(pair[1]))
                .map(|(high, low)| (high << 4) | low)
                .ok_or_else(|| D::Error::custom("SST key must be lowercase hexadecimal"))
        })
        .collect::<Result<Vec<_>, _>>()
        .map(Bytes::from)
}

fn valid_len(len: usize) -> bool {
    (1..=MAX_ENCODED_KEY_BYTES).contains(&len)
}

fn nibble(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        _ => None,
    }
}
