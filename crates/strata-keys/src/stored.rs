//! Stored keyspace-prefixed key encoding (`be_u32(keyspace_id) || tuple`) and `0xFE`
//! reserved internal metadata key namespace (`specs/formats.md` §2.1, §2.3).

use std::num::NonZeroU32;

use bytes::{BufMut, Bytes, BytesMut};
use serde::{Deserialize, Serialize};

use crate::codec::{
    KeyElement, KeyError, KeyTuple, MAX_ENCODED_KEY_BYTES, decode_tuple, encode_tuple_with_limit,
};

/// Byte width of the big-endian `keyspace_id` prefix on every stored key.
pub const KEYSPACE_ID_BYTES: usize = 4;

/// Reserved tag byte sorting strictly after all user tuple elements (`<= 0x30`) and strictly
/// before the `0xFF` exclusive upper-bound sentinel.
pub const RESERVED_INTERNAL_TAG: u8 = 0xFE;

/// Reserved internal key kind byte for durable group-local idempotency records.
pub const INTERNAL_KIND_IDEMPOTENCY: u8 = 0x01;

/// Reserved internal key kind byte for secondary index maintainer checkpoints.
pub const INTERNAL_KIND_INDEX_CHECKPOINT: u8 = 0x10;

/// Maximum byte length of an idempotency key embedded in a reserved `0xFE 0x01` key.
pub const MAX_IDEMPOTENCY_KEY_LEN: usize = 128;

/// Non-zero cluster-unique keyspace identifier (`u32 >= 1`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct KeyspaceId(NonZeroU32);

impl KeyspaceId {
    /// Creates a validated non-zero [`KeyspaceId`].
    pub const fn new(raw: u32) -> Result<Self, KeyError> {
        match NonZeroU32::new(raw) {
            Some(nz) => Ok(Self(nz)),
            None => Err(KeyError::ZeroKeyspaceId),
        }
    }

    /// Returns the raw `u32` identifier.
    #[must_use]
    pub const fn get(self) -> u32 {
        self.0.get()
    }

    /// Encodes the 4-byte big-endian prefix.
    #[must_use]
    pub const fn to_be_bytes(self) -> [u8; KEYSPACE_ID_BYTES] {
        self.0.get().to_be_bytes()
    }
}

/// Encodes a full stored key (`be_u32(keyspace_id) || tuple_bytes`) bounded by [`MAX_ENCODED_KEY_BYTES`].
pub fn encode_stored_key(
    keyspace_id: KeyspaceId,
    elements: &[KeyElement],
) -> Result<Bytes, KeyError> {
    let tuple = encode_tuple_with_limit(elements, MAX_ENCODED_KEY_BYTES - KEYSPACE_ID_BYTES)?;
    let mut buf = BytesMut::with_capacity(KEYSPACE_ID_BYTES + tuple.len());
    buf.put_slice(&keyspace_id.to_be_bytes());
    buf.put_slice(&tuple);
    Ok(buf.freeze())
}

/// Decodes a stored key (`be_u32(keyspace_id) || tuple_bytes`) back into `(KeyspaceId, KeyTuple)`.
pub fn decode_stored_key(input: &[u8]) -> Result<(KeyspaceId, KeyTuple), KeyError> {
    if input.len() > MAX_ENCODED_KEY_BYTES {
        return Err(KeyError::TooLarge { len: input.len() });
    }
    if input.len() < KEYSPACE_ID_BYTES {
        return Err(KeyError::Truncated {
            offset: input.len(),
        });
    }
    let raw_id = u32::from_be_bytes([input[0], input[1], input[2], input[3]]);
    let ks_id = KeyspaceId::new(raw_id)?;
    let tuple = decode_tuple(&input[KEYSPACE_ID_BYTES..])?;
    Ok((ks_id, tuple))
}

/// Returns the inclusive-start, exclusive-end byte range `[start, end)` covering all user keys
/// inside `keyspace_id` (excluding keyspace-level `0xFE` internal records).
#[must_use]
pub fn stored_user_keyspace_range(keyspace_id: KeyspaceId) -> (Bytes, Bytes) {
    let prefix = keyspace_id.to_be_bytes();
    let start = Bytes::copy_from_slice(&prefix);
    let mut end = BytesMut::with_capacity(KEYSPACE_ID_BYTES + 1);
    end.put_slice(&prefix);
    end.put_u8(RESERVED_INTERNAL_TAG);
    (start, end.freeze())
}

/// Returns the inclusive-start, exclusive-end byte range `[start, end)` covering all keys
/// matching `(keyspace_id, prefix)`.
pub fn stored_prefix_range(
    keyspace_id: KeyspaceId,
    prefix: &[KeyElement],
) -> Result<(Bytes, Bytes), KeyError> {
    let start = encode_stored_key(keyspace_id, prefix)?;
    let mut end = BytesMut::with_capacity(start.len() + 1);
    end.put_slice(&start);
    end.put_u8(0xFF);
    Ok((start, end.freeze()))
}

/// Encodes a durable group-local idempotency record key (`specs/formats.md` §2.3):
/// `be_u32(keyspace_id) || enc(group_prefix) || 0xFE || 0x01 || idempotency_key_bytes`.
///
/// Sorts strictly after all user keys in the transaction group and moves automatically
/// with the group across partition splits.
pub fn encode_group_idempotency_key(
    keyspace_id: KeyspaceId,
    group_prefix: &[KeyElement],
    idempotency_key: &str,
) -> Result<Bytes, KeyError> {
    if idempotency_key.is_empty()
        || idempotency_key.len() > MAX_IDEMPOTENCY_KEY_LEN
        || idempotency_key.chars().any(char::is_control)
    {
        return Err(KeyError::InvalidIdempotencyKey);
    }
    let prefix_bytes =
        encode_tuple_with_limit(group_prefix, MAX_ENCODED_KEY_BYTES - KEYSPACE_ID_BYTES)?;
    let total_len = KEYSPACE_ID_BYTES
        .saturating_add(prefix_bytes.len())
        .saturating_add(2)
        .saturating_add(idempotency_key.len());
    if total_len > MAX_ENCODED_KEY_BYTES {
        return Err(KeyError::TooLarge { len: total_len });
    }
    let mut buf = BytesMut::with_capacity(total_len);
    buf.put_slice(&keyspace_id.to_be_bytes());
    buf.put_slice(&prefix_bytes);
    buf.put_u8(RESERVED_INTERNAL_TAG);
    buf.put_u8(INTERNAL_KIND_IDEMPOTENCY);
    buf.put_slice(idempotency_key.as_bytes());
    Ok(buf.freeze())
}

/// Encodes an index maintainer checkpoint key stored inside the index keyspace itself
/// (`specs/formats.md` §2.3): `be_u32(keyspace_id) || 0xFE || 0x10 || be_u64(source_partition_id)`.
#[must_use]
pub fn encode_index_checkpoint_key(keyspace_id: KeyspaceId, source_partition_id: u64) -> Bytes {
    let mut buf = BytesMut::with_capacity(KEYSPACE_ID_BYTES + 10);
    buf.put_slice(&keyspace_id.to_be_bytes());
    buf.put_u8(RESERVED_INTERNAL_TAG);
    buf.put_u8(INTERNAL_KIND_INDEX_CHECKPOINT);
    buf.put_u64(source_partition_id);
    buf.freeze()
}

/// Returns `true` if `stored_key` belongs to the keyspace-level `0xFE` internal metadata namespace.
#[must_use]
pub fn is_keyspace_internal_key(stored_key: &[u8]) -> bool {
    stored_key.get(KEYSPACE_ID_BYTES) == Some(&RESERVED_INTERNAL_TAG)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stored_key_prefix_orders_keyspaces_and_isolates_internal_namespace() {
        let ks1 = KeyspaceId::new(1).expect("ks1");
        let ks2 = KeyspaceId::new(2).expect("ks2");
        assert_eq!(KeyspaceId::new(0), Err(KeyError::ZeroKeyspaceId));

        let k1 = encode_stored_key(ks1, &[KeyElement::str("electronics"), KeyElement::str("a")])
            .expect("k1");
        let k2 = encode_stored_key(ks2, &[KeyElement::Null]).expect("k2");
        assert!(k1 < k2);
        assert_eq!(
            decode_stored_key(&k1).expect("decode k1"),
            (
                ks1,
                KeyTuple::new([KeyElement::str("electronics"), KeyElement::str("a")])
            )
        );

        let (u_start, u_end) = stored_user_keyspace_range(ks1);
        let ckpt = encode_index_checkpoint_key(ks1, 99);
        assert!(k1 >= u_start && k1 < u_end);
        assert!(ckpt >= u_end && ckpt < k2);
        assert!(is_keyspace_internal_key(&ckpt));
        assert!(!is_keyspace_internal_key(&k1));
    }

    #[test]
    fn group_idempotency_key_stays_colocated_within_group_prefix_range() {
        let ks1 = KeyspaceId::new(1).expect("ks1");
        let group = [KeyElement::str("us-west"), KeyElement::str("cust-1")];
        let (g_start, g_end) = stored_prefix_range(ks1, &group).expect("group range");

        let user_key = encode_stored_key(
            ks1,
            &[
                KeyElement::str("us-west"),
                KeyElement::str("cust-1"),
                KeyElement::Uuid(uuid::Uuid::max()),
            ],
        )
        .expect("user key");
        let idem_key =
            encode_group_idempotency_key(ks1, &group, "01924f80-7c21-7000-8000-000000000001")
                .expect("idem key");
        let next_group = encode_stored_key(
            ks1,
            &[KeyElement::str("us-west"), KeyElement::str("cust-1\0")],
        )
        .expect("next group");

        assert!(user_key >= g_start && user_key < idem_key);
        assert!(idem_key < g_end);
        assert!(next_group >= g_end);
    }

    #[test]
    fn keyspace_id_deserialize_rejects_zero() {
        assert!(serde_json::from_str::<KeyspaceId>("0").is_err());
        let decoded: KeyspaceId = serde_json::from_str("42").expect("valid non-zero keyspace_id");
        assert_eq!(decoded, KeyspaceId::new(42).expect("ks 42"));
        assert_eq!(serde_json::to_string(&decoded).expect("serialize"), "42");
    }
}
