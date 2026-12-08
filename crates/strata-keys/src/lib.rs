//! Order-preserving hierarchical tuple key encoding, `keyspace_id` stored-key framing,
//! `0xFE` reserved internal namespace, transaction-group prefixes, and wildcard skip-scan planning.

pub mod codec;
pub mod pattern;
pub mod stored;

pub use codec::{
    KeyElement, KeyError, KeyTuple, MAX_ENCODED_KEY_BYTES, decode_tuple, encode_tuple,
    exclusive_prefix_end, group_prefix_bytes,
};
pub use pattern::{KeyPattern, PatternElem, RangePlan, next_skip_seek_key, plan_pattern};
pub use stored::{
    INTERNAL_KIND_IDEMPOTENCY, INTERNAL_KIND_INDEX_CHECKPOINT, KEYSPACE_ID_BYTES, KeyspaceId,
    MAX_IDEMPOTENCY_KEY_LEN, RESERVED_INTERNAL_TAG, decode_stored_key,
    encode_group_idempotency_key, encode_index_checkpoint_key, encode_stored_key,
    is_keyspace_internal_key, stored_prefix_range, stored_user_keyspace_range,
};
