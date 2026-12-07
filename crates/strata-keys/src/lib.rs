//! Order-preserving hierarchical tuple key encoding and skip-scan range planning.
//!
//! Tuples such as `("electronics", "audio", "acoustix", "pro-5", "sku-4821")` encode to
//! lexicographically comparable byte strings so unsigned byte comparison equals
//! tuple order across every supported element type.

pub mod codec;
pub mod pattern;

pub use codec::{
    KeyElement, KeyError, KeyTuple, decode_tuple, encode_tuple, exclusive_prefix_end,
    group_prefix_bytes,
};
pub use pattern::{KeyPattern, PatternElem, RangePlan, next_skip_seek_key, plan_pattern};
