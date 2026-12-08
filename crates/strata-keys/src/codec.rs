//! Order-preserving binary tuple encoder and decoder using canonical `FoundationDB`
//! type tags (`specs/formats.md` §2.2).

use std::cmp::Ordering;

use bytes::{BufMut, Bytes, BytesMut};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use uuid::Uuid;

pub(crate) const TAG_NULL: u8 = 0x00;
pub(crate) const TAG_BYTES: u8 = 0x01;
pub(crate) const TAG_STRING: u8 = 0x02;
pub(crate) const TAG_INT_NEG_MIN: u8 = 0x0C;
pub(crate) const TAG_INT_NEG_MAX: u8 = 0x13;
pub(crate) const TAG_INT_ZERO: u8 = 0x14;
pub(crate) const TAG_INT_POS_MIN: u8 = 0x15;
pub(crate) const TAG_INT_POS_MAX: u8 = 0x1C;
pub(crate) const TAG_UINT64: u8 = 0x1D;
pub(crate) const TAG_FLOAT64: u8 = 0x21;
pub(crate) const TAG_FALSE: u8 = 0x26;
pub(crate) const TAG_TRUE: u8 = 0x27;
pub(crate) const TAG_UUID: u8 = 0x30;

const ESCAPE_BYTE: u8 = 0x00;
const ESCAPE_MARKER: u8 = 0xFF;
const PREFIX_END_SENTINEL: u8 = 0xFF;

/// Maximum encoded key length (1 KiB, including 4-byte `keyspace_id` prefix for stored keys).
pub const MAX_ENCODED_KEY_BYTES: usize = 1024;

/// Errors raised while encoding or decoding hierarchical key tuples.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum KeyError {
    #[error("NaN is not allowed in key tuples")]
    NanFloat,
    #[error("encoded key length {len} exceeds maximum of {MAX_ENCODED_KEY_BYTES} bytes")]
    TooLarge { len: usize },
    #[error("unexpected end of encoded key at byte offset {offset}")]
    Truncated { offset: usize },
    #[error("unknown type tag 0x{tag:02x} at byte offset {offset}")]
    UnknownTag { tag: u8, offset: usize },
    #[error("invalid UTF-8 in string key element: {0}")]
    InvalidUtf8(String),
    #[error("non-canonical -0.0 float encoding at byte offset {offset}")]
    NonCanonicalFloat { offset: usize },
    #[error("non-canonical or out-of-range integer encoding at byte offset {offset}")]
    NonCanonicalInt { offset: usize },
    #[error("group depth {depth} exceeds tuple length {tuple_len}")]
    InvalidGroupDepth { depth: usize, tuple_len: usize },
    #[error("keyspace_id must be >= 1")]
    ZeroKeyspaceId,
    #[error("idempotency key must be 1..=128 non-control UTF-8 bytes")]
    InvalidIdempotencyKey,
}

/// One typed level of a hierarchical key tuple.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum KeyElement {
    Null,
    Bytes(Bytes),
    String(String),
    Int64(i64),
    /// UTC microseconds since Unix epoch (encodes identically to [`Self::Int64`]).
    Timestamp(i64),
    /// Unsigned 64-bit integer (`0..=i64::MAX` encodes identically to [`Self::Int64`];
    /// values `> i64::MAX` use tag `0x1D` + 8-byte big-endian per `specs/formats.md` §2.2).
    Uint64(u64),
    Float64(f64),
    Bool(bool),
    Uuid(Uuid),
}

impl KeyElement {
    /// Convenience constructor for a string element.
    #[must_use]
    pub fn str(s: impl Into<String>) -> Self {
        Self::String(s.into())
    }

    const fn ord_rank(&self) -> u8 {
        match self {
            Self::Null => 0,
            Self::Bytes(_) => 1,
            Self::String(_) => 2,
            Self::Int64(_) | Self::Timestamp(_) | Self::Uint64(_) => 3,
            Self::Float64(_) => 4,
            Self::Bool(_) => 5,
            Self::Uuid(_) => 6,
        }
    }

    const fn int_i128(&self) -> Option<i128> {
        match self {
            Self::Int64(v) | Self::Timestamp(v) => Some(*v as i128),
            Self::Uint64(v) => Some(*v as i128),
            _ => None,
        }
    }
}

impl PartialEq for KeyElement {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for KeyElement {}

impl PartialOrd for KeyElement {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for KeyElement {
    fn cmp(&self, other: &Self) -> Ordering {
        self.ord_rank()
            .cmp(&other.ord_rank())
            .then_with(|| match (self, other) {
                (Self::Null, Self::Null) => Ordering::Equal,
                (Self::Bytes(a), Self::Bytes(b)) => a.as_ref().cmp(b.as_ref()),
                (Self::String(a), Self::String(b)) => a.as_bytes().cmp(b.as_bytes()),
                (
                    Self::Int64(_) | Self::Timestamp(_) | Self::Uint64(_),
                    Self::Int64(_) | Self::Timestamp(_) | Self::Uint64(_),
                ) => self.int_i128().cmp(&other.int_i128()),
                (Self::Float64(a), Self::Float64(b)) => {
                    let norm = |v: f64| {
                        if v.is_nan() {
                            f64::NAN
                        } else if v == 0.0 {
                            0.0_f64
                        } else {
                            v
                        }
                    };
                    norm(*a).total_cmp(&norm(*b))
                }
                (Self::Bool(a), Self::Bool(b)) => a.cmp(b),
                (Self::Uuid(a), Self::Uuid(b)) => a.as_bytes().cmp(b.as_bytes()),
                _ => unreachable!("ranks already matched"),
            })
    }
}

/// Ordered hierarchical key tuple.
#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct KeyTuple(pub Vec<KeyElement>);

impl KeyTuple {
    /// Creates a tuple from an iterator of elements.
    #[must_use]
    pub fn new(elements: impl IntoIterator<Item = KeyElement>) -> Self {
        Self(elements.into_iter().collect())
    }

    /// Returns the number of levels in the tuple.
    #[must_use]
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Returns `true` if the tuple has no elements.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Encodes this tuple into its order-preserving binary form (without `keyspace_id`).
    pub fn encode(&self) -> Result<Bytes, KeyError> {
        encode_tuple(&self.0)
    }
}

/// Encodes a slice of [`KeyElement`]s into order-preserving bytes (without `keyspace_id`).
pub fn encode_tuple(elements: &[KeyElement]) -> Result<Bytes, KeyError> {
    encode_tuple_with_limit(elements, MAX_ENCODED_KEY_BYTES)
}

pub(crate) fn encode_tuple_with_limit(
    elements: &[KeyElement],
    limit: usize,
) -> Result<Bytes, KeyError> {
    if elements.len() > limit {
        return Err(KeyError::TooLarge {
            len: elements.len(),
        });
    }
    let cap = elements.len().saturating_mul(16).min(limit);
    let mut buf = BytesMut::with_capacity(cap);
    for elem in elements {
        encode_element(&mut buf, elem, limit)?;
    }
    Ok(buf.freeze())
}

/// Computes the exclusive upper bound for every tuple sharing `prefix`.
///
/// Because every valid user element tag is `<= 0x30` (and reserved internal keys use `0xFE`),
/// appending `0xFF` produces a byte string strictly greater than every descendant of `prefix`
/// and strictly less than every sibling tuple greater than `prefix` (including strings with a
/// trailing NUL escaped as `0x00 0xFF 0x00`).
pub fn exclusive_prefix_end(prefix: &[KeyElement]) -> Result<Bytes, KeyError> {
    let encoded = encode_tuple(prefix)?;
    let mut buf = BytesMut::with_capacity(encoded.len() + 1);
    buf.put_slice(&encoded);
    buf.put_u8(PREFIX_END_SENTINEL);
    Ok(buf.freeze())
}

/// Encodes the transaction-group prefix (`tuple[..group_depth]`).
pub fn group_prefix_bytes(elements: &[KeyElement], group_depth: usize) -> Result<Bytes, KeyError> {
    if group_depth > elements.len() {
        return Err(KeyError::InvalidGroupDepth {
            depth: group_depth,
            tuple_len: elements.len(),
        });
    }
    encode_tuple(&elements[..group_depth])
}

/// Decodes a binary tuple key (without `keyspace_id`) back into its [`KeyTuple`].
pub fn decode_tuple(input: &[u8]) -> Result<KeyTuple, KeyError> {
    if input.len() > MAX_ENCODED_KEY_BYTES {
        return Err(KeyError::TooLarge { len: input.len() });
    }
    let mut offset = 0;
    let mut elements = Vec::new();
    while offset < input.len() {
        let elem = decode_element(input, &mut offset)?;
        elements.push(elem);
    }
    Ok(KeyTuple(elements))
}

fn ensure_within_limit(current: usize, additional: usize, limit: usize) -> Result<(), KeyError> {
    let new_len = current.saturating_add(additional);
    if new_len > limit {
        return Err(KeyError::TooLarge { len: new_len });
    }
    Ok(())
}

fn encode_element(buf: &mut BytesMut, elem: &KeyElement, limit: usize) -> Result<(), KeyError> {
    match elem {
        KeyElement::Null => {
            ensure_within_limit(buf.len(), 1, limit)?;
            buf.put_u8(TAG_NULL);
        }
        KeyElement::Bytes(b) => encode_tagged_escaped(buf, TAG_BYTES, b, limit)?,
        KeyElement::String(s) => encode_tagged_escaped(buf, TAG_STRING, s.as_bytes(), limit)?,
        KeyElement::Int64(v) | KeyElement::Timestamp(v) => encode_fdb_i64(buf, *v, limit)?,
        KeyElement::Uint64(v) => {
            if let Ok(signed) = i64::try_from(*v) {
                encode_fdb_i64(buf, signed, limit)?;
            } else {
                ensure_within_limit(buf.len(), 9, limit)?;
                buf.put_u8(TAG_UINT64);
                buf.put_u64(*v);
            }
        }
        KeyElement::Float64(v) => {
            if v.is_nan() {
                return Err(KeyError::NanFloat);
            }
            ensure_within_limit(buf.len(), 9, limit)?;
            let normalized = if *v == 0.0 { 0.0_f64 } else { *v };
            buf.put_u8(TAG_FLOAT64);
            buf.put_u64(encode_ordered_f64(normalized));
        }
        KeyElement::Bool(b) => {
            ensure_within_limit(buf.len(), 1, limit)?;
            buf.put_u8(if *b { TAG_TRUE } else { TAG_FALSE });
        }
        KeyElement::Uuid(u) => {
            ensure_within_limit(buf.len(), 17, limit)?;
            buf.put_u8(TAG_UUID);
            buf.put_slice(u.as_bytes());
        }
    }
    Ok(())
}

fn encode_fdb_i64(buf: &mut BytesMut, v: i64, limit: usize) -> Result<(), KeyError> {
    if v == 0 {
        ensure_within_limit(buf.len(), 1, limit)?;
        buf.put_u8(TAG_INT_ZERO);
        return Ok(());
    }
    let mag = v.unsigned_abs();
    let byte_len_u8 = u8::try_from((64 - mag.leading_zeros()).div_ceil(8)).unwrap_or(8);
    let byte_len = usize::from(byte_len_u8);
    ensure_within_limit(buf.len(), 1 + byte_len, limit)?;
    let payload_bits = if v > 0 { mag } else { !mag };
    let be = payload_bits.to_be_bytes();
    let tag = if v > 0 {
        TAG_INT_ZERO + byte_len_u8
    } else {
        TAG_INT_ZERO - byte_len_u8
    };
    buf.put_u8(tag);
    buf.put_slice(&be[8 - byte_len..]);
    Ok(())
}

fn encode_tagged_escaped(
    buf: &mut BytesMut,
    tag: u8,
    raw: &[u8],
    limit: usize,
) -> Result<(), KeyError> {
    // Fast O(1) lower-bound reject: tag(1) + raw.len() + terminator(1).
    ensure_within_limit(buf.len(), raw.len().saturating_add(2), limit)?;
    let encoded_len = raw.iter().fold(2_usize, |acc, &b| {
        acc + if b == ESCAPE_BYTE { 2 } else { 1 }
    });
    ensure_within_limit(buf.len(), encoded_len, limit)?;
    buf.put_u8(tag);
    for &byte in raw {
        if byte == ESCAPE_BYTE {
            buf.put_u8(ESCAPE_BYTE);
            buf.put_u8(ESCAPE_MARKER);
        } else {
            buf.put_u8(byte);
        }
    }
    buf.put_u8(ESCAPE_BYTE);
    Ok(())
}

fn encode_ordered_f64(v: f64) -> u64 {
    let bits = v.to_bits();
    if bits & (1_u64 << 63) != 0 {
        !bits
    } else {
        bits ^ (1_u64 << 63)
    }
}

fn decode_ordered_f64(bits: u64) -> f64 {
    let raw = if bits & (1_u64 << 63) != 0 {
        bits ^ (1_u64 << 63)
    } else {
        !bits
    };
    f64::from_bits(raw)
}

fn decode_element(input: &[u8], offset: &mut usize) -> Result<KeyElement, KeyError> {
    let tag_offset = *offset;
    let tag = read_u8(input, offset)?;
    match tag {
        TAG_NULL => Ok(KeyElement::Null),
        TAG_BYTES => {
            let raw = decode_escaped_bytes(input, offset)?;
            Ok(KeyElement::Bytes(Bytes::from(raw)))
        }
        TAG_STRING => {
            let raw = decode_escaped_bytes(input, offset)?;
            let s = String::from_utf8(raw).map_err(|e| KeyError::InvalidUtf8(e.to_string()))?;
            Ok(KeyElement::String(s))
        }
        TAG_INT_ZERO => Ok(KeyElement::Int64(0)),
        TAG_INT_POS_MIN..=TAG_INT_POS_MAX => {
            decode_fdb_pos_i64(input, offset, usize::from(tag - TAG_INT_ZERO), tag_offset)
        }
        TAG_INT_NEG_MIN..=TAG_INT_NEG_MAX => {
            decode_fdb_neg_i64(input, offset, usize::from(TAG_INT_ZERO - tag), tag_offset)
        }
        TAG_UINT64 => {
            let val = read_u64(input, offset)?;
            if i64::try_from(val).is_ok() {
                return Err(KeyError::NonCanonicalInt { offset: tag_offset });
            }
            Ok(KeyElement::Uint64(val))
        }
        TAG_FLOAT64 => {
            let value_offset = *offset;
            let val = decode_ordered_f64(read_u64(input, offset)?);
            if val.is_nan() {
                return Err(KeyError::NanFloat);
            }
            if val.to_bits() == (-0.0_f64).to_bits() {
                return Err(KeyError::NonCanonicalFloat {
                    offset: value_offset,
                });
            }
            Ok(KeyElement::Float64(val))
        }
        TAG_FALSE => Ok(KeyElement::Bool(false)),
        TAG_TRUE => Ok(KeyElement::Bool(true)),
        TAG_UUID => {
            let bytes = read_exact::<16>(input, offset)?;
            Ok(KeyElement::Uuid(Uuid::from_bytes(bytes)))
        }
        other => Err(KeyError::UnknownTag {
            tag: other,
            offset: tag_offset,
        }),
    }
}

fn decode_fdb_pos_i64(
    input: &[u8],
    offset: &mut usize,
    n: usize,
    tag_offset: usize,
) -> Result<KeyElement, KeyError> {
    let slice = read_slice(input, offset, n)?;
    if slice[0] == 0x00 {
        return Err(KeyError::NonCanonicalInt { offset: tag_offset });
    }
    let mut be = [0_u8; 8];
    be[8 - n..].copy_from_slice(slice);
    let val = u64::from_be_bytes(be);
    let signed =
        i64::try_from(val).map_err(|_| KeyError::NonCanonicalInt { offset: tag_offset })?;
    Ok(KeyElement::Int64(signed))
}

fn decode_fdb_neg_i64(
    input: &[u8],
    offset: &mut usize,
    n: usize,
    tag_offset: usize,
) -> Result<KeyElement, KeyError> {
    let slice = read_slice(input, offset, n)?;
    if slice[0] == 0xFF {
        return Err(KeyError::NonCanonicalInt { offset: tag_offset });
    }
    let mut be = [0xFF_u8; 8];
    be[8 - n..].copy_from_slice(slice);
    let mag = !u64::from_be_bytes(be);
    if mag == (1_u64 << 63) {
        return Ok(KeyElement::Int64(i64::MIN));
    }
    let signed = i64::try_from(mag)
        .ok()
        .and_then(i64::checked_neg)
        .ok_or(KeyError::NonCanonicalInt { offset: tag_offset })?;
    Ok(KeyElement::Int64(signed))
}

fn read_u8(input: &[u8], offset: &mut usize) -> Result<u8, KeyError> {
    let byte = *input
        .get(*offset)
        .ok_or(KeyError::Truncated { offset: *offset })?;
    *offset += 1;
    Ok(byte)
}

fn read_slice<'a>(input: &'a [u8], offset: &mut usize, n: usize) -> Result<&'a [u8], KeyError> {
    let end = offset
        .checked_add(n)
        .ok_or(KeyError::Truncated { offset: *offset })?;
    let slice = input
        .get(*offset..end)
        .ok_or(KeyError::Truncated { offset: *offset })?;
    *offset = end;
    Ok(slice)
}

fn read_exact<const N: usize>(input: &[u8], offset: &mut usize) -> Result<[u8; N], KeyError> {
    let slice = read_slice(input, offset, N)?;
    let mut out = [0_u8; N];
    out.copy_from_slice(slice);
    Ok(out)
}

fn read_u64(input: &[u8], offset: &mut usize) -> Result<u64, KeyError> {
    Ok(u64::from_be_bytes(read_exact::<8>(input, offset)?))
}

fn decode_escaped_bytes(input: &[u8], offset: &mut usize) -> Result<Vec<u8>, KeyError> {
    let mut out = Vec::new();
    loop {
        let byte = read_u8(input, offset)?;
        if byte == ESCAPE_BYTE {
            if input.get(*offset) == Some(&ESCAPE_MARKER) {
                *offset += 1;
                out.push(ESCAPE_BYTE);
            } else {
                return Ok(out);
            }
        } else {
            out.push(byte);
        }
    }
}

#[cfg(test)]
#[path = "codec_tests.rs"]
mod tests;
