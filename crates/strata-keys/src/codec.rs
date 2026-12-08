//! Order-preserving binary tuple encoder and decoder.

use std::cmp::Ordering;

use bytes::{BufMut, Bytes, BytesMut};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use uuid::Uuid;

const TAG_NULL: u8 = 0x00;
const TAG_BOOL: u8 = 0x01;
const TAG_INT64: u8 = 0x02;
const TAG_UINT64: u8 = 0x03;
const TAG_FLOAT64: u8 = 0x04;
const TAG_TIMESTAMP: u8 = 0x05;
const TAG_UUID: u8 = 0x06;
const TAG_STRING: u8 = 0x07;
const TAG_BYTES: u8 = 0x08;
const ESCAPE_BYTE: u8 = 0x00;
const ESCAPE_MARKER: u8 = 0xFF;
const TERMINATOR: u8 = 0x00;
const PREFIX_END_SENTINEL: u8 = 0xFF;

/// Maximum encoded key tuple length (1 KiB).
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
    #[error("invalid boolean value 0x{value:02x} at byte offset {offset}")]
    InvalidBool { value: u8, offset: usize },
    #[error("invalid escape sequence 0x00 0x{next:02x} at byte offset {offset}")]
    InvalidEscape { next: u8, offset: usize },
    #[error("invalid UTF-8 in string key element: {0}")]
    InvalidUtf8(String),
    #[error("non-canonical -0.0 float encoding at byte offset {offset}")]
    NonCanonicalFloat { offset: usize },
    #[error("group depth {depth} exceeds tuple length {tuple_len}")]
    InvalidGroupDepth { depth: usize, tuple_len: usize },
}

/// One typed level of a hierarchical key tuple.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum KeyElement {
    Null,
    Bool(bool),
    Int64(i64),
    Uint64(u64),
    Float64(f64),
    /// Microseconds since Unix epoch.
    Timestamp(i64),
    Uuid(Uuid),
    String(String),
    Bytes(Bytes),
}

impl KeyElement {
    /// Convenience constructor for a string element.
    #[must_use]
    pub fn str(s: impl Into<String>) -> Self {
        Self::String(s.into())
    }

    fn tag(&self) -> u8 {
        match self {
            Self::Null => TAG_NULL,
            Self::Bool(_) => TAG_BOOL,
            Self::Int64(_) => TAG_INT64,
            Self::Uint64(_) => TAG_UINT64,
            Self::Float64(_) => TAG_FLOAT64,
            Self::Timestamp(_) => TAG_TIMESTAMP,
            Self::Uuid(_) => TAG_UUID,
            Self::String(_) => TAG_STRING,
            Self::Bytes(_) => TAG_BYTES,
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
        self.tag()
            .cmp(&other.tag())
            .then_with(|| match (self, other) {
                (Self::Null, Self::Null) => Ordering::Equal,
                (Self::Bool(a), Self::Bool(b)) => a.cmp(b),
                (Self::Int64(a), Self::Int64(b)) | (Self::Timestamp(a), Self::Timestamp(b)) => {
                    a.cmp(b)
                }
                (Self::Uint64(a), Self::Uint64(b)) => a.cmp(b),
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
                (Self::Uuid(a), Self::Uuid(b)) => a.as_bytes().cmp(b.as_bytes()),
                (Self::String(a), Self::String(b)) => a.as_bytes().cmp(b.as_bytes()),
                (Self::Bytes(a), Self::Bytes(b)) => a.as_ref().cmp(b.as_ref()),
                _ => unreachable!("tags already matched"),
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

    /// Encodes this tuple into its order-preserving binary form.
    pub fn encode(&self) -> Result<Bytes, KeyError> {
        encode_tuple(&self.0)
    }
}

/// Encodes a slice of [`KeyElement`]s into order-preserving bytes.
pub fn encode_tuple(elements: &[KeyElement]) -> Result<Bytes, KeyError> {
    if elements.len() > MAX_ENCODED_KEY_BYTES {
        return Err(KeyError::TooLarge {
            len: elements.len(),
        });
    }
    let cap = elements.len().saturating_mul(16).min(MAX_ENCODED_KEY_BYTES);
    let mut buf = BytesMut::with_capacity(cap);
    for elem in elements {
        encode_element(&mut buf, elem)?;
    }
    Ok(buf.freeze())
}

/// Computes the exclusive upper bound for every tuple sharing `prefix`.
///
/// Because every valid element tag is in `0x00..=0x08`, appending `0xFF` produces
/// a byte string strictly greater than every descendant of `prefix` and strictly
/// less than every sibling tuple greater than `prefix`.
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

/// Decodes a binary key back into its [`KeyTuple`].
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

fn ensure_within_limit(current: usize, additional: usize) -> Result<(), KeyError> {
    let new_len = current.saturating_add(additional);
    if new_len > MAX_ENCODED_KEY_BYTES {
        return Err(KeyError::TooLarge { len: new_len });
    }
    Ok(())
}

fn encode_element(buf: &mut BytesMut, elem: &KeyElement) -> Result<(), KeyError> {
    match elem {
        KeyElement::Null => {
            ensure_within_limit(buf.len(), 1)?;
            buf.put_u8(TAG_NULL);
        }
        KeyElement::Bool(b) => {
            ensure_within_limit(buf.len(), 2)?;
            buf.put_u8(TAG_BOOL);
            buf.put_u8(u8::from(*b));
        }
        KeyElement::Int64(v) | KeyElement::Timestamp(v) => {
            ensure_within_limit(buf.len(), 9)?;
            buf.put_u8(elem.tag());
            buf.put_u64(v.cast_unsigned() ^ (1_u64 << 63));
        }
        KeyElement::Uint64(v) => {
            ensure_within_limit(buf.len(), 9)?;
            buf.put_u8(TAG_UINT64);
            buf.put_u64(*v);
        }
        KeyElement::Float64(v) => {
            if v.is_nan() {
                return Err(KeyError::NanFloat);
            }
            ensure_within_limit(buf.len(), 9)?;
            let normalized = if *v == 0.0 { 0.0_f64 } else { *v };
            buf.put_u8(TAG_FLOAT64);
            buf.put_u64(encode_ordered_f64(normalized));
        }
        KeyElement::Uuid(u) => {
            ensure_within_limit(buf.len(), 17)?;
            buf.put_u8(TAG_UUID);
            buf.put_slice(u.as_bytes());
        }
        KeyElement::String(s) => encode_tagged_escaped(buf, TAG_STRING, s.as_bytes())?,
        KeyElement::Bytes(b) => encode_tagged_escaped(buf, TAG_BYTES, b)?,
    }
    Ok(())
}

fn encode_tagged_escaped(buf: &mut BytesMut, tag: u8, raw: &[u8]) -> Result<(), KeyError> {
    // Fast O(1) lower-bound reject so oversized inputs are never scanned or allocated.
    ensure_within_limit(buf.len(), raw.len().saturating_add(3))?;
    let encoded_len = raw.iter().fold(3_usize, |acc, &b| {
        acc + if b == ESCAPE_BYTE { 2 } else { 1 }
    });
    ensure_within_limit(buf.len(), encoded_len)?;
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
    buf.put_u8(TERMINATOR);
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
        TAG_BOOL => match read_u8(input, offset)? {
            0 => Ok(KeyElement::Bool(false)),
            1 => Ok(KeyElement::Bool(true)),
            other => Err(KeyError::InvalidBool {
                value: other,
                offset: *offset - 1,
            }),
        },
        TAG_INT64 => {
            let bits = read_u64(input, offset)?;
            Ok(KeyElement::Int64((bits ^ (1_u64 << 63)).cast_signed()))
        }
        TAG_UINT64 => Ok(KeyElement::Uint64(read_u64(input, offset)?)),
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
        TAG_TIMESTAMP => {
            let bits = read_u64(input, offset)?;
            Ok(KeyElement::Timestamp((bits ^ (1_u64 << 63)).cast_signed()))
        }
        TAG_UUID => {
            let bytes = read_exact::<16>(input, offset)?;
            Ok(KeyElement::Uuid(Uuid::from_bytes(bytes)))
        }
        TAG_STRING => {
            let raw = decode_escaped_bytes(input, offset)?;
            let s = String::from_utf8(raw).map_err(|e| KeyError::InvalidUtf8(e.to_string()))?;
            Ok(KeyElement::String(s))
        }
        TAG_BYTES => {
            let raw = decode_escaped_bytes(input, offset)?;
            Ok(KeyElement::Bytes(Bytes::from(raw)))
        }
        other => Err(KeyError::UnknownTag {
            tag: other,
            offset: tag_offset,
        }),
    }
}

fn read_u8(input: &[u8], offset: &mut usize) -> Result<u8, KeyError> {
    let byte = *input
        .get(*offset)
        .ok_or(KeyError::Truncated { offset: *offset })?;
    *offset += 1;
    Ok(byte)
}

fn read_exact<const N: usize>(input: &[u8], offset: &mut usize) -> Result<[u8; N], KeyError> {
    let end = offset
        .checked_add(N)
        .ok_or(KeyError::Truncated { offset: *offset })?;
    let slice = input
        .get(*offset..end)
        .ok_or(KeyError::Truncated { offset: *offset })?;
    let mut out = [0_u8; N];
    out.copy_from_slice(slice);
    *offset = end;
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
            let next = read_u8(input, offset)?;
            match next {
                TERMINATOR => return Ok(out),
                ESCAPE_MARKER => out.push(ESCAPE_BYTE),
                other => {
                    return Err(KeyError::InvalidEscape {
                        next: other,
                        offset: *offset - 1,
                    });
                }
            }
        } else {
            out.push(byte);
        }
    }
}

#[cfg(test)]
#[path = "codec_tests.rs"]
mod tests;
