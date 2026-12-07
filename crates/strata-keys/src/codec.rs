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
    #[error("group depth {depth} exceeds tuple length {tuple_len}")]
    InvalidGroupDepth { depth: usize, tuple_len: usize },
}

/// One typed level of a hierarchical key tuple.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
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
                    let norm = |v: f64| if v == 0.0 { 0.0_f64 } else { v };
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
    let mut buf = BytesMut::with_capacity(elements.len() * 16);
    for elem in elements {
        encode_element(&mut buf, elem)?;
    }
    if buf.len() > MAX_ENCODED_KEY_BYTES {
        return Err(KeyError::TooLarge { len: buf.len() });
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
    let mut offset = 0;
    let mut elements = Vec::new();
    while offset < input.len() {
        let elem = decode_element(input, &mut offset)?;
        elements.push(elem);
    }
    Ok(KeyTuple(elements))
}

fn encode_element(buf: &mut BytesMut, elem: &KeyElement) -> Result<(), KeyError> {
    buf.put_u8(elem.tag());
    match elem {
        KeyElement::Null => {}
        KeyElement::Bool(b) => buf.put_u8(u8::from(*b)),
        KeyElement::Int64(v) | KeyElement::Timestamp(v) => {
            buf.put_u64(v.cast_unsigned() ^ (1_u64 << 63));
        }
        KeyElement::Uint64(v) => buf.put_u64(*v),
        KeyElement::Float64(v) => {
            if v.is_nan() {
                return Err(KeyError::NanFloat);
            }
            let normalized = if *v == 0.0 { 0.0_f64 } else { *v };
            buf.put_u64(encode_ordered_f64(normalized));
        }
        KeyElement::Uuid(u) => buf.put_slice(u.as_bytes()),
        KeyElement::String(s) => encode_escaped_bytes(buf, s.as_bytes()),
        KeyElement::Bytes(b) => encode_escaped_bytes(buf, b),
    }
    Ok(())
}

fn encode_escaped_bytes(buf: &mut BytesMut, raw: &[u8]) {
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
        TAG_FLOAT64 => Ok(KeyElement::Float64(decode_ordered_f64(read_u64(
            input, offset,
        )?))),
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
    let end = *offset + N;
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
mod tests {
    use super::*;

    #[test]
    fn roundtrip_device_fleet_tuple() {
        let device_id = Uuid::from_u128(0x0192_4f80_7c21_7000_8000_0000_0000_9042);
        let tuple = KeyTuple::new([
            KeyElement::str("us-west"),
            KeyElement::str("dc-01"),
            KeyElement::str("rack-04"),
            KeyElement::str("sensor"),
            KeyElement::Uuid(device_id),
        ]);
        let encoded = tuple.encode().expect("encode tuple");
        let decoded = decode_tuple(&encoded).expect("decode tuple");
        assert_eq!(decoded, tuple);
    }

    #[test]
    fn byte_order_matches_tuple_order_across_types() {
        let samples = [
            KeyTuple::new([KeyElement::Null]),
            KeyTuple::new([KeyElement::Bool(false)]),
            KeyTuple::new([KeyElement::Bool(true)]),
            KeyTuple::new([KeyElement::Int64(i64::MIN)]),
            KeyTuple::new([KeyElement::Int64(-100)]),
            KeyTuple::new([KeyElement::Int64(-1)]),
            KeyTuple::new([KeyElement::Int64(0)]),
            KeyTuple::new([KeyElement::Int64(1)]),
            KeyTuple::new([KeyElement::Int64(i64::MAX)]),
            KeyTuple::new([KeyElement::Uint64(0)]),
            KeyTuple::new([KeyElement::Uint64(u64::MAX)]),
            KeyTuple::new([KeyElement::Float64(f64::NEG_INFINITY)]),
            KeyTuple::new([KeyElement::Float64(-12.5)]),
            KeyTuple::new([KeyElement::Float64(-0.0)]),
            KeyTuple::new([KeyElement::Float64(0.001)]),
            KeyTuple::new([KeyElement::Float64(f64::INFINITY)]),
            KeyTuple::new([KeyElement::Timestamp(-1_000_000)]),
            KeyTuple::new([KeyElement::Timestamp(1_700_000_000_000_000)]),
            KeyTuple::new([KeyElement::Uuid(Uuid::nil())]),
            KeyTuple::new([KeyElement::Uuid(Uuid::max())]),
            KeyTuple::new([KeyElement::str("")]),
            KeyTuple::new([KeyElement::str("eu-central")]),
            KeyTuple::new([KeyElement::str("us-west")]),
            KeyTuple::new([KeyElement::str("us-west\0dc-01")]),
            KeyTuple::new([KeyElement::str("us-west-2")]),
            KeyTuple::new([KeyElement::Bytes(Bytes::from_static(&[0x00]))]),
            KeyTuple::new([KeyElement::Bytes(Bytes::from_static(&[0x00, 0x00]))]),
            KeyTuple::new([KeyElement::Bytes(Bytes::from_static(&[0x00, 0xFF]))]),
        ];

        for pair in samples.windows(2) {
            let a_bytes = pair[0].encode().expect("encode a");
            let b_bytes = pair[1].encode().expect("encode b");
            assert!(
                a_bytes < b_bytes,
                "expected {:?} < {:?} in encoded form",
                pair[0],
                pair[1]
            );
            assert!(pair[0] < pair[1]);
        }
    }

    #[test]
    fn prefix_end_bounds_descendants_without_capturing_siblings() {
        let prefix = [KeyElement::str("us-west"), KeyElement::str("dc-01")];
        let start = encode_tuple(&prefix).expect("encode prefix");
        let end = exclusive_prefix_end(&prefix).expect("prefix end");

        let child = KeyTuple::new([
            KeyElement::str("us-west"),
            KeyElement::str("dc-01"),
            KeyElement::str("rack-99"),
        ])
        .encode()
        .expect("encode child");

        let nul_sibling = KeyTuple::new([
            KeyElement::str("us-west"),
            KeyElement::str("dc-01\0"),
            KeyElement::str("rack-01"),
        ])
        .encode()
        .expect("encode nul sibling");

        let next_sibling = KeyTuple::new([
            KeyElement::str("us-west"),
            KeyElement::str("dc-02"),
            KeyElement::str("rack-01"),
        ])
        .encode()
        .expect("encode next sibling");

        assert!(child >= start && child < end);
        assert!(nul_sibling >= end);
        assert!(next_sibling >= end);
    }

    #[test]
    fn rejects_nan_and_oversized_keys() {
        assert_eq!(
            encode_tuple(&[KeyElement::Float64(f64::NAN)]),
            Err(KeyError::NanFloat)
        );
        let huge = KeyElement::String("a".repeat(MAX_ENCODED_KEY_BYTES + 1));
        assert!(matches!(
            encode_tuple(&[huge]),
            Err(KeyError::TooLarge { .. })
        ));
    }
}
