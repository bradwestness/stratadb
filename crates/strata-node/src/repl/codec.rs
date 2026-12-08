//! Bounded JSON serialization and compact base64 framing for replication wire payloads.

use std::io;

use bytes::Bytes;
use serde::{Deserialize, Deserializer, Serialize, Serializer, de};
use strata_substrate::{Epoch, LogEntry, LogPosition};

use super::error::ReplError;

/// Writer that aborts serialization the instant `limit` bytes would be exceeded,
/// preventing unbounded heap allocation before size checks.
pub(crate) struct BoundedWriter {
    buf: Vec<u8>,
    limit: usize,
}

impl BoundedWriter {
    pub(crate) fn new(limit: usize) -> Self {
        Self {
            buf: Vec::new(),
            limit,
        }
    }

    pub(crate) fn into_bytes(self) -> Bytes {
        Bytes::from(self.buf)
    }
}

impl io::Write for BoundedWriter {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        if data.len() > self.limit.saturating_sub(self.buf.len()) {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                format!("serialized payload exceeds {} bytes", self.limit),
            ));
        }
        self.buf.extend_from_slice(data);
        Ok(data.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Serializes `value` as JSON without ever allocating beyond `limit` bytes.
pub(crate) fn serialize_json_bounded<T: Serialize>(
    value: &T,
    limit: usize,
    context: &str,
) -> Result<Bytes, ReplError> {
    let mut writer = BoundedWriter::new(limit);
    serde_json::to_writer(&mut writer, value).map_err(|e| {
        if e.is_io() {
            ReplError::Codec(format!("{context} exceeds {limit} bytes"))
        } else {
            ReplError::Codec(format!("{context}: {e}"))
        }
    })?;
    Ok(writer.into_bytes())
}

const B64_ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

/// Returns the exact RFC 4648 base64 length for `raw_len` bytes.
#[must_use]
pub(crate) const fn base64_encoded_len(raw_len: usize) -> usize {
    raw_len.div_ceil(3).saturating_mul(4)
}

pub(crate) fn encode_base64(input: &[u8]) -> String {
    let mut out = String::with_capacity(base64_encoded_len(input.len()));
    let (chunks, remainder) = input.as_chunks::<3>();
    for chunk in chunks {
        let n = (u32::from(chunk[0]) << 16) | (u32::from(chunk[1]) << 8) | u32::from(chunk[2]);
        out.push(B64_ALPHABET[((n >> 18) & 0x3F) as usize] as char);
        out.push(B64_ALPHABET[((n >> 12) & 0x3F) as usize] as char);
        out.push(B64_ALPHABET[((n >> 6) & 0x3F) as usize] as char);
        out.push(B64_ALPHABET[(n & 0x3F) as usize] as char);
    }
    match remainder {
        [] => {}
        [a] => {
            let n = u32::from(*a) << 16;
            out.push(B64_ALPHABET[((n >> 18) & 0x3F) as usize] as char);
            out.push(B64_ALPHABET[((n >> 12) & 0x3F) as usize] as char);
            out.push('=');
            out.push('=');
        }
        [a, b] => {
            let n = (u32::from(*a) << 16) | (u32::from(*b) << 8);
            out.push(B64_ALPHABET[((n >> 18) & 0x3F) as usize] as char);
            out.push(B64_ALPHABET[((n >> 12) & 0x3F) as usize] as char);
            out.push(B64_ALPHABET[((n >> 6) & 0x3F) as usize] as char);
            out.push('=');
        }
        _ => unreachable!("as_chunks::<3>() remainder is at most 2 bytes"),
    }
    out
}

const fn decode_b64_char(byte: u8) -> Option<u8> {
    match byte {
        b'A'..=b'Z' => Some(byte - b'A'),
        b'a'..=b'z' => Some(byte - b'a' + 26),
        b'0'..=b'9' => Some(byte - b'0' + 52),
        b'+' => Some(62),
        b'/' => Some(63),
        _ => None,
    }
}

pub(crate) fn decode_base64(input: &str) -> Result<Vec<u8>, &'static str> {
    let bytes = input.as_bytes();
    if !bytes.len().is_multiple_of(4) {
        return Err("base64 length must be a multiple of 4");
    }
    let mut out = Vec::with_capacity((bytes.len() / 4) * 3);
    let (quads, _) = bytes.as_chunks::<4>();
    let total_quads = quads.len();
    for (idx, quad) in quads.iter().enumerate() {
        let is_last = idx + 1 == total_quads;
        let a = decode_b64_char(quad[0]).ok_or("invalid base64 character")?;
        let b = decode_b64_char(quad[1]).ok_or("invalid base64 character")?;
        match (quad[2], quad[3]) {
            (b'=', b'=') => {
                if !is_last || (b & 0x0F) != 0 {
                    return Err("invalid base64 padding");
                }
                out.push((a << 2) | (b >> 4));
            }
            (c_byte, b'=') => {
                let c = decode_b64_char(c_byte).ok_or("invalid base64 character")?;
                if !is_last || (c & 0x03) != 0 {
                    return Err("invalid base64 padding");
                }
                out.push((a << 2) | (b >> 4));
                out.push((b << 4) | (c >> 2));
            }
            (c_byte, d_byte) => {
                let c = decode_b64_char(c_byte).ok_or("invalid base64 character")?;
                let d = decode_b64_char(d_byte).ok_or("invalid base64 character")?;
                out.push((a << 2) | (b >> 4));
                out.push((b << 4) | (c >> 2));
                out.push((c << 6) | d);
            }
        }
    }
    Ok(out)
}

pub(crate) mod base64_bytes {
    use super::{Bytes, Deserialize, Deserializer, Serializer, de, decode_base64, encode_base64};

    pub(crate) fn serialize<S: Serializer>(
        bytes: &Bytes,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&encode_base64(bytes))
    }

    pub(crate) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Bytes, D::Error> {
        let raw = String::deserialize(deserializer)?;
        decode_base64(&raw)
            .map(Bytes::from)
            .map_err(de::Error::custom)
    }
}

#[derive(Serialize)]
struct WireLogEntryRef<'a> {
    position: LogPosition,
    epoch: Epoch,
    #[serde(with = "base64_slice")]
    payload: &'a [u8],
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WireLogEntryOwned {
    position: LogPosition,
    epoch: Epoch,
    #[serde(with = "base64_bytes")]
    payload: Bytes,
}

mod base64_slice {
    use super::{Serializer, encode_base64};

    pub(super) fn serialize<S: Serializer>(bytes: &[u8], serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&encode_base64(bytes))
    }
}

pub(crate) mod wire_entries {
    use std::fmt;

    use serde::de::{self, SeqAccess, Visitor};
    use serde::ser::SerializeSeq;

    use super::super::rpc::{MAX_ENTRIES_PER_RPC, MAX_LOG_RECORD_BYTES};
    use super::{Deserializer, LogEntry, Serializer, WireLogEntryOwned, WireLogEntryRef};

    pub(crate) fn serialize<S: Serializer>(
        entries: &[LogEntry],
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        let mut seq = serializer.serialize_seq(Some(entries.len()))?;
        for entry in entries {
            seq.serialize_element(&WireLogEntryRef {
                position: entry.position,
                epoch: entry.epoch,
                payload: &entry.payload,
            })?;
        }
        seq.end()
    }

    struct BoundedEntriesVisitor;

    impl<'de> Visitor<'de> for BoundedEntriesVisitor {
        type Value = Vec<LogEntry>;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("a bounded sequence of wire log entries")
        }

        fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
        where
            A: SeqAccess<'de>,
        {
            let cap = seq.size_hint().unwrap_or(0).min(MAX_ENTRIES_PER_RPC);
            let mut entries = Vec::with_capacity(cap);
            while let Some(item) = seq.next_element::<WireLogEntryOwned>()? {
                if entries.len() >= MAX_ENTRIES_PER_RPC {
                    return Err(de::Error::custom(format!(
                        "wire entry count exceeds max {MAX_ENTRIES_PER_RPC}"
                    )));
                }
                if item.payload.len() > MAX_LOG_RECORD_BYTES {
                    return Err(de::Error::custom(format!(
                        "wire entry at pos {} payload ({} bytes) exceeds max {MAX_LOG_RECORD_BYTES}",
                        item.position.0,
                        item.payload.len()
                    )));
                }
                entries.push(LogEntry {
                    position: item.position,
                    epoch: item.epoch,
                    payload: item.payload,
                });
            }
            Ok(entries)
        }
    }

    pub(crate) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Vec<LogEntry>, D::Error> {
        deserializer.deserialize_seq(BoundedEntriesVisitor)
    }
}
