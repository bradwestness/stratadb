//! Compact, self-contained binary log record codec for durable document mutations (`I6`, `I14`).
//!
//! Every committed entry carries exact delete/upsert before-images (`I14`) and optional
//! idempotency metadata (`I6`) so replaying the replicated log after a restart, failover,
//! or archive takeover reconstructs both the memtable and the durable idempotency table.

use bytes::{BufMut, Bytes, BytesMut};
use strata_keys::codec::MAX_ENCODED_KEY_BYTES;
use strata_substrate::{Epoch, LogPosition};

use super::error::DocError;
use super::types::{
    DocumentVersion, MAX_BATCH_OPS, MAX_DOC_LOG_RECORD_BYTES, MAX_DOCUMENT_BYTES,
    MAX_IDEMPOTENCY_KEY_BYTES,
};

const RECORD_VERSION: u8 = 0x01;
const MUTATION_PUT: u8 = 0x01;
const MUTATION_PATCH: u8 = 0x02;
const MUTATION_DELETE: u8 = 0x03;
const MUTATION_NOOP_DELETE: u8 = 0x04;
/// Fixed header overhead in bytes before `idempotency_key` and encoded mutations.
pub(crate) const DOC_RECORD_HEADER_BYTES: usize = 22;

/// Top-level logical request kind recorded in [`DocLogRecord`] for exact idempotent replay (`I6`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum DocRecordKind {
    Put = 1,
    Patch = 2,
    Delete = 3,
    Batch = 4,
}

impl DocRecordKind {
    fn from_byte(byte: u8) -> Result<Self, DocError> {
        match byte {
            1 => Ok(Self::Put),
            2 => Ok(Self::Patch),
            3 => Ok(Self::Delete),
            4 => Ok(Self::Batch),
            other => Err(DocError::Codec(format!(
                "unknown doc record kind 0x{other:02x}"
            ))),
        }
    }
}

/// Snapshot of a prior document stored inside a committed log mutation (`I14`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PreviousDocSnapshot {
    pub json: Bytes,
    pub version: DocumentVersion,
    pub updated_at_micros: i64,
}

/// One atomic document mutation inside a [`DocLogRecord`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CommittedMutation {
    Put {
        key: Bytes,
        new_json: Bytes,
        previous: Option<PreviousDocSnapshot>,
    },
    Patch {
        key: Bytes,
        new_json: Bytes,
        previous: PreviousDocSnapshot,
    },
    /// Deletion of an existing document carrying its exact previous bytes (`I14`).
    Delete {
        key: Bytes,
        previous: PreviousDocSnapshot,
    },
    /// Deletion targeting a non-existent key (recorded for idempotency or batch order fidelity).
    NoopDelete { key: Bytes },
}

/// Self-contained durable document mutation entry encoded inside [`crate::repl::LogRecord::Data`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DocLogRecord {
    pub kind: DocRecordKind,
    pub updated_at_micros: i64,
    pub request_fingerprint: u64,
    pub idempotency_key: Option<String>,
    pub mutations: Vec<CommittedMutation>,
}

impl DocLogRecord {
    /// Computes the exact binary encoded byte length of this [`DocLogRecord`] while validating
    /// field bounds, without allocating any serialization buffer.
    pub(crate) fn encoded_len(&self) -> Result<usize, DocError> {
        if self.mutations.is_empty() || self.mutations.len() > MAX_BATCH_OPS {
            return Err(DocError::Codec(format!(
                "doc log record mutation count {} out of bounds 1..={MAX_BATCH_OPS}",
                self.mutations.len()
            )));
        }
        let idem_len = self.idempotency_key.as_deref().unwrap_or("").len();
        if idem_len > MAX_IDEMPOTENCY_KEY_BYTES {
            return Err(DocError::Codec(format!(
                "idempotency_key exceeds {MAX_IDEMPOTENCY_KEY_BYTES} bytes"
            )));
        }
        let mut total = DOC_RECORD_HEADER_BYTES
            .checked_add(idem_len)
            .ok_or_else(|| DocError::Codec("doc log record length overflow".to_owned()))?;
        for m in &self.mutations {
            let m_len = mutation_encoded_len(m)?;
            total = total
                .checked_add(m_len)
                .ok_or_else(|| DocError::Codec("doc log record length overflow".to_owned()))?;
        }
        Ok(total)
    }

    /// Encodes this [`DocLogRecord`] to compact length-prefixed binary bytes within [`MAX_DOC_LOG_RECORD_BYTES`].
    pub fn encode(&self) -> Result<Bytes, DocError> {
        let exact_len = self.encoded_len()?;
        if exact_len > MAX_DOC_LOG_RECORD_BYTES {
            return Err(DocError::Codec(format!(
                "encoded doc log record ({exact_len} bytes) exceeds limit {MAX_DOC_LOG_RECORD_BYTES}"
            )));
        }
        let idem_bytes = self.idempotency_key.as_deref().unwrap_or("").as_bytes();

        let mut buf = BytesMut::with_capacity(exact_len);
        buf.put_u8(RECORD_VERSION);
        buf.put_u8(self.kind as u8);
        buf.put_i64(self.updated_at_micros);
        buf.put_u64(self.request_fingerprint);
        buf.put_u16(
            u16::try_from(idem_bytes.len())
                .map_err(|_| DocError::Codec("idempotency_key length overflow".to_owned()))?,
        );
        buf.put_slice(idem_bytes);
        buf.put_u16(
            u16::try_from(self.mutations.len())
                .map_err(|_| DocError::Codec("mutation count overflow".to_owned()))?,
        );

        for m in &self.mutations {
            encode_mutation(&mut buf, m)?;
        }
        debug_assert_eq!(buf.len(), exact_len);
        Ok(buf.freeze())
    }

    /// Decodes and validates a [`DocLogRecord`] from binary bytes.
    pub fn decode(bytes: &[u8]) -> Result<Self, DocError> {
        if bytes.len() > MAX_DOC_LOG_RECORD_BYTES {
            return Err(DocError::Codec(format!(
                "doc log record ({} bytes) exceeds limit {MAX_DOC_LOG_RECORD_BYTES}",
                bytes.len()
            )));
        }
        let mut cursor = Cursor::new(bytes);
        let version = cursor.read_u8()?;
        if version != RECORD_VERSION {
            return Err(DocError::Codec(format!(
                "unsupported doc log record version 0x{version:02x}"
            )));
        }
        let kind = DocRecordKind::from_byte(cursor.read_u8()?)?;
        let updated_at_micros = cursor.read_i64()?;
        let request_fingerprint = cursor.read_u64()?;
        let idem_len = usize::from(cursor.read_u16()?);
        if idem_len > MAX_IDEMPOTENCY_KEY_BYTES {
            return Err(DocError::Codec(format!(
                "idempotency_key length {idem_len} exceeds {MAX_IDEMPOTENCY_KEY_BYTES}"
            )));
        }
        let idempotency_key = if idem_len == 0 {
            None
        } else {
            let raw = cursor.read_slice(idem_len)?;
            let s = std::str::from_utf8(raw)
                .map_err(|e| DocError::Codec(format!("invalid UTF-8 idempotency_key: {e}")))?;
            Some(s.to_owned())
        };

        let count = usize::from(cursor.read_u16()?);
        if count == 0 || count > MAX_BATCH_OPS {
            return Err(DocError::Codec(format!(
                "doc log record mutation count {count} out of bounds 1..={MAX_BATCH_OPS}"
            )));
        }
        let mut mutations = Vec::with_capacity(count);
        for _ in 0..count {
            mutations.push(decode_mutation(&mut cursor)?);
        }
        if !cursor.is_empty() {
            return Err(DocError::Codec(format!(
                "trailing {} bytes in doc log record",
                cursor.remaining()
            )));
        }
        Ok(Self {
            kind,
            updated_at_micros,
            request_fingerprint,
            idempotency_key,
            mutations,
        })
    }
}

fn checked_key_len(key: &[u8]) -> Result<usize, DocError> {
    if key.is_empty() || key.len() > MAX_ENCODED_KEY_BYTES {
        return Err(DocError::Codec(format!(
            "key length {} out of bounds 1..={MAX_ENCODED_KEY_BYTES}",
            key.len()
        )));
    }
    Ok(2 + key.len())
}

fn checked_doc_len(doc: &[u8]) -> Result<usize, DocError> {
    if doc.is_empty() || doc.len() > MAX_DOCUMENT_BYTES {
        return Err(DocError::Codec(format!(
            "document length {} out of bounds 1..={MAX_DOCUMENT_BYTES}",
            doc.len()
        )));
    }
    Ok(4 + doc.len())
}

fn checked_prev_len(prev: &PreviousDocSnapshot) -> Result<usize, DocError> {
    Ok(checked_doc_len(&prev.json)? + 24)
}

pub(crate) fn mutation_encoded_len(m: &CommittedMutation) -> Result<usize, DocError> {
    match m {
        CommittedMutation::Put {
            key,
            new_json,
            previous,
        } => {
            let prev_len = match previous {
                None => 1,
                Some(prev) => 1 + checked_prev_len(prev)?,
            };
            Ok(1 + checked_key_len(key)? + checked_doc_len(new_json)? + prev_len)
        }
        CommittedMutation::Patch {
            key,
            new_json,
            previous,
        } => Ok(1
            + checked_key_len(key)?
            + checked_doc_len(new_json)?
            + checked_prev_len(previous)?),
        CommittedMutation::Delete { key, previous } => {
            Ok(1 + checked_key_len(key)? + checked_prev_len(previous)?)
        }
        CommittedMutation::NoopDelete { key } => Ok(1 + checked_key_len(key)?),
    }
}

fn encode_mutation(buf: &mut BytesMut, m: &CommittedMutation) -> Result<(), DocError> {
    match m {
        CommittedMutation::Put {
            key,
            new_json,
            previous,
        } => {
            buf.put_u8(MUTATION_PUT);
            encode_key_bytes(buf, key)?;
            encode_doc_bytes(buf, new_json)?;
            match previous {
                None => buf.put_u8(0),
                Some(prev) => {
                    buf.put_u8(1);
                    encode_prev_snapshot(buf, prev)?;
                }
            }
        }
        CommittedMutation::Patch {
            key,
            new_json,
            previous,
        } => {
            buf.put_u8(MUTATION_PATCH);
            encode_key_bytes(buf, key)?;
            encode_doc_bytes(buf, new_json)?;
            encode_prev_snapshot(buf, previous)?;
        }
        CommittedMutation::Delete { key, previous } => {
            buf.put_u8(MUTATION_DELETE);
            encode_key_bytes(buf, key)?;
            encode_prev_snapshot(buf, previous)?;
        }
        CommittedMutation::NoopDelete { key } => {
            buf.put_u8(MUTATION_NOOP_DELETE);
            encode_key_bytes(buf, key)?;
        }
    }
    Ok(())
}

fn decode_mutation(cursor: &mut Cursor<'_>) -> Result<CommittedMutation, DocError> {
    match cursor.read_u8()? {
        MUTATION_PUT => {
            let key = decode_key_bytes(cursor)?;
            let new_json = decode_doc_bytes(cursor)?;
            let has_prev = cursor.read_u8()?;
            let previous = match has_prev {
                0 => None,
                1 => Some(decode_prev_snapshot(cursor)?),
                other => {
                    return Err(DocError::Codec(format!(
                        "invalid has_prev flag 0x{other:02x}"
                    )));
                }
            };
            Ok(CommittedMutation::Put {
                key,
                new_json,
                previous,
            })
        }
        MUTATION_PATCH => {
            let key = decode_key_bytes(cursor)?;
            let new_json = decode_doc_bytes(cursor)?;
            let previous = decode_prev_snapshot(cursor)?;
            Ok(CommittedMutation::Patch {
                key,
                new_json,
                previous,
            })
        }
        MUTATION_DELETE => {
            let key = decode_key_bytes(cursor)?;
            let previous = decode_prev_snapshot(cursor)?;
            Ok(CommittedMutation::Delete { key, previous })
        }
        MUTATION_NOOP_DELETE => {
            let key = decode_key_bytes(cursor)?;
            Ok(CommittedMutation::NoopDelete { key })
        }
        other => Err(DocError::Codec(format!(
            "unknown committed mutation tag 0x{other:02x}"
        ))),
    }
}

fn encode_key_bytes(buf: &mut BytesMut, key: &[u8]) -> Result<(), DocError> {
    if key.is_empty() || key.len() > MAX_ENCODED_KEY_BYTES {
        return Err(DocError::Codec(format!(
            "key length {} out of bounds 1..={MAX_ENCODED_KEY_BYTES}",
            key.len()
        )));
    }
    buf.put_u16(
        u16::try_from(key.len()).map_err(|_| DocError::Codec("key length overflow".to_owned()))?,
    );
    buf.put_slice(key);
    Ok(())
}

fn decode_key_bytes(cursor: &mut Cursor<'_>) -> Result<Bytes, DocError> {
    let len = usize::from(cursor.read_u16()?);
    if len == 0 || len > MAX_ENCODED_KEY_BYTES {
        return Err(DocError::Codec(format!(
            "decoded key length {len} out of bounds 1..={MAX_ENCODED_KEY_BYTES}"
        )));
    }
    Ok(Bytes::copy_from_slice(cursor.read_slice(len)?))
}

fn encode_doc_bytes(buf: &mut BytesMut, doc: &[u8]) -> Result<(), DocError> {
    if doc.is_empty() || doc.len() > MAX_DOCUMENT_BYTES {
        return Err(DocError::Codec(format!(
            "document length {} out of bounds 1..={MAX_DOCUMENT_BYTES}",
            doc.len()
        )));
    }
    buf.put_u32(
        u32::try_from(doc.len())
            .map_err(|_| DocError::Codec("document length overflow".to_owned()))?,
    );
    buf.put_slice(doc);
    Ok(())
}

fn decode_doc_bytes(cursor: &mut Cursor<'_>) -> Result<Bytes, DocError> {
    let len = usize::try_from(cursor.read_u32()?)
        .map_err(|_| DocError::Codec("document length overflow".to_owned()))?;
    if len == 0 || len > MAX_DOCUMENT_BYTES {
        return Err(DocError::Codec(format!(
            "decoded document length {len} out of bounds 1..={MAX_DOCUMENT_BYTES}"
        )));
    }
    Ok(Bytes::copy_from_slice(cursor.read_slice(len)?))
}

fn encode_prev_snapshot(buf: &mut BytesMut, prev: &PreviousDocSnapshot) -> Result<(), DocError> {
    encode_doc_bytes(buf, &prev.json)?;
    buf.put_u64(prev.version.epoch.0);
    buf.put_u64(prev.version.position.0);
    buf.put_i64(prev.updated_at_micros);
    Ok(())
}

fn decode_prev_snapshot(cursor: &mut Cursor<'_>) -> Result<PreviousDocSnapshot, DocError> {
    let json = decode_doc_bytes(cursor)?;
    let epoch = cursor.read_u64()?;
    let position = cursor.read_u64()?;
    if epoch == 0 || position == 0 {
        return Err(DocError::Codec(
            "previous document version epoch and position must both be >= 1".to_owned(),
        ));
    }
    let updated_at_micros = cursor.read_i64()?;
    Ok(PreviousDocSnapshot {
        json,
        version: DocumentVersion {
            epoch: Epoch(epoch),
            position: LogPosition(position),
        },
        updated_at_micros,
    })
}

struct Cursor<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    const fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    const fn remaining(&self) -> usize {
        self.buf.len().saturating_sub(self.pos)
    }

    const fn is_empty(&self) -> bool {
        self.pos >= self.buf.len()
    }

    fn read_slice(&mut self, len: usize) -> Result<&'a [u8], DocError> {
        let end = self
            .pos
            .checked_add(len)
            .ok_or_else(|| DocError::Codec("cursor offset overflow".to_owned()))?;
        if end > self.buf.len() {
            return Err(DocError::Codec(
                "unexpected EOF in doc log record".to_owned(),
            ));
        }
        let slice = &self.buf[self.pos..end];
        self.pos = end;
        Ok(slice)
    }

    fn read_u8(&mut self) -> Result<u8, DocError> {
        Ok(self.read_slice(1)?[0])
    }

    fn read_u16(&mut self) -> Result<u16, DocError> {
        let s = self.read_slice(2)?;
        Ok(u16::from_be_bytes([s[0], s[1]]))
    }

    fn read_u32(&mut self) -> Result<u32, DocError> {
        let s = self.read_slice(4)?;
        Ok(u32::from_be_bytes([s[0], s[1], s[2], s[3]]))
    }

    fn read_u64(&mut self) -> Result<u64, DocError> {
        let s = self.read_slice(8)?;
        Ok(u64::from_be_bytes([
            s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7],
        ]))
    }

    fn read_i64(&mut self) -> Result<i64, DocError> {
        let s = self.read_slice(8)?;
        Ok(i64::from_be_bytes([
            s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7],
        ]))
    }
}
