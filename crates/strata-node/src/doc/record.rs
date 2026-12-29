//! Compact, self-contained binary log record codec for durable document mutations (`I6`, `I14`).
//!
//! Every committed entry carries exact delete/upsert before-images (`I14`) and optional
//! idempotency metadata (`I6`) so replaying the replicated log after a restart, failover,
//! or archive takeover reconstructs both the memtable and the durable idempotency table.

mod cursor;
mod decode;

use self::cursor::Cursor;
use self::decode::BorrowedMutation;
use bytes::{BufMut, Bytes, BytesMut};
use strata_keys::codec::MAX_ENCODED_KEY_BYTES;

use super::error::DocError;
use super::ttl::{DeleteReason, DocumentExpiry};
use super::types::{
    DocumentVersion, MAX_DOC_LOG_RECORD_BYTES, MAX_DOC_LOG_RECORD_MUTATIONS, MAX_DOCUMENT_BYTES,
    MAX_IDEMPOTENCY_KEY_BYTES,
};

pub(super) const RECORD_VERSION_V1: u8 = 0x01;
pub(super) const RECORD_VERSION_V2: u8 = 0x02;
const MUTATION_PUT: u8 = 0x01;
const MUTATION_PATCH: u8 = 0x02;
const MUTATION_DELETE: u8 = 0x03;
const MUTATION_NOOP_DELETE: u8 = 0x04;
/// Fixed header overhead in bytes before `idempotency_key` and encoded mutations.
pub const DOC_RECORD_HEADER_BYTES: usize = 22;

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
    pub expiry: DocumentExpiry,
}

/// One atomic document mutation inside a [`DocLogRecord`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CommittedMutation {
    Put {
        key: Bytes,
        new_json: Bytes,
        previous: Option<PreviousDocSnapshot>,
        expiry: DocumentExpiry,
    },
    Patch {
        key: Bytes,
        new_json: Bytes,
        previous: PreviousDocSnapshot,
        expiry: DocumentExpiry,
    },
    /// Deletion of an existing document carrying its exact previous bytes (`I14`).
    Delete {
        key: Bytes,
        previous: PreviousDocSnapshot,
        reason: DeleteReason,
    },
    /// Deletion targeting a non-existent key (recorded for idempotency or batch order fidelity).
    NoopDelete { key: Bytes },
}

impl CommittedMutation {
    /// The key, value, and resolved TTL metadata to apply, or `None` for a tombstone.
    #[must_use]
    pub fn effect_with_expiry(&self) -> Option<(&Bytes, Option<(&Bytes, DocumentExpiry)>)> {
        match self {
            Self::Put {
                key,
                new_json,
                expiry,
                ..
            }
            | Self::Patch {
                key,
                new_json,
                expiry,
                ..
            } => Some((key, Some((new_json, *expiry)))),
            Self::Delete { key, .. } => Some((key, None)),
            Self::NoopDelete { .. } => None,
        }
    }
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
    /// Reads idempotency metadata without decoding or copying document payloads.
    pub(super) fn has_active_key(bytes: &[u8], key: &str, cutoff: i64) -> Result<bool, DocError> {
        let header = RecordHeader::decode(&mut Cursor::new(bytes))?;
        Ok(header.updated_at_micros >= cutoff && header.idempotency_key == Some(key))
    }

    /// Validates the whole covered record, retaining mutation bytes only for idempotent responses.
    pub(super) fn decode_covered(bytes: &[u8]) -> Result<(i64, Option<Self>), DocError> {
        let (header, mut cursor, count) = RecordHeader::start_record(bytes)?;
        let timestamp = header.updated_at_micros;
        if header.idempotency_key.is_some() {
            return Ok((timestamp, Some(Self::decode_body(header, cursor, count)?)));
        }
        for _ in 0..count {
            BorrowedMutation::decode(&mut cursor, header.version)?;
        }
        cursor.finish()?;
        Ok((timestamp, None))
    }

    /// Computes the exact binary encoded byte length of this [`DocLogRecord`] while validating
    /// field bounds, without allocating any serialization buffer.
    pub(crate) fn encoded_len(&self) -> Result<usize, DocError> {
        if self.mutations.is_empty() || self.mutations.len() > MAX_DOC_LOG_RECORD_MUTATIONS {
            return Err(DocError::Codec(format!(
                "doc log record mutation count {} out of bounds 1..={MAX_DOC_LOG_RECORD_MUTATIONS}",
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
        buf.put_u8(RECORD_VERSION_V2);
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
        let (header, cursor, count) = RecordHeader::start_record(bytes)?;
        Self::decode_body(header, cursor, count)
    }

    fn decode_body(
        header: RecordHeader<'_>,
        mut cursor: Cursor<'_>,
        count: usize,
    ) -> Result<Self, DocError> {
        let RecordHeader {
            version,
            kind,
            updated_at_micros,
            request_fingerprint,
            idempotency_key,
        } = header;
        let mut mutations = Vec::with_capacity(count);
        for _ in 0..count {
            mutations.push(BorrowedMutation::decode(&mut cursor, version)?.into_owned());
        }
        cursor.finish()?;
        Ok(Self {
            kind,
            updated_at_micros,
            request_fingerprint,
            idempotency_key: idempotency_key.map(str::to_owned),
            mutations,
        })
    }
}

#[derive(Clone, Copy)]
struct RecordHeader<'a> {
    version: u8,
    kind: DocRecordKind,
    updated_at_micros: i64,
    request_fingerprint: u64,
    idempotency_key: Option<&'a str>,
}

impl<'a> RecordHeader<'a> {
    fn start_record(bytes: &'a [u8]) -> Result<(Self, Cursor<'a>, usize), DocError> {
        if bytes.len() > MAX_DOC_LOG_RECORD_BYTES {
            return Err(DocError::Codec(format!(
                "doc log record ({} bytes) exceeds limit {MAX_DOC_LOG_RECORD_BYTES}",
                bytes.len()
            )));
        }
        let mut cursor = Cursor::new(bytes);
        let header = Self::decode(&mut cursor)?;
        let count = usize::from(cursor.read_u16()?);
        if count == 0 || count > MAX_DOC_LOG_RECORD_MUTATIONS {
            return Err(DocError::Codec(format!(
                "doc log record mutation count {count} out of bounds 1..={MAX_DOC_LOG_RECORD_MUTATIONS}"
            )));
        }
        Ok((header, cursor, count))
    }

    fn decode(cursor: &mut Cursor<'a>) -> Result<Self, DocError> {
        let version = cursor.read_u8()?;
        if version != RECORD_VERSION_V1 && version != RECORD_VERSION_V2 {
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
            let key = std::str::from_utf8(raw)
                .map_err(|e| DocError::Codec(format!("invalid UTF-8 idempotency_key: {e}")))?;
            Some(key)
        };

        Ok(Self {
            version,
            kind,
            updated_at_micros,
            request_fingerprint,
            idempotency_key,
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

fn checked_expiry_len(expiry: DocumentExpiry) -> Result<usize, DocError> {
    expiry
        .validate()
        .map_err(|msg| DocError::Codec(msg.to_owned()))?;
    Ok(DocumentExpiry::WIRE_BYTES)
}

fn checked_prev_len(prev: &PreviousDocSnapshot) -> Result<usize, DocError> {
    Ok(checked_doc_len(&prev.json)? + 24 + checked_expiry_len(prev.expiry)?)
}

fn checked_optional_prev_len(previous: Option<&PreviousDocSnapshot>) -> Result<usize, DocError> {
    match previous {
        None => Ok(1),
        Some(prev) => Ok(1 + checked_prev_len(prev)?),
    }
}

/// Computes the exact binary encoded byte length of one [`CommittedMutation`].
pub fn mutation_encoded_len(m: &CommittedMutation) -> Result<usize, DocError> {
    match m {
        CommittedMutation::Put {
            key,
            new_json,
            previous,
            expiry,
        } => Ok(1
            + checked_key_len(key)?
            + checked_doc_len(new_json)?
            + checked_expiry_len(*expiry)?
            + checked_optional_prev_len(previous.as_ref())?),
        CommittedMutation::Patch {
            key,
            new_json,
            previous,
            expiry,
        } => Ok(1
            + checked_key_len(key)?
            + checked_doc_len(new_json)?
            + checked_expiry_len(*expiry)?
            + checked_prev_len(previous)?),
        CommittedMutation::Delete { key, previous, .. } => {
            Ok(1 + checked_key_len(key)? + 1 + checked_prev_len(previous)?)
        }
        CommittedMutation::NoopDelete { key } => Ok(1 + checked_key_len(key)?),
    }
}

fn encode_optional_prev(
    buf: &mut BytesMut,
    previous: Option<&PreviousDocSnapshot>,
) -> Result<(), DocError> {
    match previous {
        None => {
            buf.put_u8(0);
            Ok(())
        }
        Some(prev) => {
            buf.put_u8(1);
            encode_prev_snapshot(buf, prev)
        }
    }
}

fn encode_mutation(buf: &mut BytesMut, m: &CommittedMutation) -> Result<(), DocError> {
    match m {
        CommittedMutation::Put {
            key,
            new_json,
            previous,
            expiry,
        } => {
            buf.put_u8(MUTATION_PUT);
            encode_key_bytes(buf, key)?;
            encode_doc_bytes(buf, new_json)?;
            encode_expiry(buf, *expiry)?;
            encode_optional_prev(buf, previous.as_ref())
        }
        CommittedMutation::Patch {
            key,
            new_json,
            previous,
            expiry,
        } => {
            buf.put_u8(MUTATION_PATCH);
            encode_key_bytes(buf, key)?;
            encode_doc_bytes(buf, new_json)?;
            encode_expiry(buf, *expiry)?;
            encode_prev_snapshot(buf, previous)
        }
        CommittedMutation::Delete {
            key,
            previous,
            reason,
        } => {
            buf.put_u8(MUTATION_DELETE);
            encode_key_bytes(buf, key)?;
            buf.put_u8(*reason as u8);
            encode_prev_snapshot(buf, previous)
        }
        CommittedMutation::NoopDelete { key } => {
            buf.put_u8(MUTATION_NOOP_DELETE);
            encode_key_bytes(buf, key)
        }
    }
}

fn encode_expiry(buf: &mut BytesMut, expiry: DocumentExpiry) -> Result<(), DocError> {
    expiry
        .validate()
        .map_err(|msg| DocError::Codec(msg.to_owned()))?;
    buf.put_u8(expiry.ttl_mode as u8);
    buf.put_u32(expiry.ttl_s);
    buf.put_u64(expiry.expires_at_us);
    Ok(())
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

fn encode_prev_snapshot(buf: &mut BytesMut, prev: &PreviousDocSnapshot) -> Result<(), DocError> {
    encode_doc_bytes(buf, &prev.json)?;
    buf.put_u64(prev.version.epoch.0);
    buf.put_u64(prev.version.position.0);
    buf.put_i64(prev.updated_at_micros);
    encode_expiry(buf, prev.expiry)?;
    Ok(())
}
