//! Parses mutation bodies once for both owned replay and borrowed validation.

use bytes::Bytes;
use strata_substrate::{Epoch, LogPosition};

use crate::doc::ttl::{DeleteReason, DocumentExpiry, TtlMode};

use super::{
    CommittedMutation, Cursor, DocError, DocumentVersion, MAX_DOCUMENT_BYTES,
    MAX_ENCODED_KEY_BYTES, MUTATION_DELETE, MUTATION_NOOP_DELETE, MUTATION_PATCH, MUTATION_PUT,
    PreviousDocSnapshot, RECORD_VERSION_V2,
};

pub(super) enum BorrowedMutation<'a> {
    Put {
        key: &'a [u8],
        new_json: &'a [u8],
        previous: Option<BorrowedPrevious<'a>>,
        expiry: DocumentExpiry,
    },
    Patch {
        key: &'a [u8],
        new_json: &'a [u8],
        previous: BorrowedPrevious<'a>,
        expiry: DocumentExpiry,
    },
    Delete {
        key: &'a [u8],
        previous: BorrowedPrevious<'a>,
        reason: DeleteReason,
    },
    NoopDelete {
        key: &'a [u8],
    },
}

impl<'a> BorrowedMutation<'a> {
    pub(super) fn decode(cursor: &mut Cursor<'a>, version: u8) -> Result<Self, DocError> {
        let is_v2 = version == RECORD_VERSION_V2;
        match cursor.read_u8()? {
            MUTATION_PUT => decode_put(cursor, is_v2),
            MUTATION_PATCH => decode_patch(cursor, is_v2),
            MUTATION_DELETE => decode_delete(cursor, is_v2),
            MUTATION_NOOP_DELETE => Ok(Self::NoopDelete {
                key: decode_key_bytes(cursor)?,
            }),
            other => Err(DocError::Codec(format!(
                "unknown committed mutation tag 0x{other:02x}"
            ))),
        }
    }

    pub(super) fn into_owned(self) -> CommittedMutation {
        match self {
            Self::Put {
                key,
                new_json,
                previous,
                expiry,
            } => CommittedMutation::Put {
                key: Bytes::copy_from_slice(key),
                new_json: Bytes::copy_from_slice(new_json),
                previous: previous.map(BorrowedPrevious::into_owned),
                expiry,
            },
            Self::Patch {
                key,
                new_json,
                previous,
                expiry,
            } => CommittedMutation::Patch {
                key: Bytes::copy_from_slice(key),
                new_json: Bytes::copy_from_slice(new_json),
                previous: previous.into_owned(),
                expiry,
            },
            Self::Delete {
                key,
                previous,
                reason,
            } => CommittedMutation::Delete {
                key: Bytes::copy_from_slice(key),
                previous: previous.into_owned(),
                reason,
            },
            Self::NoopDelete { key } => CommittedMutation::NoopDelete {
                key: Bytes::copy_from_slice(key),
            },
        }
    }
}

pub(super) struct BorrowedPrevious<'a> {
    json: &'a [u8],
    version: DocumentVersion,
    updated_at_micros: i64,
    expiry: DocumentExpiry,
}

impl BorrowedPrevious<'_> {
    fn into_owned(self) -> PreviousDocSnapshot {
        PreviousDocSnapshot {
            json: Bytes::copy_from_slice(self.json),
            version: self.version,
            updated_at_micros: self.updated_at_micros,
            expiry: self.expiry,
        }
    }
}

fn decode_put<'a>(cursor: &mut Cursor<'a>, is_v2: bool) -> Result<BorrowedMutation<'a>, DocError> {
    let key = decode_key_bytes(cursor)?;
    let new_json = decode_doc_bytes(cursor)?;
    let expiry = decode_expiry_if_v2(cursor, is_v2)?;
    let previous = decode_optional_previous(cursor, is_v2)?;
    Ok(BorrowedMutation::Put {
        key,
        new_json,
        previous,
        expiry,
    })
}

fn decode_patch<'a>(
    cursor: &mut Cursor<'a>,
    is_v2: bool,
) -> Result<BorrowedMutation<'a>, DocError> {
    let key = decode_key_bytes(cursor)?;
    let new_json = decode_doc_bytes(cursor)?;
    let expiry = decode_expiry_if_v2(cursor, is_v2)?;
    let previous = decode_prev_snapshot(cursor, is_v2)?;
    Ok(BorrowedMutation::Patch {
        key,
        new_json,
        previous,
        expiry,
    })
}

fn decode_delete<'a>(
    cursor: &mut Cursor<'a>,
    is_v2: bool,
) -> Result<BorrowedMutation<'a>, DocError> {
    let key = decode_key_bytes(cursor)?;
    let reason = if is_v2 {
        let byte = cursor.read_u8()?;
        DeleteReason::from_byte(byte)
            .map_err(|bad| DocError::Codec(format!("unknown delete reason 0x{bad:02x}")))?
    } else {
        DeleteReason::Write
    };
    let previous = decode_prev_snapshot(cursor, is_v2)?;
    Ok(BorrowedMutation::Delete {
        key,
        previous,
        reason,
    })
}

fn decode_expiry_if_v2(cursor: &mut Cursor<'_>, is_v2: bool) -> Result<DocumentExpiry, DocError> {
    if !is_v2 {
        return Ok(DocumentExpiry::default());
    }
    let mode_byte = cursor.read_u8()?;
    let ttl_mode = TtlMode::from_byte(mode_byte)
        .map_err(|bad| DocError::Codec(format!("unknown ttl_mode 0x{bad:02x}")))?;
    let ttl_s = cursor.read_u32()?;
    let expires_at_us = cursor.read_u64()?;
    let expiry = DocumentExpiry {
        ttl_mode,
        ttl_s,
        expires_at_us,
    };
    expiry
        .validate()
        .map_err(|msg| DocError::Codec(msg.to_owned()))?;
    Ok(expiry)
}

fn decode_optional_previous<'a>(
    cursor: &mut Cursor<'a>,
    is_v2: bool,
) -> Result<Option<BorrowedPrevious<'a>>, DocError> {
    match cursor.read_u8()? {
        0 => Ok(None),
        1 => Ok(Some(decode_prev_snapshot(cursor, is_v2)?)),
        other => Err(DocError::Codec(format!(
            "invalid has_prev flag 0x{other:02x}"
        ))),
    }
}

fn decode_key_bytes<'a>(cursor: &mut Cursor<'a>) -> Result<&'a [u8], DocError> {
    let len = usize::from(cursor.read_u16()?);
    if len == 0 || len > MAX_ENCODED_KEY_BYTES {
        return Err(DocError::Codec(format!(
            "decoded key length {len} out of bounds 1..={MAX_ENCODED_KEY_BYTES}"
        )));
    }
    cursor.read_slice(len)
}

fn decode_doc_bytes<'a>(cursor: &mut Cursor<'a>) -> Result<&'a [u8], DocError> {
    let len = usize::try_from(cursor.read_u32()?)
        .map_err(|_| DocError::Codec("document length overflow".to_owned()))?;
    if len == 0 || len > MAX_DOCUMENT_BYTES {
        return Err(DocError::Codec(format!(
            "decoded document length {len} out of bounds 1..={MAX_DOCUMENT_BYTES}"
        )));
    }
    cursor.read_slice(len)
}

fn decode_prev_snapshot<'a>(
    cursor: &mut Cursor<'a>,
    is_v2: bool,
) -> Result<BorrowedPrevious<'a>, DocError> {
    let json = decode_doc_bytes(cursor)?;
    let epoch = cursor.read_u64()?;
    let position = cursor.read_u64()?;
    if epoch == 0 || position == 0 {
        return Err(DocError::Codec(
            "previous document version epoch and position must both be >= 1".to_owned(),
        ));
    }
    let updated_at_micros = cursor.read_i64()?;
    let expiry = decode_expiry_if_v2(cursor, is_v2)?;
    Ok(BorrowedPrevious {
        json,
        version: DocumentVersion {
            epoch: Epoch(epoch),
            position: LogPosition(position),
        },
        updated_at_micros,
        expiry,
    })
}
