//! Parses mutation bodies once for both owned replay and borrowed validation.

use bytes::Bytes;
use strata_substrate::{Epoch, LogPosition};

use super::{
    CommittedMutation, Cursor, DocError, DocumentVersion, MAX_DOCUMENT_BYTES,
    MAX_ENCODED_KEY_BYTES, MUTATION_DELETE, MUTATION_NOOP_DELETE, MUTATION_PATCH, MUTATION_PUT,
    PreviousDocSnapshot,
};

pub(super) enum BorrowedMutation<'a> {
    Put {
        key: &'a [u8],
        new_json: &'a [u8],
        previous: Option<BorrowedPrevious<'a>>,
    },
    Patch {
        key: &'a [u8],
        new_json: &'a [u8],
        previous: BorrowedPrevious<'a>,
    },
    Delete {
        key: &'a [u8],
        previous: BorrowedPrevious<'a>,
    },
    NoopDelete {
        key: &'a [u8],
    },
}

impl<'a> BorrowedMutation<'a> {
    pub(super) fn decode(cursor: &mut Cursor<'a>) -> Result<Self, DocError> {
        match cursor.read_u8()? {
            MUTATION_PUT => {
                let key = decode_key_bytes(cursor)?;
                let new_json = decode_doc_bytes(cursor)?;
                let previous = decode_optional_previous(cursor)?;
                Ok(Self::Put {
                    key,
                    new_json,
                    previous,
                })
            }
            MUTATION_PATCH => {
                let key = decode_key_bytes(cursor)?;
                let new_json = decode_doc_bytes(cursor)?;
                let previous = decode_prev_snapshot(cursor)?;
                Ok(Self::Patch {
                    key,
                    new_json,
                    previous,
                })
            }
            MUTATION_DELETE => {
                let key = decode_key_bytes(cursor)?;
                let previous = decode_prev_snapshot(cursor)?;
                Ok(Self::Delete { key, previous })
            }
            MUTATION_NOOP_DELETE => {
                let key = decode_key_bytes(cursor)?;
                Ok(Self::NoopDelete { key })
            }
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
            } => CommittedMutation::Put {
                key: Bytes::copy_from_slice(key),
                new_json: Bytes::copy_from_slice(new_json),
                previous: previous.map(BorrowedPrevious::into_owned),
            },
            Self::Patch {
                key,
                new_json,
                previous,
            } => CommittedMutation::Patch {
                key: Bytes::copy_from_slice(key),
                new_json: Bytes::copy_from_slice(new_json),
                previous: previous.into_owned(),
            },
            Self::Delete { key, previous } => CommittedMutation::Delete {
                key: Bytes::copy_from_slice(key),
                previous: previous.into_owned(),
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
}

impl BorrowedPrevious<'_> {
    fn into_owned(self) -> PreviousDocSnapshot {
        PreviousDocSnapshot {
            json: Bytes::copy_from_slice(self.json),
            version: self.version,
            updated_at_micros: self.updated_at_micros,
        }
    }
}

fn decode_optional_previous<'a>(
    cursor: &mut Cursor<'a>,
) -> Result<Option<BorrowedPrevious<'a>>, DocError> {
    match cursor.read_u8()? {
        0 => Ok(None),
        1 => Ok(Some(decode_prev_snapshot(cursor)?)),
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

fn decode_prev_snapshot<'a>(cursor: &mut Cursor<'a>) -> Result<BorrowedPrevious<'a>, DocError> {
    let json = decode_doc_bytes(cursor)?;
    let epoch = cursor.read_u64()?;
    let position = cursor.read_u64()?;
    if epoch == 0 || position == 0 {
        return Err(DocError::Codec(
            "previous document version epoch and position must both be >= 1".to_owned(),
        ));
    }
    let updated_at_micros = cursor.read_i64()?;
    Ok(BorrowedPrevious {
        json,
        version: DocumentVersion {
            epoch: Epoch(epoch),
            position: LogPosition(position),
        },
        updated_at_micros,
    })
}
