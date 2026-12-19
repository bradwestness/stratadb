//! Exact document keys, versions, timestamps, and values within data blocks.

use bytes::{Buf, BufMut, Bytes};
use strata_keys::MAX_ENCODED_KEY_BYTES;
use strata_substrate::{Epoch, LogPosition};

use crate::doc::{DocumentVersion, MAX_DOCUMENT_BYTES};

use super::{SstError, wire};

const TOMBSTONE: u8 = 1;
const RECORD_HEADER_BYTES: usize = 2 + 8 + 8 + 8 + 1 + 4;
pub(super) const MIN_RECORD_BYTES: usize = RECORD_HEADER_BYTES + 1;
pub(super) const MAX_RECORD_BYTES: usize =
    RECORD_HEADER_BYTES + MAX_ENCODED_KEY_BYTES + MAX_DOCUMENT_BYTES;

/// One full stored key and its last committed document or tombstone.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SstRecord {
    pub key: Bytes,
    pub version: DocumentVersion,
    pub updated_at_micros: i64,
    pub value: Option<Bytes>,
}

impl SstRecord {
    pub(super) fn encoded_len(&self) -> Result<usize, SstError> {
        key_len(&self.key)?;
        if self.version.epoch.0 == 0 || self.version.position.0 == 0 {
            return Err(SstError::InvalidRecord("zero commit version"));
        }
        let len = value_len(self.value.as_ref())?;
        Ok(RECORD_HEADER_BYTES + self.key.len() + len)
    }

    pub(super) fn append(&self, out: &mut Vec<u8>) -> Result<(), SstError> {
        let len = wire::u32_len(value_len(self.value.as_ref())?)?;
        append_key(out, &self.key)?;
        out.put_u64_le(self.version.position.0);
        out.put_u64_le(self.version.epoch.0);
        out.put_i64_le(self.updated_at_micros);
        out.put_u8(if self.value.is_none() { TOMBSTONE } else { 0 });
        out.put_u32_le(len);
        if let Some(value) = &self.value {
            out.extend_from_slice(value);
        }
        Ok(())
    }

    pub(super) fn read(input: &mut Bytes) -> Result<Self, SstError> {
        let key = read_key(input)?;
        let position = LogPosition(input.try_get_u64_le()?);
        let epoch = Epoch(input.try_get_u64_le()?);
        let updated_at_micros = input.try_get_i64_le()?;
        let flags = input.try_get_u8()?;
        let len = input.try_get_u32_le()? as usize;
        let value = match (flags, len) {
            (TOMBSTONE, 0) => None,
            (0, 1..=MAX_DOCUMENT_BYTES) => Some(wire::take(input, len)?),
            _ => return Err(SstError::Format("invalid record flags or value length")),
        };
        let record = Self {
            key,
            version: DocumentVersion { epoch, position },
            updated_at_micros,
            value,
        };
        record.encoded_len()?;
        Ok(record)
    }
}

fn key_len(key: &[u8]) -> Result<u16, SstError> {
    if key.is_empty() || key.len() > MAX_ENCODED_KEY_BYTES {
        return Err(SstError::InvalidRecord("invalid stored key length"));
    }
    u16::try_from(key.len()).map_err(|_| SstError::InvalidRecord("invalid stored key length"))
}

fn value_len(value: Option<&Bytes>) -> Result<usize, SstError> {
    match value {
        Some(value) if !value.is_empty() && value.len() <= MAX_DOCUMENT_BYTES => Ok(value.len()),
        Some(_) => Err(SstError::InvalidRecord("invalid document length")),
        None => Ok(0),
    }
}

pub(super) fn append_key(out: &mut Vec<u8>, key: &[u8]) -> Result<(), SstError> {
    out.put_u16_le(key_len(key)?);
    out.extend_from_slice(key);
    Ok(())
}

pub(super) fn read_key(input: &mut Bytes) -> Result<Bytes, SstError> {
    let len = usize::from(input.try_get_u16_le()?);
    if !(1..=MAX_ENCODED_KEY_BYTES).contains(&len) {
        return Err(SstError::Format("invalid stored key length"));
    }
    wire::take(input, len)
}
