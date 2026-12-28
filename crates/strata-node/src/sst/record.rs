//! Exact document keys, versions, timestamps, TTL metadata, and values within data blocks.

use bytes::{Buf, BufMut, Bytes};
use strata_keys::MAX_ENCODED_KEY_BYTES;
use strata_substrate::{Epoch, LogPosition};

use crate::doc::{DocumentExpiry, DocumentVersion, MAX_DOCUMENT_BYTES, TtlMode};

use super::footer::VERSION_V2;
use super::{SstError, wire};

const TOMBSTONE: u8 = 1;
const V1_RECORD_HEADER_BYTES: usize = 2 + 8 + 8 + 8 + 1 + 4;
const V2_RECORD_HEADER_BYTES: usize = V1_RECORD_HEADER_BYTES + DocumentExpiry::WIRE_BYTES;
pub(super) const MIN_V1_RECORD_BYTES: usize = V1_RECORD_HEADER_BYTES + 1;
pub(super) const MAX_V1_RECORD_BYTES: usize =
    V1_RECORD_HEADER_BYTES + MAX_ENCODED_KEY_BYTES + MAX_DOCUMENT_BYTES;
pub(super) const MIN_V2_RECORD_BYTES: usize = V2_RECORD_HEADER_BYTES + 1;
pub(super) const MAX_V2_RECORD_BYTES: usize =
    V2_RECORD_HEADER_BYTES + MAX_ENCODED_KEY_BYTES + MAX_DOCUMENT_BYTES;

pub(super) const fn min_record_bytes(version: u16) -> usize {
    if version == VERSION_V2 {
        MIN_V2_RECORD_BYTES
    } else {
        MIN_V1_RECORD_BYTES
    }
}

pub(super) const fn max_record_bytes(version: u16) -> usize {
    if version == VERSION_V2 {
        MAX_V2_RECORD_BYTES
    } else {
        MAX_V1_RECORD_BYTES
    }
}

/// One full stored key and its last committed document or tombstone.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SstRecord {
    pub key: Bytes,
    pub version: DocumentVersion,
    pub updated_at_micros: i64,
    pub value: Option<Bytes>,
    pub expiry: DocumentExpiry,
}

impl SstRecord {
    #[cfg(test)]
    pub(super) fn encoded_len(&self) -> Result<usize, SstError> {
        self.encoded_len_for(VERSION_V2)
    }

    pub(super) fn encoded_len_for(&self, version: u16) -> Result<usize, SstError> {
        key_len(&self.key)?;
        if self.version.epoch.0 == 0 || self.version.position.0 == 0 {
            return Err(SstError::InvalidRecord("zero commit version"));
        }
        let len = value_len(self.value.as_ref())?;
        self.validate_expiry(version)?;
        let header = if version == VERSION_V2 {
            V2_RECORD_HEADER_BYTES
        } else {
            V1_RECORD_HEADER_BYTES
        };
        Ok(header + self.key.len() + len)
    }

    fn validate_expiry(&self, version: u16) -> Result<(), SstError> {
        if self.value.is_none() {
            if self.expiry != DocumentExpiry::default() {
                return Err(SstError::InvalidRecord(
                    "tombstone must have zero TTL metadata",
                ));
            }
            return Ok(());
        }
        if version == VERSION_V2 {
            self.expiry.validate().map_err(SstError::InvalidRecord)?;
        }
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn append(&self, out: &mut Vec<u8>) -> Result<(), SstError> {
        self.append_for(VERSION_V2, out)
    }

    pub(super) fn append_for(&self, version: u16, out: &mut Vec<u8>) -> Result<(), SstError> {
        self.validate_expiry(version)?;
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
        if version == VERSION_V2 {
            out.put_u8(self.expiry.ttl_mode as u8);
            out.put_u32_le(self.expiry.ttl_s);
            out.put_u64_le(self.expiry.expires_at_us);
        }
        Ok(())
    }

    pub(super) fn read_for(version: u16, input: &mut Bytes) -> Result<Self, SstError> {
        let key = read_key(input)?;
        let position = LogPosition(input.try_get_u64_le()?);
        let epoch = Epoch(input.try_get_u64_le()?);
        let updated_at_micros = input.try_get_i64_le()?;
        let value = read_value(input)?;
        let expiry = read_expiry_for(version, input)?;
        let record = Self {
            key,
            version: DocumentVersion { epoch, position },
            updated_at_micros,
            value,
            expiry,
        };
        record.encoded_len_for(version)?;
        Ok(record)
    }
}

fn read_value(input: &mut Bytes) -> Result<Option<Bytes>, SstError> {
    let flags = input.try_get_u8()?;
    let len = input.try_get_u32_le()? as usize;
    match (flags, len) {
        (TOMBSTONE, 0) => Ok(None),
        (0, 1..=MAX_DOCUMENT_BYTES) => Ok(Some(wire::take(input, len)?)),
        _ => Err(SstError::Format("invalid record flags or value length")),
    }
}

fn read_expiry_for(version: u16, input: &mut Bytes) -> Result<DocumentExpiry, SstError> {
    if version != VERSION_V2 {
        return Ok(DocumentExpiry::default());
    }
    let mode_byte = input.try_get_u8()?;
    let ttl_mode =
        TtlMode::from_byte(mode_byte).map_err(|_| SstError::Format("invalid record ttl_mode"))?;
    let ttl_s = input.try_get_u32_le()?;
    let expires_at_us = input.try_get_u64_le()?;
    Ok(DocumentExpiry {
        ttl_mode,
        ttl_s,
        expires_at_us,
    })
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
