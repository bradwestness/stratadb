//! Bounded byte reads and per-section integrity checks.

use bytes::{BufMut, Bytes};

use crate::repl::crc32c;

use super::SstError;

pub(super) const CRC_BYTES: usize = size_of::<u32>();

pub(super) fn take(data: &mut Bytes, len: usize) -> Result<Bytes, SstError> {
    if len > data.len() {
        return Err(SstError::Format("truncated bytes"));
    }
    Ok(data.split_to(len))
}

pub(super) fn append_checksum(data: &mut Vec<u8>, from: usize) -> u32 {
    let checksum = crc32c(&data[from..]);
    data.put_u32_le(checksum);
    checksum
}

pub(super) fn checked_section(
    mut bytes: Bytes,
    section: &'static str,
    expected_checksum: Option<u32>,
) -> Result<Bytes, SstError> {
    let body_len = bytes
        .len()
        .checked_sub(CRC_BYTES)
        .ok_or(SstError::Format("truncated section checksum"))?;
    let trailer = bytes.split_off(body_len);
    let checksum = u32::from_le_bytes(
        trailer[..]
            .try_into()
            .map_err(|_| SstError::Format("truncated section checksum"))?,
    );
    if expected_checksum.is_some_and(|expected| expected != checksum) || crc32c(&bytes) != checksum
    {
        return Err(SstError::Checksum(section));
    }
    Ok(bytes)
}

pub(super) fn u32_len(len: usize) -> Result<u32, SstError> {
    u32::try_from(len).map_err(|_| SstError::Format("length exceeds wire format"))
}
