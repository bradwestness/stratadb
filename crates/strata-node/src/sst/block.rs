//! Compression and bounded record decoding for one SST data block.

use bytes::Bytes;

use super::{SST_BLOCK_TARGET, SstError, SstRecord, record, wire};

#[derive(Debug, PartialEq, Eq)]
pub(super) struct EncodedBlock {
    pub(super) bytes: Vec<u8>,
    pub(super) checksum: u32,
}

pub(super) fn compress(raw: &[u8]) -> Result<EncodedBlock, SstError> {
    let mut bytes = zstd::bulk::compress(raw, 3)?;
    let checksum = wire::append_checksum(&mut bytes, 0);
    Ok(EncodedBlock { bytes, checksum })
}

pub(super) fn compressed_len_bound(raw_len: usize) -> usize {
    zstd::zstd_safe::compress_bound(raw_len) + wire::CRC_BYTES
}

pub(super) fn decode(
    version: u16,
    section: Bytes,
    raw_len: usize,
    records: usize,
    checksum: u32,
) -> Result<Vec<SstRecord>, SstError> {
    validate_sizes(version, section.len(), raw_len, records)?;
    let compressed = wire::checked_section(section, "data block", Some(checksum))?;
    let frame_len = zstd::zstd_safe::find_frame_compressed_size(&compressed)
        .map_err(|_| SstError::Format("invalid zstd block frame"))?;
    if frame_len != compressed.len() {
        return Err(SstError::Format(
            "trailing bytes after the zstd block frame",
        ));
    }
    let mut decompressor = zstd::bulk::Decompressor::new()?;
    decompressor.set_parameter(zstd::zstd_safe::DParameter::WindowLogMax(22))?;
    let raw = decompressor.decompress(&compressed, raw_len)?;
    if raw.len() != raw_len {
        return Err(SstError::Format("uncompressed block length mismatch"));
    }
    read_records(version, Bytes::from(raw), records)
}

pub(super) fn validate_sizes(
    version: u16,
    stored_len: usize,
    raw_len: usize,
    records: usize,
) -> Result<(), SstError> {
    let min_record = record::min_record_bytes(version);
    let max_record = record::max_record_bytes(version);
    if !(min_record..=max_record).contains(&raw_len)
        || records == 0
        || records > raw_len / min_record
        || (raw_len > SST_BLOCK_TARGET && records != 1)
    {
        return Err(SstError::Format("invalid data block record or byte count"));
    }
    if stored_len <= wire::CRC_BYTES || stored_len > compressed_len_bound(raw_len) {
        return Err(SstError::Format("invalid compressed block length"));
    }
    Ok(())
}

fn read_records(version: u16, mut data: Bytes, count: usize) -> Result<Vec<SstRecord>, SstError> {
    let mut records = Vec::<SstRecord>::with_capacity(count);
    for _ in 0..count {
        let record = SstRecord::read_for(version, &mut data)?;
        if records.last().is_some_and(|last| last.key >= record.key) {
            return Err(SstError::KeyOrder);
        }
        records.push(record);
    }
    if !data.is_empty() {
        return Err(SstError::Format("trailing bytes after data block records"));
    }
    Ok(records)
}
