//! Checks ordered block key bounds and exact coverage of the data region.

use std::ops::Range;

use bytes::{Buf, BufMut, Bytes};

use super::footer::VERSION_V2;
use super::{MAX_SST_BYTES, SST_BLOCK_TARGET, SstError, block, record, wire};

// The writer starts a new block only when the next key would cross the target.
// Every pair of consecutive blocks therefore consumes at least one target.
const MAX_BLOCKS: usize = 2 * (MAX_SST_BYTES / SST_BLOCK_TARGET) + 1;
const V1_FIXED_BLOCK_BYTES: usize = 2 + 2 + 8 + 4 + 4 + 4 + wire::CRC_BYTES;
const V2_FIXED_BLOCK_BYTES: usize = V1_FIXED_BLOCK_BYTES + 8;
pub(super) const INDEX_OVERHEAD: usize = size_of::<u32>() + wire::CRC_BYTES;

const fn fixed_block_bytes(version: u16) -> usize {
    if version == VERSION_V2 {
        V2_FIXED_BLOCK_BYTES
    } else {
        V1_FIXED_BLOCK_BYTES
    }
}

pub(super) struct BlockMeta {
    pub(super) first: Bytes,
    pub(super) last: Bytes,
    pub(super) range: Range<usize>,
    pub(super) raw_len: usize,
    pub(super) records: usize,
    pub(super) checksum: u32,
    pub(super) min_expires_at_us: u64,
}

impl BlockMeta {
    fn append(&self, version: u16, output: &mut Vec<u8>) -> Result<(), SstError> {
        record::append_key(output, &self.first)?;
        record::append_key(output, &self.last)?;
        output.put_u64_le(self.range.start as u64);
        output.put_u32_le(wire::u32_len(self.range.len())?);
        output.put_u32_le(wire::u32_len(self.raw_len)?);
        output.put_u32_le(wire::u32_len(self.records)?);
        output.put_u32_le(self.checksum);
        if version == VERSION_V2 {
            output.put_u64_le(self.min_expires_at_us);
        }
        Ok(())
    }

    fn read(version: u16, input: &mut Bytes) -> Result<Self, SstError> {
        let first = record::read_key(input)?;
        let last = record::read_key(input)?;
        let offset = usize::try_from(input.try_get_u64_le()?)
            .map_err(|_| SstError::Format("data block offset overflow"))?;
        let stored_len = input.try_get_u32_le()? as usize;
        let end = offset
            .checked_add(stored_len)
            .ok_or(SstError::Format("data block range overflow"))?;
        let raw_len = input.try_get_u32_le()? as usize;
        let records = input.try_get_u32_le()? as usize;
        let checksum = input.try_get_u32_le()?;
        let min_expires_at_us = if version == VERSION_V2 {
            input.try_get_u64_le()?
        } else {
            0
        };
        block::validate_sizes(version, stored_len, raw_len, records)?;
        if first > last || (first == last) != (records == 1) {
            return Err(SstError::Format("invalid block key bounds"));
        }
        Ok(Self {
            first,
            last,
            range: offset..end,
            raw_len,
            records,
            checksum,
            min_expires_at_us,
        })
    }
}

pub(super) struct BlockIndex {
    pub(super) blocks: Vec<BlockMeta>,
    pub(super) records: usize,
}

impl BlockIndex {
    pub(super) fn read(
        version: u16,
        section: Bytes,
        data_end: usize,
        checksum: u32,
    ) -> Result<Self, SstError> {
        let mut data = wire::checked_section(section, "index", Some(checksum))?;
        let count = data.try_get_u32_le()? as usize;
        let min_entry_bytes = fixed_block_bytes(version);
        if !(1..=MAX_BLOCKS).contains(&count) || count > data.len() / min_entry_bytes {
            return Err(SstError::Format("invalid number of blocks"));
        }
        let mut blocks = Vec::<BlockMeta>::with_capacity(count);
        let mut end = 0;
        let mut records = 0;
        let mut raw_len = 0;
        for _ in 0..count {
            let next = BlockMeta::read(version, &mut data)?;
            if next.range.start != end
                || next.range.end > data_end
                || blocks.last().is_some_and(|prev| prev.last >= next.first)
            {
                return Err(SstError::Format("unordered or overlapping block metadata"));
            }
            raw_len += next.raw_len;
            if raw_len > MAX_SST_BYTES {
                return Err(SstError::SizeLimit {
                    section: "uncompressed table",
                    limit: MAX_SST_BYTES,
                });
            }
            end = next.range.end;
            records += next.records;
            blocks.push(next);
        }
        if end != data_end || !data.is_empty() {
            return Err(SstError::Format(
                "index does not cover the data region exactly",
            ));
        }
        Ok(Self { blocks, records })
    }

    pub(super) fn candidate(&self, key: &[u8]) -> Option<(usize, &BlockMeta)> {
        let index = self
            .blocks
            .partition_point(|block| block.last.as_ref() < key);
        self.blocks
            .get(index)
            .filter(|block| block.first.as_ref() <= key)
            .map(|block| (index, block))
    }
}

pub(super) const fn encoded_entry_len(version: u16, first: usize, last: usize) -> usize {
    fixed_block_bytes(version) + first + last
}

pub(super) fn append(
    version: u16,
    blocks: &[BlockMeta],
    output: &mut Vec<u8>,
) -> Result<u32, SstError> {
    let start = output.len();
    output.put_u32_le(wire::u32_len(blocks.len())?);
    for block in blocks {
        block.append(version, output)?;
    }
    Ok(wire::append_checksum(output, start))
}
