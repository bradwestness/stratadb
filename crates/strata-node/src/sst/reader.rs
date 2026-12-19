//! Point lookups over a validated immutable table.

use std::ops::RangeInclusive;

use bytes::Bytes;

use super::{
    SstError, SstRecord, block,
    bloom::Bloom,
    footer::Footer,
    index::{BlockIndex, BlockMeta},
};

/// Reads an immutable table. Opening validates one block at a time and retains encoded bytes.
pub struct SstReader {
    bytes: Bytes,
    index: BlockIndex,
    bloom: Bloom,
}

impl SstReader {
    pub fn open(bytes: Bytes) -> Result<Self, SstError> {
        let footer = Footer::read(&bytes)?;
        let data_end = footer.index.range.start;
        let index = BlockIndex::read(
            bytes.slice(footer.index.range),
            data_end,
            footer.index.checksum,
        )?;
        let bloom = Bloom::decode(
            bytes.slice(footer.filter.range),
            index.records,
            footer.filter.checksum,
        )?;
        let reader = Self {
            bytes,
            index,
            bloom,
        };
        for meta in &reader.index.blocks {
            reader.validate_block(meta)?;
        }
        Ok(reader)
    }

    /// Returns the record for a full stored key, including a tombstone when present.
    pub fn get(&self, key: &[u8]) -> Result<Option<SstRecord>, SstError> {
        let Some(block) = self.index.candidate(key) else {
            return Ok(None);
        };
        if !self.bloom.may_contain(key) {
            return Ok(None);
        }
        let records = self.decode(block)?;
        Ok(records
            .binary_search_by(|record| record.key.as_ref().cmp(key))
            .ok()
            .and_then(|found| records.into_iter().nth(found)))
    }

    /// Number of indexed records, including tombstones.
    #[must_use]
    pub const fn record_count(&self) -> usize {
        self.index.records
    }

    /// Number of independently compressed data blocks.
    #[must_use]
    pub fn block_count(&self) -> usize {
        self.index.blocks.len()
    }

    /// Full stored-key range of the indicated block, with both endpoints included.
    #[must_use]
    pub fn block_keys(&self, index: usize) -> Option<RangeInclusive<&[u8]>> {
        self.index
            .blocks
            .get(index)
            .map(|meta| meta.first.as_ref()..=meta.last.as_ref())
    }

    /// Decodes all records from one validated block.
    pub fn read_block(&self, index: usize) -> Result<Option<Vec<SstRecord>>, SstError> {
        self.index
            .blocks
            .get(index)
            .map(|meta| self.decode(meta))
            .transpose()
    }

    fn decode(&self, meta: &BlockMeta) -> Result<Vec<SstRecord>, SstError> {
        block::decode(
            self.bytes.slice(meta.range.clone()),
            meta.raw_len,
            meta.records,
            meta.checksum,
        )
    }

    fn validate_block(&self, meta: &BlockMeta) -> Result<(), SstError> {
        let records = self.decode(meta)?;
        if records.first().map(|entry| &entry.key) != Some(&meta.first)
            || records.last().map(|entry| &entry.key) != Some(&meta.last)
        {
            return Err(SstError::Format(
                "data block does not match the indexed key bounds",
            ));
        }
        if records
            .iter()
            .any(|record| !self.bloom.may_contain(&record.key))
        {
            return Err(SstError::Format("filter excludes a stored key"));
        }
        Ok(())
    }
}
