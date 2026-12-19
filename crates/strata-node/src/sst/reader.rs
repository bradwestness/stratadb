//! Point lookups over a validated immutable table.

use std::ops::RangeInclusive;

use bytes::Bytes;
use strata_substrate::{Epoch, LogPosition};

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
    max_position: LogPosition,
    max_epoch: Epoch,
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
        let mut reader = Self {
            bytes,
            index,
            bloom,
            max_position: LogPosition(0),
            max_epoch: Epoch(0),
        };
        for meta in &reader.index.blocks {
            let (position, epoch) = reader.validate_block(meta)?;
            reader.max_position = reader.max_position.max(position);
            reader.max_epoch = reader.max_epoch.max(epoch);
        }
        Ok(reader)
    }

    /// Checks both version bounds for all records in the table.
    pub(super) fn fits_prefix(&self, position: LogPosition, epoch: Epoch) -> bool {
        self.max_position <= position && self.max_epoch <= epoch
    }

    /// Returns the record for a full stored key, including a tombstone when present.
    pub fn get(&self, key: &[u8]) -> Result<Option<SstRecord>, SstError> {
        let Some((_, block)) = self.lookup_block(key) else {
            return Ok(None);
        };
        Ok(find(&self.decode(block)?, key))
    }

    pub(super) fn lookup_block(&self, key: &[u8]) -> Option<(usize, &BlockMeta)> {
        self.index
            .candidate(key)
            .filter(|_| self.bloom.may_contain(key))
    }

    pub(super) fn retained_bytes(&self) -> usize {
        size_of::<Self>() + self.bytes.len() + self.index.blocks.capacity() * size_of::<BlockMeta>()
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

    /// Inclusive bounds of the validated full stored keys in the table.
    #[must_use]
    pub fn key_bounds(&self) -> Option<RangeInclusive<&[u8]>> {
        let first = self.index.blocks.first()?;
        let last = self.index.blocks.last()?;
        Some(first.first.as_ref()..=last.last.as_ref())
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

    pub(super) fn decode(&self, meta: &BlockMeta) -> Result<Vec<SstRecord>, SstError> {
        block::decode(
            self.bytes.slice(meta.range.clone()),
            meta.raw_len,
            meta.records,
            meta.checksum,
        )
    }

    fn validate_block(&self, meta: &BlockMeta) -> Result<(LogPosition, Epoch), SstError> {
        let records = self.decode(meta)?;
        if records.first().map(|entry| &entry.key) != Some(&meta.first)
            || records.last().map(|entry| &entry.key) != Some(&meta.last)
        {
            return Err(SstError::Format(
                "data block does not match the indexed key bounds",
            ));
        }
        let mut max_position = LogPosition(0);
        let mut max_epoch = Epoch(0);
        for record in &records {
            if !self.bloom.may_contain(&record.key) {
                return Err(SstError::Format("filter excludes a stored key"));
            }
            max_position = max_position.max(record.version.position);
            max_epoch = max_epoch.max(record.version.epoch);
        }
        Ok((max_position, max_epoch))
    }
}

pub(super) fn find(records: &[SstRecord], key: &[u8]) -> Option<SstRecord> {
    let found = records
        .binary_search_by(|record| record.key.as_ref().cmp(key))
        .ok()?;
    Some(records[found].clone())
}
