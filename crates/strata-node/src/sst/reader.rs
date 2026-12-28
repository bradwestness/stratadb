//! Point lookups over a validated immutable table.

use std::ops::RangeInclusive;

use bytes::Bytes;
use strata_substrate::{Epoch, LogPosition};

use crate::doc::ttl::combine_min_expires_at;

use super::{
    SstError, SstRecord, block,
    bloom::Bloom,
    footer::{Footer, VERSION_V2},
    index::{BlockIndex, BlockMeta},
};

/// Reads an immutable table. Opening validates one block at a time and retains encoded bytes.
pub struct SstReader {
    version: u16,
    bytes: Bytes,
    index: BlockIndex,
    bloom: Bloom,
    max_position: LogPosition,
    max_epoch: Epoch,
    max_version: (Epoch, LogPosition),
    min_expires_at_us: Option<u64>,
}

impl SstReader {
    pub fn open(bytes: Bytes) -> Result<Self, SstError> {
        let footer = Footer::read(&bytes)?;
        let version = footer.version;
        let data_end = footer.index.range.start;
        let index = BlockIndex::read(
            version,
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
            version,
            bytes,
            index,
            bloom,
            max_position: LogPosition(0),
            max_epoch: Epoch(0),
            max_version: (Epoch(0), LogPosition(0)),
            min_expires_at_us: None,
        };
        let mut min_expires_at = 0_u64;
        for meta in &reader.index.blocks {
            let (position, epoch, version) = reader.validate_block(meta)?;
            reader.max_position = reader.max_position.max(position);
            reader.max_epoch = reader.max_epoch.max(epoch);
            reader.max_version = reader.max_version.max(version);
            min_expires_at = combine_min_expires_at(min_expires_at, meta.min_expires_at_us);
        }
        reader.min_expires_at_us = (min_expires_at != 0).then_some(min_expires_at);
        Ok(reader)
    }

    /// Returns the SST format version (`1` or `2`).
    #[must_use]
    pub const fn format_version(&self) -> u16 {
        self.version
    }

    /// Returns the minimum nonzero `expires_at_us` across all live records in the table, if any.
    #[must_use]
    pub const fn min_expires_at_us(&self) -> Option<u64> {
        self.min_expires_at_us
    }

    /// Returns the minimum nonzero `expires_at_us` recorded for data block `index`, if any.
    #[must_use]
    pub fn block_min_expires_at_us(&self, index: usize) -> Option<u64> {
        self.index
            .blocks
            .get(index)
            .and_then(|meta| (meta.min_expires_at_us != 0).then_some(meta.min_expires_at_us))
    }

    /// Checks whether all records in this table fit within the manifest's applied prefix.
    ///
    /// Non-split partitions enforce both `max_position <= position` and `max_epoch <= epoch`
    /// independently. Split-child partitions (`has_split_lineage == true`) inherit ancestor records
    /// whose `(epoch < writer_epoch, parent_position)` versions are preserved even after local
    /// compaction rewrites, so local child tables are checked lexicographically while unrewritten
    /// inherited tables require `max_epoch < epoch`.
    pub(super) fn fits_manifest_prefix(
        &self,
        position: LogPosition,
        epoch: Epoch,
        is_local: bool,
        has_split_lineage: bool,
    ) -> bool {
        if !is_local {
            return self.max_epoch < epoch;
        }
        if has_split_lineage {
            return self.max_version <= (epoch, position);
        }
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
            self.version,
            self.bytes.slice(meta.range.clone()),
            meta.raw_len,
            meta.records,
            meta.checksum,
        )
    }

    fn validate_block(
        &self,
        meta: &BlockMeta,
    ) -> Result<(LogPosition, Epoch, (Epoch, LogPosition)), SstError> {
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
        let mut max_version = (Epoch(0), LogPosition(0));
        let mut computed_min_expires = 0_u64;
        for record in &records {
            if !self.bloom.may_contain(&record.key) {
                return Err(SstError::Format("filter excludes a stored key"));
            }
            max_position = max_position.max(record.version.position);
            max_epoch = max_epoch.max(record.version.epoch);
            max_version = max_version.max((record.version.epoch, record.version.position));
            if self.version == VERSION_V2 && record.value.is_some() {
                computed_min_expires =
                    combine_min_expires_at(computed_min_expires, record.expiry.expires_at_us);
            }
        }
        if self.version == VERSION_V2 && computed_min_expires != meta.min_expires_at_us {
            return Err(SstError::Format(
                "data block min_expires_at_us does not match indexed metadata",
            ));
        }
        Ok((max_position, max_epoch, max_version))
    }
}

pub(super) fn find(records: &[SstRecord], key: &[u8]) -> Option<SstRecord> {
    let found = records
        .binary_search_by(|record| record.key.as_ref().cmp(key))
        .ok()?;
    Some(records[found].clone())
}
