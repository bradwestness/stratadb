//! Assembles a create-sized table from a strictly sorted stream of records.

use bytes::Bytes;

use crate::doc::ttl::combine_min_expires_at;

use super::{
    MAX_SST_BYTES, SST_BLOCK_TARGET, SstError, SstRecord,
    block::{self, EncodedBlock},
    bloom::{Bloom, KeyHash},
    footer::{FOOTER_BYTES, Footer, MetadataHandle, VERSION_V2},
    index::{self, BlockMeta},
};

/// Builds one immutable table. Supply each full stored key once, in ascending order.
pub struct SstBuilder {
    version: u16,
    data: Vec<u8>,
    blocks: Vec<BlockMeta>,
    index_entry_bytes: usize,
    pending: PendingBlock,
    hashes: Vec<KeyHash>,
    raw_bytes: usize,
}

impl Default for SstBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl SstBuilder {
    #[must_use]
    pub fn new() -> Self {
        Self::with_version(VERSION_V2)
    }

    #[cfg(test)]
    #[must_use]
    pub(crate) fn new_v1() -> Self {
        Self::with_version(super::footer::VERSION_V1)
    }

    fn with_version(version: u16) -> Self {
        Self {
            version,
            data: Vec::new(),
            blocks: Vec::new(),
            index_entry_bytes: 0,
            pending: PendingBlock::default(),
            hashes: Vec::new(),
            raw_bytes: 0,
        }
    }

    pub(super) const fn is_empty(&self) -> bool {
        self.hashes.is_empty()
    }

    /// Adds a sorted record. Size limits apply after verifying the record and key order.
    /// A size rejection leaves the accepted prefix ready to finalize.
    pub fn add(&mut self, record: &SstRecord) -> Result<(), SstError> {
        let len = record.encoded_len_for(self.version)?;
        let last = self
            .pending
            .last
            .as_ref()
            .or_else(|| self.blocks.last().map(|block| &block.last));
        if last.is_some_and(|last| last >= &record.key) {
            return Err(SstError::KeyOrder);
        }
        let raw_bytes = self.raw_bytes + len;
        require_size("uncompressed table", raw_bytes)?;
        let fixed_bytes = self.data.len()
            + self.index_entry_bytes
            + index::INDEX_OVERHEAD
            + Bloom::encoded_len(self.hashes.len() + 1)?
            + FOOTER_BYTES;
        if self.pending.needs_flush(len) {
            // A rejected record must leave the current block open for a smaller retry.
            let fixed_bytes = fixed_bytes + self.pending.prepare_flush(self.version)?;
            let mut next = PendingBlock::default();
            next.push(self.version, record, fixed_bytes)?;
            self.flush_block()?;
            self.pending = next;
        } else {
            self.pending.push(self.version, record, fixed_bytes)?;
        }
        self.hashes.push(KeyHash::new(&record.key));
        self.raw_bytes = raw_bytes;
        Ok(())
    }

    /// Finalizes a nonempty table ready for an immutable object-store create.
    pub fn finish(mut self) -> Result<Bytes, SstError> {
        if self.hashes.is_empty() {
            return Err(SstError::Format("empty table"));
        }
        self.flush_block()?;
        let index_start = self.data.len();
        let index_checksum = index::append(self.version, &self.blocks, &mut self.data)?;
        let filter_start = self.data.len();
        let filter_checksum = Bloom::append(&self.hashes, &mut self.data)?;
        let footer = Footer {
            version: self.version,
            index: MetadataHandle {
                range: index_start..filter_start,
                checksum: index_checksum,
            },
            filter: MetadataHandle {
                range: filter_start..self.data.len(),
                checksum: filter_checksum,
            },
        };
        footer.append(&mut self.data)?;
        Ok(Bytes::from(self.data))
    }

    fn flush_block(&mut self) -> Result<(), SstError> {
        let Some((metadata, encoded)) = self.pending.take_encoded(self.data.len())? else {
            return Ok(());
        };
        self.index_entry_bytes +=
            index::encoded_entry_len(self.version, metadata.first.len(), metadata.last.len());
        self.data.extend_from_slice(&encoded);
        self.blocks.push(metadata);
        Ok(())
    }
}

fn require_size(section: &'static str, bytes: usize) -> Result<(), SstError> {
    if bytes > MAX_SST_BYTES {
        return Err(SstError::SizeLimit {
            section,
            limit: MAX_SST_BYTES,
        });
    }
    Ok(())
}

#[derive(Default)]
struct PendingBlock {
    raw: Vec<u8>,
    encoded: Option<EncodedBlock>,
    first: Option<Bytes>,
    last: Option<Bytes>,
    records: usize,
    min_expires_at_us: u64,
}

impl PendingBlock {
    fn needs_flush(&self, incoming: usize) -> bool {
        !self.raw.is_empty() && self.raw.len() + incoming > SST_BLOCK_TARGET
    }

    fn prepare_flush(&mut self, version: u16) -> Result<usize, SstError> {
        let encoded = match &self.encoded {
            Some(encoded) => encoded,
            None => self.encoded.insert(block::compress(&self.raw)?),
        };
        Ok(encoded.bytes.len()
            + index::encoded_entry_len(
                version,
                self.first.as_ref().map_or(0, Bytes::len),
                self.last.as_ref().map_or(0, Bytes::len),
            ))
    }

    fn push(
        &mut self,
        version: u16,
        record: &SstRecord,
        fixed_bytes: usize,
    ) -> Result<(), SstError> {
        let key_len = record.key.len();
        let fixed_bytes = fixed_bytes
            + index::encoded_entry_len(
                version,
                self.first.as_ref().map_or(key_len, Bytes::len),
                key_len,
            );
        require_size("encoded table", fixed_bytes)?;
        let previous_len = self.raw.len();
        record.append_for(version, &mut self.raw)?;
        match encode_if_needed(&self.raw, fixed_bytes) {
            Ok(encoded) => self.encoded = encoded,
            Err(error) => {
                self.raw.truncate(previous_len);
                return Err(error);
            }
        }
        // Record keys may be slices of a much larger source block.
        let key = Bytes::copy_from_slice(&record.key);
        self.first.get_or_insert_with(|| key.clone());
        self.last = Some(key);
        self.records += 1;
        if version == VERSION_V2 && record.value.is_some() {
            self.min_expires_at_us =
                combine_min_expires_at(self.min_expires_at_us, record.expiry.expires_at_us);
        }
        Ok(())
    }

    fn take_encoded(&mut self, offset: usize) -> Result<Option<(BlockMeta, Vec<u8>)>, SstError> {
        let (Some(first), Some(last)) = (&self.first, &self.last) else {
            return Ok(None);
        };
        let EncodedBlock { bytes, checksum } = match self.encoded.take() {
            Some(encoded) => encoded,
            None => block::compress(&self.raw)?,
        };
        let meta = BlockMeta {
            first: first.clone(),
            last: last.clone(),
            range: offset..offset + bytes.len(),
            raw_len: self.raw.len(),
            records: self.records,
            checksum,
            min_expires_at_us: self.min_expires_at_us,
        };
        self.raw.clear();
        self.first = None;
        self.last = None;
        self.records = 0;
        self.min_expires_at_us = 0;
        Ok(Some((meta, bytes)))
    }
}

fn encode_if_needed(raw: &[u8], fixed_bytes: usize) -> Result<Option<EncodedBlock>, SstError> {
    if fixed_bytes + block::compressed_len_bound(raw.len()) <= MAX_SST_BYTES {
        return Ok(None);
    }
    let encoded = block::compress(raw)?;
    require_size("encoded table", fixed_bytes + encoded.bytes.len())?;
    Ok(Some(encoded))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compressed_size_can_fit_at_the_limit_when_the_bound_does_not() {
        let raw = vec![b'x'; SST_BLOCK_TARGET];
        let encoded = block::compress(&raw).unwrap();
        assert!(block::compressed_len_bound(raw.len()) > encoded.bytes.len());
        let fixed_bytes = MAX_SST_BYTES - encoded.bytes.len();

        assert_eq!(encode_if_needed(&raw, fixed_bytes).unwrap(), Some(encoded));
        assert!(matches!(
            encode_if_needed(&raw, fixed_bytes + 1),
            Err(SstError::SizeLimit {
                section: "encoded table",
                limit: MAX_SST_BYTES,
            })
        ));
    }
}
