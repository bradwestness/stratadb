//! STJX footer and checksummed physical extents for a sealed journal segment.

use std::io::{self, BufReader, Read, Seek, SeekFrom, Write};
use std::ops::Range;

use bytes::Buf;
use strata_substrate::{LogError, LogPosition};

use crate::journal::crc32c::crc32c_append;

use super::control::CONTROL_RECORD_BYTES;

const MAGIC: [u8; 4] = *b"STJX";
const VERSION: u8 = 1;
const VERSION_WITH_DIGESTS: u8 = 2;
const EXTENT_BYTES: usize = 40;
const DIGEST_BYTES: usize = 32;
const CHECKSUM_OFFSET: usize = 28;
const MAX_INDEX_BYTES: usize = 64 * 1024 * 1024;

/// Encoded length of the footer after the variable-length extent table.
pub const SEGMENT_FOOTER_BYTES: usize = 32;
/// Maximum number of extents in one sealed segment's 64 MiB index.
pub const MAX_INDEX_EXTENTS: usize = MAX_INDEX_BYTES / EXTENT_BYTES;
pub(crate) const MAX_CHECKED_EXTENTS: usize = MAX_INDEX_BYTES / (EXTENT_BYTES + DIGEST_BYTES);

/// A physically contiguous run of records for one partition.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct JournalExtent {
    pub partition_id: u64,
    pub min_position: LogPosition,
    pub max_position: LogPosition,
    pub byte_offset: u64,
    pub byte_len: u64,
}

impl JournalExtent {
    fn encode(self) -> [u8; EXTENT_BYTES] {
        let fields = [
            self.partition_id,
            self.min_position.0,
            self.max_position.0,
            self.byte_offset,
            self.byte_len,
        ];
        let mut raw = [0; EXTENT_BYTES];
        for (slot, field) in raw.as_chunks_mut::<8>().0.iter_mut().zip(fields) {
            *slot = field.to_le_bytes();
        }
        raw
    }

    fn decode(raw: &[u8; EXTENT_BYTES]) -> Self {
        let mut fields = raw.as_slice();
        Self {
            partition_id: fields.get_u64_le(),
            min_position: LogPosition(fields.get_u64_le()),
            max_position: LogPosition(fields.get_u64_le()),
            byte_offset: fields.get_u64_le(),
            byte_len: fields.get_u64_le(),
        }
    }

    fn validate_at(self, expected_offset: u64, footer: IndexFooter) -> Result<u64, LogError> {
        if self.byte_offset != expected_offset
            || self.byte_len < footer.min_extent_len()
            || self.min_position > self.max_position
        {
            return Err(corrupt("invalid extent or non-contiguous record coverage"));
        }
        self.byte_offset
            .checked_add(self.byte_len)
            .filter(|end| *end <= footer.index_offset)
            .ok_or_else(|| corrupt("extent extends past the record area"))
    }
}

/// A validated segment index in physical record order.
#[derive(Debug, PartialEq, Eq)]
pub struct SegmentIndex {
    record_bytes: Range<u64>,
    extents: Vec<JournalExtent>,
    digests: Option<Vec<[u8; DIGEST_BYTES]>>,
}

impl SegmentIndex {
    /// Builds an index whose extents cover the entire record area exactly once.
    pub fn new(record_bytes: Range<u64>, extents: Vec<JournalExtent>) -> Result<Self, LogError> {
        Self::build(record_bytes, extents, None)
    }

    #[cfg(any(feature = "shared-journal", test))]
    pub(crate) fn with_digests(
        record_bytes: Range<u64>,
        extents: Vec<JournalExtent>,
        digests: Vec<[u8; DIGEST_BYTES]>,
    ) -> Result<Self, LogError> {
        if extents.len() != digests.len() {
            return Err(corrupt("missing extent digests"));
        }
        Self::build(record_bytes, extents, Some(digests))
    }

    fn build(
        record_bytes: Range<u64>,
        extents: Vec<JournalExtent>,
        digests: Option<Vec<[u8; DIGEST_BYTES]>>,
    ) -> Result<Self, LogError> {
        let footer = IndexFooter::for_extents(record_bytes.end, extents.len(), digests.is_some())?;
        footer
            .footer_offset()?
            .checked_add(SEGMENT_FOOTER_BYTES as u64)
            .ok_or_else(|| corrupt("sealed segment length overflow"))?;
        let end = extents
            .iter()
            .try_fold(record_bytes.start, |offset, extent| {
                extent.validate_at(offset, footer)
            })?;
        require_end(end, record_bytes.end)?;
        Ok(Self {
            record_bytes,
            extents,
            digests,
        })
    }

    /// The byte range occupied by journal records, excluding headers and the index.
    #[must_use]
    pub fn record_bytes(&self) -> Range<u64> {
        self.record_bytes.clone()
    }

    /// The per-partition runs in their physical order in this segment.
    #[must_use]
    pub fn extents(&self) -> &[JournalExtent] {
        &self.extents
    }

    #[cfg(any(feature = "shared-journal", test))]
    pub(crate) fn checked_extents(
        &self,
    ) -> Result<impl DoubleEndedIterator<Item = (&JournalExtent, &[u8; DIGEST_BYTES])>, LogError>
    {
        let digests = self
            .digests
            .as_ref()
            .ok_or_else(|| corrupt("missing extent digests"))?;
        Ok(self.extents.iter().zip(digests))
    }

    /// Writes the extent table and footer to a sink positioned at the end of the records.
    /// Use a buffered sink for file I/O and sync the completed segment before making it visible.
    pub fn write_to(&self, sink: &mut impl Write) -> Result<(), LogError> {
        self.write_checksummed(sink).map(|_| ())
    }

    pub(crate) fn write_checksummed(&self, sink: &mut impl Write) -> Result<u32, LogError> {
        let footer = IndexFooter::for_extents(
            self.record_bytes.end,
            self.extents.len(),
            self.digests.is_some(),
        )?;
        let mut checksum = 0;
        for (index, extent) in self.extents.iter().enumerate() {
            let raw = extent.encode();
            write_bytes(sink, &raw)?;
            checksum = crc32c_append(checksum, &raw);
            if let Some(digests) = &self.digests {
                let digest = &digests[index];
                write_bytes(sink, digest)?;
                checksum = crc32c_append(checksum, digest);
            }
        }
        let raw = footer.encode(checksum);
        write_bytes(sink, &raw)?;
        Ok((&raw[CHECKSUM_OFFSET..]).get_u32_le())
    }

    /// Reads a sealed segment's index without reading the journal records.
    /// The caller supplies the file offset at which the segment's first record would begin.
    pub fn read_from(
        source: &mut (impl Read + Seek),
        records_start: u64,
    ) -> Result<Self, LogError> {
        Self::read_checked(source, records_start, None)
    }

    pub(crate) fn read_checked(
        source: &mut (impl Read + Seek),
        records_start: u64,
        expected_checksum: Option<u32>,
    ) -> Result<Self, LogError> {
        let mut source = BufReader::new(source);
        let file_len = source
            .seek(SeekFrom::End(0))
            .map_err(|err| LogError::Io(format!("seek to STJX segment end: {err}")))?;
        let footer_offset = file_len
            .checked_sub(SEGMENT_FOOTER_BYTES as u64)
            .ok_or_else(|| corrupt("missing footer"))?;
        source
            .seek(SeekFrom::Start(footer_offset))
            .map_err(|err| LogError::Io(format!("seek to STJX footer: {err}")))?;
        let raw = read_exact(&mut source)?;
        let footer = IndexFooter::decode(&raw, records_start, footer_offset)?;
        let stored_checksum = (&raw[CHECKSUM_OFFSET..]).get_u32_le();
        if let Some(expected) = expected_checksum {
            if !footer.has_digests {
                return Err(corrupt("sealed segment index is missing extent digests"));
            }
            if stored_checksum != expected {
                return Err(corrupt("checksum does not match the segment header"));
            }
        }
        source
            .seek(SeekFrom::Start(footer.index_offset))
            .map_err(|err| LogError::Io(format!("seek to STJX extent table: {err}")))?;
        let (index, checksum) = read_extents(&mut source, records_start, footer)?;
        if stored_checksum != crc32c_append(checksum, &raw[..CHECKSUM_OFFSET]) {
            return Err(corrupt("CRC32C mismatch"));
        }
        Ok(index)
    }
}

fn read_extents(
    source: &mut impl Read,
    start: u64,
    footer: IndexFooter,
) -> Result<(SegmentIndex, u32), LogError> {
    let mut extents = allocate_table(footer.entry_count)?;
    let mut digests = footer
        .has_digests
        .then(|| allocate_table(footer.entry_count))
        .transpose()?;
    let mut offset = start;
    let mut checksum = 0;
    for _ in 0..footer.entry_count {
        let raw = read_exact(source)?;
        let extent = JournalExtent::decode(&raw);
        offset = extent.validate_at(offset, footer)?;
        extents.push(extent);
        checksum = crc32c_append(checksum, &raw);
        if let Some(digests) = &mut digests {
            let digest = read_exact(source)?;
            checksum = crc32c_append(checksum, &digest);
            digests.push(digest);
        }
    }
    require_end(offset, footer.index_offset)?;
    let index = SegmentIndex {
        record_bytes: start..footer.index_offset,
        extents,
        digests,
    };
    Ok((index, checksum))
}

fn allocate_table<T>(count: u32) -> Result<Vec<T>, LogError> {
    let mut table = Vec::new();
    table
        .try_reserve_exact(count as usize)
        .map_err(|err| LogError::Io(format!("allocate STJX index: {err}")))?;
    Ok(table)
}

#[derive(Clone, Copy)]
struct IndexFooter {
    index_offset: u64,
    entry_count: u32,
    has_digests: bool,
}

impl IndexFooter {
    fn for_extents(
        index_offset: u64,
        entry_count: usize,
        has_digests: bool,
    ) -> Result<Self, LogError> {
        let limit = if has_digests {
            MAX_CHECKED_EXTENTS
        } else {
            MAX_INDEX_EXTENTS
        };
        if entry_count > limit {
            return Err(corrupt("extent table exceeds format limit"));
        }
        let entry_count =
            u32::try_from(entry_count).map_err(|_| corrupt("invalid extent count"))?;
        Ok(Self {
            index_offset,
            entry_count,
            has_digests,
        })
    }

    fn index_len(self) -> u64 {
        let row_len = EXTENT_BYTES + usize::from(self.has_digests) * DIGEST_BYTES;
        u64::from(self.entry_count) * row_len as u64
    }

    fn footer_offset(self) -> Result<u64, LogError> {
        self.index_offset
            .checked_add(self.index_len())
            .ok_or_else(|| corrupt("index offset overflow"))
    }

    fn encode(self, index_checksum: u32) -> [u8; SEGMENT_FOOTER_BYTES] {
        let mut raw = [0; SEGMENT_FOOTER_BYTES];
        raw[..4].copy_from_slice(&MAGIC);
        raw[4] = if self.has_digests {
            VERSION_WITH_DIGESTS
        } else {
            VERSION
        };
        raw[8..16].copy_from_slice(&self.index_offset.to_le_bytes());
        raw[16..24].copy_from_slice(&self.index_len().to_le_bytes());
        raw[24..28].copy_from_slice(&self.entry_count.to_le_bytes());
        let checksum = crc32c_append(index_checksum, &raw[..CHECKSUM_OFFSET]);
        raw[CHECKSUM_OFFSET..].copy_from_slice(&checksum.to_le_bytes());
        raw
    }

    fn decode(
        raw: &[u8; SEGMENT_FOOTER_BYTES],
        records_start: u64,
        footer_offset: u64,
    ) -> Result<Self, LogError> {
        if raw[..4] != MAGIC
            || !matches!(raw[4], VERSION | VERSION_WITH_DIGESTS)
            || raw[5..8] != [0; 3]
        {
            return Err(corrupt("invalid footer magic, version or reserved fields"));
        }
        let mut fields = &raw[8..CHECKSUM_OFFSET];
        let index_offset = fields.get_u64_le();
        let index_len = fields.get_u64_le();
        let has_digests = raw[4] == VERSION_WITH_DIGESTS;
        let footer = Self::for_extents(index_offset, fields.get_u32_le() as usize, has_digests)?;
        if index_offset < records_start
            || index_len != footer.index_len()
            || footer.footer_offset()? != footer_offset
        {
            return Err(corrupt("extent table does not match the footer"));
        }
        footer.validate_count(index_offset - records_start)?;
        Ok(footer)
    }

    fn validate_count(self, record_len: u64) -> Result<(), LogError> {
        if u64::from(self.entry_count) > record_len / self.min_extent_len() {
            return Err(corrupt("extent count exceeds the record area length"));
        }
        Ok(())
    }

    fn min_extent_len(self) -> u64 {
        if self.has_digests {
            CONTROL_RECORD_BYTES as u64
        } else {
            1
        }
    }
}

fn require_end(end: u64, expected: u64) -> Result<(), LogError> {
    if end != expected {
        return Err(corrupt("extent table does not cover the record area"));
    }
    Ok(())
}

fn read_exact<const N: usize>(source: &mut impl Read) -> Result<[u8; N], LogError> {
    let mut raw = [0; N];
    source
        .read_exact(&mut raw)
        .map_err(|err| read_error(&err))?;
    Ok(raw)
}

fn corrupt(reason: &str) -> LogError {
    LogError::Corrupt(format!("STJX {reason}"))
}

fn read_error(error: &io::Error) -> LogError {
    if error.kind() == io::ErrorKind::UnexpectedEof {
        return corrupt("truncated index or footer");
    }
    LogError::Io(format!("read STJX: {error}"))
}

fn write_bytes(sink: &mut impl Write, raw: &[u8]) -> Result<(), LogError> {
    sink.write_all(raw)
        .map_err(|err| LogError::Io(format!("write STJX: {err}")))
}

#[cfg(test)]
mod tests;
