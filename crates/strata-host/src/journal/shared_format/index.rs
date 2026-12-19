//! STJX footer and checksummed physical extents for a sealed journal segment.

use std::io::{self, BufReader, Read, Seek, SeekFrom, Write};
use std::ops::Range;

use bytes::Buf;
use strata_substrate::{LogError, LogPosition};

use crate::journal::crc32c::crc32c_append;

const MAGIC: [u8; 4] = *b"STJX";
const VERSION: u8 = 1;
const EXTENT_BYTES: usize = 40;
const CHECKSUM_OFFSET: usize = 28;

/// Encoded length of the footer after the variable-length extent table.
pub const SEGMENT_FOOTER_BYTES: usize = 32;
/// Maximum number of extents in one sealed segment's 64 MiB index.
pub const MAX_INDEX_EXTENTS: usize = (64 * 1024 * 1024) / EXTENT_BYTES;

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

    fn validate_at(self, expected_offset: u64, index_offset: u64) -> Result<u64, LogError> {
        if self.byte_offset != expected_offset
            || self.byte_len == 0
            || self.min_position > self.max_position
        {
            return Err(corrupt("invalid extent or non-contiguous record coverage"));
        }
        self.byte_offset
            .checked_add(self.byte_len)
            .filter(|end| *end <= index_offset)
            .ok_or_else(|| corrupt("extent extends past the record area"))
    }
}

/// A validated segment index in physical record order.
#[derive(Debug, PartialEq, Eq)]
pub struct SegmentIndex {
    record_bytes: Range<u64>,
    extents: Vec<JournalExtent>,
}

impl SegmentIndex {
    /// Builds an index whose extents cover the entire record area exactly once.
    pub fn new(record_bytes: Range<u64>, extents: Vec<JournalExtent>) -> Result<Self, LogError> {
        IndexFooter::for_extents(record_bytes.end, extents.len())?
            .footer_offset()?
            .checked_add(SEGMENT_FOOTER_BYTES as u64)
            .ok_or_else(|| corrupt("sealed segment length overflow"))?;
        let end = extents
            .iter()
            .try_fold(record_bytes.start, |offset, extent| {
                extent.validate_at(offset, record_bytes.end)
            })?;
        require_end(end, record_bytes.end)?;
        Ok(Self {
            record_bytes,
            extents,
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

    /// Writes the extent table and footer to a sink positioned at the end of the records.
    /// Use a buffered sink for file I/O and sync the completed segment before making it visible.
    pub fn write_to(&self, sink: &mut impl Write) -> Result<(), LogError> {
        let footer = IndexFooter::for_extents(self.record_bytes.end, self.extents.len())?;
        let mut checksum = 0;
        for extent in &self.extents {
            let raw = extent.encode();
            write_bytes(sink, &raw)?;
            checksum = crc32c_append(checksum, &raw);
        }
        write_bytes(sink, &footer.encode(checksum))
    }

    /// Reads a sealed segment's index without reading the journal records.
    /// The caller supplies the file offset at which the segment's first record would begin.
    pub fn read_from(
        source: &mut (impl Read + Seek),
        records_start: u64,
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
        source
            .seek(SeekFrom::Start(footer.index_offset))
            .map_err(|err| LogError::Io(format!("seek to STJX extent table: {err}")))?;
        let (extents, checksum) = read_extents(&mut source, records_start, footer)?;
        if (&raw[CHECKSUM_OFFSET..]).get_u32_le()
            != crc32c_append(checksum, &raw[..CHECKSUM_OFFSET])
        {
            return Err(corrupt("CRC32C mismatch"));
        }
        Ok(Self {
            record_bytes: records_start..footer.index_offset,
            extents,
        })
    }
}

fn read_extents(
    source: &mut impl Read,
    start: u64,
    footer: IndexFooter,
) -> Result<(Vec<JournalExtent>, u32), LogError> {
    let mut extents = Vec::new();
    extents
        .try_reserve_exact(footer.entry_count as usize)
        .map_err(|err| LogError::Io(format!("allocate STJX extents: {err}")))?;
    let mut offset = start;
    let mut checksum = 0;
    for _ in 0..footer.entry_count {
        let raw = read_exact(source)?;
        let extent = JournalExtent::decode(&raw);
        offset = extent.validate_at(offset, footer.index_offset)?;
        extents.push(extent);
        checksum = crc32c_append(checksum, &raw);
    }
    require_end(offset, footer.index_offset)?;
    Ok((extents, checksum))
}

#[derive(Clone, Copy)]
struct IndexFooter {
    index_offset: u64,
    entry_count: u32,
}

impl IndexFooter {
    fn for_extents(index_offset: u64, entry_count: usize) -> Result<Self, LogError> {
        if entry_count > MAX_INDEX_EXTENTS {
            return Err(corrupt("extent table exceeds format limit"));
        }
        let entry_count =
            u32::try_from(entry_count).map_err(|_| corrupt("invalid extent count"))?;
        Ok(Self {
            index_offset,
            entry_count,
        })
    }

    fn index_len(self) -> u64 {
        u64::from(self.entry_count) * EXTENT_BYTES as u64
    }

    fn footer_offset(self) -> Result<u64, LogError> {
        self.index_offset
            .checked_add(self.index_len())
            .ok_or_else(|| corrupt("index offset overflow"))
    }

    fn encode(self, index_checksum: u32) -> [u8; SEGMENT_FOOTER_BYTES] {
        let mut raw = [0; SEGMENT_FOOTER_BYTES];
        raw[..4].copy_from_slice(&MAGIC);
        raw[4] = VERSION;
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
        if raw[..4] != MAGIC || raw[4] != VERSION || raw[5..8] != [0; 3] {
            return Err(corrupt("invalid footer magic, version or reserved fields"));
        }
        let mut fields = &raw[8..CHECKSUM_OFFSET];
        let index_offset = fields.get_u64_le();
        let index_len = fields.get_u64_le();
        let footer = Self::for_extents(index_offset, fields.get_u32_le() as usize)?;
        if index_offset < records_start
            || index_len != footer.index_len()
            || footer.footer_offset()? != footer_offset
        {
            return Err(corrupt("extent table does not match the footer"));
        }
        if u64::from(footer.entry_count) > index_offset - records_start {
            return Err(corrupt("extent count exceeds the record area length"));
        }
        Ok(footer)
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
