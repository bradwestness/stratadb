use bytes::{Buf, BufMut, Bytes, BytesMut};
use strata_substrate::Epoch;

use super::ArchiveError;
use super::run::{INDEX_ENTRY_LEN, RunIndex, SegmentRun, checked_frame_header};
use crate::repl::crc32c;

const MAGIC: &[u8; 4] = b"STSG";
const TAIL_MAGIC: &[u8; 4] = b"GSTZ";
const VERSION_WORD: u32 = 1;
const HEADER_LEN: usize = 32;
const FOOTER_LEN: usize = 32;
const FOOTER_CRC_OFFSET: usize = 16;
const TOTAL_CRC32_OFFSET: usize = 24;

/// Maximum object size, including the segment header, index, and footer.
pub const MAX_SEGMENT_BYTES: usize = 16 * 1024 * 1024;

/// Identifies a segment within the writer node's retention-class stream.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SegmentHeader {
    pub node_epoch: u64,
    pub sequence: u64,
    pub created_at_ms: u64,
}

impl SegmentHeader {
    fn validate(self) -> Result<(), ArchiveError> {
        if self.node_epoch == 0 || self.sequence == 0 {
            return Err(ArchiveError::Format("zero STSG node epoch or sequence"));
        }
        Ok(())
    }

    fn decode(mut raw: &[u8]) -> Result<Self, ArchiveError> {
        if &raw[..4] != MAGIC {
            return Err(ArchiveError::Format("invalid STSG magic"));
        }
        raw.advance(4);
        if raw.get_u32_le() != VERSION_WORD {
            return Err(ArchiveError::Format(
                "unsupported STSG version, flags, or reserved bytes",
            ));
        }
        let header = Self {
            node_epoch: raw.get_u64_le(),
            sequence: raw.get_u64_le(),
            created_at_ms: raw.get_u64_le(),
        };
        header.validate()?;
        Ok(header)
    }

    fn encode(self, buf: &mut BytesMut) {
        buf.put_slice(MAGIC);
        buf.put_u32_le(VERSION_WORD);
        buf.put_u64_le(self.node_epoch);
        buf.put_u64_le(self.sequence);
        buf.put_u64_le(self.created_at_ms);
    }
}

/// Builds a bounded segment from verbatim v1 log frames.
pub struct SegmentBuilder {
    bytes: BytesMut,
    index: Vec<RunIndex>,
}

impl SegmentBuilder {
    /// Starts an empty segment.
    ///
    /// # Errors
    ///
    /// Returns an error if the node epoch or sequence is zero.
    pub fn new(header: SegmentHeader) -> Result<Self, ArchiveError> {
        header.validate()?;
        let mut bytes = BytesMut::with_capacity(HEADER_LEN);
        header.encode(&mut bytes);
        Ok(Self {
            bytes,
            index: Vec::new(),
        })
    }

    /// Appends one complete STLE frame. A failed append leaves the builder unchanged.
    ///
    /// # Errors
    ///
    /// Returns an error if the frame is invalid, its entry epoch exceeds the upload epoch,
    /// or adding it would exceed the segment size limit.
    pub fn push(&mut self, upload_epoch: Epoch, frame: &Bytes) -> Result<(), ArchiveError> {
        let header = checked_frame_header(frame, upload_epoch)?;
        self.push_checked(header, upload_epoch, frame)
    }

    pub(super) fn push_checked(
        &mut self,
        header: crate::repl::StleHeader,
        upload_epoch: Epoch,
        frame: &Bytes,
    ) -> Result<(), ArchiveError> {
        let mut index_entries = self.index.len();
        let last_run = self
            .index
            .last_mut()
            .filter(|run| run.can_extend(header, upload_epoch));
        index_entries += usize::from(last_run.is_none());

        let offset = self.bytes.len();
        let total_len = offset + frame.len() + index_entries * INDEX_ENTRY_LEN + FOOTER_LEN;
        if total_len > MAX_SEGMENT_BYTES {
            return Err(ArchiveError::SegmentFull);
        }
        match last_run {
            Some(run) => run.extend(header, frame.len()),
            None => self
                .index
                .push(RunIndex::new(header, upload_epoch, offset, frame.len())),
        }
        self.bytes.put_slice(frame);
        Ok(())
    }

    /// Returns the index accumulated so far.
    #[must_use]
    pub fn index(&self) -> &[RunIndex] {
        &self.index
    }

    /// Seals the segment by appending its index and checksummed footer.
    #[must_use]
    pub fn finish(mut self) -> Bytes {
        let index_offset = self.bytes.len();
        let index_entries = self.index.len();
        self.bytes
            .reserve(index_entries * INDEX_ENTRY_LEN + FOOTER_LEN);
        for entry in self.index {
            entry.encode(&mut self.bytes);
        }
        let footer_offset = self.bytes.len();
        // One 64-byte index entry per run in a segment of at most 16 MiB fits in u32.
        #[allow(clippy::cast_possible_truncation)]
        let index_entries = index_entries as u32;
        self.bytes.put_u64_le(index_offset as u64);
        self.bytes.put_u32_le(index_entries);
        self.bytes.put_u32_le(0);
        let footer_crc = crc32c(&self.bytes[footer_offset..]);
        self.bytes.put_u32_le(footer_crc);
        self.bytes.put_slice(TAIL_MAGIC);
        let total_crc32 = segment_crc32(&self.bytes);
        self.bytes.put_u32_le(total_crc32);
        self.bytes.put_u32_le(0);
        self.bytes.freeze()
    }
}

/// A validated segment and zero-copy views of its original frames.
#[derive(Debug)]
pub struct Segment {
    pub header: SegmentHeader,
    runs: Vec<SegmentRun>,
}

impl Segment {
    /// Validates the checked offsets, checksums, index entries, and log frames in a v1 segment.
    ///
    /// # Errors
    ///
    /// Rejects oversize, corrupt, and structurally inconsistent segments.
    pub fn decode(raw: &Bytes) -> Result<Self, ArchiveError> {
        if raw.len() > MAX_SEGMENT_BYTES {
            return Err(ArchiveError::SegmentFull);
        }
        if raw.len() < HEADER_LEN + FOOTER_LEN {
            return Err(ArchiveError::Format("truncated STSG object"));
        }
        let header = SegmentHeader::decode(&raw[..HEADER_LEN])?;
        let (index_offset, footer_offset) = decode_footer(raw)?;
        let mut runs = Vec::new();
        let mut offset = HEADER_LEN;
        let (raw_indexes, _) = raw[index_offset..footer_offset].as_chunks::<INDEX_ENTRY_LEN>();
        for raw_index in raw_indexes {
            let index = RunIndex::decode(raw_index);
            let run = SegmentRun::decode(raw, index, offset, index_offset)?;
            // The run validator has already checked this conversion and addition.
            offset += usize::try_from(index.byte_len)
                .map_err(|_| ArchiveError::Format("invalid STSG byte length"))?;
            runs.push(run);
        }
        if offset != index_offset {
            return Err(ArchiveError::Format("STSG index does not cover body"));
        }
        Ok(Self { header, runs })
    }

    /// Returns the runs in physical segment order.
    #[must_use]
    pub fn runs(&self) -> &[SegmentRun] {
        &self.runs
    }

    pub(super) fn into_runs(self) -> Vec<SegmentRun> {
        self.runs
    }
}

fn decode_footer(raw: &[u8]) -> Result<(usize, usize), ArchiveError> {
    let footer_offset = raw.len() - FOOTER_LEN;
    let mut footer = &raw[footer_offset..];
    let index_offset = usize::try_from(footer.get_u64_le())
        .map_err(|_| ArchiveError::Format("invalid STSG index offset"))?;
    let index_entries = footer.get_u32_le() as usize;
    let reserved = footer.get_u32_le();
    let footer_crc = footer.get_u32_le();
    if &footer[..4] != TAIL_MAGIC {
        return Err(ArchiveError::Format("invalid STSG tail magic"));
    }
    footer.advance(4);
    let total_crc32 = footer.get_u32_le();
    let padding = footer.get_u32_le();
    if reserved != 0 || padding != 0 {
        return Err(ArchiveError::Format("nonzero STSG footer reserved bytes"));
    }
    if index_offset < HEADER_LEN
        || index_entries
            .checked_mul(INDEX_ENTRY_LEN)
            .and_then(|len| index_offset.checked_add(len))
            != Some(footer_offset)
    {
        return Err(ArchiveError::Format("invalid STSG index bounds"));
    }
    if footer_crc != crc32c(&raw[footer_offset..footer_offset + FOOTER_CRC_OFFSET]) {
        return Err(ArchiveError::Format("STSG footer checksum mismatch"));
    }
    if total_crc32 != segment_crc32(&raw[..footer_offset + TOTAL_CRC32_OFFSET]) {
        return Err(ArchiveError::Format("STSG segment checksum mismatch"));
    }
    Ok((index_offset, footer_offset))
}

// IEEE CRC-32 uses a different polynomial from the embedded CRC32C. With the same
// polynomial, an equal-length payload and its valid trailer would have a fixed residue.
fn segment_crc32(raw: &[u8]) -> u32 {
    const TABLE: [u32; 256] = build_crc32_table();

    let mut crc = !0_u32;
    for &byte in raw {
        let index = ((crc ^ u32::from(byte)) & 0xff) as usize;
        crc = (crc >> 8) ^ TABLE[index];
    }
    !crc
}

const fn build_crc32_table() -> [u32; 256] {
    const POLYNOMIAL: u32 = 0xedb8_8320;

    let mut table = [0; 256];
    let mut index = 0_u32;
    while index < 256 {
        let mut crc = index;
        let mut bit = 0;
        while bit < 8 {
            crc = if crc & 1 == 0 {
                crc >> 1
            } else {
                (crc >> 1) ^ POLYNOMIAL
            };
            bit += 1;
        }
        table[index as usize] = crc;
        index += 1;
    }
    table
}
