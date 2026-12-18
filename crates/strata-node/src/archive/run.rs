use bytes::{Buf, BufMut, Bytes};
use strata_substrate::{Epoch, LogPosition};

use super::{ArchiveError, ArchiveReadError};
use crate::repl::{
    STLE_FLAG_STAGED_A5, STLE_HEADER_LEN, STLE_TRAILER_LEN, StleHeader, StleKind, decode_stle,
};

pub(super) const INDEX_ENTRY_LEN: usize = 64;

/// Visibility evidence from the history entry that authorizes this uploader.
#[derive(Clone, Copy)]
pub(super) struct UploadBounds {
    pub(super) barrier: LogPosition,
    pub(super) acknowledged_through: Option<LogPosition>,
}

impl UploadBounds {
    fn includes(self, header: StleHeader) -> bool {
        header.flags & STLE_FLAG_STAGED_A5 == 0
            || self
                .acknowledged_through
                .is_some_and(|end| header.position <= end)
    }
}

/// An archive index entry for a contiguous run of frames from one partition and upload epoch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RunIndex {
    pub partition_id: u64,
    /// Owner epoch when this run was uploaded. It can differ from a frame's entry epoch.
    pub upload_epoch: Epoch,
    pub first_pos: LogPosition,
    pub last_pos: LogPosition,
    pub byte_offset: u64,
    pub byte_len: u64,
    pub min_hlc_us: u64,
    pub max_hlc_us: u64,
}

impl RunIndex {
    pub(super) fn new(
        header: StleHeader,
        upload_epoch: Epoch,
        byte_offset: usize,
        byte_len: usize,
    ) -> Self {
        Self {
            partition_id: header.partition_id,
            upload_epoch,
            first_pos: header.position,
            last_pos: header.position,
            byte_offset: byte_offset as u64,
            byte_len: byte_len as u64,
            min_hlc_us: header.hlc_us,
            max_hlc_us: header.hlc_us,
        }
    }

    pub(super) fn can_extend(self, header: StleHeader, upload_epoch: Epoch) -> bool {
        self.partition_id == header.partition_id
            && self.upload_epoch == upload_epoch
            && self.last_pos.0.checked_add(1) == Some(header.position.0)
    }

    pub(super) fn extend(&mut self, header: StleHeader, len: usize) {
        self.last_pos = header.position;
        self.byte_len += len as u64;
        self.min_hlc_us = self.min_hlc_us.min(header.hlc_us);
        self.max_hlc_us = self.max_hlc_us.max(header.hlc_us);
    }

    pub(super) fn encode(self, buf: &mut impl BufMut) {
        buf.put_u64_le(self.partition_id);
        buf.put_u64_le(self.upload_epoch.0);
        buf.put_u64_le(self.first_pos.0);
        buf.put_u64_le(self.last_pos.0);
        buf.put_u64_le(self.byte_offset);
        buf.put_u64_le(self.byte_len);
        buf.put_u64_le(self.min_hlc_us);
        buf.put_u64_le(self.max_hlc_us);
    }

    pub(super) fn decode(mut raw: &[u8]) -> Self {
        Self {
            partition_id: raw.get_u64_le(),
            upload_epoch: Epoch(raw.get_u64_le()),
            first_pos: LogPosition(raw.get_u64_le()),
            last_pos: LogPosition(raw.get_u64_le()),
            byte_offset: raw.get_u64_le(),
            byte_len: raw.get_u64_le(),
            min_hlc_us: raw.get_u64_le(),
            max_hlc_us: raw.get_u64_le(),
        }
    }
}

/// A validated index entry and its zero-copy view of the segment body.
#[derive(Debug)]
pub struct SegmentRun {
    index: RunIndex,
    body: Bytes,
}

impl SegmentRun {
    pub(super) fn decode(
        segment: &Bytes,
        index: RunIndex,
        offset: usize,
        index_offset: usize,
    ) -> Result<Self, ArchiveError> {
        if index.byte_offset != offset as u64 {
            return Err(ArchiveError::Format(
                "STSG run begins outside expected offset",
            ));
        }
        let end = usize::try_from(index.byte_len)
            .ok()
            .and_then(|len| offset.checked_add(len))
            .filter(|&end| end <= index_offset)
            .ok_or(ArchiveError::Format("STSG run extends outside body"))?;
        let body = segment.slice(offset..end);
        Self::validate_frames(&body, index, offset)?;
        Ok(Self { index, body })
    }

    fn validate_frames(body: &Bytes, index: RunIndex, offset: usize) -> Result<(), ArchiveError> {
        let mut raw = body.clone();
        let first = read_frame(&mut raw)?;
        let header = checked_frame_header(&first, index.upload_epoch)?;
        let mut actual = RunIndex::new(header, index.upload_epoch, offset, first.len());

        while !raw.is_empty() {
            let frame = read_frame(&mut raw)?;
            let header = checked_frame_header(&frame, index.upload_epoch)?;
            if !actual.can_extend(header, index.upload_epoch) {
                return Err(ArchiveError::Format("noncontiguous STSG run"));
            }
            actual.extend(header, frame.len());
        }
        if actual != index {
            return Err(ArchiveError::Format("STSG index disagrees with frames"));
        }
        Ok(())
    }

    /// Returns the validated index entry.
    #[must_use]
    pub fn index(&self) -> &RunIndex {
        &self.index
    }

    /// Iterates over the original framed bytes without decoding or copying the payloads.
    pub fn frames(&self) -> impl Iterator<Item = Bytes> {
        Frames(self.body.clone())
    }

    pub(super) fn into_frames(self) -> Frames {
        Frames(self.body)
    }

    /// Appends contiguous trusted views and reports whether a span awaits A5 publication.
    pub(super) fn append_trusted(
        self,
        bounds: UploadBounds,
        runs: &mut Vec<Self>,
    ) -> Result<bool, ArchiveReadError> {
        let mut raw = self.body.clone();
        let mut span = None;
        let mut withheld = false;
        while !raw.is_empty() {
            let start = self.body.len() - raw.len();
            let frame = read_frame(&mut raw)?;
            let header = checked_frame_header(&frame, self.index.upload_epoch)?;
            let recovered = header.epoch < self.index.upload_epoch;
            let before_barrier = header.position < bounds.barrier;
            if (recovered && !before_barrier)
                || (header.position == bounds.barrier && header.kind != StleKind::Barrier)
            {
                return Err(ArchiveReadError::ActivationConflict(header.position));
            }
            let awaits_publication = (recovered || !before_barrier) && !bounds.includes(header);
            withheld |= awaits_publication;
            if (!recovered && before_barrier) || awaits_publication {
                self.finish_span(span.take(), start, runs);
            } else if let Some((_, index)) = &mut span {
                index.extend(header, frame.len());
            } else {
                let index = RunIndex::new(header, self.index.upload_epoch, start, frame.len());
                span = Some((start, index));
            }
        }
        self.finish_span(span, self.body.len(), runs);
        Ok(withheld)
    }

    fn finish_span(&self, span: Option<(usize, RunIndex)>, end: usize, runs: &mut Vec<Self>) {
        if let Some((start, mut index)) = span {
            index.byte_offset += self.index.byte_offset;
            runs.push(Self {
                index,
                body: self.body.slice(start..end),
            });
        }
    }
}

pub(super) struct Frames(Bytes);

impl Iterator for Frames {
    type Item = Bytes;

    fn next(&mut self) -> Option<Self::Item> {
        read_frame(&mut self.0).ok()
    }
}

fn read_frame(raw: &mut Bytes) -> Result<Bytes, ArchiveError> {
    const STLE_OVERHEAD: usize = STLE_HEADER_LEN + STLE_TRAILER_LEN;
    // The STLE payload length is the final header field before the header checksum.
    let mut lengths = raw
        .get(STLE_HEADER_LEN - 8..STLE_HEADER_LEN)
        .ok_or(ArchiveError::Format("truncated STSG frame header"))?;
    let len = (lengths.get_u32_le() as usize)
        .checked_add(STLE_OVERHEAD)
        .filter(|&len| len <= raw.len())
        .ok_or(ArchiveError::Format("truncated STSG frame body"))?;
    Ok(raw.split_to(len))
}

pub(super) fn checked_frame_header(
    frame: &Bytes,
    upload_epoch: Epoch,
) -> Result<StleHeader, ArchiveError> {
    let header = decode_stle(frame)?.header;
    if header.epoch > upload_epoch {
        return Err(ArchiveError::Format("frame epoch exceeds upload epoch"));
    }
    Ok(header)
}
