//! Reads and encodes one record without allocating from an unchecked frame length.

use std::io::{self, Read};

use bytes::Bytes;
use strata_node::repl::{
    STLE_HEADER_LEN, STLE_MAGIC, STLE_TRAILER_LEN, STLE_VERSION_JOURNAL, decode_stle_header,
    encode_stle, journal_frame_header, stle_to_log_entry,
};
use strata_substrate::{Epoch, LogEntry, LogError, LogPosition};

use crate::journal::shared_format::{
    CHECKPOINT_MAGIC, CHECKPOINT_RECORD_BYTES, CONTROL_RECORD_BYTES, CheckpointRecord,
    ControlRecord,
};

/// An STLE v3 entry in a shared journal segment.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JournalEntry {
    pub partition_id: u64,
    /// Epoch of the preceding position in this partition's journal.
    pub prev_epoch: Epoch,
    pub entry: LogEntry,
}

/// A journal record stored in a shared segment.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SegmentRecord {
    Control(ControlRecord),
    Entry(JournalEntry),
    Checkpoint(CheckpointRecord),
}

impl SegmentRecord {
    #[must_use]
    pub const fn partition_id(&self) -> u64 {
        match self {
            Self::Control(control) => control.partition_id,
            Self::Entry(entry) => entry.partition_id,
            Self::Checkpoint(checkpoint) => checkpoint.partition_id,
        }
    }

    #[must_use]
    pub const fn position(&self) -> LogPosition {
        match self {
            Self::Control(control) => control.point.position,
            Self::Entry(entry) => entry.entry.position,
            Self::Checkpoint(checkpoint) => checkpoint.checkpoint.point.position,
        }
    }

    pub(super) fn encode(&self) -> Result<Bytes, LogError> {
        match self {
            Self::Control(control) => Ok(Bytes::copy_from_slice(&control.encode()?)),
            Self::Checkpoint(checkpoint) => Ok(Bytes::copy_from_slice(&checkpoint.encode())),
            Self::Entry(entry) => {
                let header =
                    journal_frame_header(&entry.entry, entry.partition_id, entry.prev_epoch)
                        .map_err(|err| LogError::Corrupt(format!("shared segment entry: {err}")))?;
                encode_stle(&header, &entry.entry.payload)
                    .map_err(|err| LogError::Corrupt(format!("shared segment entry: {err}")))
            }
        }
    }

    pub(super) fn read(source: &mut impl Read, remaining: u64) -> Result<(Self, u64), LogError> {
        let mut magic = [0; 4];
        read_exact(source, &mut magic, "record magic")?;
        match magic {
            [b'S', b'T', b'J', b'C'] => {
                Ok((read_control(source, magic)?, CONTROL_RECORD_BYTES as u64))
            }
            CHECKPOINT_MAGIC => Ok((
                read_checkpoint(source, magic)?,
                CHECKPOINT_RECORD_BYTES as u64,
            )),
            STLE_MAGIC => read_entry(source, magic, remaining),
            _ => Err(LogError::Corrupt(
                "invalid shared segment record magic".into(),
            )),
        }
    }
}

fn read_checkpoint(source: &mut impl Read, magic: [u8; 4]) -> Result<SegmentRecord, LogError> {
    let mut raw = [0; CHECKPOINT_RECORD_BYTES];
    raw[..4].copy_from_slice(&magic);
    read_exact(source, &mut raw[4..], "STJK record")?;
    CheckpointRecord::decode(&raw).map(SegmentRecord::Checkpoint)
}

fn read_control(source: &mut impl Read, magic: [u8; 4]) -> Result<SegmentRecord, LogError> {
    let mut raw = [0; CONTROL_RECORD_BYTES];
    raw[..4].copy_from_slice(&magic);
    read_exact(source, &mut raw[4..], "STJC record")?;
    ControlRecord::decode(&raw).map(SegmentRecord::Control)
}

fn read_entry(
    source: &mut impl Read,
    magic: [u8; 4],
    remaining: u64,
) -> Result<(SegmentRecord, u64), LogError> {
    let mut raw = [0; STLE_HEADER_LEN];
    raw[..4].copy_from_slice(&magic);
    read_exact(source, &mut raw[4..], "STLE header")?;
    let (header, payload_len) = decode_stle_header(&raw)
        .map_err(|err| LogError::Corrupt(format!("shared segment entry header: {err}")))?;
    if header.version != STLE_VERSION_JOURNAL || header.flags != 0 {
        return Err(LogError::Corrupt(
            "unsupported STLE entry in shared segment".into(),
        ));
    }
    let tail_len = payload_len + STLE_TRAILER_LEN;
    let frame_len = STLE_HEADER_LEN + tail_len;
    if frame_len as u64 > remaining {
        return Err(LogError::Corrupt(
            "STLE record overlaps the next STJX extent".into(),
        ));
    }
    let mut frame = Vec::with_capacity(frame_len);
    frame.extend_from_slice(&raw);
    frame.resize(frame_len, 0);
    read_exact(
        source,
        &mut frame[STLE_HEADER_LEN..],
        "STLE payload and checksum",
    )?;
    let (_, entry) = stle_to_log_entry(&Bytes::from(frame))
        .map_err(|err| LogError::Corrupt(format!("shared segment entry: {err}")))?;
    Ok((
        SegmentRecord::Entry(JournalEntry {
            partition_id: header.partition_id,
            prev_epoch: header.prev_epoch,
            entry,
        }),
        frame_len as u64,
    ))
}

pub(super) fn read_exact(
    source: &mut impl Read,
    raw: &mut [u8],
    section: &str,
) -> Result<(), LogError> {
    match source.read_exact(raw) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => {
            Err(LogError::Corrupt(format!("truncated {section}")))
        }
        Err(err) => Err(LogError::Io(format!("read {section}: {err}"))),
    }
}
