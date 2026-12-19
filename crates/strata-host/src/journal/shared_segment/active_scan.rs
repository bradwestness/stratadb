//! Streams the confirmed record area without reading the unconfirmed tail.

use std::fs::File;
use std::io::{BufReader, Read, Seek, SeekFrom};

use strata_substrate::LogError;

use super::SegmentRecord;
use super::header::HEADER_BYTES;

pub(super) fn visit_prefix(
    file: &mut File,
    end: u64,
    mut visit: impl FnMut(SegmentRecord) -> Result<(), LogError>,
) -> Result<(), LogError> {
    let start = HEADER_BYTES as u64;
    let mut remaining = end
        .checked_sub(start)
        .ok_or_else(|| LogError::Corrupt("active journal confirmed end overlaps header".into()))?;
    file.seek(SeekFrom::Start(start))
        .map_err(|err| LogError::Io(format!("seek active journal records: {err}")))?;
    let mut input = BufReader::new(file.take(remaining));
    while remaining != 0 {
        let (record, bytes) = SegmentRecord::read(&mut input, remaining)?;
        visit(record)?;
        remaining -= bytes;
    }
    Ok(())
}
