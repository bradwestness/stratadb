//! Streams the confirmed record area without reading the unconfirmed tail.

use std::fs::File;
use std::io::{BufReader, Read, Seek, SeekFrom, Take};

use strata_substrate::LogError;

use super::SegmentRecord;
use super::header::HEADER_BYTES;

pub(super) fn visit_prefix(
    file: &mut File,
    end: u64,
    mut visit: impl FnMut(SegmentRecord) -> Result<(), LogError>,
) -> Result<(), LogError> {
    ActiveRecords::new(file, end)?.try_for_each(|record| visit(record?))
}

pub(super) struct ActiveRecords<'a> {
    input: BufReader<Take<&'a mut File>>,
    remaining: u64,
}

impl<'a> ActiveRecords<'a> {
    pub(super) fn new(file: &'a mut File, end: u64) -> Result<Self, LogError> {
        Self::range(file, HEADER_BYTES as u64, end)
    }

    pub(super) fn range(file: &'a mut File, start: u64, end: u64) -> Result<Self, LogError> {
        let remaining = end.checked_sub(start).ok_or_else(|| {
            LogError::Corrupt("active journal confirmed end overlaps header".into())
        })?;
        file.seek(SeekFrom::Start(start))
            .map_err(|err| LogError::Io(format!("seek active journal records: {err}")))?;
        Ok(Self {
            input: BufReader::new(file.take(remaining)),
            remaining,
        })
    }

    pub(super) const fn remaining(&self) -> u64 {
        self.remaining
    }
}

impl Iterator for ActiveRecords<'_> {
    type Item = Result<SegmentRecord, LogError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.remaining == 0 {
            return None;
        }
        Some(match SegmentRecord::read(&mut self.input, self.remaining) {
            Ok((record, bytes)) => {
                self.remaining -= bytes;
                Ok(record)
            }
            Err(error) => {
                self.remaining = 0;
                Err(error)
            }
        })
    }
}
