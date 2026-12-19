//! Moves one immutable sealed segment before its old sequence is reused.

use std::fs::{self, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::num::NonZeroU64;

use strata_substrate::LogError;

use crate::journal::segment_io::{sync_dir, write_temp};
use crate::journal::segment_names::parse_segment_id;
use crate::journal::shared_segment::header::{encode_header, read_header};
use crate::journal::shared_segment::writer::seal_file;

use super::super::{Staging, compare_bytes, verify_version};
use super::{LockedDirectory, RECORD_START, SealedCopy, inspect, rotation_io, segment_path};

pub(super) fn sealed_sequences(journal: &LockedDirectory) -> Result<Vec<NonZeroU64>, LogError> {
    let mut sequences = Vec::new();
    for entry in fs::read_dir(journal.path()).map_err(|err| rotation_io(&err))? {
        let name = entry.map_err(|err| rotation_io(&err))?.file_name();
        if let Some(id) = name
            .to_str()
            .and_then(parse_segment_id)
            .and_then(NonZeroU64::new)
        {
            sequences.push(id);
        }
    }
    sequences.sort_unstable();
    Ok(sequences)
}

#[derive(Clone, Copy)]
pub(super) struct Move {
    pub(super) source: NonZeroU64,
    pub(super) destination: NonZeroU64,
}

impl Move {
    pub(super) fn new(source: u64, destination: u64) -> Result<Self, LogError> {
        let source = NonZeroU64::new(source).ok_or_else(relocation_mismatch)?;
        let destination = NonZeroU64::new(destination)
            .filter(|id| *id > source)
            .ok_or_else(relocation_mismatch)?;
        Ok(Self {
            source,
            destination,
        })
    }

    pub(super) fn run(self, journal: &LockedDirectory) -> Result<(), LogError> {
        let old_path = segment_path(journal.path(), self.source);
        let new_path = segment_path(journal.path(), self.destination);
        if inspect(&old_path)?.is_none() {
            // The old name was removed only after verifying and syncing the new one.
            return SealedCopy::open(new_path, self.destination, None, u64::MAX)?.confirm(journal);
        }
        let mut source = SealedCopy::open(old_path, self.source, None, u64::MAX)?;
        if inspect(&new_path)?.is_none() {
            self.publish(journal, &mut source)?;
        }
        let mut destination = SealedCopy::open(new_path, self.destination, None, u64::MAX)?;
        compare_copies(&mut source, &mut destination)?;
        destination.confirm(journal)?;
        source.verify_path()?;
        fs::remove_file(&source.path).map_err(|err| rotation_io(&err))?;
        sync_dir(journal.path())
    }

    fn publish(self, journal: &LockedDirectory, source: &mut SealedCopy) -> Result<(), LogError> {
        let staging = Staging::open(journal.path())?;
        staging.reconcile(journal)?;
        let (file, ()) = write_temp(
            OpenOptions::new().write(true).create_new(true),
            staging.path(),
            |file| {
                let input = &mut source.segment.file;
                input.rewind().map_err(|err| rotation_io(&err))?;
                let checksum = read_header(input, self.source)?;
                let len = source.version.len() - RECORD_START;
                file.write_all(&encode_header(self.destination, checksum))
                    .map_err(|err| rotation_io(&err))?;
                if io::copy(&mut input.take(len), file).map_err(|err| rotation_io(&err))? != len {
                    return Err(relocation_mismatch());
                }
                seal_file(file).map_err(|err| rotation_io(&err))
            },
        )?;
        journal.verify_path()?;
        staging.verify_path(journal.path())?;
        verify_version(
            staging.path(),
            &file.metadata().map_err(|err| rotation_io(&err))?,
        )?;
        source.verify_path()?;
        journal.link(&file, self.destination)?;
        staging.reconcile(journal)
    }
}

fn compare_copies(source: &mut SealedCopy, destination: &mut SealedCopy) -> Result<(), LogError> {
    if source.version.len() != destination.version.len() {
        return Err(relocation_mismatch());
    }
    let a = &mut source.segment.file;
    let b = &mut destination.segment.file;
    for file in [&mut *a, &mut *b] {
        file.seek(SeekFrom::Start(RECORD_START))
            .map_err(|err| rotation_io(&err))?;
    }
    compare_bytes(
        a,
        b,
        source.version.len() - RECORD_START,
        relocation_mismatch,
    )
}

fn relocation_mismatch() -> LogError {
    LogError::Corrupt("relocated shared journal segment does not match its source".into())
}

#[cfg(all(test, target_os = "linux"))]
#[test]
fn resumes_a_published_relocation_with_the_old_name_still_present() {
    use crate::journal::shared_segment::write_sealed_segment;

    let directory = tempfile::tempdir().unwrap();
    let dir = directory.path();
    let relocation = Move::new(2, 3).unwrap();
    write_sealed_segment(dir, relocation.source, [], 0).unwrap();
    let journal = LockedDirectory::open(dir).unwrap();
    let old_path = segment_path(dir, relocation.source);
    let new_path = segment_path(dir, relocation.destination);
    let mut source = SealedCopy::open(old_path.clone(), relocation.source, None, 0).unwrap();
    relocation.publish(&journal, &mut source).unwrap();

    assert!(old_path.exists() && new_path.exists());
    relocation.run(&journal).unwrap();
    assert!(!old_path.exists() && new_path.exists());
}
