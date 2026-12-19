//! Remembers that a journal needs its committed bases after reclamation.

use std::fs::File;
use std::io::{self, Read};

use strata_substrate::LogError;

use crate::journal::segment_io::sync_dir;
use crate::journal::segment_names::TRIM_MARKER_FILE;

use super::super::directory::{LockedDirectory, same_file_version};
use super::super::{open_segment_file, record::read_exact};
use super::{file_version, publish};

const MAGIC: &[u8; 8] = b"STNJTOK1";

pub(super) fn is_present(journal: &LockedDirectory) -> Result<bool, LogError> {
    Ok(read_marker(journal)?.is_some())
}

fn read_marker(journal: &LockedDirectory) -> Result<Option<File>, LogError> {
    let path = journal.path().join(TRIM_MARKER_FILE);
    let Some(expected) = file_version(&path)? else {
        return Ok(None);
    };
    let mut file = open_segment_file(&path)?;
    let mut raw = [0; 8];
    read_exact(&mut file, &mut raw, "shared journal trim marker")?;
    let mut extra = [0];
    let eof = file.read(&mut extra).map_err(|error| marker_io(&error))? == 0;
    let current = file_version(&path)?;
    if &raw != MAGIC
        || !eof
        || !same_file_version(
            &expected,
            &file.metadata().map_err(|error| marker_io(&error))?,
        )
        || current.is_none_or(|metadata| !same_file_version(&expected, &metadata))
    {
        return Err(LogError::Corrupt(
            "invalid shared journal trim marker".into(),
        ));
    }
    Ok(Some(file))
}

pub(in crate::journal::shared_segment) fn confirm_trim_marker(
    journal: &LockedDirectory,
) -> Result<(), LogError> {
    if let Some(file) = read_marker(journal)? {
        // An earlier attempt may have left the synced inode visible before
        // its directory sync completed.
        file.sync_all().map_err(|error| marker_io(&error))?;
        sync_dir(journal.path())?;
        journal.verify_path()?;
        let expected = file.metadata().map_err(|error| marker_io(&error))?;
        let marker = journal.path().join(TRIM_MARKER_FILE);
        if file_version(&marker)?.is_none_or(|current| !same_file_version(&expected, &current)) {
            return Err(LogError::Corrupt(
                "shared journal trim marker changed".into(),
            ));
        }
        return Ok(());
    }
    publish(journal, &journal.path().join(TRIM_MARKER_FILE), MAGIC)?;
    Ok(())
}

fn marker_io(error: &io::Error) -> LogError {
    LogError::Io(format!("shared journal trim marker: {error}"))
}
