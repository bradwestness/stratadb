//! Discovers and validates the retained shared journal layout.

use std::collections::VecDeque;
use std::fs;
use std::io;
use std::num::NonZeroU64;

use strata_substrate::LogError;

use crate::journal::segment_io::sync_dir;
use crate::journal::segment_names::active_name;

use super::super::SealedSegment;
use super::super::active::find_active_sequence;
use super::super::bases::{BaseStore, CoveredBases};
use super::super::directory::LockedDirectory;
use super::super::rotation::{require_no_split, seal_locked};
use super::super::staging::Staging;
use super::SealedVersion;

pub(super) fn recover_layout(
    journal: &LockedDirectory,
    bound: bool,
    bases: &mut BaseStore,
) -> Result<(VecDeque<SealedVersion>, NonZeroU64), LogError> {
    require_no_split(journal.path())?;
    let covered = bases.load(journal)?;
    let cut = covered.and_then(CoveredBases::trim_boundary);
    let sealed = journal.shared_sequences(cut)?;
    let active = find_active_sequence(journal)?;
    if let Some(covered) = covered {
        covered.validate_layout(&sealed)?;
        covered.validate_suffix(journal, &sealed, active)?;
    }
    if bound && sealed.is_empty() {
        require_bound_active(journal, active)?;
    }
    validate_sequences(&sealed)?;
    let sequence = next_active(journal, bases, &sealed, active, cut.is_some())?;
    Ok((confirm_sealed_layout(journal, &sealed)?, sequence))
}

fn confirm_sealed_layout(
    journal: &LockedDirectory,
    sealed: &[NonZeroU64],
) -> Result<VecDeque<SealedVersion>, LogError> {
    Staging::open(journal.path())?.reconcile(journal)?;
    let mut confirmed = VecDeque::with_capacity(sealed.len());
    for &sequence in sealed {
        let (_, version) = SealedSegment::recover_locked(journal, sequence, |_| Ok(()))?;
        confirmed.push_back(SealedVersion { sequence, version });
    }
    sync_dir(journal.path())?;
    journal.verify_path()?;
    Ok(confirmed)
}

fn require_bound_active(
    journal: &LockedDirectory,
    active: Option<NonZeroU64>,
) -> Result<(), LogError> {
    // A binding follows durable publication of the active file. A marker
    // alone can occur before the first binding or after a sealed predecessor.
    if let Some(sequence) = active {
        match fs::symlink_metadata(journal.path().join(active_name(sequence))) {
            Ok(_) => return Ok(()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => {
                return Err(LogError::Io(format!(
                    "inspect active journal segment in {}: {error}",
                    journal.original_path().display()
                )));
            }
        }
    }
    Err(LogError::Corrupt(format!(
        "bound shared journal has no segment files in {}",
        journal.original_path().display()
    )))
}

fn validate_sequences(sealed: &[NonZeroU64]) -> Result<(), LogError> {
    for pair in sealed.windows(2) {
        if successor(pair[0])? != pair[1] {
            return Err(LogError::Corrupt(format!(
                "shared journal sequence gap between {} and {}",
                pair[0], pair[1]
            )));
        }
    }
    Ok(())
}

fn next_active(
    journal: &LockedDirectory,
    bases: &mut BaseStore,
    sealed: &[NonZeroU64],
    active: Option<NonZeroU64>,
    trimmed: bool,
) -> Result<NonZeroU64, LogError> {
    let Some(&last) = sealed.last() else {
        return Ok(active.unwrap_or(NonZeroU64::MIN));
    };
    let next = successor(last)?;
    match active {
        Some(current) if current == last || (trimmed && sealed.binary_search(&current).is_ok()) => {
            // The sealed copy was found under this lock. Finish validating it
            // and retiring the active files regardless of the next active limit.
            seal_locked(journal, bases, current, u64::MAX, None, sync_dir)?;
        }
        Some(current) if current != next => {
            return Err(LogError::Corrupt(format!(
                "active sequence {current} does not follow sealed sequence {last}"
            )));
        }
        _ => {}
    }
    Ok(next)
}

pub(super) fn successor(sequence: NonZeroU64) -> Result<NonZeroU64, LogError> {
    sequence
        .checked_add(1)
        .ok_or_else(|| LogError::Io("shared journal sequence exhausted".into()))
}
