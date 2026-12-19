//! Offline migration of active prefixes written before the extent limit was enforced.

use std::fs;
use std::io;
use std::num::NonZeroU64;
use std::ops::Range;
use std::path::Path;

use strata_substrate::LogError;

use crate::journal::segment_io::sync_dir;
use crate::journal::shared_format::MAX_CHECKED_EXTENTS;

use super::super::bases::BaseStore;
use super::{
    ActiveRecords, ActiveSource, ConfirmedEnd, LockedDirectory, RECORD_START, SealedCopy,
    SealedTarget, find_active_sequence, inspect, missing_active, require_record_limit,
    require_standalone_restore, retire_active, rotation_io, rotation_mismatch, segment_path,
    validate_rotation_layout,
};

mod intent;
mod relocate;

use intent::{INTENT_NAME, Intent};
use relocate::{Move, sealed_sequences};

/// Splits an older active prefix that exceeds the sealed extent limit.
///
/// Run offline with the journal quiesced. Reserve the sequence range from
/// `sequence` (the active sequence) through `last_sequence`, inclusive.
/// Each active output except the last contains the maximum number of partition
/// runs. If a sealed successor overlaps the outputs, the split moves it and any
/// displaced successors to the first available sequences in replay order.
/// If the range end is wrong, the error reports the required last sequence
/// before any sealed file is published or moved.
/// A new split must start after any sealed boundary recorded in `bases.bin`.
/// `max_record_bytes` bounds the full confirmed prefix.
///
/// Retry with the same range and byte limit after interruption, before resuming
/// journal use. A durable intent blocks normal shared journal access until all
/// outputs have been checked and synced and the active file and marker retired.
/// The filesystem prerequisites of [`super::seal_active_segment`] apply.
pub fn seal_active_segment_split(
    dir: impl AsRef<Path>,
    sequence: NonZeroU64,
    last_sequence: NonZeroU64,
    max_record_bytes: u64,
) -> Result<(), LogError> {
    let journal = LockedDirectory::open(dir.as_ref())?;
    Split::new(&journal, sequence, last_sequence, max_record_bytes).run(|_| Ok(()))
}

pub(in crate::journal::shared_segment) fn require_no_split(dir: &Path) -> Result<(), LogError> {
    if Intent::read(dir)?.is_some() {
        return Err(LogError::Io(
            "resume the interrupted shared journal split".into(),
        ));
    }
    Ok(())
}

struct Split<'a> {
    journal: &'a LockedDirectory,
    first: NonZeroU64,
    last: NonZeroU64,
    limit: u64,
    marker: ConfirmedEnd,
}

impl<'a> Split<'a> {
    fn new(journal: &'a LockedDirectory, first: NonZeroU64, last: NonZeroU64, limit: u64) -> Self {
        Self {
            journal,
            first,
            last,
            limit,
            marker: ConfirmedEnd::new(journal.path(), first),
        }
    }

    fn run(
        &self,
        mut after_copy: impl FnMut(NonZeroU64) -> Result<(), LogError>,
    ) -> Result<(), LogError> {
        if self.last <= self.first {
            return Err(LogError::Io(
                "a split requires multiple output sequences".into(),
            ));
        }
        let mut bases = BaseStore::open(self.journal)?;
        let cut = bases.trim_boundary(self.journal)?;
        if cut.is_some() {
            bases.require_restore_sequence(self.journal, self.first)?;
        }
        self.seal_prefix(&bases, cut, &mut after_copy)?;
        bases.advance_suffix(self.journal, self.last)?;
        self.finish_intent()
    }

    fn seal_prefix(
        &self,
        bases: &BaseStore,
        cut: Option<NonZeroU64>,
        after_copy: &mut impl FnMut(NonZeroU64) -> Result<(), LogError>,
    ) -> Result<(), LogError> {
        self.journal.require_shared_segments(cut)?;
        let end = self.marker.read()?;
        let source = ActiveSource::prepare(self.journal, self.first, end)?;
        let intent = Intent::read(self.journal.path())?;
        if source.is_some() || end.is_some() {
            self.require_active_sequence()?;
        }
        self.check_intent(intent, end)?;
        if let Some(mut source) = source {
            self.copy_prefix(&mut source, intent, cut, after_copy)?;
            if cut.is_some() && intent.is_some() {
                self.verify_outputs(intent)?;
            }
            retire_active(self.journal, Some(source), &self.marker, self.first, end)
        } else {
            self.resume_cleanup(bases, intent, end)
        }
    }

    fn require_active_sequence(&self) -> Result<(), LogError> {
        if let Some(active) = find_active_sequence(self.journal)?.filter(|id| *id != self.first) {
            return Err(LogError::OutOfOrder {
                expected: active.get(),
                actual: self.first.get(),
            });
        }
        Ok(())
    }

    fn check_intent(&self, intent: Option<Intent>, end: Option<u64>) -> Result<(), LogError> {
        let Some(intent) = intent else { return Ok(()) };
        if (intent.first, intent.last) != (self.first.get(), self.last.get()) {
            return Err(LogError::Io(format!(
                "resume the shared journal split with sequences {} through {}",
                intent.first, intent.last
            )));
        }
        if end.is_some_and(|end| end != intent.end) {
            return Err(rotation_mismatch());
        }
        require_record_limit(intent.end, self.limit)
    }

    fn copy_prefix(
        &self,
        source: &mut ActiveSource,
        intent: Option<Intent>,
        cut: Option<NonZeroU64>,
        after_copy: &mut impl FnMut(NonZeroU64) -> Result<(), LogError>,
    ) -> Result<(), LogError> {
        require_record_limit(source.end, self.limit)?;
        let ends = chunk_ends(source)?;
        let output_last = self.output_last(ends.len())?;
        source.confirm(self.journal, &self.marker, sync_dir)?;
        let intent = match intent {
            Some(intent) if intent.output_last == output_last => intent,
            Some(_) => return Err(rotation_mismatch()),
            None => self.begin(output_last, source.end)?,
        };
        self.relocate_suffix(intent)?;
        let mut start = RECORD_START;
        for (id, end) in (self.first.get()..=output_last).zip(ends) {
            let id = NonZeroU64::new(id).ok_or_else(rotation_mismatch)?;
            self.copy_range(source, SealedTarget { sequence: id, cut }, start..end)?;
            after_copy(id)?;
            start = end;
        }
        Ok(())
    }

    fn output_last(&self, count: usize) -> Result<u64, LogError> {
        if count < 2 {
            return Err(LogError::Io(
                "active prefix fits in one sealed segment".into(),
            ));
        }
        self.first
            .get()
            .checked_add((count - 1) as u64)
            .ok_or_else(sequence_overflow)
    }

    fn begin(&self, output_last: u64, end: u64) -> Result<Intent, LogError> {
        let bases = BaseStore::open(self.journal)?;
        bases.require_uncovered_sequence(self.journal, self.first)?;
        if bases.trim_boundary(self.journal)?.is_some() {
            validate_rotation_layout(self.journal, &bases, Some(self.first))?;
        }
        let mut last = output_last;
        let mut next = None;
        // An occupied sequence inside the reserved range extends it by one.
        // The first gap beyond that range absorbs the displacement.
        for sequence in sealed_sequences(self.journal)? {
            if sequence == self.first {
                return Err(LogError::Io(
                    "split active sequence is already sealed".into(),
                ));
            }
            if sequence > self.first && sequence.get() <= last {
                last = last.checked_add(1).ok_or_else(sequence_overflow)?;
                next = Some(Move::new(sequence.get(), last)?);
            }
        }
        if last != self.last.get() {
            return Err(LogError::Io(format!("split requires last sequence {last}")));
        }
        let intent = Intent {
            first: self.first.get(),
            output_last,
            last,
            end,
            next,
        };
        intent.publish(self.journal)?;
        Ok(intent)
    }

    fn relocate_suffix(&self, mut intent: Intent) -> Result<(), LogError> {
        let Some(current) = intent.next else {
            return Ok(());
        };
        // Higher originals have already moved above the cursor and lower originals
        // retain their names. The cursor itself may already have been unlinked.
        let lower: Vec<_> = sealed_sequences(self.journal)?
            .into_iter()
            .filter(|id| *id > self.first && *id < current.source)
            .collect();
        if current.destination.get() - intent.output_last != lower.len() as u64 + 1 {
            return Err(LogError::Corrupt(
                "shared journal split suffix changed".into(),
            ));
        }
        let mut lower = lower.into_iter().rev();
        while let Some(current) = intent.next {
            current.run(self.journal)?;
            intent.next = lower
                .next()
                .map(|id| Move::new(id.get(), current.destination.get() - 1))
                .transpose()?;
            // Persist the next cursor before touching that sequence or copying
            // split outputs into the now-free originals.
            intent.publish(self.journal)?;
        }
        Ok(())
    }

    fn copy_range(
        &self,
        source: &mut ActiveSource,
        target: SealedTarget,
        range: Range<u64>,
    ) -> Result<(), LogError> {
        let id = target.sequence;
        let path = segment_path(self.journal.path(), id);
        if inspect(&path)?.is_none() {
            source.publish(
                self.journal,
                target,
                range.clone(),
                self.limit,
                &self.marker,
            )?;
        }
        let end = RECORD_START + (range.end - range.start);
        let mut sealed = SealedCopy::open(path, id, Some(end), self.limit)?;
        source.compare(&mut sealed.segment.file, range)?;
        sealed.confirm(self.journal)
    }

    fn verify_outputs(&self, intent: Option<Intent>) -> Result<(), LogError> {
        let mut end = RECORD_START;
        let expected_end = intent.map(|intent| intent.end);
        for id in self.first.get()..=self.last.get() {
            let id = NonZeroU64::new(id).ok_or_else(rotation_mismatch)?;
            let path = segment_path(self.journal.path(), id);
            if inspect(&path)?.is_none() {
                return Err(missing_active(self.first, expected_end));
            }
            let active_output = intent.is_some_and(|intent| id.get() <= intent.output_last);
            let limit = if active_output { self.limit } else { u64::MAX };
            let sealed = SealedCopy::open(path, id, None, limit)?;
            if active_output {
                let len = sealed.segment.index.record_bytes().end - RECORD_START;
                end = end.checked_add(len).ok_or_else(rotation_mismatch)?;
                require_record_limit(end, limit)?;
            }
            sealed.confirm(self.journal)?;
        }
        if expected_end.is_some_and(|expected| expected != end) {
            return Err(rotation_mismatch());
        }
        Ok(())
    }

    fn resume_cleanup(
        &self,
        bases: &BaseStore,
        intent: Option<Intent>,
        end: Option<u64>,
    ) -> Result<(), LogError> {
        if intent.is_some_and(|intent| intent.next.is_some()) || (intent.is_none() && end.is_some())
        {
            return Err(missing_active(
                self.first,
                end.or(intent.map(|intent| intent.end)),
            ));
        }
        if intent.is_none() {
            require_standalone_restore(self.journal, bases, self.last)?;
        }
        self.verify_outputs(intent)?;
        retire_active(self.journal, None, &self.marker, self.first, end)
    }

    fn finish_intent(&self) -> Result<(), LogError> {
        let path = self.journal.path().join(INTENT_NAME);
        match fs::remove_file(path) {
            Ok(()) => {}
            Err(err) if err.kind() == io::ErrorKind::NotFound => {}
            Err(err) => return Err(rotation_io(&err)),
        }
        sync_dir(self.journal.path())?;
        self.journal.verify_path()
    }
}

fn sequence_overflow() -> LogError {
    LogError::Io("split sequence range overflows".into())
}

fn chunk_ends(source: &mut ActiveSource) -> Result<Vec<u64>, LogError> {
    let mut records = ActiveRecords::new(&mut source.file, source.end)?;
    let mut ends = Vec::new();
    let mut runs = 0;
    let mut last = None;
    loop {
        let start = source.end - records.remaining();
        let Some(record) = records.next().transpose()? else {
            break;
        };
        if last.replace(record.partition_id()) != Some(record.partition_id()) {
            if runs == MAX_CHECKED_EXTENTS {
                ends.push(start);
                runs = 0;
            }
            runs += 1;
        }
    }
    ends.push(source.end);
    Ok(ends)
}

#[cfg(all(test, target_os = "linux"))]
mod tests;
