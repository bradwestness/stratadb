//! Pure, deterministic in-memory state machine for [`super::FormattedJournal`].

use std::collections::BTreeMap;

use strata_substrate::{LogEntry, LogError, LogPoint, LogPosition, ReplicaMeta};

use super::codec::JournalOp;
use super::header::SegmentHeader;

/// Authoritative logical state reconstructed from journal segments.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct JournalState {
    pub base: LogPoint,
    pub last_position: LogPosition,
    pub trimmed_before: LogPosition,
    pub entries: BTreeMap<LogPosition, LogEntry>,
    pub meta: Option<ReplicaMeta>,
}

/// Shared read-path journal state protected by an `RwLock`.
///
/// Tracks any fatal writer fault so `read` and `load_meta` fail closed instead of
/// serving stale or divergent in-memory state after an indeterminate or post-rename failure.
#[derive(Clone, Debug, Default)]
pub(crate) struct SharedJournalState {
    pub state: JournalState,
    pub faulted: Option<String>,
}

impl SharedJournalState {
    #[must_use]
    pub(crate) const fn new(state: JournalState) -> Self {
        Self {
            state,
            faulted: None,
        }
    }

    pub(crate) fn check_healthy(&self) -> Result<(), LogError> {
        if let Some(reason) = &self.faulted {
            return Err(LogError::Io(format!("journal writer faulted: {reason}")));
        }
        Ok(())
    }
}

impl JournalState {
    /// Initializes state from a snapshot segment header.
    #[must_use]
    pub(crate) fn from_header(header: &SegmentHeader) -> Self {
        Self {
            base: header.base,
            last_position: header.last_position,
            trimmed_before: header.trimmed_before,
            entries: BTreeMap::new(),
            meta: header.meta.clone(),
        }
    }

    /// Validates `append(truncate_after, entries)` without mutating state.
    ///
    /// Returns the effective last position after applying `truncate_after`.
    pub(crate) fn validate_append(
        &self,
        truncate_after: Option<LogPosition>,
        entries: &[LogEntry],
    ) -> Result<LogPosition, LogError> {
        let effective_last = match truncate_after {
            Some(after) => self.last_position.min(after).max(self.base.position),
            None => self.last_position.max(self.base.position),
        };
        let mut expected = effective_last
            .0
            .checked_add(1)
            .ok_or_else(|| LogError::Io("log position overflow".to_owned()))?;

        for entry in entries {
            if entry.position.0 != expected {
                return Err(LogError::OutOfOrder {
                    expected,
                    actual: entry.position.0,
                });
            }
            expected = expected
                .checked_add(1)
                .ok_or_else(|| LogError::Io("log position overflow".to_owned()))?;
        }
        Ok(effective_last)
    }

    /// Validates and applies a [`JournalOp`].
    ///
    /// Returns `Ok(true)` when durable state changed, or `Ok(false)` for a no-op.
    pub(crate) fn apply_op(&mut self, op: &JournalOp) -> Result<bool, LogError> {
        match op {
            JournalOp::Append {
                truncate_after,
                entries,
            } => {
                let effective_last = self.validate_append(*truncate_after, entries)?;
                let mut mutated = false;
                if let Some(after) = truncate_after {
                    let prev_len = self.entries.len();
                    self.entries.retain(|pos, _| *pos <= *after);
                    if self.entries.len() != prev_len || self.last_position != effective_last {
                        self.last_position = effective_last;
                        mutated = true;
                    }
                }
                for entry in entries {
                    self.entries.insert(entry.position, entry.clone());
                    self.last_position = entry.position;
                    mutated = true;
                }
                Ok(mutated)
            }
            JournalOp::Reset(base) => {
                self.base = *base;
                self.last_position = base.position;
                self.trimmed_before = LogPosition(0);
                self.entries.clear();
                Ok(true)
            }
            JournalOp::TrimBefore(position) => {
                let prev_len = self.entries.len();
                self.entries.retain(|pos, _| *pos >= *position);
                let prev_trimmed = self.trimmed_before;
                if *position > self.trimmed_before {
                    self.trimmed_before = *position;
                }
                Ok(self.entries.len() != prev_len || self.trimmed_before != prev_trimmed)
            }
            JournalOp::SaveMeta(meta) => {
                if self
                    .meta
                    .as_ref()
                    .is_some_and(|cur| cur.promised_epoch >= meta.promised_epoch)
                {
                    return Ok(false);
                }
                self.meta = Some(meta.clone());
                Ok(true)
            }
        }
    }

    /// Reads up to `max` entries starting at or after `from` in ascending position order.
    #[must_use]
    pub(crate) fn read(&self, from: LogPosition, max: usize) -> Vec<LogEntry> {
        self.entries
            .range(from..)
            .take(max)
            .map(|(_, entry)| entry.clone())
            .collect()
    }

    /// Returns the `last_position` to write into a snapshot segment header before replaying
    /// [`Self::live_entries`].
    #[must_use]
    pub(crate) fn snapshot_header_last_position(&self) -> LogPosition {
        self.entries
            .keys()
            .next()
            .map_or(self.last_position, |first| {
                LogPosition(first.0.saturating_sub(1))
            })
    }

    /// Returns all currently untrimmed entries in ascending position order.
    #[must_use]
    pub(crate) fn live_entries(&self) -> Vec<LogEntry> {
        self.entries.values().cloned().collect()
    }
}

/// Lightweight validation cursor used by group-commit staging without cloning `entries`.
pub(crate) struct StagedCursor {
    base: LogPoint,
    last_position: LogPosition,
    trimmed_before: LogPosition,
    meta: Option<ReplicaMeta>,
    min_live_position: Option<LogPosition>,
}

impl StagedCursor {
    #[must_use]
    pub(crate) fn from_state(state: &JournalState) -> Self {
        Self {
            base: state.base,
            last_position: state.last_position,
            trimmed_before: state.trimmed_before,
            meta: state.meta.clone(),
            min_live_position: state.entries.keys().next().copied(),
        }
    }

    pub(crate) fn stage_op(&mut self, op: &JournalOp) -> Result<bool, LogError> {
        match op {
            JournalOp::Append {
                truncate_after,
                entries,
            } => {
                let effective_last = match truncate_after {
                    Some(after) => self.last_position.min(*after).max(self.base.position),
                    None => self.last_position.max(self.base.position),
                };
                let mut expected = effective_last
                    .0
                    .checked_add(1)
                    .ok_or_else(|| LogError::Io("log position overflow".to_owned()))?;
                for entry in entries {
                    if entry.position.0 != expected {
                        return Err(LogError::OutOfOrder {
                            expected,
                            actual: entry.position.0,
                        });
                    }
                    expected = expected
                        .checked_add(1)
                        .ok_or_else(|| LogError::Io("log position overflow".to_owned()))?;
                }
                let truncated = truncate_after.is_some_and(|after| after < self.last_position);
                if entries.is_empty() && !truncated {
                    return Ok(false);
                }
                self.last_position = entries.last().map_or(effective_last, |e| e.position);
                if let Some(first) = entries.first() {
                    self.min_live_position = Some(
                        self.min_live_position
                            .map_or(first.position, |prev| prev.min(first.position)),
                    );
                } else if truncated
                    && (self.last_position <= self.base.position
                        || self
                            .min_live_position
                            .is_some_and(|min_p| min_p > self.last_position))
                {
                    self.min_live_position = None;
                }
                Ok(true)
            }
            JournalOp::Reset(base) => {
                self.base = *base;
                self.last_position = base.position;
                self.trimmed_before = LogPosition(0);
                self.min_live_position = None;
                Ok(true)
            }
            JournalOp::TrimBefore(pos) => {
                let trims_live = self.min_live_position.is_some_and(|first| first < *pos);
                if *pos <= self.trimmed_before && !trims_live {
                    return Ok(false);
                }
                if *pos > self.trimmed_before {
                    self.trimmed_before = *pos;
                }
                if let Some(min_pos) = self.min_live_position
                    && min_pos < *pos
                {
                    self.min_live_position = (*pos <= self.last_position).then_some(*pos);
                }
                Ok(true)
            }
            JournalOp::SaveMeta(meta) => {
                if self
                    .meta
                    .as_ref()
                    .is_some_and(|cur| cur.promised_epoch >= meta.promised_epoch)
                {
                    return Ok(false);
                }
                self.meta = Some(meta.clone());
                Ok(true)
            }
        }
    }
}

/// Computes the post-reset [`JournalState`] for a batch containing at least one [`JournalOp::Reset`].
pub(crate) fn build_post_reset_state(
    current: &JournalState,
    ops: &[JournalOp],
) -> Result<JournalState, LogError> {
    let last_reset_idx = ops
        .iter()
        .rposition(|op| matches!(op, JournalOp::Reset(_)))
        .ok_or_else(|| LogError::Io("expected Reset op in snapshot batch".to_owned()))?;

    let mut meta = current.meta.clone();
    for op in &ops[..last_reset_idx] {
        if let JournalOp::SaveMeta(m) = op
            && meta
                .as_ref()
                .is_none_or(|cur| m.promised_epoch > cur.promised_epoch)
        {
            meta = Some(m.clone());
        }
    }

    let mut next = JournalState {
        meta,
        ..JournalState::default()
    };
    for op in &ops[last_reset_idx..] {
        next.apply_op(op)?;
    }
    Ok(next)
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use strata_substrate::Epoch;

    use super::*;

    fn entry(pos: u64, epoch: u64) -> LogEntry {
        LogEntry {
            position: LogPosition(pos),
            epoch: Epoch(epoch),
            payload: Bytes::from(format!("p-{pos}")),
        }
    }

    #[test]
    fn rejects_out_of_order_without_mutating_state() {
        let mut state = JournalState::default();
        assert!(
            state
                .apply_op(&JournalOp::Append {
                    truncate_after: None,
                    entries: vec![entry(1, 1), entry(2, 1)],
                })
                .expect("append")
        );

        let err = state
            .apply_op(&JournalOp::Append {
                truncate_after: Some(LogPosition(1)),
                entries: vec![entry(5, 2)],
            })
            .expect_err("must reject gap");
        assert!(matches!(
            err,
            LogError::OutOfOrder {
                expected: 2,
                actual: 5
            }
        ));
        assert_eq!(state.entries.len(), 2);
        assert_eq!(state.last_position, LogPosition(2));
    }

    #[test]
    fn preserves_next_position_after_trim_before_all_entries() {
        let mut state = JournalState::default();
        state
            .apply_op(&JournalOp::Append {
                truncate_after: None,
                entries: vec![entry(1, 1), entry(2, 1), entry(3, 1)],
            })
            .expect("append");
        assert!(
            state
                .apply_op(&JournalOp::TrimBefore(LogPosition(4)))
                .expect("trim")
        );
        assert!(state.entries.is_empty());
        assert_eq!(state.last_position, LogPosition(3));

        state
            .apply_op(&JournalOp::Append {
                truncate_after: None,
                entries: vec![entry(4, 1)],
            })
            .expect("append pos 4");
        assert_eq!(state.entries.len(), 1);
        assert_eq!(state.snapshot_header_last_position(), LogPosition(3));
    }
}
