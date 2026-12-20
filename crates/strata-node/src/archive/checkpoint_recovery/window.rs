//! Tracks catalog windows, physical cursors and bookmarks across retention classes.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;

use strata_substrate::LogPosition;

use crate::archive::{CheckpointRetentionPolicy, NodeCatalog};
use crate::coord::RetentionClass;

pub(super) fn record_catalog_windows(
    windows: &mut BTreeMap<RetentionClass, PublishedWindow>,
    catalog: &NodeCatalog,
    partition_id: &str,
    retention: Option<&CheckpointRetentionPolicy>,
    retry_gap: bool,
) {
    for segment in catalog
        .segments
        .iter()
        .filter(|segment| retention.is_none_or(|policy| policy.protects(segment.retention_class)))
    {
        for span in &segment.partitions {
            if span.partition_id == partition_id {
                windows
                    .entry(segment.retention_class)
                    .and_modify(|window| window.extend(span.first_pos, segment.seq, retry_gap))
                    .or_insert_with(|| PublishedWindow::new(span.first_pos, segment.seq));
            }
        }
    }
}

pub(super) fn resume_window(
    windows: &mut BTreeMap<RetentionClass, PublishedWindow>,
    after: LogPosition,
    preferred: RetentionClass,
    resume_bookmark: bool,
) -> Option<(RetentionClass, NonZeroU64, u64)> {
    let (&class, window) = windows
        .iter_mut()
        .filter(|(_, window)| window.is_ready(after))
        .min_by_key(|(class, window)| {
            (
                resume_bookmark && !window.bookmark_ready(after),
                window.first,
                **class != preferred,
            )
        })?;
    let (start, limit) = window.resume(after)?;
    Some((class, start, limit))
}

pub(super) struct PublishedWindow {
    first: LogPosition,
    // Recovered copies can appear out of journal order. A cataloged slot
    // extends the physical scan even when its entries were already hashed.
    limit: u64,
    next_slot: Option<NonZeroU64>,
    gap_at: Option<LogPosition>,
    // Order blocked slots by their earliest unhashed position. Retain only
    // bookmarks across windows, so a stalled stream holds no segment bytes.
    bookmarks: BTreeSet<(LogPosition, NonZeroU64)>,
}

impl PublishedWindow {
    pub(super) fn new(first: LogPosition, limit: u64) -> Self {
        Self {
            first,
            limit,
            next_slot: Some(NonZeroU64::MIN),
            gap_at: None,
            bookmarks: BTreeSet::new(),
        }
    }

    pub(super) fn is_ready(&self, after: LogPosition) -> bool {
        self.bookmark_ready(after)
            || (self.gap_at != Some(after) && self.published_slot().is_some())
    }

    pub(super) fn has_unread_slots(&self) -> bool {
        !self.bookmarks.is_empty() || self.published_slot().is_some()
    }

    pub(super) fn bookmark_ready(&self, after: LogPosition) -> bool {
        self.bookmarks
            .first()
            .is_some_and(|(position, _)| position.0 <= after.0.saturating_add(1))
    }

    fn published_slot(&self) -> Option<NonZeroU64> {
        self.next_slot.filter(|slot| slot.get() <= self.limit)
    }

    fn resume(&mut self, after: LogPosition) -> Option<(NonZeroU64, u64)> {
        if self.bookmark_ready(after)
            && let Some((_, slot)) = self.bookmarks.pop_first()
        {
            return Some((slot, slot.get()));
        }
        self.published_slot().map(|slot| (slot, self.limit))
    }

    pub(super) fn finish_slot(&mut self, sequence: u64, blocked: Option<LogPosition>) {
        if self.next_slot.is_some_and(|slot| slot.get() == sequence) {
            self.next_slot = sequence.checked_add(1).and_then(NonZeroU64::new);
            self.gap_at = None;
        }
        if let Some((position, slot)) = blocked.zip(NonZeroU64::new(sequence)) {
            self.bookmarks.insert((position, slot));
        }
    }

    pub(super) fn stop_at(
        &mut self,
        sequence: u64,
        next_slot: Option<NonZeroU64>,
        gap_at: Option<LogPosition>,
    ) {
        self.next_slot = next_slot;
        self.gap_at = gap_at;
        self.bookmarks.retain(|(_, slot)| slot.get() < sequence);
    }

    fn extend(&mut self, first: LogPosition, limit: u64, retry_gap: bool) {
        self.first = self.first.min(first);
        // Runtime trim retains its catalog-driven retry. Protected recovery
        // leaves the missing slot parked until another copy advances the prefix.
        if limit > self.limit && retry_gap {
            self.gap_at = None;
        }
        self.limit = self.limit.max(limit);
    }

    pub(super) fn extend_to_physical_end(&mut self) {
        self.limit = u64::MAX;
    }
}
