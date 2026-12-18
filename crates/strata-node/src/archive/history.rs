//! Bounded checkpoint reads for upload authorization and journal activation checks.

use std::collections::VecDeque;
use std::sync::Arc;
use std::task::Poll;

use strata_substrate::{Epoch, LogPoint, LogPosition, ObjectStore};

use crate::coord::{CoordError, OwnerHistoryCursor, OwnerHistoryEntry, PartitionHead};

pub(super) const PAGES_PER_STEP: usize = 8;
const CACHED_PAGES: usize = 8;

pub(super) struct HistoryBudget(usize);

impl Default for HistoryBudget {
    fn default() -> Self {
        Self(PAGES_PER_STEP)
    }
}

struct CachedPage {
    start: OwnerHistoryCursor,
    next: OwnerHistoryCursor,
    entries: Arc<[OwnerHistoryEntry]>,
}

pub(super) struct CheckpointHistory {
    start: OwnerHistoryCursor,
    cache: VecDeque<CachedPage>,
}

impl CheckpointHistory {
    pub(super) fn new(head: &PartitionHead) -> Result<Self, CoordError> {
        Ok(Self {
            start: OwnerHistoryCursor::new(head)?,
            cache: VecDeque::new(),
        })
    }

    pub(super) fn start(&self) -> OwnerHistoryCursor {
        self.start.clone()
    }

    pub(super) async fn read<S: ObjectStore>(
        &mut self,
        store: &S,
        head: &PartitionHead,
        cursor: &mut OwnerHistoryCursor,
        oldest: Epoch,
        budget: &mut HistoryBudget,
    ) -> Result<Poll<Option<Arc<[OwnerHistoryEntry]>>>, CoordError> {
        let Some(remaining) = budget.0.checked_sub(1) else {
            return Ok(Poll::Pending);
        };
        budget.0 = remaining;

        if let Some(page) = self.cache.iter().find(|page| page.start == *cursor) {
            if page
                .entries
                .last()
                .is_some_and(|entry| entry.partition_epoch >= oldest)
            {
                *cursor = page.next.clone();
                return Ok(Poll::Ready(Some(Arc::clone(&page.entries))));
            }
            return Ok(Poll::Ready(None));
        }

        let start = cursor.clone();
        let Some(entries) = cursor.read_through(store, head, oldest).await? else {
            return Ok(Poll::Ready(None));
        };
        let entries = Arc::from(entries);
        if self.cache.len() == CACHED_PAGES {
            self.cache.pop_front();
        }
        self.cache.push_back(CachedPage {
            start,
            next: cursor.clone(),
            entries: Arc::clone(&entries),
        });
        Ok(Poll::Ready(Some(entries)))
    }
}

/// The nearest recorded activations on either side of a journal position.
#[derive(Clone, Copy, Default)]
pub(super) struct ActivationBounds {
    pub(super) at_or_before: Option<LogPoint>,
    pub(super) after: Option<LogPoint>,
}

impl ActivationBounds {
    fn visit<'a>(
        &mut self,
        position: LogPosition,
        entries: impl DoubleEndedIterator<Item = &'a OwnerHistoryEntry>,
    ) {
        for point in entries.rev().filter_map(|entry| {
            Some(LogPoint {
                position: entry.first_position?,
                epoch: entry.partition_epoch,
            })
        }) {
            if point.position <= position {
                self.at_or_before = Some(point);
                break;
            }
            self.after = Some(point);
        }
    }

    fn covers(self, position: LogPosition) -> bool {
        self.at_or_before
            .is_none_or(|point| point.position <= position)
            && self.after.is_none_or(|point| position < point.position)
    }
}

pub(super) struct ActivationLookup {
    position: LogPosition,
    bounds: ActivationBounds,
    cursor: Option<OwnerHistoryCursor>,
}

impl ActivationLookup {
    pub(super) fn new(
        position: LogPosition,
        head: &PartitionHead,
        history: &CheckpointHistory,
    ) -> Self {
        let mut bounds = ActivationBounds::default();
        bounds.visit(position, head.owner_history.values());
        Self {
            position,
            bounds,
            cursor: bounds.at_or_before.is_none().then(|| history.start()),
        }
    }

    pub(super) fn covers(&self, position: LogPosition) -> bool {
        if self.cursor.is_some() {
            self.position == position
        } else {
            self.bounds.covers(position)
        }
    }

    pub(super) async fn resolve<S: ObjectStore>(
        &mut self,
        store: &S,
        head: &PartitionHead,
        history: &mut CheckpointHistory,
        budget: &mut HistoryBudget,
    ) -> Result<Poll<ActivationBounds>, CoordError> {
        while let Some(cursor) = &mut self.cursor {
            match history.read(store, head, cursor, Epoch(1), budget).await? {
                Poll::Ready(Some(entries)) => {
                    self.bounds.visit(self.position, entries.iter());
                    if self.bounds.at_or_before.is_some() {
                        self.cursor = None;
                    }
                }
                Poll::Ready(None) => self.cursor = None,
                Poll::Pending => return Ok(Poll::Pending),
            }
        }
        Ok(Poll::Ready(self.bounds))
    }
}
