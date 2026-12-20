//! Fold trigger state measured against the last durable base.

use std::time::Duration;

use strata_node::doc::FoldMeasurement;
use strata_substrate::{LogPosition, MonoTime};

#[derive(Clone, Copy)]
pub(super) struct Limits {
    pub(super) age: Duration,
    pub(super) bytes: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            age: Duration::from_mins(5),
            bytes: 64 * 1024 * 1024,
        }
    }
}

pub(super) struct FoldSchedule {
    base: FoldBase,
    measured: LogPosition,
    bytes: usize,
    first_pending: Option<MonoTime>,
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct FoldBase {
    pub(super) version: u64,
    pub(super) applied: LogPosition,
}

impl FoldSchedule {
    pub(super) const fn at(base: FoldBase) -> Self {
        Self {
            base,
            measured: base.applied,
            bytes: 0,
            first_pending: None,
        }
    }

    pub(super) const fn measured(&self) -> LogPosition {
        self.measured
    }

    pub(super) const fn folded_through(&self) -> LogPosition {
        self.base.applied
    }

    pub(super) fn observe(&mut self, through: LogPosition, now: MonoTime) -> bool {
        if through <= self.base.applied {
            return false;
        }
        self.first_pending.get_or_insert(now);
        true
    }

    pub(super) fn add(&mut self, measurement: FoldMeasurement) {
        self.measured = measurement.through;
        self.bytes = self.bytes.saturating_add(measurement.journal_bytes);
    }

    pub(super) fn due(&self, now: MonoTime, limits: Limits) -> bool {
        self.bytes >= limits.bytes
            || self.first_pending.is_some_and(|first| {
                Duration::from_nanos(now.0.saturating_sub(first.0)) >= limits.age
            })
    }

    pub(super) fn advance(&mut self, base: FoldBase, target: LogPosition) {
        self.base = base;
        self.measured = base.applied;
        self.bytes = 0;
        if base.applied >= target {
            self.first_pending = None;
        }
    }
}
