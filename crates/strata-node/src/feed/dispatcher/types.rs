//! Configuration, lease, poison-DLQ, and KEDA metrics types for [`super::CompetingDispatcher`].

use std::time::Duration;

use strata_substrate::MonoTime;

use crate::catalog::FeedImagePolicy;
use crate::feed::FeedChange;
use crate::feed::poison::{DEFAULT_HANDLER_MAX_ATTEMPTS, PoisonReason};

use super::state::{DispatchMode, RecordId};

/// Default bounded unacknowledged record window per `(partition_id, consumer_group)`.
pub const DEFAULT_DISPATCH_WINDOW_SIZE: usize = 4_096;

/// Hard upper bound on unacknowledged window size.
pub const MAX_DISPATCH_WINDOW_SIZE: usize = 16_384;

/// Default lease visibility timeout before an unacked delivery is reclaimed.
pub const DEFAULT_VISIBILITY_TIMEOUT: Duration = Duration::from_secs(30);

/// Configuration governing a [`super::CompetingDispatcher`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DispatcherConfig {
    pub mode: DispatchMode,
    /// Number of leading key tuple components forming the stickiness group (`0` = full key).
    pub group_depth: usize,
    pub window_size: usize,
    pub visibility_timeout: Duration,
    pub max_delivery_attempts: u32,
    pub feed_images: FeedImagePolicy,
}

impl DispatcherConfig {
    /// Clamps `window_size`, `max_delivery_attempts`, and `visibility_timeout` to safe bounds.
    #[must_use]
    pub fn normalized(mut self) -> Self {
        self.window_size = self.window_size.clamp(1, MAX_DISPATCH_WINDOW_SIZE);
        self.max_delivery_attempts = self.max_delivery_attempts.max(1);
        if self.visibility_timeout.is_zero() {
            self.visibility_timeout = Duration::from_millis(1);
        }
        self
    }
}

impl Default for DispatcherConfig {
    fn default() -> Self {
        Self {
            mode: DispatchMode::KeySticky,
            group_depth: 0,
            window_size: DEFAULT_DISPATCH_WINDOW_SIZE,
            visibility_timeout: DEFAULT_VISIBILITY_TIMEOUT,
            max_delivery_attempts: DEFAULT_HANDLER_MAX_ATTEMPTS,
            feed_images: FeedImagePolicy::NewAndOld,
        }
    }
}

/// One record leased to a worker pod via [`super::CompetingDispatcher::pull`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LeasedRecord {
    pub delivery_id: u64,
    pub record_id: RecordId,
    pub change: FeedChange,
    pub attempt: u32,
    pub lease_expires_at: MonoTime,
}

/// A poison record awaiting durable persistence into `{ks}.deadletter.{consumer}` before
/// advancing its acknowledgement bit via [`super::CompetingDispatcher::confirm_dead_lettered`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PendingDeadLetter {
    pub record_id: RecordId,
    pub change: FeedChange,
    pub reason: PoisonReason,
    pub error_message: String,
    pub attempts: u32,
}

/// Summary returned by [`super::CompetingDispatcher::ack`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct AckOutcome {
    pub acked_count: usize,
    pub acked_floor: u64,
}

/// Summary returned by [`super::CompetingDispatcher::nack`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NackOutcome {
    /// Ignored because `delivery_id` was unknown, already acked, or owned by another worker.
    Stale,
    /// Lease released; record is immediately ready for redelivery.
    Requeued { attempts: u32 },
    /// Record exhausted `max_delivery_attempts` (or terminal nack); moved to pending DLQ.
    PendingDeadLetter { attempts: u32 },
}

/// KEDA-ready lag and health snapshot for one `(partition_id, consumer_group)` dispatcher.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DispatchMetricsSnapshot {
    pub acked_floor: u64,
    pub loaded_through: u64,
    pub tip_position: u64,
    pub lag_entries: u64,
    pub in_flight: usize,
    pub pending_dead_letters: usize,
    pub window_buffered: usize,
    pub dlq_total: u64,
    pub sealed: bool,
    pub drained: bool,
}
