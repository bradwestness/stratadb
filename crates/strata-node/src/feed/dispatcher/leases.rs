//! In-memory active lease scheduler and `KeySticky` per-group FIFO queues for
//! [`super::CompetingDispatcher`].

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use bytes::Bytes;
use strata_keys::{decode_tuple, group_prefix_bytes};
use strata_substrate::MonoTime;

use crate::feed::FeedChange;
use crate::feed::poison::PoisonReason;

use super::state::{DispatchMode, RecordId};
use super::types::{LeasedRecord, NackOutcome, PendingDeadLetter};

struct WindowEntry {
    change: FeedChange,
    sticky_key: Bytes,
    state: EntryState,
}

#[derive(Clone, Debug)]
enum EntryState {
    Ready,
    InFlight(ActiveLease),
    PendingDlq {
        reason: PoisonReason,
        error_message: String,
        attempts: u32,
    },
}

#[derive(Clone, Debug)]
struct ActiveLease {
    delivery_id: u64,
    worker_id: String,
    expires_at: MonoTime,
}

/// Manages buffered unacknowledged records, active worker leases, and per-group FIFO ordering.
pub(super) struct LeaseTable {
    mode: DispatchMode,
    group_depth: usize,
    visibility_timeout: Duration,
    max_delivery_attempts: u32,
    window: BTreeMap<RecordId, WindowEntry>,
    by_delivery: BTreeMap<u64, RecordId>,
    sticky_queues: BTreeMap<Bytes, BTreeSet<RecordId>>,
    next_delivery_id: u64,
}

impl LeaseTable {
    pub(super) fn new(
        mode: DispatchMode,
        group_depth: usize,
        visibility_timeout: Duration,
        max_delivery_attempts: u32,
    ) -> Self {
        Self {
            mode,
            group_depth,
            visibility_timeout,
            max_delivery_attempts,
            window: BTreeMap::new(),
            by_delivery: BTreeMap::new(),
            sticky_queues: BTreeMap::new(),
            next_delivery_id: 1,
        }
    }

    pub(super) fn len(&self) -> usize {
        self.window.len()
    }

    pub(super) fn is_empty(&self) -> bool {
        self.window.is_empty()
    }

    pub(super) fn in_flight_count(&self) -> usize {
        self.by_delivery.len()
    }

    pub(super) fn pending_dlq_count(&self) -> usize {
        self.window
            .values()
            .filter(|e| matches!(e.state, EntryState::PendingDlq { .. }))
            .count()
    }

    pub(super) fn record_ids(&self) -> Vec<RecordId> {
        self.window.keys().copied().collect()
    }

    pub(super) fn insert(&mut self, id: RecordId, change: FeedChange, prior_attempts: u32) -> bool {
        if self.window.contains_key(&id) {
            return false;
        }
        let sticky_key = extract_sticky_key(&change.key, self.group_depth);
        let state = if prior_attempts >= self.max_delivery_attempts {
            EntryState::PendingDlq {
                reason: PoisonReason::Handler,
                error_message: "exhausted max delivery attempts prior to recovery".to_owned(),
                attempts: prior_attempts,
            }
        } else {
            EntryState::Ready
        };
        self.sticky_queues
            .entry(sticky_key.clone())
            .or_default()
            .insert(id);
        self.window.insert(
            id,
            WindowEntry {
                change,
                sticky_key,
                state,
            },
        );
        true
    }

    pub(super) fn reclaim_expired(
        &mut self,
        now: MonoTime,
        delivery_counts: &BTreeMap<RecordId, u32>,
    ) -> usize {
        let expired: Vec<(RecordId, u64)> = self
            .window
            .iter()
            .filter_map(|(&id, entry)| match &entry.state {
                EntryState::InFlight(lease) if now >= lease.expires_at => {
                    Some((id, lease.delivery_id))
                }
                _ => None,
            })
            .collect();
        for (id, delivery_id) in &expired {
            self.by_delivery.remove(delivery_id);
            let attempts = delivery_counts.get(id).copied().unwrap_or(1);
            if let Some(entry) = self.window.get_mut(id) {
                entry.state = if attempts >= self.max_delivery_attempts {
                    EntryState::PendingDlq {
                        reason: PoisonReason::Handler,
                        error_message: "visibility timeout exceeded max delivery attempts"
                            .to_owned(),
                        attempts,
                    }
                } else {
                    EntryState::Ready
                };
            }
        }
        expired.len()
    }

    pub(super) fn pull(
        &mut self,
        worker_id: &str,
        max_records: usize,
        now: MonoTime,
        delivery_counts: &mut BTreeMap<RecordId, u32>,
    ) -> Vec<LeasedRecord> {
        let _ = self.reclaim_expired(now, delivery_counts);
        if max_records == 0 {
            return Vec::new();
        }
        let eligible = self.select_eligible_ids(max_records);
        let expires_at = self.lease_deadline(now);
        let mut leased = Vec::with_capacity(eligible.len());
        for id in eligible {
            let delivery_id = self.next_delivery_id;
            self.next_delivery_id = self.next_delivery_id.saturating_add(1);
            let attempt = {
                let slot = delivery_counts.entry(id).or_insert(0);
                *slot = slot.saturating_add(1);
                *slot
            };
            self.by_delivery.insert(delivery_id, id);
            if let Some(entry) = self.window.get_mut(&id) {
                entry.state = EntryState::InFlight(ActiveLease {
                    delivery_id,
                    worker_id: worker_id.to_owned(),
                    expires_at,
                });
                leased.push(LeasedRecord {
                    delivery_id,
                    record_id: id,
                    change: entry.change.clone(),
                    attempt,
                    lease_expires_at: expires_at,
                });
            }
        }
        leased
    }

    fn select_eligible_ids(&self, max_records: usize) -> Vec<RecordId> {
        let mut out = Vec::new();
        let mut reserved_sticky: BTreeSet<&[u8]> = BTreeSet::new();
        for (&id, entry) in &self.window {
            if out.len() >= max_records {
                break;
            }
            if !matches!(entry.state, EntryState::Ready) {
                continue;
            }
            if self.mode == DispatchMode::KeySticky {
                let is_head = self
                    .sticky_queues
                    .get(&entry.sticky_key)
                    .and_then(|q| q.first().copied())
                    == Some(id);
                if !is_head || !reserved_sticky.insert(entry.sticky_key.as_ref()) {
                    continue;
                }
            }
            out.push(id);
        }
        out
    }

    pub(super) fn take_owned_delivery(
        &mut self,
        worker_id: &str,
        delivery_id: u64,
    ) -> Option<RecordId> {
        let &id = self.by_delivery.get(&delivery_id)?;
        let matches = self.window.get(&id).is_some_and(|e| {
            matches!(
                &e.state,
                EntryState::InFlight(l) if l.worker_id == worker_id && l.delivery_id == delivery_id
            )
        });
        if !matches {
            return None;
        }
        self.by_delivery.remove(&delivery_id);
        Some(id)
    }

    pub(super) fn nack(
        &mut self,
        worker_id: &str,
        delivery_id: u64,
        reason: &str,
        terminal: bool,
        delivery_counts: &BTreeMap<RecordId, u32>,
    ) -> NackOutcome {
        let Some(id) = self.take_owned_delivery(worker_id, delivery_id) else {
            return NackOutcome::Stale;
        };
        let attempts = delivery_counts.get(&id).copied().unwrap_or(1);
        let poison_now = terminal || attempts >= self.max_delivery_attempts;
        if let Some(entry) = self.window.get_mut(&id) {
            if poison_now {
                entry.state = EntryState::PendingDlq {
                    reason: if terminal {
                        PoisonReason::Deserialization
                    } else {
                        PoisonReason::Handler
                    },
                    error_message: reason.to_owned(),
                    attempts,
                };
                return NackOutcome::PendingDeadLetter { attempts };
            }
            entry.state = EntryState::Ready;
        }
        NackOutcome::Requeued { attempts }
    }

    pub(super) fn extend_lease(
        &mut self,
        worker_id: &str,
        delivery_ids: &[u64],
        now: MonoTime,
    ) -> usize {
        let new_exp = self.lease_deadline(now);
        let mut extended = 0usize;
        for &delivery_id in delivery_ids {
            let Some(&id) = self.by_delivery.get(&delivery_id) else {
                continue;
            };
            if let Some(entry) = self.window.get_mut(&id)
                && let EntryState::InFlight(lease) = &mut entry.state
                && lease.worker_id == worker_id
                && lease.delivery_id == delivery_id
            {
                lease.expires_at = new_exp;
                extended += 1;
            }
        }
        extended
    }

    pub(super) fn release_deliveries(
        &mut self,
        worker_id: &str,
        delivery_ids: &[u64],
        count_as_failure: bool,
        delivery_counts: &mut BTreeMap<RecordId, u32>,
    ) -> usize {
        let mut released = 0usize;
        for &delivery_id in delivery_ids {
            let Some(&id) = self.by_delivery.get(&delivery_id) else {
                continue;
            };
            let owned = matches!(
                self.window.get(&id).map(|e| &e.state),
                Some(EntryState::InFlight(lease)) if lease.worker_id == worker_id
            );
            if !owned {
                continue;
            }
            self.by_delivery.remove(&delivery_id);
            let attempts = adjust_attempts_on_release(delivery_counts, id, count_as_failure);
            if let Some(entry) = self.window.get_mut(&id) {
                entry.state = if count_as_failure && attempts >= self.max_delivery_attempts {
                    EntryState::PendingDlq {
                        reason: PoisonReason::Handler,
                        error_message: "worker disconnected repeatedly on record".to_owned(),
                        attempts,
                    }
                } else {
                    EntryState::Ready
                };
            }
            released += 1;
        }
        released
    }

    pub(super) fn release_worker(
        &mut self,
        worker_id: &str,
        count_as_failure: bool,
        delivery_counts: &mut BTreeMap<RecordId, u32>,
    ) -> usize {
        let owned: Vec<u64> = self
            .window
            .values()
            .filter_map(|entry| match &entry.state {
                EntryState::InFlight(lease) if lease.worker_id == worker_id => {
                    Some(lease.delivery_id)
                }
                _ => None,
            })
            .collect();
        self.release_deliveries(worker_id, &owned, count_as_failure, delivery_counts)
    }

    pub(super) fn pending_dead_letters(&self) -> Vec<PendingDeadLetter> {
        self.window
            .iter()
            .filter_map(|(&record_id, entry)| match &entry.state {
                EntryState::PendingDlq {
                    reason,
                    error_message,
                    attempts,
                } => Some(PendingDeadLetter {
                    record_id,
                    change: entry.change.clone(),
                    reason: *reason,
                    error_message: error_message.clone(),
                    attempts: *attempts,
                }),
                _ => None,
            })
            .collect()
    }

    pub(super) fn is_pending_dlq(&self, id: RecordId) -> bool {
        self.window
            .get(&id)
            .is_some_and(|e| matches!(e.state, EntryState::PendingDlq { .. }))
    }

    pub(super) fn promote_ready_if_exhausted(&mut self, id: RecordId, attempts: u32) {
        if attempts < self.max_delivery_attempts {
            return;
        }
        if let Some(entry) = self.window.get_mut(&id)
            && matches!(entry.state, EntryState::Ready)
        {
            entry.state = EntryState::PendingDlq {
                reason: PoisonReason::Handler,
                error_message: "exhausted max delivery attempts on peer owner".to_owned(),
                attempts,
            };
        }
    }

    pub(super) fn evict(&mut self, id: RecordId) {
        if let Some(entry) = self.window.remove(&id) {
            if let EntryState::InFlight(lease) = entry.state {
                self.by_delivery.remove(&lease.delivery_id);
            }
            if let Some(queue) = self.sticky_queues.get_mut(&entry.sticky_key) {
                queue.remove(&id);
                if queue.is_empty() {
                    self.sticky_queues.remove(&entry.sticky_key);
                }
            }
        }
    }

    fn lease_deadline(&self, now: MonoTime) -> MonoTime {
        MonoTime(
            now.0.saturating_add(
                u64::try_from(self.visibility_timeout.as_nanos()).unwrap_or(u64::MAX),
            ),
        )
    }
}

fn adjust_attempts_on_release(
    delivery_counts: &mut BTreeMap<RecordId, u32>,
    id: RecordId,
    count_as_failure: bool,
) -> u32 {
    if count_as_failure {
        return delivery_counts.get(&id).copied().unwrap_or(1);
    }
    let next = delivery_counts
        .get(&id)
        .copied()
        .unwrap_or(0)
        .saturating_sub(1);
    if next == 0 {
        delivery_counts.remove(&id);
    } else {
        delivery_counts.insert(id, next);
    }
    next
}

fn extract_sticky_key(encoded_key: &Bytes, group_depth: usize) -> Bytes {
    if group_depth == 0 {
        return encoded_key.clone();
    }
    let Ok(tuple) = decode_tuple(encoded_key) else {
        return encoded_key.clone();
    };
    if tuple.0.len() < group_depth {
        return encoded_key.clone();
    }
    group_prefix_bytes(&tuple.0, group_depth).unwrap_or_else(|_| encoded_key.clone())
}
