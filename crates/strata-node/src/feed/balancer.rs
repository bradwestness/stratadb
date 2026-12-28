//! Clock-free monotonic liveness tracking, deterministic lease balancing, and
//! `OnPositionExpired` opt-in restart policies (`specs/client-behavior.md` §5 & §6.1).

use std::collections::{BTreeMap, BTreeSet};

use strata_substrate::{LogPosition, MonoTime};

use crate::doc::DocumentVersion;

use super::FeedError;
use super::leases::{
    GapRecord, LEASE_EXPIRY_WINDOW, LeaseDoc, MAX_LEASE_GAP_HISTORY, ObservedLease,
};

/// Clock-free monotonic liveness tracker: an entity expires when its `DocumentVersion`
/// remains unchanged for [`LEASE_EXPIRY_WINDOW`] (`30 s`) on the observer's monotonic clock.
#[derive(Clone, Debug, Default)]
pub struct MonotonicLivenessTracker {
    observed: BTreeMap<String, (DocumentVersion, MonoTime)>,
}

impl MonotonicLivenessTracker {
    /// Creates an empty liveness tracker.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            observed: BTreeMap::new(),
        }
    }

    /// Observes `(id, version)` at monotonic timestamp `now`. Resets the expiry timer whenever
    /// `version` changes or `id` is seen for the first time.
    pub fn observe(&mut self, id: &str, version: DocumentVersion, now: MonoTime) {
        match self.observed.get_mut(id) {
            Some((prev_ver, last_changed)) => {
                if *prev_ver != version {
                    *prev_ver = version;
                    *last_changed = now;
                }
            }
            None => {
                self.observed.insert(id.to_owned(), (version, now));
            }
        }
    }

    /// Returns `true` if `id` has been observed with an unchanged version for `>= 30 s`.
    #[must_use]
    pub fn is_expired(&self, id: &str, now: MonoTime) -> bool {
        let threshold_ns = u64::try_from(LEASE_EXPIRY_WINDOW.as_nanos()).unwrap_or(u64::MAX);
        self.observed
            .get(id)
            .is_some_and(|(_, changed)| now.0.saturating_sub(changed.0) >= threshold_ns)
    }

    /// Removes entries no longer present in the scanned keyspace to bound memory.
    pub fn retain_ids(&mut self, active: &BTreeSet<String>) {
        self.observed.retain(|id, _| active.contains(id));
    }
}

/// Single deterministic lease acquisition or steal planned for one rebalance interval (`10 s`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RebalanceAction {
    /// No lease change needed this interval.
    None,
    /// Acquire an unowned or expired partition lease (lowest partition ID first).
    Claim {
        partition_id: String,
        expected_version: DocumentVersion,
    },
    /// Steal at most 1 lease from an overloaded owner holding `> ceil(leases / live)`.
    Steal {
        partition_id: String,
        from_owner: String,
        expected_version: DocumentVersion,
    },
}

/// Computes the deterministic rebalancing action for `self_id` in one `10 s` interval
/// (`specs/client-behavior.md` §6.1):
///
/// - `target = ceil(leases / live)`, `floor = floor(leases / live)`
/// - Claims an unowned or expired lease (lowest `partition_id` first) if `my_count < target`.
/// - Otherwise, if `my_count < floor`, steals at most **1** lease (lowest `partition_id` first)
///   from an instance holding `> target` leases.
#[must_use]
pub fn plan_rebalance_action(
    self_id: &str,
    live_instances: &BTreeSet<String>,
    leases: &[ObservedLease],
    lease_liveness: &MonotonicLivenessTracker,
    now: MonoTime,
) -> RebalanceAction {
    if leases.is_empty() || !live_instances.contains(self_id) {
        return RebalanceAction::None;
    }
    let live_count = live_instances.len();
    let total_leases = leases.len();
    let floor = total_leases / live_count;
    let target = total_leases.div_ceil(live_count);

    let owner_counts = count_active_owners(live_instances, leases, lease_liveness, now);
    let my_count = owner_counts.get(self_id).copied().unwrap_or(0);

    if my_count < target
        && let Some(action) = find_claimable_lease(live_instances, leases, lease_liveness, now)
    {
        return action;
    }
    if my_count < floor
        && let Some(action) = find_stealable_lease(self_id, leases, &owner_counts, target)
    {
        return action;
    }
    RebalanceAction::None
}

fn count_active_owners<'a>(
    live_instances: &'a BTreeSet<String>,
    leases: &[ObservedLease],
    lease_liveness: &MonotonicLivenessTracker,
    now: MonoTime,
) -> BTreeMap<&'a str, usize> {
    let mut counts: BTreeMap<&str, usize> =
        live_instances.iter().map(|i| (i.as_str(), 0)).collect();
    for obs in leases {
        if lease_liveness.is_expired(&obs.doc.partition_id, now) {
            continue;
        }
        if let Some(owner) = obs.doc.owner.as_deref()
            && let Some(count) = counts.get_mut(owner)
        {
            *count += 1;
        }
    }
    counts
}

fn find_claimable_lease(
    live_instances: &BTreeSet<String>,
    leases: &[ObservedLease],
    lease_liveness: &MonotonicLivenessTracker,
    now: MonoTime,
) -> Option<RebalanceAction> {
    for obs in leases {
        let expired = lease_liveness.is_expired(&obs.doc.partition_id, now);
        let owner_live = obs
            .doc
            .owner
            .as_deref()
            .is_some_and(|o| live_instances.contains(o));
        if !owner_live || expired {
            return Some(RebalanceAction::Claim {
                partition_id: obs.doc.partition_id.clone(),
                expected_version: obs.version,
            });
        }
    }
    None
}

fn find_stealable_lease(
    self_id: &str,
    leases: &[ObservedLease],
    owner_counts: &BTreeMap<&str, usize>,
    target: usize,
) -> Option<RebalanceAction> {
    for obs in leases {
        if let Some(owner) = obs.doc.owner.as_deref()
            && owner != self_id
            && owner_counts.get(owner).copied().unwrap_or(0) > target
        {
            return Some(RebalanceAction::Steal {
                partition_id: obs.doc.partition_id.clone(),
                from_owner: owner.to_owned(),
                expected_version: obs.version,
            });
        }
    }
    None
}

/// Opt-in consumer policy when a partition's feed cursor predates retained history
/// (`specs/client-behavior.md` §5).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum OnPositionExpired {
    /// Default fail-closed behavior: stop the feed and surface `PositionExpired`.
    #[default]
    Stop,
    /// Opt-in: jump forward to `earliest_available` and record the gap on the lease.
    RestartFromEarliest,
    /// Opt-in: jump forward to the partition's live tip (`latest_position`) and record the gap.
    RestartFromNow,
}

/// Applies `policy` when `PositionExpired { earliest_available }` is encountered on `lease`.
///
/// Updates `lease.position`, records `{from, to, policy, at_ms}` in `lease.gaps` (retaining the
/// newest `10` entries), and returns the new resume position—or returns `Err(PositionExpired)`
/// when `policy == OnPositionExpired::Stop`.
pub fn apply_position_expired_policy(
    policy: OnPositionExpired,
    lease: &mut LeaseDoc,
    earliest_available: LogPosition,
    latest_position: LogPosition,
    now_ms: u64,
) -> Result<LogPosition, FeedError> {
    let from = lease.position;
    let (next_pos, policy_name) = match policy {
        OnPositionExpired::Stop => {
            return Err(FeedError::PositionExpired { earliest_available });
        }
        OnPositionExpired::RestartFromEarliest => (
            LogPosition(earliest_available.0.saturating_sub(1)),
            "restart_from_earliest",
        ),
        OnPositionExpired::RestartFromNow => (latest_position, "restart_from_now"),
    };
    lease.position = next_pos.0;
    lease.gaps.push(GapRecord {
        from,
        to: next_pos.0,
        policy: policy_name.to_owned(),
        at_ms: now_ms,
    });
    if lease.gaps.len() > MAX_LEASE_GAP_HISTORY {
        let drain_count = lease.gaps.len() - MAX_LEASE_GAP_HISTORY;
        lease.gaps.drain(0..drain_count);
    }
    Ok(next_pos)
}
