//! Decentralized zone-diverse placement (RF 1 / RF 2 / RF 3), relaxed same-zone regrow,
//! draining/load rebalancing, and auto-split triggers (`docs/operations.md`).

use std::collections::{BTreeMap, BTreeSet};

use crate::TierProfile;

use super::OpsError;
use super::discovery::DiscoveredPeer;

/// Default auto-split live-byte threshold (`256 MiB`).
pub const DEFAULT_AUTO_SPLIT_MAX_BYTES: u64 = 256 * 1024 * 1024;

/// Default auto-split SST file count threshold before splitting a hot partition.
pub const DEFAULT_AUTO_SPLIT_MAX_SSTS: usize = 32;

/// Default sustained write-QPS threshold before splitting a write-hot partition.
pub const DEFAULT_AUTO_SPLIT_MAX_WRITE_QPS: u64 = 2_000;

/// Default sustained duration (`30 s`) a partition must stay above `max_write_qps` before splitting.
pub const DEFAULT_AUTO_SPLIT_HOT_DURATION_MS: u64 = 30_000;

/// Default minimum cooldown between consecutive splits of the same lineage (`5 min`).
pub const DEFAULT_AUTO_SPLIT_COOLDOWN_MS: u64 = 5 * 60 * 1_000;

/// Replication and placement policy for a partition (`target_rf` in `1..=3`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PlacementPolicy {
    pub target_rf: u8,
    pub profile: TierProfile,
    /// When `true`, allows placing/regrowing a replica in an already-used zone if no distinct
    /// fault-domain zone has an eligible live node.
    pub allow_same_zone_regrow: bool,
}

impl Default for PlacementPolicy {
    fn default() -> Self {
        Self {
            target_rf: 2,
            profile: TierProfile::Full,
            allow_same_zone_regrow: false,
        }
    }
}

/// Deterministic placement decision for a new partition.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PlacementDecision {
    pub owner: String,
    pub replicas: BTreeSet<String>,
    pub same_zone_fallback: bool,
}

/// Observed load metrics for one active partition fed into rebalancing and auto-split planners.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PartitionLoad {
    pub partition_id: String,
    pub owner: String,
    pub replicas: BTreeSet<String>,
    pub live_bytes: u64,
    pub sst_count: usize,
    pub write_qps: u64,
    pub sustained_hot_ms: u64,
    pub last_split_at_ms: u64,
}

/// Reason a partition ownership transfer was recommended by [`plan_rebalance`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RebalanceReason {
    DrainingOwner,
    DeadOwner,
    LoadImbalance,
}

/// Single deterministic graceful-handoff action planned by [`plan_rebalance`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RebalancePlan {
    pub partition_id: String,
    pub from_owner: String,
    pub to_owner: String,
    pub reason: RebalanceReason,
}

/// Policy thresholds governing automatic partition splits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AutoSplitPolicy {
    pub max_partition_bytes: u64,
    pub max_sst_count: usize,
    /// Sustained write QPS threshold (`0` disables QPS-based auto-split).
    pub max_write_qps: u64,
    /// Minimum duration in milliseconds the partition must sustain `>= max_write_qps`.
    pub min_hot_duration_ms: u64,
    pub cooldown_ms: u64,
}

impl Default for AutoSplitPolicy {
    fn default() -> Self {
        Self {
            max_partition_bytes: DEFAULT_AUTO_SPLIT_MAX_BYTES,
            max_sst_count: DEFAULT_AUTO_SPLIT_MAX_SSTS,
            max_write_qps: DEFAULT_AUTO_SPLIT_MAX_WRITE_QPS,
            min_hot_duration_ms: DEFAULT_AUTO_SPLIT_HOT_DURATION_MS,
            cooldown_ms: DEFAULT_AUTO_SPLIT_COOLDOWN_MS,
        }
    }
}

/// Reason an automatic split was triggered by [`should_auto_split`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AutoSplitTrigger {
    SizeThreshold,
    SstFanout,
    WriteQps,
}

/// Computes an initial zone-diverse placement supporting RF 1, RF 2, and RF 3 three-zone mode.
///
/// Prefers distinct availability zones sorted by `(owned_partitions, node_id)`. Only uses a
/// same-zone node when distinct zones `< target_rf` and `policy.allow_same_zone_regrow == true`.
pub fn plan_initial_placement(
    peers: &[DiscoveredPeer],
    policy: &PlacementPolicy,
) -> Result<PlacementDecision, OpsError> {
    if !(1..=3).contains(&policy.target_rf) {
        return Err(OpsError::InvalidReplicationFactor(policy.target_rf));
    }
    let mut eligible: Vec<&DiscoveredPeer> = peers
        .iter()
        .filter(|p| p.is_eligible_for(policy.profile))
        .collect();
    eligible.sort_by(|a, b| {
        a.owned_partitions
            .cmp(&b.owned_partitions)
            .then_with(|| a.node_id.cmp(&b.node_id))
    });

    let target = usize::from(policy.target_rf);
    let mut chosen: Vec<&DiscoveredPeer> = Vec::with_capacity(target);
    let mut used_zones: BTreeSet<&str> = BTreeSet::new();

    for peer in &eligible {
        if chosen.len() == target {
            break;
        }
        if used_zones.insert(peer.zone.as_str()) {
            chosen.push(peer);
        }
    }

    let mut same_zone_fallback = false;
    if chosen.len() < target && policy.allow_same_zone_regrow {
        for peer in &eligible {
            if chosen.len() == target {
                break;
            }
            if !chosen.iter().any(|c| c.node_id == peer.node_id) {
                chosen.push(peer);
                same_zone_fallback = true;
            }
        }
    }

    if chosen.len() < target {
        return Err(OpsError::InsufficientNodes {
            target_rf: policy.target_rf,
            reason: format!(
                "only {} eligible nodes across {} distinct zones (allow_same_zone_regrow={})",
                eligible.len(),
                used_zones.len(),
                policy.allow_same_zone_regrow
            ),
        });
    }

    let owner = chosen[0].node_id.clone();
    let replicas = chosen.into_iter().map(|p| p.node_id.clone()).collect();
    Ok(PlacementDecision {
        owner,
        replicas,
        same_zone_fallback,
    })
}

/// Selects the best learner candidate to regrow a degraded partition toward `policy.target_rf`.
///
/// Strictly prefers an eligible peer in a zone not currently represented in `current_replicas`.
/// Falls back to an eligible same-zone peer only when `policy.allow_same_zone_regrow == true`.
/// Returns `Some((candidate_node_id, used_same_zone_fallback))` or `None` if already at target RF
/// or no eligible candidate exists.
#[must_use]
pub fn plan_regrow_candidate(
    peers: &[DiscoveredPeer],
    current_replicas: &BTreeSet<String>,
    policy: &PlacementPolicy,
) -> Option<(String, bool)> {
    if current_replicas.len() >= usize::from(policy.target_rf) {
        return None;
    }
    let used_zones: BTreeSet<&str> = peers
        .iter()
        .filter(|p| current_replicas.contains(&p.node_id))
        .map(|p| p.zone.as_str())
        .collect();

    let mut candidates: Vec<&DiscoveredPeer> = peers
        .iter()
        .filter(|p| !current_replicas.contains(&p.node_id) && p.is_eligible_for(policy.profile))
        .collect();
    candidates.sort_by(|a, b| {
        a.owned_partitions
            .cmp(&b.owned_partitions)
            .then_with(|| a.node_id.cmp(&b.node_id))
    });

    if let Some(cross_zone) = candidates
        .iter()
        .find(|p| !used_zones.contains(p.zone.as_str()))
    {
        return Some((cross_zone.node_id.clone(), false));
    }
    if policy.allow_same_zone_regrow {
        return candidates.first().map(|p| (p.node_id.clone(), true));
    }
    None
}

/// Plans at most one graceful ownership transfer per round to evacuate draining/dead owners or
/// smooth ownership imbalance when `max_owned - min_owned >= min_imbalance_delta`.
#[must_use]
pub fn plan_rebalance(
    peers: &[DiscoveredPeer],
    partitions: &[PartitionLoad],
    min_imbalance_delta: usize,
) -> Option<RebalancePlan> {
    plan_rebalance_with_replica_constraint(peers, partitions, min_imbalance_delta, false)
}

/// Like [`plan_rebalance`], but when `require_existing_replica` is `true` (used for `Full`
/// profile pools) only proposes moves whose target node is already an active replica in
/// `part.replicas`, preventing starvation when the cluster-wide idlest node is not a replica.
#[must_use]
pub fn plan_rebalance_with_replica_constraint(
    peers: &[DiscoveredPeer],
    partitions: &[PartitionLoad],
    min_imbalance_delta: usize,
    require_existing_replica: bool,
) -> Option<RebalancePlan> {
    let peer_map: BTreeMap<&str, &DiscoveredPeer> =
        peers.iter().map(|p| (p.node_id.as_str(), p)).collect();

    let mut counts: BTreeMap<&str, usize> = BTreeMap::new();
    for peer in peers {
        if peer.live && !peer.capabilities.draining {
            counts.insert(peer.node_id.as_str(), 0);
        }
    }
    if counts.is_empty() {
        return None;
    }
    for part in partitions {
        if let Some(c) = counts.get_mut(part.owner.as_str()) {
            *c += 1;
        }
    }

    // Priority 1: evacuate any partition owned by a draining or dead node.
    if let Some(evac) = plan_evacuation(&peer_map, &counts, partitions) {
        return Some(evac);
    }

    // Priority 2: smooth load imbalance across healthy non-draining nodes.
    let delta = min_imbalance_delta.max(2);
    if require_existing_replica {
        return plan_replica_constrained_imbalance(&counts, partitions, delta);
    }
    let (busiest, max_load) = counts
        .iter()
        .max_by(|(a_id, a_n), (b_id, b_n)| a_n.cmp(b_n).then_with(|| b_id.cmp(a_id)))?;
    let (idlest, min_load) = counts
        .iter()
        .min_by(|(a_id, a_n), (b_id, b_n)| a_n.cmp(b_n).then_with(|| a_id.cmp(b_id)))?;
    if max_load.saturating_sub(*min_load) < delta || busiest == idlest {
        return None;
    }

    // Prefer moving a partition owned by `busiest` that already has a healthy replica on `idlest`.
    let candidate = partitions
        .iter()
        .filter(|p| p.owner == *busiest && p.replicas.contains(*idlest))
        .min_by(|a, b| a.partition_id.cmp(&b.partition_id))
        .or_else(|| {
            partitions
                .iter()
                .filter(|p| p.owner == *busiest)
                .min_by(|a, b| a.partition_id.cmp(&b.partition_id))
        })?;
    Some(RebalancePlan {
        partition_id: candidate.partition_id.clone(),
        from_owner: (*busiest).to_owned(),
        to_owner: (*idlest).to_owned(),
        reason: RebalanceReason::LoadImbalance,
    })
}

fn plan_replica_constrained_imbalance(
    counts: &BTreeMap<&str, usize>,
    partitions: &[PartitionLoad],
    delta: usize,
) -> Option<RebalancePlan> {
    let mut best: Option<(usize, &str, &str, &str)> = None;
    for part in partitions {
        let Some(&from_count) = counts.get(part.owner.as_str()) else {
            continue;
        };
        for rep in &part.replicas {
            if rep == &part.owner {
                continue;
            }
            let Some(&to_count) = counts.get(rep.as_str()) else {
                continue;
            };
            let gap = from_count.saturating_sub(to_count);
            if gap < delta {
                continue;
            }
            let candidate = (
                gap,
                part.partition_id.as_str(),
                part.owner.as_str(),
                rep.as_str(),
            );
            let is_better = best.is_none_or(|b| {
                candidate.0 > b.0 || (candidate.0 == b.0 && (candidate.1, candidate.3) < (b.1, b.3))
            });
            if is_better {
                best = Some(candidate);
            }
        }
    }
    best.map(|(_, pid, from_owner, to_owner)| RebalancePlan {
        partition_id: pid.to_owned(),
        from_owner: from_owner.to_owned(),
        to_owner: to_owner.to_owned(),
        reason: RebalanceReason::LoadImbalance,
    })
}

fn plan_evacuation(
    peer_map: &BTreeMap<&str, &DiscoveredPeer>,
    healthy_counts: &BTreeMap<&str, usize>,
    partitions: &[PartitionLoad],
) -> Option<RebalancePlan> {
    let mut sorted: Vec<&PartitionLoad> = partitions.iter().collect();
    sorted.sort_by(|a, b| a.partition_id.cmp(&b.partition_id));

    for part in sorted {
        let reason = match peer_map.get(part.owner.as_str()) {
            Some(p) if !p.live => RebalanceReason::DeadOwner,
            Some(p) if p.capabilities.draining => RebalanceReason::DrainingOwner,
            None => RebalanceReason::DeadOwner,
            Some(_) => continue,
        };
        let target = part
            .replicas
            .iter()
            .filter(|r| healthy_counts.contains_key(r.as_str()))
            .min_by(|a, b| {
                healthy_counts[a.as_str()]
                    .cmp(&healthy_counts[b.as_str()])
                    .then_with(|| a.cmp(b))
            })
            .map(String::as_str)
            .or_else(|| {
                healthy_counts
                    .iter()
                    .min_by(|(a_id, a_n), (b_id, b_n)| a_n.cmp(b_n).then_with(|| a_id.cmp(b_id)))
                    .map(|(id, _)| *id)
            })?;
        return Some(RebalancePlan {
            partition_id: part.partition_id.clone(),
            from_owner: part.owner.clone(),
            to_owner: target.to_owned(),
            reason,
        });
    }
    None
}

/// Evaluates whether a partition should trigger an automatic split under `policy` at `now_ms`.
#[must_use]
pub const fn should_auto_split(
    load: &PartitionLoad,
    policy: &AutoSplitPolicy,
    now_ms: u64,
) -> Option<AutoSplitTrigger> {
    if load.last_split_at_ms > 0
        && now_ms.saturating_sub(load.last_split_at_ms) < policy.cooldown_ms
    {
        return None;
    }
    if load.live_bytes >= policy.max_partition_bytes {
        return Some(AutoSplitTrigger::SizeThreshold);
    }
    if load.sst_count >= policy.max_sst_count {
        return Some(AutoSplitTrigger::SstFanout);
    }
    if policy.max_write_qps > 0
        && load.write_qps >= policy.max_write_qps
        && load.sustained_hot_ms >= policy.min_hot_duration_ms
    {
        return Some(AutoSplitTrigger::WriteQps);
    }
    None
}
