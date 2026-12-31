//! Multi-zone dynamic keyspace placement (`plan_initial_placement`) and `HeadChanged` peer
//! notification helpers for `CreateKeyspace`, `ApplySchema`, `EnsureConsumer`, and global indexes.

use std::collections::BTreeSet;

use strata_node::TierProfile;
use strata_node::catalog::RoutingTable;
use strata_node::ops::{DiscoveredPeer, PlacementPolicy, plan_initial_placement};
use strata_proto::peer::v1::HeadChangedRequest;
use strata_substrate::Env;
use tonic::Status;

use crate::grpc::ServerContext;
use crate::runtime::discovery_runtime;

/// Computes `(owner_node_id, replica_node_ids)` for a newly created dynamic keyspace using
/// [`plan_initial_placement`] over live discovered peers (`RF=2/3` across distinct zones on
/// multi-node `Full` clusters, `RF=1` on stateless profiles or single-node clusters).
///
/// Refuses with `FailedPrecondition` if a `Full`-profile keyspace is requested on a cluster
/// without any eligible log-capable node (`H5`). When `prefer_local_owner` is `true` and this
/// node is eligible for `tier_profile`, `ctx.node_id` is forced to be the owner and included
/// in the replica set (`H4`).
pub(crate) async fn plan_dynamic_keyspace_placement(
    ctx: &ServerContext,
    tier_profile: TierProfile,
    prefer_local_owner: bool,
) -> Result<(String, Vec<String>), Status> {
    let _ = discovery_runtime::refresh_peers_once(ctx).await;
    let peers = discovery_runtime::discover_live_peers(ctx)
        .await
        .unwrap_or_default();
    let eligible = select_eligible_peers(ctx, peers, tier_profile)?;
    if eligible.is_empty() {
        return local_fallback_placement(ctx, tier_profile);
    }
    let target_rf = target_rf_for_profile(&eligible, tier_profile);
    let policy = PlacementPolicy {
        target_rf,
        profile: tier_profile,
        allow_same_zone_regrow: true,
    };
    let Ok(decision) = plan_initial_placement(&eligible, &policy) else {
        return local_fallback_placement(ctx, tier_profile);
    };
    Ok(apply_local_owner_preference(
        ctx,
        &eligible,
        decision.owner,
        decision.replicas,
        target_rf,
        prefer_local_owner,
    ))
}

fn select_eligible_peers(
    ctx: &ServerContext,
    peers: Vec<DiscoveredPeer>,
    tier_profile: TierProfile,
) -> Result<Vec<DiscoveredPeer>, Status> {
    let supporting: Vec<DiscoveredPeer> = peers
        .into_iter()
        .filter(|p| {
            p.live && !p.capabilities.draining && p.capabilities.supports_profile(tier_profile)
        })
        .collect();
    if tier_profile == TierProfile::Full {
        if supporting.is_empty() && (ctx.env.log_device().is_none() || ctx.is_draining()) {
            return Err(Status::failed_precondition(
                "no eligible log-capable node available for Full tier profile",
            ));
        }
        return Ok(supporting);
    }
    let dedicated_stateless: Vec<DiscoveredPeer> = supporting
        .iter()
        .filter(|p| !p.capabilities.supports_profile(TierProfile::Full))
        .cloned()
        .collect();
    if !dedicated_stateless.is_empty() {
        return Ok(dedicated_stateless);
    }
    Ok(supporting)
}

fn local_fallback_placement(
    ctx: &ServerContext,
    tier_profile: TierProfile,
) -> Result<(String, Vec<String>), Status> {
    if ctx.is_draining() {
        return Err(Status::failed_precondition(
            "no live non-draining node available for keyspace placement",
        ));
    }
    if tier_profile == TierProfile::Full && ctx.env.log_device().is_none() {
        return Err(Status::failed_precondition(
            "no eligible log-capable node available for Full tier profile",
        ));
    }
    Ok((ctx.node_id.clone(), vec![ctx.node_id.clone()]))
}

fn target_rf_for_profile(eligible: &[DiscoveredPeer], tier_profile: TierProfile) -> u8 {
    if tier_profile != TierProfile::Full {
        return 1;
    }
    let distinct_zones: BTreeSet<&str> = eligible.iter().map(|p| p.zone.as_str()).collect();
    if distinct_zones.len() >= 3 {
        3
    } else if eligible.len() >= 2 {
        2
    } else {
        1
    }
}

fn apply_local_owner_preference(
    ctx: &ServerContext,
    eligible: &[DiscoveredPeer],
    default_owner: String,
    mut replicas: BTreeSet<String>,
    target_rf: u8,
    prefer_local_owner: bool,
) -> (String, Vec<String>) {
    let local_eligible = eligible.iter().any(|p| p.node_id == ctx.node_id);
    if !prefer_local_owner || !local_eligible {
        return (default_owner, replicas.into_iter().collect());
    }
    if !replicas.contains(&ctx.node_id) {
        if replicas.len() >= usize::from(target_rf) {
            let victim = eligible
                .iter()
                .find(|p| {
                    p.node_id != ctx.node_id && p.zone == ctx.zone && replicas.contains(&p.node_id)
                })
                .map(|p| p.node_id.clone())
                .or_else(|| {
                    replicas
                        .iter()
                        .find(|id| id.as_str() != ctx.node_id)
                        .cloned()
                });
            if let Some(v) = victim {
                replicas.remove(&v);
            }
        }
        replicas.insert(ctx.node_id.clone());
    }
    (ctx.node_id.clone(), replicas.into_iter().collect())
}

/// Sends best-effort `PeerReplication::HeadChanged` notifications to remote owners and replicas
/// listed in `routing` so they immediately mount passive replicas or adopt new ownership.
pub(crate) async fn notify_routing_head_changed(ctx: &ServerContext, routing: &RoutingTable) {
    let transport = ctx.env.transport();
    for part in &routing.partitions {
        if part.sealed {
            continue;
        }
        let mut peers: BTreeSet<&str> = part.replicas.iter().map(String::as_str).collect();
        peers.insert(part.owner.as_str());
        peers.remove(ctx.node_id.as_str());
        for peer_id in peers {
            if ctx.is_peer_cut(peer_id) {
                continue;
            }
            let req = HeadChangedRequest {
                partition_id: part.partition_id.clone(),
                epoch: part.epoch.0,
                reason: strata_proto::peer::v1::HeadChangeReason::Handoff as i32,
            };
            let _ = transport.head_changed(peer_id, req).await;
        }
    }
}
