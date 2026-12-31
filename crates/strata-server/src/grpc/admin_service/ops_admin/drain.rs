//! `DrainNode` handler with active zero-fence stateless handoff, `Full` graceful handoff,
//! clean scale-to-zero SST fold, competing-consumer checkpoint flush, and `drain=false` re-activation.

use std::collections::BTreeMap;
use std::num::NonZeroU64;

use strata_node::TierProfile;
use strata_node::coord::load_head;
use strata_node::oblog::{execute_stateless_handoff, update_routing_partition_owner};
use strata_node::ops::{AuditAction, AuditRecord, DiscoveredPeer, write_audit_record};
use strata_node::repl::{DEFAULT_HANDOFF_CATCHUP_BUDGET, execute_graceful_handoff};
use strata_proto::v1;
use strata_substrate::{Clock, Env};
use tokio::sync::watch;
use tonic::Status;

use crate::grpc::ServerContext;
use crate::grpc::auth::VerifiedCaller;
use crate::runtime::discovery_runtime;
use crate::runtime::elasticity_runtime::adopt_assigned_partitions_once;
use crate::runtime::oblog_runtime::sync_oblog_owned_liveness;

use super::{actor_from_caller, map_ops_error, run_or_shutdown, validate_id};

pub(in crate::grpc::admin_service) async fn drain_node_op(
    ctx: &ServerContext,
    req: v1::DrainNodeRequest,
    caller: Option<&VerifiedCaller>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<v1::DrainNodeResponse, Status> {
    let target_node = if req.node_id.is_empty() {
        ctx.node_id.clone()
    } else {
        validate_id("node_id", &req.node_id)?;
        req.node_id
    };
    if target_node != ctx.node_id {
        return Err(Status::failed_precondition(format!(
            "DrainNode target {target_node:?} does not match local node {:?}",
            ctx.node_id
        )));
    }
    run_or_shutdown(shutdown_rx, ctx.publish_draining_liveness(req.drain))
        .await?
        .map_err(|e| Status::unavailable(format!("publish draining liveness: {e}")))?;
    ctx.set_draining(req.drain);

    let handed_off = if req.drain {
        Box::pin(drain_dispatchers_and_handoff(ctx, shutdown_rx)).await?
    } else {
        Box::pin(run_or_shutdown(
            shutdown_rx,
            adopt_assigned_partitions_once(ctx),
        ))
        .await?
        .map_err(|e| Status::unavailable(format!("re-adopt partitions after undrain: {e}")))?;
        Vec::new()
    };

    let now_us = ctx.env.clock().wall().0;
    let mut details = BTreeMap::new();
    details.insert("draining".to_owned(), req.drain.to_string());
    if !handed_off.is_empty() {
        details.insert("handed_off_partitions".to_owned(), handed_off.join(","));
    }
    let record = AuditRecord {
        record_id: AuditRecord::deterministic_id(now_us, 10),
        generation: ctx.generation().get(),
        timestamp_us: now_us,
        actor: actor_from_caller(caller),
        action: AuditAction::DrainNode,
        target: target_node.clone(),
        reason: if req.reason.trim().is_empty() {
            "operator drain_node".to_owned()
        } else {
            req.reason
        },
        outcome: if req.drain { "draining" } else { "active" }.to_owned(),
        details,
    };
    let path = run_or_shutdown(
        shutdown_rx,
        write_audit_record(ctx.env.primary_store(), &record),
    )
    .await?
    .map_err(|e| map_ops_error(&e))?;
    Ok(v1::DrainNodeResponse {
        node_id: target_node,
        draining: req.drain,
        audit_record_path: path.as_str().to_owned(),
    })
}

async fn drain_dispatchers_and_handoff(
    ctx: &ServerContext,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<Vec<String>, Status> {
    ctx.dispatchers.notify_all().await;
    ctx.warm_followers.stop_all().await;
    crate::runtime::warm_follower_runtime::sync_warm_following_liveness_now(ctx).await;
    run_or_shutdown(shutdown_rx, ctx.dispatchers.flush_all(ctx)).await??;
    let result = Box::pin(run_or_shutdown(shutdown_rx, handoff_owned_partitions(ctx))).await;
    let _ = ctx.dispatchers.flush_all(ctx).await;
    sync_oblog_owned_liveness(ctx).await;
    let handed = result??;
    Ok(handed)
}

async fn handoff_owned_partitions(ctx: &ServerContext) -> Result<Vec<String>, Status> {
    let live_peers = discovery_runtime::discover_live_peers(ctx)
        .await
        .map_err(|e| Status::unavailable(format!("discover live peers during drain: {e}")))?;
    let _ = discovery_runtime::refresh_peers_once(ctx).await;
    let mut handed_off = Vec::new();
    let mut assigned_counts: BTreeMap<String, usize> = live_peers
        .iter()
        .map(|p| (p.node_id.clone(), p.owned_partitions))
        .collect();

    if let Some(entry) = handoff_primary_partition(ctx, &live_peers, &mut assigned_counts).await? {
        handed_off.push(entry);
    }
    for part in ctx.partitions.list_all_active().await {
        if let Some(entry) =
            handoff_dynamic_partition(ctx, &part, &live_peers, &mut assigned_counts).await?
        {
            handed_off.push(entry);
        }
    }
    Ok(handed_off)
}

async fn handoff_primary_partition(
    ctx: &ServerContext,
    live_peers: &[DiscoveredPeer],
    assigned_counts: &mut BTreeMap<String, usize>,
) -> Result<Option<String>, Status> {
    let _lifecycle = ctx.owner_lifecycle.lock().await;
    let stateless_opt = ctx.stateless.read().await.clone();
    if let Some(stateless) = stateless_opt {
        let (res, stepped_down) = handoff_or_fold_stateless(
            ctx,
            &stateless,
            &ctx.namespace,
            &ctx.keyspace,
            &ctx.partition_id,
            live_peers,
            assigned_counts,
        )
        .await;
        if stepped_down {
            *ctx.stateless.write().await = None;
            flush_and_evict_partition(ctx, &ctx.partition_id).await;
        }
        return Ok(Some(res?));
    }
    let Some(store_arc) = ctx.owner_store().await else {
        return Ok(None);
    };
    let maybe_target = {
        let guard = store_arc.lock().await;
        select_full_handoff_target(ctx, &guard.owner().head().replicas, live_peers)
    };
    let Some(target) = maybe_target else {
        return Ok(None);
    };
    let (outcome, stepped_down) = {
        let mut guard = store_arc.lock().await;
        let res = execute_graceful_handoff(
            ctx.env.as_ref(),
            guard.owner_mut(),
            &target,
            DEFAULT_HANDOFF_CATCHUP_BUDGET,
        )
        .await;
        let stepped = guard.owner().is_stepped_down();
        (res, stepped)
    };
    if stepped_down {
        ctx.clear_owner_store().await;
        flush_and_evict_partition(ctx, &ctx.partition_id).await;
    }
    let done = outcome.map_err(|e| Status::unavailable(format!("graceful handoff failed: {e}")))?;
    let head_hint = load_head(ctx.env.primary_store(), &ctx.partition_id)
        .await
        .ok()
        .map(|(h, _)| h);
    let _ = update_routing_partition_owner(
        ctx.env.as_ref(),
        ctx.generation(),
        &ctx.namespace,
        &ctx.keyspace,
        &ctx.partition_id,
        &done.target_owner,
        done.new_epoch,
        head_hint.as_ref(),
    )
    .await;
    Ok(Some(format!(
        "{}=>{}",
        done.partition_id, done.target_owner
    )))
}

async fn handoff_dynamic_partition(
    ctx: &ServerContext,
    part: &std::sync::Arc<crate::grpc::partitions::MountedPartition>,
    live_peers: &[DiscoveredPeer],
    assigned_counts: &mut BTreeMap<String, usize>,
) -> Result<Option<String>, Status> {
    if let Some(stateless) = part.as_stateless() {
        let (res, stepped_down) = handoff_or_fold_stateless(
            ctx,
            stateless,
            &part.namespace,
            &part.keyspace,
            &part.partition_id,
            live_peers,
            assigned_counts,
        )
        .await;
        if stepped_down {
            let _ = ctx.partitions.remove_partition(&part.partition_id).await;
            flush_and_evict_partition(ctx, &part.partition_id).await;
        }
        return Ok(Some(res?));
    }
    let Some((env, _, store_arc)) = part.as_full() else {
        return Ok(None);
    };
    let maybe_target = {
        let guard = store_arc.lock().await;
        select_full_handoff_target(ctx, &guard.owner().head().replicas, live_peers)
    };
    let Some(target) = maybe_target else {
        return Ok(None);
    };
    let (outcome, stepped_down) = {
        let mut guard = store_arc.lock().await;
        let res = execute_graceful_handoff(
            env.as_ref(),
            guard.owner_mut(),
            &target,
            DEFAULT_HANDOFF_CATCHUP_BUDGET,
        )
        .await;
        let stepped = guard.owner().is_stepped_down();
        (res, stepped)
    };
    if stepped_down {
        let _ = ctx.partitions.remove_partition(&part.partition_id).await;
        flush_and_evict_partition(ctx, &part.partition_id).await;
    }
    let done = outcome.map_err(|e| {
        Status::unavailable(format!(
            "graceful handoff for {} failed: {e}",
            part.partition_id
        ))
    })?;
    let head_hint = load_head(ctx.env.primary_store(), &part.partition_id)
        .await
        .ok()
        .map(|(h, _)| h);
    let _ = update_routing_partition_owner(
        ctx.env.as_ref(),
        ctx.generation(),
        &part.namespace,
        &part.keyspace,
        &part.partition_id,
        &done.target_owner,
        done.new_epoch,
        head_hint.as_ref(),
    )
    .await
    .map_err(|e| {
        Status::unavailable(format!(
            "update routing after graceful handoff for {}: {e}",
            part.partition_id
        ))
    })?;
    Ok(Some(format!(
        "{}=>{}",
        done.partition_id, done.target_owner
    )))
}

async fn flush_and_evict_partition(ctx: &ServerContext, partition_id: &str) {
    let _ = ctx.dispatchers.flush_all(ctx).await;
    ctx.dispatchers.evict_partition(partition_id).await;
    ctx.metrics.partition_writes.evict(partition_id);
}

async fn handoff_or_fold_stateless(
    ctx: &ServerContext,
    stateless: &crate::grpc::StatelessRuntime,
    namespace: &str,
    keyspace: &str,
    partition_id: &str,
    live_peers: &[DiscoveredPeer],
    assigned_counts: &mut BTreeMap<String, usize>,
) -> (Result<String, Status>, bool) {
    let mut owner = stateless.owner.lock().await;
    if owner.is_stepped_down() {
        return (Ok(format!("{partition_id}=>already_stepped_down")), true);
    }
    let profile = owner.head().tier_profile;
    if let Some((target_id, target_inc)) =
        select_stateless_handoff_target(ctx, profile, live_peers, assigned_counts)
    {
        let res = execute_stateless_handoff(
            ctx.env.as_ref(),
            &mut owner,
            &target_id,
            target_inc,
            Some((ctx.generation(), namespace, keyspace)),
        )
        .await;
        let stepped = owner.is_stepped_down();
        return match res {
            Ok(outcome) => {
                *assigned_counts.entry(target_id).or_insert(0) += 1;
                (Ok(format!("{partition_id}=>{}", outcome.to_owner)), stepped)
            }
            Err(e) => (
                Err(Status::unavailable(format!(
                    "stateless handoff for {partition_id} failed: {e}"
                ))),
                stepped,
            ),
        };
    }
    // Scaling down to 0 surviving peers: fold dirty overlay cleanly before stepping down.
    if let Err(e) = owner.fold_to_sst(ctx.env.as_ref()).await {
        return (
            Err(Status::unavailable(format!(
                "scale-to-zero fold for {partition_id}: {e}"
            ))),
            owner.is_stepped_down(),
        );
    }
    owner.mark_fenced();
    (Ok(format!("{partition_id}=>folded_and_stepped_down")), true)
}

fn select_stateless_handoff_target(
    ctx: &ServerContext,
    profile: TierProfile,
    live_peers: &[DiscoveredPeer],
    assigned_counts: &BTreeMap<String, usize>,
) -> Option<(String, NonZeroU64)> {
    live_peers
        .iter()
        .filter(|p| {
            p.node_id != ctx.node_id
                && p.live
                && !p.capabilities.draining
                && p.incarnation > 0
                && p.capabilities.supports_profile(profile)
                && !p.capabilities.supports_profile(TierProfile::Full)
        })
        .min_by(|a, b| {
            let ca = assigned_counts
                .get(&a.node_id)
                .copied()
                .unwrap_or(a.owned_partitions);
            let cb = assigned_counts
                .get(&b.node_id)
                .copied()
                .unwrap_or(b.owned_partitions);
            ca.cmp(&cb).then_with(|| a.node_id.cmp(&b.node_id))
        })
        .and_then(|p| NonZeroU64::new(p.incarnation).map(|inc| (p.node_id.clone(), inc)))
}

fn select_full_handoff_target(
    ctx: &ServerContext,
    replicas: &std::collections::BTreeSet<String>,
    live_peers: &[DiscoveredPeer],
) -> Option<String> {
    replicas
        .iter()
        .find(|peer_id| {
            peer_id.as_str() != ctx.node_id
                && live_peers
                    .iter()
                    .any(|p| &p.node_id == *peer_id && p.live && !p.capabilities.draining)
        })
        .cloned()
}
