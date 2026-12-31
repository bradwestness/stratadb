//! Multi-partition `Full`-profile membership reconciliation, passive-replica failover,
//! live `LivenessRenewer::set_degraded_owned`, and cluster-wide `ArchiveTakeoverScan`.

use std::collections::BTreeSet;
use std::time::{Duration, Instant};

use anyhow::Result;
use strata_node::TierProfile;
use strata_node::coord::{
    LivenessRecord, LivenessTracker, PartitionHead, PartitionState, StormGuard, load_head,
};
use strata_node::doc::DocStoreConfig;
use strata_node::oblog::update_routing_partition_owner;
use strata_node::repl::{
    FailoverOutcome, PartitionOwner, ReconfigAction, ReconfigPolicy, takeover_and_activate,
};
use strata_substrate::{Clock, Env};

use crate::grpc::ServerContext;
use crate::observability::{FailoverKind, MembershipAction, ObjectStoreOp};

const DYNAMIC_FAILOVER_STAGGER: Duration = Duration::from_millis(200);

/// Collects all degraded RF-1 `Full`-profile partitions currently owned by this node (primary +
/// dynamic) and publishes them onto `LivenessRenewer::set_degraded_owned`, renewing liveness
/// immediately only when the advertised set changes.
pub(crate) async fn sync_degraded_owned_liveness(ctx: &ServerContext) {
    let mut degraded = BTreeSet::new();
    if let Some(store_arc) = ctx.owner_store().await {
        let guard = store_arc.lock().await;
        let head = guard.owner().head();
        if head.tier_profile == TierProfile::Full
            && head.degraded
            && !guard.owner().is_stepped_down()
        {
            degraded.insert(head.partition_id.clone());
        }
    }
    for part in ctx.partitions.list_all_active().await {
        if part.partition_id == ctx.partition_id {
            continue;
        }
        if let Some((_, _, store_arc)) = part.as_full() {
            let guard = store_arc.lock().await;
            let head = guard.owner().head();
            if head.tier_profile == TierProfile::Full
                && head.degraded
                && !guard.owner().is_stepped_down()
            {
                degraded.insert(head.partition_id.clone());
            }
        }
    }
    let Some(renewer_arc) = ctx.liveness_renewer.read().await.clone() else {
        return;
    };
    let mut renewer = renewer_arc.lock().await;
    if !renewer.set_degraded_owned(degraded) {
        return;
    }
    let started = Instant::now();
    let ok = renewer.renew(ctx.env.as_ref()).await.is_ok();
    ctx.metrics
        .record_object_store_op(ObjectStoreOp::Put, started.elapsed(), ok);
}

/// Runs one membership reconciliation pass across all dynamically mounted `Full`-profile
/// partitions owned locally, updating metrics and logging per-partition errors without aborting
/// sibling partitions (`M1`).
pub(super) async fn reconcile_dynamic_full_memberships(
    ctx: &ServerContext,
    live_peers: &std::collections::BTreeMap<String, LivenessRecord>,
    policy: &ReconfigPolicy,
) -> Result<ReconfigAction> {
    let mut last_action = ReconfigAction::NoChange;
    for part in ctx.partitions.list_all_active().await {
        if part.partition_id == ctx.partition_id {
            continue;
        }
        let Some((env, _, store_arc)) = part.as_full() else {
            continue;
        };
        let mut guard = store_arc.lock().await;
        if guard.owner().is_stepped_down() {
            continue;
        }
        guard.set_reconfig_policy(Some(policy.clone()));
        match guard
            .owner_mut()
            .reconcile_membership(env.as_ref(), &ctx.zone, live_peers, policy)
            .await
        {
            Ok(action) => {
                record_membership_metric(ctx, &action);
                if !matches!(action, ReconfigAction::NoChange) {
                    last_action = action;
                }
            }
            Err(err) => {
                tracing::warn!(
                    partition = %part.partition_id,
                    error = %err,
                    "dynamic Full membership reconciliation deferred"
                );
            }
        }
    }
    Ok(last_action)
}

fn record_membership_metric(ctx: &ServerContext, action: &ReconfigAction) {
    match action {
        ReconfigAction::RemovedStaleLearner { .. } => {
            ctx.metrics
                .record_membership(MembershipAction::LearnerRemoved);
        }
        ReconfigAction::AddedLearner { .. } => {
            ctx.metrics
                .record_membership(MembershipAction::LearnerAdded);
        }
        ReconfigAction::PromotedToRf2 { .. } => {
            ctx.metrics.record_membership(MembershipAction::RegrowRf2);
        }
        ReconfigAction::NoChange | ReconfigAction::LearnerCatchingUp(_) => {}
    }
}

/// Attempts standard RF=2/RF=3 failover or graceful-handoff activation across all mounted passive
/// dynamic `Full` replicas whose owner is expired or has handed off to `ctx.node_id`.
pub(super) async fn try_dynamic_full_failovers(
    ctx: &ServerContext,
    tracker: &mut LivenessTracker,
    storm_guard: &mut StormGuard,
) -> Result<bool> {
    if ctx.is_draining() || ctx.staged_a5.is_some() {
        return Ok(false);
    }
    let passives = ctx.partitions.list_all_passive().await;
    let mut took_over = false;
    for passive in passives {
        match try_failover_single_passive(ctx, &passive, tracker, storm_guard).await {
            Ok(true) => took_over = true,
            Ok(false) => {}
            Err(err) => {
                tracing::warn!(
                    partition = %passive.partition_id,
                    error = %err,
                    "dynamic Full passive failover deferred"
                );
            }
        }
    }
    if took_over {
        sync_degraded_owned_liveness(ctx).await;
    }
    Ok(took_over)
}

async fn try_failover_single_passive(
    ctx: &ServerContext,
    passive: &crate::grpc::partitions::PassiveFullReplica,
    tracker: &mut LivenessTracker,
    storm_guard: &mut StormGuard,
) -> Result<bool> {
    let Ok((head, token)) = load_head(ctx.env.primary_store(), &passive.partition_id).await else {
        return Ok(false);
    };
    if head.state != PartitionState::Active
        || head.sealed_recovery_required
        || !head.replicas.contains(&ctx.node_id)
    {
        return Ok(false);
    }
    let (ns, ks) = match (&passive.namespace, &passive.keyspace) {
        (Some(n), Some(k)) => (n.clone(), k.clone()),
        _ => match crate::grpc::partitions::resolve_catalog_keyspace_for_partition(
            ctx,
            &passive.partition_id,
        )
        .await
        {
            Some(pair) => pair,
            None => return Ok(false),
        },
    };
    let Some((owner, record_metric)) =
        acquire_failover_owner(ctx, passive, head, token, tracker, storm_guard).await?
    else {
        return Ok(false);
    };
    let doc_cfg = doc_config_for_keyspace(ctx, &ns, &ks);
    let new_head = owner.head().clone();
    ctx.partitions
        .promote_passive_to_owned(ctx, &ns, &ks, passive, owner, doc_cfg)
        .await?;
    let _ = update_routing_partition_owner(
        ctx.env.as_ref(),
        ctx.generation(),
        &ns,
        &ks,
        &passive.partition_id,
        &ctx.node_id,
        new_head.epoch,
        Some(&new_head),
    )
    .await;
    if record_metric {
        ctx.metrics.record_failover(FailoverKind::Standard);
    }
    Ok(true)
}

async fn acquire_failover_owner(
    ctx: &ServerContext,
    passive: &crate::grpc::partitions::PassiveFullReplica,
    head: PartitionHead,
    token: strata_substrate::VersionToken,
    tracker: &mut LivenessTracker,
    storm_guard: &mut StormGuard,
) -> Result<Option<(PartitionOwner, bool)>> {
    if head.owner == ctx.node_id {
        let mut owner = PartitionOwner::new(
            &ctx.node_id,
            head,
            token,
            std::sync::Arc::clone(&passive.replica),
        )?;
        owner.recover_and_activate(passive.env.as_ref()).await?;
        return Ok(Some((owner, false)));
    }
    if !tracker.is_expired(&head.owner, ctx.env.clock().now()) {
        return Ok(None);
    }
    match takeover_and_activate(
        passive.env.as_ref(),
        &ctx.node_id,
        &passive.partition_id,
        tracker,
        storm_guard,
        DYNAMIC_FAILOVER_STAGGER,
        std::sync::Arc::clone(&passive.replica),
    )
    .await?
    {
        FailoverOutcome::BecameOwner { owner, .. }
        | FailoverOutcome::AlreadyOwner { owner, .. } => Ok(Some((owner, true))),
        FailoverOutcome::AlreadyTakenOver { .. } | FailoverOutcome::LostRace { .. } => Ok(None),
    }
}

/// Scans all cluster partitions (beyond `ctx.partition_id`) owned by remote peers using
/// [`strata_node::coord::ArchiveTakeoverScan`] so degraded/archived and rebooted-incarnation
/// orphan partitions across every dynamic keyspace are discovered for fenced archive takeover.
pub(crate) async fn scan_cluster_archive_takeover_candidates(
    ctx: &ServerContext,
    tracker: &mut LivenessTracker,
) -> Result<Vec<PartitionHead>> {
    let store = ctx.env.primary_store();
    let clock = ctx.env.clock();
    let _ = tracker.poll_all(store, clock).await?;
    let remote_peers: Vec<String> = tracker
        .peers()
        .keys()
        .filter(|id| id.as_str() != ctx.node_id)
        .cloned()
        .collect();
    let mut candidates = Vec::new();
    let mut seen = BTreeSet::new();
    for owner_id in remote_peers {
        let mut scan = match tracker.archive_takeover_scan(store, &owner_id, clock).await {
            Ok(s) => s,
            Err(err) => {
                tracing::debug!(owner = %owner_id, error = %err, "archive takeover scan skipped peer");
                continue;
            }
        };
        while let Ok(Some(batch)) = scan.next_batch(tracker, clock).await {
            for head in batch.candidates {
                if seen.insert(head.partition_id.clone()) {
                    candidates.push(head);
                }
            }
        }
    }
    Ok(candidates)
}

fn doc_config_for_keyspace(ctx: &ServerContext, ns: &str, ks: &str) -> DocStoreConfig {
    ctx.index_schemas
        .get(ns, ks)
        .map_or_else(DocStoreConfig::default, |schema| DocStoreConfig {
            group_depth: (schema.group_depth > 0).then_some(schema.group_depth as usize),
            default_ttl_s: schema.default_ttl_s,
            max_group_bytes: schema.max_group_bytes,
            ..DocStoreConfig::default()
        })
}
