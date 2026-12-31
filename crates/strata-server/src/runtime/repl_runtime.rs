//! Live replication membership reconciliation (auto-shrink + auto-regrow) and standard
//! RF=2/RF=3 stalled-owner failover watchdog (`A4`, `L1`, `L2`).

mod dynamic_full;

pub(crate) use dynamic_full::{
    scan_cluster_archive_takeover_candidates, sync_degraded_owned_liveness,
};

use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use strata_node::coord::{
    DEFAULT_LIVENESS_EXPIRY, LivenessTracker, PartitionHead, PartitionState, StormGuard, load_head,
};
use strata_node::repl::{
    FailoverOutcome, PartitionOwner, ReconfigAction, ReconfigPolicy, ReplicaState,
    takeover_and_activate,
};
use strata_substrate::{Clock, Env, VersionToken};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::grpc::{ServerContext, wait_for_shutdown};
use crate::observability::{FailoverKind, MembershipAction};

use super::discovery_runtime::poll_live_records;
use super::owner_startup::{attach_bootstrap, try_install_activated_store};

const MEMBERSHIP_POLL_INTERVAL: Duration = Duration::from_secs(2);
const STANDARD_FAILOVER_STAGGER: Duration = Duration::from_millis(200);

/// Spawns the live membership reconciliation & standard RF=2/RF=3 failover watchdog when
/// `[network.enable_auto_membership]` is enabled.
pub(super) fn spawn_repl_membership_task(
    ctx: Arc<ServerContext>,
    group_depth: Option<usize>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> Option<JoinHandle<()>> {
    if !ctx.enable_auto_membership || ctx.replica.is_none() {
        return None;
    }
    Some(tokio::spawn(async move {
        let policy = ReconfigPolicy::default();
        let mut tracker = LivenessTracker::new(DEFAULT_LIVENESS_EXPIRY);
        let mut storm_guard = StormGuard::default();
        loop {
            tokio::select! {
                biased;
                () = wait_for_shutdown(&mut shutdown_rx) => break,
                () = tokio::time::sleep(MEMBERSHIP_POLL_INTERVAL) => {}
            }
            if *shutdown_rx.borrow() {
                break;
            }
            if !ctx.is_ready() {
                continue;
            }
            let tick = async {
                let paused = strata_node::ops::is_automation_paused(
                    ctx.env.primary_store(),
                    ctx.generation().get(),
                )
                .await
                .unwrap_or(false);
                if paused {
                    sync_degraded_owned_liveness(&ctx).await;
                } else {
                    let _ = reconcile_membership_once(&ctx, &policy).await?;
                }
                let _ =
                    try_standard_failover_once(&ctx, &mut tracker, &mut storm_guard, group_depth)
                        .await?;
                Ok::<(), anyhow::Error>(())
            };
            tokio::select! {
                biased;
                () = wait_for_shutdown(&mut shutdown_rx) => break,
                res = tick => {
                    if let Err(err) = res {
                        tracing::debug!(error = %err, "replication membership tick deferred");
                    }
                }
            }
        }
    }))
}

/// Runs one deterministic membership-reconciliation pass (auto-shrink policy attachment +
/// learner selection / catch-up / promotion) across the primary partition and all dynamically
/// mounted `Full` partitions, and syncs `LivenessRenewer::set_degraded_owned`.
pub(crate) async fn reconcile_membership_once(
    ctx: &ServerContext,
    policy: &ReconfigPolicy,
) -> Result<ReconfigAction> {
    let live_peers = poll_live_records(ctx).await?;
    let mut primary_action = ReconfigAction::NoChange;
    if let Some(store_arc) = ctx.owner_store().await {
        let mut guard = store_arc.lock().await;
        guard.set_reconfig_policy(Some(policy.clone()));
        let action = guard
            .owner_mut()
            .reconcile_membership(ctx.env.as_ref(), &ctx.zone, &live_peers, policy)
            .await?;
        let head = guard.owner().head();
        ctx.metrics.update_primary_partition(
            head.degraded,
            head.epoch.0,
            u64::try_from(head.replicas.len()).unwrap_or(u64::MAX),
            guard.unfolded_entries(),
        );
        match &action {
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
        primary_action = action;
    }
    let dyn_action =
        dynamic_full::reconcile_dynamic_full_memberships(ctx, &live_peers, policy).await?;
    sync_degraded_owned_liveness(ctx).await;
    Ok(if matches!(primary_action, ReconfigAction::NoChange) {
        dyn_action
    } else {
        primary_action
    })
}

/// Runs one standard RF=2/RF=3 failover or graceful-handoff activation check across the primary
/// replica and all mounted passive dynamic `Full` replicas.
///
/// Returns `Ok(true)` if this node activated or took over ownership of at least one partition.
pub(crate) async fn try_standard_failover_once(
    ctx: &ServerContext,
    tracker: &mut LivenessTracker,
    storm_guard: &mut StormGuard,
    group_depth: Option<usize>,
) -> Result<bool> {
    if ctx.is_draining() {
        return Ok(false);
    }
    let _ = tracker
        .poll_all(ctx.env.primary_store(), ctx.env.clock())
        .await?;
    let primary_took_over =
        try_primary_standard_failover(ctx, tracker, storm_guard, group_depth).await?;
    let dynamic_took_over =
        dynamic_full::try_dynamic_full_failovers(ctx, tracker, storm_guard).await?;
    Ok(primary_took_over || dynamic_took_over)
}

async fn try_primary_standard_failover(
    ctx: &ServerContext,
    tracker: &mut LivenessTracker,
    storm_guard: &mut StormGuard,
    group_depth: Option<usize>,
) -> Result<bool> {
    if ctx.staged_a5.is_some() || ctx.owner_store().await.is_some() {
        return Ok(false);
    }
    let Some(replica) = ctx.replica.clone() else {
        return Ok(false);
    };
    let _lifecycle = ctx.owner_lifecycle.lock().await;
    if ctx.is_draining() || ctx.owner_store().await.is_some() {
        return Ok(false);
    }
    let Ok((head, token)) = load_head(ctx.env.primary_store(), &ctx.partition_id).await else {
        return Ok(false);
    };
    if !is_failover_eligible(ctx, &head) {
        return Ok(false);
    }
    if head.owner == ctx.node_id {
        return if head.activated {
            Ok(false)
        } else {
            activate_assigned_owner(ctx, head, token, replica, group_depth).await
        };
    }
    if !tracker.is_expired(&head.owner, ctx.env.clock().now()) {
        return Ok(false);
    }
    run_takeover_and_install(ctx, tracker, storm_guard, replica, group_depth).await
}

fn is_failover_eligible(ctx: &ServerContext, head: &PartitionHead) -> bool {
    head.state == PartitionState::Active
        && !head.sealed_recovery_required
        && head.replicas.contains(&ctx.node_id)
}

async fn run_takeover_and_install(
    ctx: &ServerContext,
    tracker: &mut LivenessTracker,
    storm_guard: &mut StormGuard,
    replica: Arc<ReplicaState>,
    group_depth: Option<usize>,
) -> Result<bool> {
    let outcome = takeover_and_activate(
        ctx.env.as_ref(),
        &ctx.node_id,
        &ctx.partition_id,
        tracker,
        storm_guard,
        STANDARD_FAILOVER_STAGGER,
        replica,
    )
    .await?;
    match outcome {
        FailoverOutcome::BecameOwner { owner, .. }
        | FailoverOutcome::AlreadyOwner { owner, .. } => {
            try_install_activated_store(ctx, owner, group_depth, ctx.bootstrap_archive.as_ref())
                .await
                .map_err(|(err, _)| err)?;
            ctx.metrics.record_failover(FailoverKind::Standard);
            ctx.set_ready(true);
            Ok(true)
        }
        FailoverOutcome::AlreadyTakenOver { .. } | FailoverOutcome::LostRace { .. } => Ok(false),
    }
}

async fn activate_assigned_owner(
    ctx: &ServerContext,
    head: PartitionHead,
    token: VersionToken,
    replica: Arc<ReplicaState>,
    group_depth: Option<usize>,
) -> Result<bool> {
    let owner = PartitionOwner::new(&ctx.node_id, head, token, replica)?;
    let mut owner = attach_bootstrap(ctx, owner).await?;
    owner.recover_and_activate(ctx.env.as_ref()).await?;
    try_install_activated_store(ctx, owner, group_depth, ctx.bootstrap_archive.as_ref())
        .await
        .map_err(|(err, _)| err)?;
    ctx.set_ready(true);
    Ok(true)
}
