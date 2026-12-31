//! Periodic stateless SST folding, liveness `oblog_owned` synchronization, and boot-time
//! `ProfileSeal` roll-forward helpers for stateless and `Full` partitions (`O1`, `R1`).

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use strata_node::TierProfile;
use strata_node::coord::{PartitionHead, load_head};
use strata_node::doc::{DocStoreConfig, PartitionDocumentStore};
use strata_node::dr::{
    ProfileSwitchPlan, find_profile_seal, plan_profile_switch, roll_forward_profile_switch,
};
use strata_node::oblog::OblogOwner;
use strata_node::repl::{PartitionOwner, ReplicaState};
use strata_substrate::Env;
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::grpc::{ServerContext, wait_for_shutdown};
use crate::runtime::discovery_runtime;

const OBLOG_FOLD_POLL_INTERVAL: Duration = Duration::from_secs(2);

/// Spawns the periodic background worker that folds dirty stateless overlays to SST manifests
/// and keeps `liveness_renewer.oblog_owned` synchronized with active mounted stateless partitions.
pub(crate) fn spawn_oblog_fold_task(
    ctx: Arc<ServerContext>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            tokio::select! {
                biased;
                () = wait_for_shutdown(&mut shutdown_rx) => break,
                () = tokio::time::sleep(OBLOG_FOLD_POLL_INTERVAL) => {}
            }
            if *shutdown_rx.borrow() {
                break;
            }
            tokio::select! {
                biased;
                () = wait_for_shutdown(&mut shutdown_rx) => break,
                res = fold_all_stateless_once(&ctx, false) => {
                    if let Err(err) = res {
                        tracing::warn!(error = %err, "periodic stateless SST fold tick failed");
                    }
                }
            }
            tokio::select! {
                biased;
                () = wait_for_shutdown(&mut shutdown_rx) => break,
                () = sync_oblog_owned_liveness(&ctx) => {}
            }
        }
    })
}

/// Folds every active stateless partition on `ctx` whose dirty overlay exceeds its threshold
/// (or all non-empty stateless overlays when `force` is `true`). Returns the number of partitions
/// that published a new SST manifest.
pub(crate) async fn fold_all_stateless_once(ctx: &ServerContext, force: bool) -> Result<usize> {
    let mut folded = 0usize;
    if let Some(stateless) = ctx.stateless.read().await.clone()
        && maybe_fold_stateless(ctx, &stateless, &ctx.partition_id, force).await?
    {
        folded += 1;
    }
    for part in ctx.partitions.list_all_active().await {
        if let Some(stateless) = part.as_stateless()
            && maybe_fold_stateless(ctx, stateless, &part.partition_id, force).await?
        {
            folded += 1;
        }
    }
    Ok(folded)
}

async fn maybe_fold_stateless(
    ctx: &ServerContext,
    stateless: &crate::grpc::StatelessRuntime,
    partition_id: &str,
    force: bool,
) -> Result<bool> {
    let mut owner = stateless.owner.lock().await;
    let eligible = !owner.is_stepped_down()
        && owner.head().activated
        && ((force && owner.overlay_len() > 0) || owner.should_fold());
    if !eligible {
        return Ok(false);
    }
    let published = owner
        .fold_to_sst(ctx.env.as_ref())
        .await
        .with_context(|| format!("fold stateless partition {partition_id}"))?;
    Ok(published.is_some())
}

/// Synchronizes `liveness_renewer.oblog_owned` with all active stateless partitions currently
/// hosted by `ctx` (primary + dynamic).
pub(crate) async fn sync_oblog_owned_liveness(ctx: &ServerContext) {
    let mut owned = BTreeSet::new();
    if let Some(rt) = ctx.stateless.read().await.clone() {
        let guard = rt.owner.lock().await;
        if !guard.is_stepped_down() {
            owned.insert(guard.head().partition_id.clone());
        }
    }
    for part in ctx.partitions.list_all_active().await {
        if let Some(rt) = part.as_stateless() {
            let guard = rt.owner.lock().await;
            if !guard.is_stepped_down() {
                owned.insert(part.partition_id.clone());
            }
        }
    }
    if let Some(renewer) = ctx.liveness_renewer.read().await.clone() {
        let mut guard = renewer.lock().await;
        guard.set_oblog_owned(owned);
    }
}

/// Checks whether a newly opened stateless `owner` contains an interrupted `ProfileSeal` record
/// targeting a different `TierProfile`, and if so folds its state and rolls forward `PartitionHead`
/// idempotently (`R1`). Returns `Ok(Some(updated_head))` when a roll-forward occurred.
pub(crate) async fn roll_forward_stateless_profile_seal_if_needed(
    ctx: &ServerContext,
    owner: &mut OblogOwner,
    pre_takeover_epoch: strata_substrate::Epoch,
) -> Result<Option<PartitionHead>> {
    let Some((seal_epoch, seal_pos, from, to)) = owner.find_profile_seal() else {
        return Ok(None);
    };
    let head = owner.head();
    if head.tier_profile == to
        || head.tier_profile != from
        || (seal_epoch != pre_takeover_epoch && seal_epoch != head.epoch)
    {
        return Ok(None);
    }
    let _ = owner.fold_to_sst(ctx.env.as_ref()).await?;
    let plan = build_boot_profile_plan(ctx, owner.head(), to).await?;
    let res = roll_forward_profile_switch(ctx.env.as_ref(), None, &plan, Some(seal_pos))
        .await
        .with_context(|| {
            format!(
                "roll forward interrupted stateless ProfileSeal on {}",
                owner.head().partition_id
            )
        })?;
    owner.mark_fenced();
    Ok(Some(res.head))
}

/// Checks whether a `Full` partition replica contains an interrupted `ProfileSeal` record in the
/// current epoch whose target profile differs from `head.tier_profile`, folding any dirty local
/// journal entries to SST before rolling `PartitionHead` forward on boot.
pub(crate) async fn roll_forward_full_profile_seal_if_needed<
    E: Env + strata_substrate::SharedPrimaryStore,
>(
    ctx: &ServerContext,
    env: &E,
    replica: &Arc<ReplicaState>,
    head: &PartitionHead,
) -> Result<Option<PartitionHead>> {
    let Some((seal_epoch, seal_pos, from, to)) = find_profile_seal(replica).await? else {
        return Ok(None);
    };
    if head.tier_profile == to || head.tier_profile != from || seal_epoch != head.epoch {
        return Ok(None);
    }
    let plan = build_boot_profile_plan(ctx, head, to).await?;
    let mut temp_store = open_temp_store_for_fold(ctx, env, replica, &head.partition_id).await?;
    let res = roll_forward_profile_switch(env, temp_store.as_mut(), &plan, Some(seal_pos))
        .await
        .with_context(|| {
            format!(
                "roll forward interrupted Full ProfileSeal on {}",
                head.partition_id
            )
        })?;
    Ok(Some(res.head))
}

async fn open_temp_store_for_fold<E: Env + strata_substrate::SharedPrimaryStore>(
    ctx: &ServerContext,
    env: &E,
    replica: &Arc<ReplicaState>,
    partition_id: &str,
) -> Result<Option<PartitionDocumentStore>> {
    let (fresh_head, token) = load_head(env.primary_store(), partition_id).await?;
    if fresh_head.owner != ctx.node_id {
        return Ok(None);
    }
    let mut owner = PartitionOwner::new(&ctx.node_id, fresh_head, token, Arc::clone(replica))?;
    Box::pin(owner.recover_and_activate(env)).await?;
    let store = PartitionDocumentStore::try_open_recovered_with_overlay(
        owner,
        env,
        DocStoreConfig::default(),
    )
    .await
    .map_err(|(err, _)| err)?;
    Ok(Some(store))
}

/// Rolls forward an interrupted primary `Full` `ProfileSeal` record on boot and activates the
/// stateless runtime if the target profile is stateless and owned by `ctx.node_id`.
pub(crate) async fn roll_forward_primary_full_profile_seal_if_needed(
    ctx: &ServerContext,
    replica: &Arc<ReplicaState>,
    head: &PartitionHead,
) -> Result<bool> {
    let Some(rolled) =
        roll_forward_full_profile_seal_if_needed(ctx, ctx.env.as_ref(), replica, head).await?
    else {
        return Ok(false);
    };
    if matches!(
        rolled.tier_profile,
        TierProfile::Object | TierProfile::MemoryObject
    ) {
        if rolled.owner == ctx.node_id {
            super::activate_stateless_on_context(ctx, rolled.tier_profile).await?;
        }
        return Ok(true);
    }
    Ok(false)
}

async fn build_boot_profile_plan(
    ctx: &ServerContext,
    head: &PartitionHead,
    target_profile: TierProfile,
) -> Result<ProfileSwitchPlan> {
    let peers = discovery_runtime::discover_live_peers(ctx)
        .await
        .unwrap_or_default();
    let target_rf = if target_profile == TierProfile::Full {
        let zones: BTreeSet<&str> = peers
            .iter()
            .filter(|p| {
                p.live
                    && !p.capabilities.draining
                    && p.capabilities.supports_profile(target_profile)
            })
            .map(|p| p.zone.as_str())
            .collect();
        if zones.len() >= 2 { 2 } else { 1 }
    } else {
        1
    };
    if let Ok(plan) = plan_profile_switch(head, &peers, target_profile, target_rf) {
        return Ok(plan);
    }
    // Single-node / early-boot fallback before peer discovery has converged.
    let (fresh, _) = load_head(ctx.env.primary_store(), &head.partition_id)
        .await
        .unwrap_or_else(|_| {
            (
                head.clone(),
                strata_substrate::VersionToken::new(String::new()),
            )
        });
    let incarnation = ctx
        .env
        .local_node_epoch(&ctx.node_id)
        .map_or(0, std::num::NonZeroU64::get);
    let mut replicas = BTreeSet::new();
    replicas.insert(ctx.node_id.clone());
    Ok(ProfileSwitchPlan {
        partition_id: fresh.partition_id,
        from: fresh.tier_profile,
        to: target_profile,
        target_rf: 1,
        target_owner: ctx.node_id.clone(),
        owner_node_epoch: incarnation,
        target_replicas: replicas,
        followers: Vec::new(),
    })
}
