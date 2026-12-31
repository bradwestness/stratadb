//! Stateless `object` and `memory-object` partition startup, dynamic mounting, and uploader lifecycle.

mod fold;
mod pool;
#[cfg(test)]
mod tests;

pub(crate) use fold::{
    fold_all_stateless_once, roll_forward_full_profile_seal_if_needed,
    roll_forward_primary_full_profile_seal_if_needed,
    roll_forward_stateless_profile_seal_if_needed, spawn_oblog_fold_task,
    sync_oblog_owned_liveness,
};
pub(crate) use pool::OblogUploaderPool;

use std::num::NonZeroU64;
use std::sync::Arc;

use anyhow::{Context, Result};
use rand::RngCore;
use strata_node::TierProfile;
use strata_node::coord::{CoordError, PartitionHead, RetentionClass, create_head, load_head};
use strata_node::doc::{DocLogRecord, DocumentVersion};
use strata_node::oblog::{
    CoalescedNodeEpochChecker, OblogConfig, OblogFollower, OblogMemoryPolicy, OblogOwner,
    resume_same_incarnation_oblog, takeover_oblog_partition,
};
use strata_node::repl::StleKind;
use strata_node::sst::manifest::{ManifestScope, ManifestStore};
use strata_substrate::{Clock, Env, LogPosition, VersionToken};
use tokio::sync::Mutex;

use crate::grpc::{OblogIdempotencyCache, ServerContext, StatelessRuntime};
use crate::observability::FailoverKind;

/// Activates or takes over a stateless `object`/`memory-object` runtime on `ctx` during a live
/// transition (`UnsafeRecover` or `R1` profile switch) using `ctx.env`'s boot incarnation.
pub(crate) async fn activate_stateless_on_context(
    ctx: &ServerContext,
    profile: TierProfile,
) -> Result<()> {
    let incarnation = ctx
        .env
        .local_node_epoch(&ctx.node_id)
        .unwrap_or(NonZeroU64::MIN);
    start_stateless(ctx, profile, incarnation, OblogConfig::default()).await?;
    sync_oblog_owned_liveness(ctx).await;
    Ok(())
}

/// Outcome of opening a dynamic stateless partition, signaling whether an interrupted
/// `ProfileSeal` was rolled forward so the registry should remount under the target profile.
pub(crate) enum OpenStatelessOutcome {
    Mounted { runtime: StatelessRuntime },
    ProfileRolledForward(Box<PartitionHead>),
}

/// Opens and activates (or takes over) a single stateless `object`/`memory-object` partition
/// for dynamic mounting inside [`crate::grpc::partitions::PartitionRegistry`].
pub(crate) async fn open_stateless_partition(
    ctx: &ServerContext,
    head: PartitionHead,
    token: VersionToken,
    config: OblogConfig,
) -> Result<OpenStatelessOutcome> {
    let incarnation = ctx
        .env
        .local_node_epoch(&ctx.node_id)
        .unwrap_or(NonZeroU64::MIN);
    let partition_id = head.partition_id.clone();
    let pre_takeover_epoch = head.epoch;
    let generation = NonZeroU64::new(head.generation).unwrap_or(ctx.dr_config.generation);
    let effective_cfg = OblogConfig {
        retention_class: head.retention_class,
        ..config
    };
    let handle = ctx
        .oblog_uploaders
        .acquire(ctx, generation, incarnation, &partition_id, effective_cfg)
        .await?;

    let mut owner =
        open_or_takeover_stateless_owner(ctx, head, token, false, incarnation, handle).await?;

    if let Some(updated_head) =
        roll_forward_stateless_profile_seal_if_needed(ctx, &mut owner, pre_takeover_epoch).await?
    {
        return Ok(OpenStatelessOutcome::ProfileRolledForward(Box::new(
            updated_head,
        )));
    }

    let profile = owner.head().tier_profile;
    let runtime = build_stateless_runtime(ctx, owner, profile, incarnation)?;
    Ok(OpenStatelessOutcome::Mounted { runtime })
}

/// Bootstraps or takes over the primary stateless `object`/`memory-object` partition on `ctx`,
/// acquiring its pooled Phase 2.1 segment uploader, installing the active `OblogOwner` and
/// coalesced node-wide read-index checker.
pub(super) async fn start_stateless(
    ctx: &ServerContext,
    profile: TierProfile,
    incarnation: NonZeroU64,
    config: OblogConfig,
) -> Result<()> {
    let (head, token, created_fresh) =
        ensure_primary_stateless_head(ctx, profile, incarnation).await?;
    let pre_takeover_epoch = head.epoch;
    let generation = NonZeroU64::new(head.generation).unwrap_or(ctx.dr_config.generation);
    let effective_cfg = OblogConfig {
        retention_class: head.retention_class,
        ..config
    };
    let handle = ctx
        .oblog_uploaders
        .acquire(
            ctx,
            generation,
            incarnation,
            &ctx.partition_id,
            effective_cfg,
        )
        .await?;

    let mut owner =
        open_or_takeover_stateless_owner(ctx, head, token, created_fresh, incarnation, handle)
            .await?;

    if let Some(updated_head) =
        roll_forward_stateless_profile_seal_if_needed(ctx, &mut owner, pre_takeover_epoch).await?
    {
        if matches!(
            updated_head.tier_profile,
            TierProfile::Object | TierProfile::MemoryObject
        ) && updated_head.owner == ctx.node_id
        {
            let (fresh_head, fresh_tok) = load_head(ctx.env.primary_store(), &ctx.partition_id)
                .await
                .context("reload head after stateless ProfileSeal roll-forward")?;
            return remount_primary_after_rollforward(ctx, fresh_head, fresh_tok, config).await;
        }
        // Partition rolled forward to Full or transferred to a remote owner: do not install
        // the fenced stateless owner into ctx.stateless.
        *ctx.stateless.write().await = None;
        return Ok(());
    }

    let eff_profile = owner.head().tier_profile;
    let rt = build_stateless_runtime(ctx, owner, eff_profile, incarnation)?;
    *ctx.stateless.write().await = Some(rt);
    ctx.warm_followers.stop_partition(&ctx.partition_id).await;
    crate::runtime::warm_follower_runtime::sync_warm_following_liveness_now(ctx).await;
    ctx.set_ready(true);
    Ok(())
}

async fn ensure_primary_stateless_head(
    ctx: &ServerContext,
    profile: TierProfile,
    incarnation: NonZeroU64,
) -> Result<(PartitionHead, VersionToken, bool)> {
    match load_head(ctx.env.primary_store(), &ctx.partition_id).await {
        Err(CoordError::HeadNotFound(_)) => {
            let nonce = ctx.env.with_rng(RngCore::next_u64);
            let mut head = PartitionHead::initial_stateless(
                ctx.partition_id.clone(),
                ctx.node_id.clone(),
                incarnation,
                profile,
                RetentionClass::Standard,
                Vec::new(),
                nonce,
            )
            .context("construct initial stateless partition head")?;
            head.generation = ctx.dr_config.generation.get();
            let token = create_head(ctx.env.primary_store(), &head)
                .await
                .context("create initial stateless partition head")?;
            Ok((head, token, true))
        }
        Ok((head, token)) => Ok((head, token, false)),
        Err(err) => Err(err).context("load stateless partition head"),
    }
}

async fn open_or_takeover_stateless_owner(
    ctx: &ServerContext,
    head: PartitionHead,
    token: VersionToken,
    created_fresh: bool,
    incarnation: NonZeroU64,
    handle: strata_node::archive::UploadHandle,
) -> Result<OblogOwner> {
    let partition_id = head.partition_id.clone();
    let is_local_unactivated = !head.activated
        && head.owner == ctx.node_id
        && (head.owner_node_epoch == incarnation.get() || head.owner_node_epoch == 0);
    if created_fresh || is_local_unactivated {
        return fast_activate_stateless_owner(ctx, head, token, created_fresh, incarnation, handle)
            .await;
    }
    if head.activated && head.owner == ctx.node_id && head.owner_node_epoch == incarnation.get() {
        return resume_same_incarnation_oblog(
            ctx.env.as_ref(),
            ctx.node_id.clone(),
            incarnation,
            head,
            token,
            handle,
        )
        .await
        .with_context(|| format!("resume stateless owner for {partition_id}"));
    }
    let (owner, _) = takeover_oblog_partition(
        ctx.env.as_ref(),
        ctx.node_id.clone(),
        incarnation,
        &partition_id,
        handle,
    )
    .await
    .with_context(|| format!("take over stateless partition {partition_id}"))?;
    ctx.metrics.record_failover(FailoverKind::Stateless);
    Ok(owner)
}

async fn fast_activate_stateless_owner(
    ctx: &ServerContext,
    head: PartitionHead,
    token: VersionToken,
    created_fresh: bool,
    incarnation: NonZeroU64,
    handle: strata_node::archive::UploadHandle,
) -> Result<OblogOwner> {
    let partition_id = head.partition_id.clone();
    let generation = NonZeroU64::new(head.generation).unwrap_or(ctx.dr_config.generation);
    let (has_base, base_pos) = if created_fresh {
        (false, LogPosition(0))
    } else {
        load_manifest_base(ctx, generation, &partition_id).await?
    };
    let mut owner = OblogOwner::new_with_base(
        ctx.node_id.clone(),
        incarnation,
        head,
        token,
        handle,
        Vec::new(),
        has_base,
        base_pos,
        OblogMemoryPolicy::default(),
    )
    .with_context(|| format!("open fresh stateless owner for {partition_id}"))?;
    owner
        .activate(ctx.env.as_ref())
        .await
        .with_context(|| format!("activate stateless owner for {partition_id}"))?;
    Ok(owner)
}

async fn remount_primary_after_rollforward(
    ctx: &ServerContext,
    head: PartitionHead,
    token: VersionToken,
    config: OblogConfig,
) -> Result<()> {
    match open_stateless_partition(ctx, head, token, config).await? {
        OpenStatelessOutcome::Mounted { runtime } => {
            *ctx.stateless.write().await = Some(runtime);
            ctx.set_ready(true);
            Ok(())
        }
        OpenStatelessOutcome::ProfileRolledForward(head) => {
            anyhow::bail!(
                "primary stateless partition rolled forward to {:?} twice",
                head.tier_profile
            );
        }
    }
}

fn build_stateless_runtime(
    ctx: &ServerContext,
    owner: OblogOwner,
    profile: TierProfile,
    incarnation: NonZeroU64,
) -> Result<StatelessRuntime> {
    let now_us = i64::try_from(ctx.env.clock().wall().0).unwrap_or(i64::MAX);
    let idempotency = rehydrate_oblog_idempotency(&owner, now_us);
    let follower = if profile == TierProfile::MemoryObject {
        let mut warm = OblogFollower::new_at_base(
            &owner.head().partition_id,
            strata_substrate::Epoch(0),
            owner.base_applied_position(),
        )
        .context("construct warm memory-object follower cache")?;
        warm.catch_up_from_owner(&owner)
            .context("catch up warm memory-object follower cache")?;
        Some(Arc::new(Mutex::new(warm)))
    } else {
        None
    };
    let epoch_checker = Arc::new(CoalescedNodeEpochChecker::new(
        ctx.node_id.clone(),
        incarnation,
    ));
    Ok(StatelessRuntime {
        owner: Arc::new(Mutex::new(owner)),
        follower,
        epoch_checker,
        idempotency: Arc::new(Mutex::new(idempotency)),
    })
}

async fn load_manifest_base(
    ctx: &ServerContext,
    generation: NonZeroU64,
    partition_id: &str,
) -> Result<(bool, LogPosition)> {
    let scope = ManifestScope::new(generation, partition_id)
        .with_context(|| format!("build manifest scope for {partition_id}"))?;
    let store = ManifestStore::new(ctx.env.as_ref(), scope)
        .with_context(|| format!("open manifest store for {partition_id}"))?;
    match store.load().await? {
        Some(snap) => {
            let has_base = snap.manifest.is_some();
            let pos = snap
                .manifest
                .map_or(snap.current.applied_position, |m| m.applied_position);
            Ok((has_base, pos))
        }
        None => Ok((false, LogPosition(0))),
    }
}

fn rehydrate_oblog_idempotency(owner: &OblogOwner, now_us: i64) -> OblogIdempotencyCache {
    let mut idempotency = OblogIdempotencyCache::new();
    let mut latest_hlc_us = now_us;
    for frame in owner.committed_frames() {
        if frame.kind != StleKind::Write {
            continue;
        }
        if let Ok(rec) = DocLogRecord::decode(&frame.payload) {
            latest_hlc_us = latest_hlc_us.max(rec.updated_at_micros);
            if rec.idempotency_key.is_some() {
                idempotency.record_from_log(
                    DocumentVersion {
                        epoch: frame.epoch,
                        position: frame.position,
                    },
                    &rec,
                    latest_hlc_us,
                );
            }
        }
    }
    idempotency
}
