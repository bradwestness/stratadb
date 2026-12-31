//! Periodic cluster-wide lineage-aware garbage collection for SSTs and superseded manifests (`I10`).

use std::num::NonZeroU64;
use std::time::Duration;

use anyhow::Result;
use strata_node::doc::DocumentReplayContext;
use strata_node::sst::manifest::ManifestScope;
use strata_node::sst::{GarbageCollector, GcConfig, GcPinnedRoots};
use strata_substrate::{Clock, Env, LogDevice};

use crate::grpc::{ServerContext, wait_for_shutdown};

/// Interval between cluster-wide GC mark-and-sweep passes.
const GC_SWEEP_INTERVAL: Duration = Duration::from_secs(300);

pub(super) async fn run(ctx: &ServerContext) -> Result<()> {
    if ctx
        .env
        .log_device_for_partition(&ctx.partition_id)
        .is_none()
    {
        return Ok(());
    }
    let mut shutdown = ctx.subscribe_shutdown();
    tokio::select! {
        biased;
        () = wait_for_shutdown(&mut shutdown) => {}
        () = run_live(ctx) => {}
    }
    Ok(())
}

async fn run_live(ctx: &ServerContext) {
    let mut collector: Option<(NonZeroU64, GarbageCollector)> = None;
    loop {
        ctx.env.clock().sleep(GC_SWEEP_INTERVAL).await;
        if let Err(error) = sweep_once(ctx, &mut collector).await {
            tracing::warn!(%error, partition = %ctx.partition_id, "base-store GC sweep deferred");
        }
    }
}

async fn sweep_once(
    ctx: &ServerContext,
    collector: &mut Option<(NonZeroU64, GarbageCollector)>,
) -> Result<()> {
    let (generation, base_version) = if let Some(owner) = ctx.owner_store().await {
        let documents = owner.lock().await;
        let head = documents.owner().head();
        let Some(generation) = NonZeroU64::new(head.generation) else {
            return Ok(());
        };
        (generation, documents.base_manifest_version())
    } else if ctx
        .partitions
        .list_all_active()
        .await
        .iter()
        .any(|p| p.as_full().is_some())
    {
        (ctx.generation(), 0)
    } else {
        return Ok(());
    };
    let gc = match collector {
        Some((gen_id, gc)) if *gen_id == generation => gc,
        slot => {
            &mut slot
                .insert((
                    generation,
                    GarbageCollector::new(GcConfig::new(generation))?,
                ))
                .1
        }
    };
    let pins = collect_local_pins(ctx, generation, base_version).await?;
    let report = gc.sweep(ctx.env.as_ref(), &pins).await?;
    if report.deleted_tables > 0 || report.deleted_manifests > 0 {
        tracing::info!(
            deleted_tables = report.deleted_tables,
            deleted_manifests = report.deleted_manifests,
            tracked = report.tracked_candidates,
            partitions = report.partitions_scanned,
            "base-store GC reclaimed superseded objects"
        );
    }
    Ok(())
}

pub(crate) async fn collect_local_pins(
    ctx: &ServerContext,
    generation: NonZeroU64,
    primary_base_version: u64,
) -> Result<GcPinnedRoots> {
    let mut pins = GcPinnedRoots::default();
    pin_partition_roots(
        &mut pins,
        generation,
        &ctx.partition_id,
        primary_base_version,
        ctx.env.log_device_for_partition(&ctx.partition_id),
    )?;
    for part in ctx.partitions.list_all_active().await {
        if part.partition_id == ctx.partition_id {
            continue;
        }
        let Some((env, _, store_arc)) = part.as_full() else {
            continue;
        };
        let (part_gen, base_version) = {
            let guard = store_arc.lock().await;
            (
                guard.owner().head().generation,
                guard.base_manifest_version(),
            )
        };
        if part_gen != generation.get() {
            continue;
        }
        pin_partition_roots(
            &mut pins,
            generation,
            &part.partition_id,
            base_version,
            env.log_device(),
        )?;
    }
    for passive in ctx.partitions.list_all_passive().await {
        if passive.partition_id == ctx.partition_id {
            continue;
        }
        pin_partition_roots(
            &mut pins,
            generation,
            &passive.partition_id,
            0,
            passive.env.log_device(),
        )?;
    }
    pins.manifests.extend(
        ctx.snapshot_pins
            .pinned_manifests_for_generation(generation),
    );
    Ok(pins)
}

fn pin_partition_roots<L: LogDevice>(
    pins: &mut GcPinnedRoots,
    generation: NonZeroU64,
    partition_id: &str,
    base_version: u64,
    log: Option<&L>,
) -> Result<()> {
    let scope = ManifestScope::new(generation, partition_id)?;
    if let Some(version) = NonZeroU64::new(base_version) {
        pins.manifests.insert(scope.manifest_path(version)?);
    }
    if let Some(log) = log
        && let Some(Some(anchor)) = log.with_replay_anchor(|anchor| anchor)?
        && anchor.base.point.position.0 != 0
    {
        let replay = DocumentReplayContext::from_base(&anchor.base, &scope)?;
        for (version, _) in replay.pinned_manifests() {
            pins.manifests.insert(scope.manifest_path(version)?);
        }
    }
    Ok(())
}
