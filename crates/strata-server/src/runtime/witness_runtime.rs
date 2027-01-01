//! Background 3rd-region DR witness-lease runtime (`[dr.witness]`).
//!
//! - On **Active** nodes: acquires and renews `dr/lease.json` via CAS in the configured 3rd-region
//!   witness [`strata_substrate::ObjectStore`], and immediately trips `ctx.metrics.dr.set_witness_fenced(true)`
//!   strictly before local monotonic lease expiry so writes fail closed (`REGION_FROZEN`) prior to
//!   any standby takeover.
//! - On **`ReadReplica`** nodes: monitors `dr/lease.json` and, when `auto_promote = true` and the
//!   primary's lease has expired past `takeover_grace_ms`, atomically CAS-claims `generation + 1`
//!   and invokes [`strata_node::dr::promote_region`] against the standby bucket.

use std::sync::Arc;

use anyhow::{Context, Result};
use strata_node::dr::{
    WitnessLeaseConfig, WitnessLeaseGuard, WitnessRenewOutcome, WitnessStandbyObserver,
    WitnessTakeoverOutcome, WitnessTakeoverRequest, load_witness_lease_snapshot,
};
use strata_node::ops::AuditActor;
use strata_substrate::{Clock, Env};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::config::{DrWitnessConfig, SecurityConfig};
use crate::env::{ConfiguredObjectStore, build_primary_store};
use crate::grpc::{ServerContext, wait_for_shutdown};

/// Initializes and spawns the 3rd-region witness-lease worker for an **Active** node when
/// `[dr.witness]` is configured.
///
/// Acquires the initial witness lease before returning (failing closed with `witness_fenced = true`
/// if the witness store is unreachable or another region already holds the lease).
pub(super) async fn start_active_witness_task(
    ctx: &Arc<ServerContext>,
    security: Option<&SecurityConfig>,
    shutdown_rx: watch::Receiver<bool>,
) -> Result<Option<JoinHandle<()>>> {
    let Some(wcfg) = ctx.dr_config.witness.as_deref().cloned() else {
        return Ok(None);
    };
    let witness_store = build_primary_store(&wcfg.store, security)
        .context("open 3rd-region DR witness object store")?;
    let region_id = resolve_region_id(&wcfg, ctx);
    let mut guard = WitnessLeaseGuard::new(WitnessLeaseConfig {
        region_id,
        holder_node_id: ctx.node_id.clone(),
        ttl_us: wcfg.lease_ttl_ms.saturating_mul(1_000),
        safety_margin_us: wcfg.safety_margin_ms.saturating_mul(1_000),
        active_region_endpoint: Some(ctx.advertise_addr.clone()),
    })
    .context("initialize witness lease guard")?;

    // Fail closed until first witness acquisition succeeds.
    ctx.metrics.dr.set_witness_fenced(true);
    ctx.metrics.dr.record_witness_status(false, 0);
    renew_active_witness_once(ctx, &witness_store, &mut guard).await;

    let ctx_bg = Arc::clone(ctx);
    let interval = wcfg.renew_interval();
    Ok(Some(tokio::spawn(async move {
        run_active_witness_loop(ctx_bg, witness_store, guard, interval, shutdown_rx).await;
    })))
}

/// Initializes and spawns the 3rd-region witness monitor (and optional `auto_promote` controller)
/// for a **`ReadReplica`** node when `[dr.witness]` is configured.
pub(super) fn start_replica_witness_task(
    ctx: &Arc<ServerContext>,
    security: Option<&SecurityConfig>,
    shutdown_rx: watch::Receiver<bool>,
) -> Result<Option<JoinHandle<()>>> {
    let Some(wcfg) = ctx.dr_config.witness.as_deref().cloned() else {
        return Ok(None);
    };
    let witness_store = build_primary_store(&wcfg.store, security)
        .context("open 3rd-region DR witness object store")?;
    ctx.metrics.dr.record_witness_status(false, 0);

    let ctx_bg = Arc::clone(ctx);
    Ok(Some(tokio::spawn(async move {
        run_replica_witness_loop(ctx_bg, witness_store, wcfg, shutdown_rx).await;
    })))
}

async fn run_active_witness_loop(
    ctx: Arc<ServerContext>,
    witness_store: ConfiguredObjectStore,
    mut guard: WitnessLeaseGuard,
    interval: std::time::Duration,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    loop {
        tokio::select! {
            biased;
            () = wait_for_shutdown(&mut shutdown_rx) => break,
            () = tokio::time::sleep(interval) => {}
        }
        if *shutdown_rx.borrow() {
            break;
        }
        let rem_us = guard.remaining_us(ctx.env.clock().now());
        // Bound each renewal RPC by the remaining safe write window (min 50ms when already fenced)
        // so a blackholed witness endpoint still trips the local fence strictly before lease expiry.
        let rpc_budget = if rem_us > 0 {
            std::time::Duration::from_micros(rem_us)
        } else {
            interval.max(std::time::Duration::from_millis(50))
        };
        let step = renew_active_witness_once(&ctx, &witness_store, &mut guard);
        tokio::select! {
            biased;
            () = wait_for_shutdown(&mut shutdown_rx) => break,
            () = tokio::time::sleep(rpc_budget) => {
                let now_mono = ctx.env.clock().now();
                let write_safe = guard.is_write_safe(now_mono);
                let remaining = guard.remaining_us(now_mono);
                ctx.metrics.dr.set_witness_fenced(!write_safe);
                ctx.metrics.dr.record_witness_status(write_safe, remaining);
                tracing::warn!(
                    write_safe,
                    remaining_us = remaining,
                    "DR witness lease renewal stalled past budget"
                );
            }
            () = step => {}
        }
    }
}

async fn renew_active_witness_once(
    ctx: &ServerContext,
    witness_store: &ConfiguredObjectStore,
    guard: &mut WitnessLeaseGuard,
) {
    let res = guard
        .acquire_or_renew(witness_store, ctx.env.clock(), ctx.dr_config.generation)
        .await;
    let now_mono = ctx.env.clock().now();
    match res {
        Ok(WitnessRenewOutcome::Acquired(_)) => {}
        Ok(WitnessRenewOutcome::Superseded(other)) => {
            tracing::warn!(
                active_region = %other.active_region_id,
                active_gen = other.generation,
                local_gen = ctx.dr_config.generation.get(),
                "DR witness lease superseded by another region; fencing local writes"
            );
        }
        Ok(WitnessRenewOutcome::Contended) => {
            tracing::warn!("DR witness lease renewal contended on CAS; will retry");
        }
        Err(err) => {
            tracing::warn!(error = %err, "DR witness lease renewal failed");
        }
    }
    let write_safe = guard.is_write_safe(now_mono);
    let rem_us = guard.remaining_us(now_mono);
    ctx.metrics.dr.set_witness_fenced(!write_safe);
    ctx.metrics.dr.record_witness_status(write_safe, rem_us);
}

async fn run_replica_witness_loop(
    ctx: Arc<ServerContext>,
    witness_store: ConfiguredObjectStore,
    wcfg: DrWitnessConfig,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let interval = wcfg.renew_interval();
    let mut promoted_once = false;
    let mut observer = WitnessStandbyObserver::new();
    loop {
        if *shutdown_rx.borrow() {
            break;
        }
        let step = poll_replica_witness_once(
            &ctx,
            &witness_store,
            &wcfg,
            &mut observer,
            &mut promoted_once,
        );
        tokio::select! {
            biased;
            () = wait_for_shutdown(&mut shutdown_rx) => break,
            () = step => {}
        }
        tokio::select! {
            biased;
            () = wait_for_shutdown(&mut shutdown_rx) => break,
            () = tokio::time::sleep(interval) => {}
        }
    }
}

async fn poll_replica_witness_once(
    ctx: &ServerContext,
    witness_store: &ConfiguredObjectStore,
    wcfg: &DrWitnessConfig,
    observer: &mut WitnessStandbyObserver,
    promoted_once: &mut bool,
) {
    let region_id = resolve_region_id(wcfg, ctx);
    let now_mono = ctx.env.clock().now();
    match load_witness_lease_snapshot(witness_store).await {
        Ok(Some(snap)) => {
            let owned_by_us = snap.lease.active_region_id == region_id;
            let rem_us = if owned_by_us {
                snap.lease
                    .expires_at_us
                    .saturating_sub(ctx.env.clock().wall().0)
            } else {
                observer.observe_remaining_us(
                    &snap,
                    wcfg.lease_ttl_ms.saturating_mul(1_000),
                    wcfg.takeover_grace_ms.saturating_mul(1_000),
                    now_mono,
                )
            };
            ctx.metrics.dr.record_witness_status(owned_by_us, rem_us);
        }
        Ok(None) => {
            ctx.metrics.dr.record_witness_status(false, 0);
            return;
        }
        Err(err) => {
            tracing::warn!(error = %err, "read-replica failed to read DR witness lease");
            return;
        }
    }

    if !wcfg.auto_promote || *promoted_once {
        return;
    }
    let target_owner = wcfg
        .target_owner_node_id
        .clone()
        .unwrap_or_else(|| ctx.node_id.clone());
    let req = WitnessTakeoverRequest {
        standby_region_id: region_id,
        target_owner_node_id: target_owner,
        new_replicas: wcfg.new_replicas.clone(),
        active_region_endpoint: Some(ctx.advertise_addr.clone()),
        ttl_us: wcfg.lease_ttl_ms.saturating_mul(1_000),
        takeover_grace_us: wcfg.takeover_grace_ms.saturating_mul(1_000),
        reason: "automated 3rd-region witness lease expiry failover".to_owned(),
    };
    let actor = AuditActor::new(format!("witness-controller/{}", ctx.node_id), None);
    match observer
        .try_takeover(
            witness_store,
            ctx.env.primary_store(),
            ctx.env.clock(),
            &req,
            actor,
        )
        .await
    {
        Ok(WitnessTakeoverOutcome::Promoted { lease, promotion }) => {
            *promoted_once = true;
            ctx.metrics.dr.record_witness_auto_promotion();
            ctx.metrics
                .dr
                .record_witness_status(true, wcfg.lease_ttl_ms.saturating_mul(1_000));
            tracing::warn!(
                region = %lease.active_region_id,
                new_generation = promotion.new_generation,
                promoted_partitions = promotion.promoted_partitions,
                materialized_documents = promotion.materialized_documents,
                "standby automatically promoted after 3rd-region witness lease expiry"
            );
        }
        Ok(
            WitnessTakeoverOutcome::LeaseStillValid { .. }
            | WitnessTakeoverOutcome::NoLeasePresent
            | WitnessTakeoverOutcome::LostRace,
        ) => {}
        Ok(WitnessTakeoverOutcome::AlreadyOwner(_)) => {
            *promoted_once = true;
        }
        Err(err) => {
            tracing::warn!(error = %err, "automated witness takeover attempt failed; will retry");
        }
    }
}

fn resolve_region_id(wcfg: &DrWitnessConfig, ctx: &ServerContext) -> String {
    if wcfg.region_id.trim().is_empty() {
        ctx.zone.clone()
    } else {
        wcfg.region_id.clone()
    }
}
