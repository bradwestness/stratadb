//! Live in-place tier-profile switching (`object` <-> `memory-object` <-> `full`, `R1`)
//! pre-validated before any mutation and executed during `ApplySchema` after schema checks pass.

use strata_node::TierProfile;
use strata_node::catalog::{
    CatalogError, DesiredKeyspaceSpec, KeyspaceState, load_keyspace_schema, load_latest_routing,
};
use strata_node::coord::load_head;
use strata_node::dr::{
    DrError, ProfileSwitchCrashPoint, ProfileSwitchPlan, execute_profile_switch,
    execute_stateless_profile_switch, plan_profile_switch, roll_forward_profile_switch,
};
use strata_node::repl::PartitionOwner;
use strata_substrate::Env;
use tokio::sync::watch;
use tonic::Status;

use crate::grpc::{ServerContext, wait_for_shutdown};
use crate::runtime::discovery_runtime;
use crate::runtime::oblog_runtime::activate_stateless_on_context;
use crate::runtime::owner_startup::attach_bootstrap;
use crate::runtime::try_install_activated_store;

/// Pre-validated tier-profile switch plan for a single partition.
pub(super) struct PlannedPartitionSwitch {
    pub(super) partition_id: String,
    pub(super) plan: ProfileSwitchPlan,
}

fn map_dr_error(err: &DrError) -> Status {
    match err {
        DrError::ProfilePrerequisites { .. } | DrError::AlreadyOnProfile { .. } => {
            Status::failed_precondition(err.to_string())
        }
        DrError::HeadCasConflict(_) | DrError::SimulatedCrash(_) => {
            Status::aborted(err.to_string())
        }
        DrError::InvalidPath(_) => Status::invalid_argument(err.to_string()),
        _ => Status::internal(err.to_string()),
    }
}

/// Validates and constructs all partition-level tier-profile migration plans across `desired`
/// WITHOUT executing any irreversible `ProfileSeal` or head CAS.
pub(super) async fn plan_pending_profile_switches(
    ctx: &ServerContext,
    namespace: &str,
    desired: &[DesiredKeyspaceSpec],
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<Vec<PlannedPartitionSwitch>, Status> {
    let pending_ks = collect_changing_keyspaces(ctx, namespace, desired, shutdown_rx).await?;
    if pending_ks.is_empty() {
        return Ok(Vec::new());
    }
    let peers = tokio::select! {
        biased;
        () = wait_for_shutdown(shutdown_rx) => return Err(Status::unavailable("server shutting down")),
        res = discovery_runtime::discover_live_peers(ctx) => {
            res.map_err(|e| Status::unavailable(format!("discover peers for profile switch: {e}")))?
        }
    };
    let mut plans = Vec::new();
    for (ks, target_profile) in pending_ks {
        let target_rf = compute_target_rf(&peers, target_profile);
        let partition_ids = active_partition_ids_for_keyspace(ctx, namespace, ks).await?;
        for pid in partition_ids {
            let (head, _) = load_head(ctx.env.primary_store(), &pid)
                .await
                .map_err(|e| Status::unavailable(e.to_string()))?;
            if head.tier_profile == target_profile {
                continue;
            }
            let plan = plan_profile_switch(&head, &peers, target_profile, target_rf)
                .map_err(|e| map_dr_error(&e))?;
            plans.push(PlannedPartitionSwitch {
                partition_id: pid,
                plan,
            });
        }
    }
    Ok(plans)
}

async fn collect_changing_keyspaces<'a>(
    ctx: &ServerContext,
    namespace: &str,
    desired: &'a [DesiredKeyspaceSpec],
    shutdown_rx: &watch::Receiver<bool>,
) -> Result<Vec<(&'a str, TierProfile)>, Status> {
    let mut pending_ks = Vec::new();
    for spec in desired {
        if *shutdown_rx.borrow() {
            return Err(Status::unavailable("server shutting down"));
        }
        let existing = match load_keyspace_schema(
            ctx.env.primary_store(),
            ctx.generation(),
            namespace,
            &spec.keyspace,
        )
        .await
        {
            Ok((schema, _)) if schema.state == KeyspaceState::Active => schema,
            Ok(_) | Err(CatalogError::KeyspaceNotFound { .. }) => continue,
            Err(err) => return Err(Status::unavailable(err.to_string())),
        };
        if existing.tier_profile != spec.tier_profile {
            pending_ks.push((spec.keyspace.as_str(), spec.tier_profile));
        }
    }
    Ok(pending_ks)
}

/// Executes pre-validated tier-profile migration plans and steps down / transitions local owners.
pub(super) async fn execute_planned_profile_switches(
    ctx: &ServerContext,
    plans: &[PlannedPartitionSwitch],
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<(), Status> {
    for item in plans {
        if *shutdown_rx.borrow() {
            return Err(Status::unavailable("server shutting down"));
        }
        let crash_hook = ctx
            .test_hooks()
            .filter(|h| {
                h.snapshot()
                    .held_profile_changes
                    .contains(&item.partition_id)
            })
            .map(|_| ProfileSwitchCrashPoint::AfterProfileSealBeforeFold);
        run_partition_switch(ctx, &item.partition_id, &item.plan, crash_hook, shutdown_rx).await?;
    }
    Ok(())
}

fn compute_target_rf(
    peers: &[strata_node::ops::DiscoveredPeer],
    target_profile: TierProfile,
) -> u8 {
    if target_profile != TierProfile::Full {
        return 1;
    }
    let distinct_zones: std::collections::BTreeSet<&str> = peers
        .iter()
        .filter(|p| {
            p.live && !p.capabilities.draining && p.capabilities.supports_profile(target_profile)
        })
        .map(|p| p.zone.as_str())
        .collect();
    if distinct_zones.len() >= 2 { 2 } else { 1 }
}

async fn active_partition_ids_for_keyspace(
    ctx: &ServerContext,
    namespace: &str,
    keyspace: &str,
) -> Result<Vec<String>, Status> {
    match load_latest_routing(
        ctx.env.primary_store(),
        ctx.generation(),
        namespace,
        keyspace,
    )
    .await
    {
        Ok((table, _)) => Ok(table
            .partitions
            .into_iter()
            .filter(|p| !p.sealed)
            .map(|p| p.partition_id)
            .collect()),
        Err(CatalogError::RoutingNotFound { .. })
            if namespace == ctx.namespace && keyspace == ctx.keyspace =>
        {
            Ok(vec![ctx.partition_id.clone()])
        }
        Err(err) => Err(Status::unavailable(err.to_string())),
    }
}

async fn run_partition_switch(
    ctx: &ServerContext,
    partition_id: &str,
    plan: &ProfileSwitchPlan,
    crash_hook: Option<ProfileSwitchCrashPoint>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<(), Status> {
    if let Some(part) = ctx.partitions.find_by_id(partition_id).await {
        return run_dynamic_partition_switch(ctx, &part, plan, crash_hook, shutdown_rx).await;
    }
    if partition_id == ctx.partition_id {
        return run_primary_partition_switch(ctx, plan, crash_hook, shutdown_rx).await;
    }
    // Remote partition head roll-forward via CAS (still honoring TestControl crash hook).
    if let Some(point) = crash_hook {
        return Err(map_dr_error(&DrError::SimulatedCrash(point)));
    }
    tokio::select! {
        biased;
        () = wait_for_shutdown(shutdown_rx) => return Err(Status::unavailable("server shutting down")),
        res = roll_forward_profile_switch(ctx.env.as_ref(), None, plan, None) => {
            res.map_err(|e| map_dr_error(&e))?;
        }
    }
    Ok(())
}

async fn run_dynamic_partition_switch(
    ctx: &ServerContext,
    part: &crate::grpc::partitions::MountedPartition,
    plan: &ProfileSwitchPlan,
    crash_hook: Option<ProfileSwitchCrashPoint>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<(), Status> {
    if let Some((env, _, store_arc)) = part.as_full() {
        let mut store = store_arc.lock().await;
        let res = tokio::select! {
            biased;
            () = wait_for_shutdown(shutdown_rx) => return Err(Status::unavailable("server shutting down")),
            res = execute_profile_switch(env.as_ref(), &mut store, plan, crash_hook) => res,
        };
        store.owner_mut().step_down();
        res.map_err(|e| map_dr_error(&e))?;
    } else if let Some(stateless) = part.as_stateless() {
        let mut owner = stateless.owner.lock().await;
        let res = tokio::select! {
            biased;
            () = wait_for_shutdown(shutdown_rx) => return Err(Status::unavailable("server shutting down")),
            res = execute_stateless_profile_switch(ctx.env.as_ref(), &mut owner, plan, crash_hook) => res,
        };
        owner.mark_fenced();
        res.map_err(|e| map_dr_error(&e))?;
    }
    let _ = ctx.partitions.remove_partition(&part.partition_id).await;
    crate::runtime::oblog_runtime::sync_oblog_owned_liveness(ctx).await;
    remount_switched_dynamic_partition(
        ctx,
        &part.namespace,
        &part.keyspace,
        &part.partition_id,
        plan,
    )
    .await
}

async fn remount_switched_dynamic_partition(
    ctx: &ServerContext,
    ns: &str,
    ks: &str,
    partition_id: &str,
    plan: &ProfileSwitchPlan,
) -> Result<(), Status> {
    if plan.target_owner != ctx.node_id {
        return Ok(());
    }
    let (fresh_head, fresh_tok) = load_head(ctx.env.primary_store(), partition_id)
        .await
        .map_err(|e| {
            Status::unavailable(format!(
                "reload dynamic partition {partition_id} head after profile switch: {e}"
            ))
        })?;
    if fresh_head.tier_profile == TierProfile::Full && ctx.env.log_device().is_none() {
        return Ok(());
    }
    let doc_cfg =
        ctx.index_schemas
            .get(ns, ks)
            .map_or_else(strata_node::doc::DocStoreConfig::default, |s| {
                strata_node::doc::DocStoreConfig {
                    group_depth: (s.group_depth > 0).then_some(s.group_depth as usize),
                    default_ttl_s: s.default_ttl_s,
                    max_group_bytes: s.max_group_bytes,
                    ..strata_node::doc::DocStoreConfig::default()
                }
            });
    ctx.partitions
        .mount_partition(ctx, ns, ks, fresh_head, fresh_tok, doc_cfg)
        .await
        .map_err(|e| {
            Status::internal(format!(
                "remount dynamic partition {partition_id} after profile switch: {e}"
            ))
        })?;
    Ok(())
}

async fn run_primary_partition_switch(
    ctx: &ServerContext,
    plan: &ProfileSwitchPlan,
    crash_hook: Option<ProfileSwitchCrashPoint>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<(), Status> {
    let _lifecycle = ctx.owner_lifecycle.lock().await;
    if let Some(store_arc) = ctx.owner_store().await {
        {
            let mut store = store_arc.lock().await;
            let res = tokio::select! {
                biased;
                () = wait_for_shutdown(shutdown_rx) => return Err(Status::unavailable("server shutting down")),
                res = execute_profile_switch(ctx.env.as_ref(), &mut store, plan, crash_hook) => res,
            };
            store.owner_mut().step_down();
            res.map_err(|e| map_dr_error(&e))?;
        }
        ctx.clear_owner_store().await;
        return activate_target_primary_runtime(ctx, plan).await;
    }
    if let Some(stateless) = ctx.stateless.read().await.clone() {
        {
            let mut owner = stateless.owner.lock().await;
            let res = tokio::select! {
                biased;
                () = wait_for_shutdown(shutdown_rx) => return Err(Status::unavailable("server shutting down")),
                res = execute_stateless_profile_switch(ctx.env.as_ref(), &mut owner, plan, crash_hook) => res,
            };
            owner.mark_fenced();
            res.map_err(|e| map_dr_error(&e))?;
        }
        *ctx.stateless.write().await = None;
        return activate_target_primary_runtime(ctx, plan).await;
    }
    if let Some(point) = crash_hook {
        return Err(map_dr_error(&DrError::SimulatedCrash(point)));
    }
    tokio::select! {
        biased;
        () = wait_for_shutdown(shutdown_rx) => return Err(Status::unavailable("server shutting down")),
        res = roll_forward_profile_switch(ctx.env.as_ref(), None, plan, None) => {
            res.map_err(|e| map_dr_error(&e))?;
        }
    }
    activate_target_primary_runtime(ctx, plan).await
}

async fn activate_target_primary_runtime(
    ctx: &ServerContext,
    plan: &ProfileSwitchPlan,
) -> Result<(), Status> {
    if plan.target_owner != ctx.node_id {
        return Ok(());
    }
    match plan.to {
        TierProfile::Object | TierProfile::MemoryObject => {
            activate_stateless_on_context(ctx, plan.to)
                .await
                .map_err(|e| {
                    Status::internal(format!("activate stateless runtime after switch: {e}"))
                })?;
        }
        TierProfile::Full => {
            if let Some(replica) = ctx.replica.clone() {
                let (head, token) = load_head(ctx.env.primary_store(), &ctx.partition_id)
                    .await
                    .map_err(|e| Status::unavailable(e.to_string()))?;
                let owner = PartitionOwner::new(&ctx.node_id, head, token, replica)
                    .map_err(|e| Status::internal(e.to_string()))?;
                let mut owner = attach_bootstrap(ctx, owner)
                    .await
                    .map_err(|e| Status::internal(e.to_string()))?;
                owner
                    .recover_and_activate(ctx.env.as_ref())
                    .await
                    .map_err(|e| {
                        Status::internal(format!("activate full owner after switch: {e}"))
                    })?;
                try_install_activated_store(
                    ctx,
                    owner,
                    ctx.configured_group_depth,
                    ctx.bootstrap_archive.as_ref(),
                )
                .await
                .map_err(|(e, _)| Status::internal(e.to_string()))?;
            }
        }
    }
    Ok(())
}
