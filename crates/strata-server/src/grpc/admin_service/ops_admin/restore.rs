//! Real `RestoreToPoint` execution writing historical documents (`updated_at_micros <= target`)
//! into `target_partition_id` via `strata_node::ops::restore_to_point`, plus local partition
//! reload helper for `UnsafeRecover`.

use std::cmp::Ordering;
use std::collections::BTreeSet;
use std::sync::Arc;

use strata_node::TierProfile;
use strata_node::coord::{CoordError, PartitionHead, create_head, load_head};
use strata_node::doc::{DocStoreConfig, PartitionDocumentStore};
use strata_node::ops::{AuditActor, OpsError, restore_to_point};
use strata_node::repl::PartitionOwner;
use strata_proto::v1;
use strata_substrate::Env;
use tokio::sync::{Mutex, MutexGuard, watch};
use tonic::Status;

use crate::env::PartitionEnv;
use crate::grpc::ServerContext;
use crate::runtime::oblog_runtime::activate_stateless_on_context;
use crate::runtime::owner_startup::attach_bootstrap;
use crate::runtime::try_install_activated_store;

use super::{map_ops_error, run_or_shutdown, validate_id};

enum PartitionHandle {
    Primary(Arc<Mutex<PartitionDocumentStore>>),
    Dynamic {
        env: Arc<PartitionEnv>,
        store: Arc<Mutex<PartitionDocumentStore>>,
    },
}

impl PartitionHandle {
    fn store(&self) -> &Arc<Mutex<PartitionDocumentStore>> {
        match self {
            Self::Primary(s) | Self::Dynamic { store: s, .. } => s,
        }
    }
}

/// Acquires two `PartitionDocumentStore` mutexes in deterministic pointer order to prevent
/// AB-BA deadlocks under concurrent opposite-direction `RestoreToPoint` RPCs.
async fn lock_store_pair<'a>(
    src: &'a Arc<Mutex<PartitionDocumentStore>>,
    tgt: &'a Arc<Mutex<PartitionDocumentStore>>,
) -> Result<
    (
        MutexGuard<'a, PartitionDocumentStore>,
        MutexGuard<'a, PartitionDocumentStore>,
    ),
    OpsError,
> {
    let src_ptr = Arc::as_ptr(src) as usize;
    let tgt_ptr = Arc::as_ptr(tgt) as usize;
    match src_ptr.cmp(&tgt_ptr) {
        Ordering::Less => {
            let g_src = src.lock().await;
            let g_tgt = tgt.lock().await;
            Ok((g_src, g_tgt))
        }
        Ordering::Greater => {
            let g_tgt = tgt.lock().await;
            let g_src = src.lock().await;
            Ok((g_src, g_tgt))
        }
        Ordering::Equal => Err(OpsError::InvalidArgument(
            "source and target refer to the same partition store".to_owned(),
        )),
    }
}

pub(super) async fn execute_restore_to_point(
    ctx: &ServerContext,
    req: v1::RestoreToPointRequest,
    actor: AuditActor,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<v1::RestoreToPointResponse, Status> {
    if req.reason.trim().is_empty() {
        return Err(Status::invalid_argument(
            "RestoreToPoint requires a non-empty reason",
        ));
    }
    let source_pid = if req.source_partition_id.is_empty() {
        ctx.partition_id.clone()
    } else {
        validate_id("source_partition_id", &req.source_partition_id)?;
        req.source_partition_id
    };
    validate_id("target_partition_id", &req.target_partition_id)?;
    if source_pid == req.target_partition_id {
        return Err(Status::invalid_argument(
            "RestoreToPoint target_partition_id must differ from source_partition_id",
        ));
    }

    let source = resolve_source_partition(ctx, &source_pid).await?;
    let target = resolve_or_mount_target_partition(ctx, &req.target_partition_id).await?;

    let report = run_or_shutdown(
        shutdown_rx,
        run_restore_between_handles(
            ctx,
            &source,
            &target,
            req.target_timestamp_us,
            actor,
            &req.reason,
        ),
    )
    .await?
    .map_err(|e| map_ops_error(&e))?;

    Ok(v1::RestoreToPointResponse {
        restored_documents: report.restored_documents,
        skipped_after_target: report.skipped_after_target,
        audit_record_path: report.audit_path,
    })
}

async fn run_restore_between_handles(
    ctx: &ServerContext,
    source: &PartitionHandle,
    target: &PartitionHandle,
    target_timestamp_us: u64,
    actor: AuditActor,
    reason: &str,
) -> Result<strata_node::ops::RestorePointReport, OpsError> {
    let generation = ctx.generation().get();
    let (mut src, mut tgt) = lock_store_pair(source.store(), target.store()).await?;
    match (source, target) {
        (PartitionHandle::Primary(_), PartitionHandle::Dynamic { env: tgt_env, .. }) => {
            restore_to_point(
                ctx.env.as_ref(),
                tgt_env.as_ref(),
                generation,
                &mut src,
                &mut tgt,
                target_timestamp_us,
                actor,
                reason,
            )
            .await
        }
        (PartitionHandle::Dynamic { env: src_env, .. }, PartitionHandle::Primary(_)) => {
            restore_to_point(
                src_env.as_ref(),
                ctx.env.as_ref(),
                generation,
                &mut src,
                &mut tgt,
                target_timestamp_us,
                actor,
                reason,
            )
            .await
        }
        (
            PartitionHandle::Dynamic { env: src_env, .. },
            PartitionHandle::Dynamic { env: tgt_env, .. },
        ) => {
            restore_to_point(
                src_env.as_ref(),
                tgt_env.as_ref(),
                generation,
                &mut src,
                &mut tgt,
                target_timestamp_us,
                actor,
                reason,
            )
            .await
        }
        (PartitionHandle::Primary(_), PartitionHandle::Primary(_)) => Err(
            OpsError::InvalidArgument("source and target cannot both be primary partition".into()),
        ),
    }
}

async fn resolve_source_partition(
    ctx: &ServerContext,
    source_pid: &str,
) -> Result<PartitionHandle, Status> {
    if let Some(part) = ctx.partitions.find_by_id(source_pid).await {
        return Ok(PartitionHandle::Dynamic {
            env: Arc::clone(&part.env),
            store: Arc::clone(&part.store),
        });
    }
    if source_pid == ctx.partition_id {
        let store = ctx
            .owner_store()
            .await
            .ok_or_else(|| Status::failed_precondition("partition document store not mounted"))?;
        return Ok(PartitionHandle::Primary(store));
    }
    Err(Status::not_found(format!(
        "source partition {source_pid:?} is not mounted on this node"
    )))
}

async fn resolve_or_mount_target_partition(
    ctx: &ServerContext,
    target_pid: &str,
) -> Result<PartitionHandle, Status> {
    if let Some(part) = ctx.partitions.find_by_id(target_pid).await {
        return Ok(PartitionHandle::Dynamic {
            env: Arc::clone(&part.env),
            store: Arc::clone(&part.store),
        });
    }
    if target_pid == ctx.partition_id {
        let store = ctx
            .owner_store()
            .await
            .ok_or_else(|| Status::failed_precondition("target partition store not mounted"))?;
        return Ok(PartitionHandle::Primary(store));
    }
    let (head, token) = match load_head(ctx.env.primary_store(), target_pid).await {
        Ok(pair) => pair,
        Err(CoordError::HeadNotFound(_)) => {
            let mut head = PartitionHead::initial(
                target_pid,
                &ctx.node_id,
                BTreeSet::from([ctx.node_id.clone()]),
                1,
            )
            .map_err(|e| Status::internal(format!("construct restore target head: {e}")))?;
            head.generation = ctx.generation().get();
            let token = create_head(ctx.env.primary_store(), &head)
                .await
                .map_err(|e| Status::unavailable(format!("create restore target head: {e}")))?;
            (head, token)
        }
        Err(err) => return Err(Status::unavailable(err.to_string())),
    };
    let restore_ks: String = target_pid
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() {
                c.to_ascii_lowercase()
            } else {
                '_'
            }
        })
        .collect();
    let mounted = ctx
        .partitions
        .mount_partition(
            ctx,
            "restore",
            &restore_ks,
            head,
            token,
            DocStoreConfig::default(),
        )
        .await
        .map_err(|e| Status::internal(format!("mount restore target partition: {e}")))?;
    Ok(PartitionHandle::Dynamic {
        env: Arc::clone(&mounted.env),
        store: Arc::clone(&mounted.store),
    })
}

/// Steps down any stale local owner (Full or stateless) after `UnsafeRecover` and immediately
/// re-activates the partition at `new_epoch` when `new_owner == ctx.node_id`.
pub(super) async fn reconcile_local_after_unsafe_recover(
    ctx: &ServerContext,
    partition_id: &str,
    new_owner: &str,
) -> Result<(), Status> {
    if partition_id == ctx.partition_id {
        return reconcile_primary_after_unsafe_recover(ctx, partition_id, new_owner).await;
    }
    ctx.partitions
        .replace_after_unsafe_recover(ctx, partition_id, new_owner)
        .await
        .map_err(|e| Status::internal(format!("reconcile dynamic partition {partition_id}: {e}")))
}

async fn reconcile_primary_after_unsafe_recover(
    ctx: &ServerContext,
    partition_id: &str,
    new_owner: &str,
) -> Result<(), Status> {
    let _lifecycle = ctx.owner_lifecycle.lock().await;
    if let Some(stateless) = ctx.stateless.write().await.take() {
        stateless.owner.lock().await.mark_fenced();
        if new_owner == ctx.node_id {
            let (head, _) = load_head(ctx.env.primary_store(), partition_id)
                .await
                .map_err(|e| Status::unavailable(e.to_string()))?;
            if matches!(
                head.tier_profile,
                TierProfile::Object | TierProfile::MemoryObject
            ) {
                activate_stateless_on_context(ctx, head.tier_profile)
                    .await
                    .map_err(|e| {
                        Status::internal(format!("reactivate stateless after unsafe recover: {e}"))
                    })?;
            }
        }
        return Ok(());
    }

    if let Some(store_arc) = ctx.owner_store().await {
        store_arc.lock().await.owner_mut().step_down();
    }
    ctx.clear_owner_store().await;
    if new_owner == ctx.node_id
        && let Some(replica) = ctx.replica.clone()
    {
        let (head, token) = load_head(ctx.env.primary_store(), partition_id)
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
            .map_err(|e| Status::internal(format!("reactivate after unsafe recover: {e}")))?;
        try_install_activated_store(
            ctx,
            owner,
            ctx.configured_group_depth,
            ctx.bootstrap_archive.as_ref(),
        )
        .await
        .map_err(|(e, _)| Status::internal(e.to_string()))?;
    }
    Ok(())
}
