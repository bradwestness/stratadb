//! Real `RestoreToPoint` execution writing historical documents (`updated_at_micros <= target`)
//! into `target_partition_id` via `strata_node::ops::restore_to_point`, plus local partition
//! reload helper for `UnsafeRecover`.

use std::cmp::Ordering;
use std::collections::BTreeSet;
use std::sync::Arc;

use strata_node::TierProfile;
use strata_node::catalog::{
    CreateKeyspaceParams, FeedImagePolicy, KeyLevelDef, KeyLevelKind, create_keyspace_catalog,
};
use strata_node::coord::{CoordError, PartitionHead, RetentionClass, create_head, load_head};
use strata_node::doc::{DocStoreConfig, PartitionDocumentStore};
use strata_node::ops::{
    AuditActor, OpsError, restore_changes_to_oblog_point, restore_changes_to_point,
    restore_to_point,
};
use strata_proto::v1;
use strata_substrate::{Env, LogPosition};
use tokio::sync::{Mutex, MutexGuard, watch};
use tonic::Status;

use crate::env::PartitionEnv;
use crate::grpc::data_service::oblog::feed::decode_oblog_frame_changes;
use crate::grpc::{ServerContext, StatelessRuntime};

use super::{map_ops_error, run_or_shutdown, validate_id};

enum PartitionHandle {
    Primary(Arc<Mutex<PartitionDocumentStore>>),
    StatelessPrimary(StatelessRuntime),
    Dynamic {
        env: Arc<PartitionEnv>,
        store: Arc<Mutex<PartitionDocumentStore>>,
    },
}

impl PartitionHandle {
    fn store(&self) -> Option<&Arc<Mutex<PartitionDocumentStore>>> {
        match self {
            Self::Primary(s) | Self::Dynamic { store: s, .. } => Some(s),
            Self::StatelessPrimary(_) => None,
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

    let target_timestamp_us = u64::try_from(req.target_timestamp_micros).map_err(|_| {
        Status::invalid_argument("RestoreToPoint target_timestamp_micros must be >= 0")
    })?;
    let report = run_or_shutdown(
        shutdown_rx,
        run_restore_between_handles(
            ctx,
            &source,
            &target,
            target_timestamp_us,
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

async fn run_stateless_restore(
    ctx: &ServerContext,
    stateless: &StatelessRuntime,
    target: &PartitionHandle,
    target_timestamp_us: u64,
    actor: AuditActor,
    reason: &str,
) -> Result<strata_node::ops::RestorePointReport, OpsError> {
    let generation = ctx.generation().get();
    let (source_pid, frames) = {
        let guard = stateless.owner.lock().await;
        (
            guard.head().partition_id.clone(),
            guard.committed_frames_from(LogPosition(0)),
        )
    };
    let mut changes = Vec::new();
    for frame in &frames {
        changes.extend(decode_oblog_frame_changes(&source_pid, frame));
    }
    match target {
        PartitionHandle::Dynamic {
            env: tgt_env,
            store,
        } => {
            let mut tgt = store.lock().await;
            restore_changes_to_point(
                ctx.env.as_ref(),
                tgt_env.as_ref(),
                generation,
                &source_pid,
                &mut tgt,
                changes,
                target_timestamp_us,
                actor,
                reason,
            )
            .await
        }
        PartitionHandle::Primary(store) => {
            let mut tgt = store.lock().await;
            restore_changes_to_point(
                ctx.env.as_ref(),
                ctx.env.as_ref(),
                generation,
                &source_pid,
                &mut tgt,
                changes,
                target_timestamp_us,
                actor,
                reason,
            )
            .await
        }
        PartitionHandle::StatelessPrimary(tgt_stateless) => {
            let mut tgt_owner = tgt_stateless.owner.lock().await;
            let report = restore_changes_to_oblog_point(
                ctx.env.as_ref(),
                ctx.env.as_ref(),
                generation,
                &source_pid,
                &mut tgt_owner,
                changes,
                target_timestamp_us,
                actor,
                reason,
            )
            .await?;
            if let Some(follower_arc) = &tgt_stateless.follower {
                let mut follower = follower_arc.lock().await;
                let _ = follower.catch_up_from_owner(&tgt_owner);
            }
            Ok(report)
        }
    }
}

async fn run_restore_between_handles(
    ctx: &ServerContext,
    source: &PartitionHandle,
    target: &PartitionHandle,
    target_timestamp_us: u64,
    actor: AuditActor,
    reason: &str,
) -> Result<strata_node::ops::RestorePointReport, OpsError> {
    if let PartitionHandle::StatelessPrimary(stateless) = source {
        return run_stateless_restore(ctx, stateless, target, target_timestamp_us, actor, reason)
            .await;
    }
    let generation = ctx.generation().get();
    let (Some(src_store), Some(tgt_store)) = (source.store(), target.store()) else {
        return Err(OpsError::InvalidArgument(
            "restore target partition must be a writable document store".into(),
        ));
    };
    let (mut src, mut tgt) = lock_store_pair(src_store, tgt_store).await?;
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
        _ => Err(OpsError::InvalidArgument(
            "source and target cannot both be primary partition".into(),
        )),
    }
}

async fn resolve_source_partition(
    ctx: &ServerContext,
    source_pid: &str,
) -> Result<PartitionHandle, Status> {
    if let Some(part) = ctx.partitions.find_by_id(source_pid).await {
        if let Some((env, _, store)) = part.as_full() {
            return Ok(PartitionHandle::Dynamic {
                env: Arc::clone(env),
                store: Arc::clone(store),
            });
        }
        if let Some(stateless) = part.as_stateless() {
            return Ok(PartitionHandle::StatelessPrimary(stateless.clone()));
        }
    }
    if source_pid == ctx.partition_id {
        if let Some(store) = ctx.owner_store().await {
            return Ok(PartitionHandle::Primary(store));
        }
        if let Some(stateless) = ctx.stateless.read().await.clone() {
            return Ok(PartitionHandle::StatelessPrimary(stateless));
        }
        return Err(Status::failed_precondition(
            "partition document store not mounted",
        ));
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
        if let Some((env, _, store)) = part.as_full() {
            return Ok(PartitionHandle::Dynamic {
                env: Arc::clone(env),
                store: Arc::clone(store),
            });
        }
        if let Some(stateless) = part.as_stateless() {
            return Ok(PartitionHandle::StatelessPrimary(stateless.clone()));
        }
    }
    if target_pid == ctx.partition_id {
        let store = ctx
            .owner_store()
            .await
            .ok_or_else(|| Status::failed_precondition("target partition store not mounted"))?;
        return Ok(PartitionHandle::Primary(store));
    }
    let (head, token, created_new_head) = match load_head(ctx.env.primary_store(), target_pid).await
    {
        Ok((head, token)) => (head, token, false),
        Err(CoordError::HeadNotFound(_)) => {
            let head = build_restore_target_head(ctx, target_pid)?;
            let token = create_head(ctx.env.primary_store(), &head)
                .await
                .map_err(|e| Status::unavailable(format!("create restore target head: {e}")))?;
            (head, token, true)
        }
        Err(err) => return Err(Status::unavailable(err.to_string())),
    };
    let restore_ks = derive_restore_keyspace(target_pid);
    if created_new_head {
        create_keyspace_catalog(
            ctx.env.as_ref(),
            CreateKeyspaceParams {
                generation: ctx.generation(),
                namespace: "restore".to_owned(),
                keyspace: restore_ks.clone(),
                tier_profile: head.tier_profile,
                retention_class: head.retention_class,
                key_levels: vec![KeyLevelDef {
                    name: "key".to_owned(),
                    level_type: KeyLevelKind::String,
                }],
                group_depth: 0,
                max_group_bytes: None,
                feed_images: FeedImagePolicy::NewAndOld,
                default_ttl_s: None,
                indexes: Vec::new(),
                initial_partition_id: target_pid.to_owned(),
                owner_node_id: ctx.node_id.clone(),
                replica_node_ids: vec![ctx.node_id.clone()],
                if_not_exists: true,
            },
        )
        .await
        .map_err(|e| Status::internal(format!("register restore keyspace catalog: {e}")))?;
    }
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
        .map_err(|e| Status::internal(format!("mount restore target partition: {e}")))?
        .ok_or_else(|| {
            Status::unavailable("restore target partition is no longer owned locally")
        })?;
    mounted_to_partition_handle(&mounted)
}

fn build_restore_target_head(
    ctx: &ServerContext,
    target_pid: &str,
) -> Result<PartitionHead, Status> {
    let mut head = if ctx.env.log_device().is_none() {
        let incarnation = ctx
            .env
            .local_node_epoch(&ctx.node_id)
            .unwrap_or(std::num::NonZeroU64::MIN);
        PartitionHead::initial_stateless(
            target_pid,
            &ctx.node_id,
            incarnation,
            TierProfile::Object,
            RetentionClass::default(),
            Vec::new(),
            1,
        )
    } else {
        PartitionHead::initial(
            target_pid,
            &ctx.node_id,
            BTreeSet::from([ctx.node_id.clone()]),
            1,
        )
    }
    .map_err(|e| Status::internal(format!("construct restore target head: {e}")))?;
    head.generation = ctx.generation().get();
    Ok(head)
}

fn mounted_to_partition_handle(
    mounted: &crate::grpc::partitions::MountedPartition,
) -> Result<PartitionHandle, Status> {
    if let Some((env, _, store)) = mounted.as_full() {
        return Ok(PartitionHandle::Dynamic {
            env: Arc::clone(env),
            store: Arc::clone(store),
        });
    }
    if let Some(stateless) = mounted.as_stateless() {
        return Ok(PartitionHandle::StatelessPrimary(stateless.clone()));
    }
    Err(Status::internal(
        "mounted restore target has unknown backend",
    ))
}

fn derive_restore_keyspace(target_pid: &str) -> String {
    let bytes = target_pid.as_bytes();
    let is_valid = !bytes.is_empty()
        && bytes.len() <= 63
        && bytes[0].is_ascii_lowercase()
        && bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'_');
    if is_valid {
        return target_pid.to_owned();
    }
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for b in bytes {
        hash ^= u64::from(*b);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    let sanitized: String = target_pid
        .chars()
        .take(44)
        .map(|c| {
            if c.is_ascii_alphanumeric() {
                c.to_ascii_lowercase()
            } else {
                '_'
            }
        })
        .collect();
    format!("p_{sanitized}_{hash:016x}")
}
