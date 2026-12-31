//! Ownership verification, bounded log/oblog ingestion, deterministic DLQ persistence,
//! and lock-free live partition tip sampling for competing-consumer dispatchers.

use bytes::Bytes;
use strata_node::catalog::{FeedImagePolicy, load_keyspace_schema};
use strata_node::coord::PartitionHead;
use strata_node::doc::DocError;
use strata_node::feed::{
    CompetingDispatcher, FeedChangeKind, PendingDeadLetter, build_poison_doc, write_dead_letter,
};
use strata_substrate::{Env, LogPosition, ObjectPath, ObjectStore, PutMode, StoreError};
use tonic::Status;

use crate::grpc::data_service::oblog::feed::decode_oblog_frame_changes;
use crate::grpc::{ServerContext, map_doc_error, map_feed_error, not_owner_status};

use super::registry::DispatcherKey;

/// Verified local partition ownership metadata `(epoch, tip_position)`.
#[derive(Clone, Copy, Debug)]
pub(crate) struct LocalPartitionMeta {
    pub(crate) epoch: u64,
    pub(crate) tip: LogPosition,
}

/// Verifies that this node currently owns `key.partition_id` (and has not stepped down /
/// been fenced) *before* creating or mutating any dispatcher entry.
pub(crate) async fn ensure_local_partition_owner(
    ctx: &ServerContext,
    key: &DispatcherKey,
) -> Result<LocalPartitionMeta, Status> {
    if let Some(part) = ctx.partitions.find_by_id(&key.partition_id).await {
        return check_dynamic_partition_owner(&part, key).await;
    }
    if key.partition_id == ctx.partition_id
        && key.namespace == ctx.namespace
        && key.keyspace == ctx.keyspace
    {
        return check_primary_partition_owner(ctx, key).await;
    }
    Err(not_owner_status(
        String::new(),
        Vec::new(),
        format!(
            "partition {:?} ({}/{}) is not owned by this node",
            key.partition_id, key.namespace, key.keyspace
        ),
    ))
}

async fn check_dynamic_partition_owner(
    part: &crate::grpc::partitions::MountedPartition,
    key: &DispatcherKey,
) -> Result<LocalPartitionMeta, Status> {
    if part.namespace != key.namespace || part.keyspace != key.keyspace {
        return Err(not_owner_status(
            String::new(),
            Vec::new(),
            format!(
                "partition {:?} does not belong to {}/{}",
                key.partition_id, key.namespace, key.keyspace
            ),
        ));
    }
    if let Some(stateless) = part.as_stateless() {
        let guard = stateless.owner.lock().await;
        if guard.is_stepped_down() {
            return Err(not_owner_status(
                String::new(),
                Vec::new(),
                format!("stateless partition {:?} owner fenced", key.partition_id),
            ));
        }
        return Ok(LocalPartitionMeta {
            epoch: guard.head().epoch.0,
            tip: guard.commit_index(),
        });
    }
    let Some((_, replica, store)) = part.as_full() else {
        return Err(Status::internal("unexpected dynamic partition backend"));
    };
    let (stepped_down, epoch) = {
        let guard = store.lock().await;
        (
            guard.owner().is_stepped_down(),
            guard.owner().head().epoch.0,
        )
    };
    if stepped_down {
        return Err(not_owner_status(
            String::new(),
            Vec::new(),
            format!("partition {:?} owner stepped down", key.partition_id),
        ));
    }
    Ok(LocalPartitionMeta {
        epoch,
        tip: replica.commit_index().await,
    })
}

async fn check_primary_partition_owner(
    ctx: &ServerContext,
    key: &DispatcherKey,
) -> Result<LocalPartitionMeta, Status> {
    if let Some(store_arc) = ctx.owner_store().await {
        let (stepped_down, epoch) = {
            let guard = store_arc.lock().await;
            (
                guard.owner().is_stepped_down(),
                guard.owner().head().epoch.0,
            )
        };
        if stepped_down {
            return Err(not_owner_status(
                String::new(),
                Vec::new(),
                format!("partition {:?} owner stepped down", key.partition_id),
            ));
        }
        let tip = match ctx.replica.as_deref() {
            Some(r) => r.commit_index().await,
            None => LogPosition(0),
        };
        return Ok(LocalPartitionMeta { epoch, tip });
    }
    if let Some(stateless) = ctx.stateless.read().await.clone() {
        let guard = stateless.owner.lock().await;
        if guard.is_stepped_down() {
            return Err(not_owner_status(
                String::new(),
                Vec::new(),
                format!("stateless partition {:?} owner fenced", key.partition_id),
            ));
        }
        return Ok(LocalPartitionMeta {
            epoch: guard.head().epoch.0,
            tip: guard.commit_index(),
        });
    }
    Err(not_owner_status(
        String::new(),
        Vec::new(),
        format!(
            "partition {:?} ({}/{}) is not owned by this node",
            key.partition_id, key.namespace, key.keyspace
        ),
    ))
}

/// Resolves `(group_depth, feed_images)` for a keyspace from cache, catalog, or server config.
pub(crate) async fn resolve_keyspace_dispatch_policy(
    ctx: &ServerContext,
    namespace: &str,
    keyspace: &str,
) -> (usize, FeedImagePolicy) {
    if let Some(schema) = ctx.index_schemas.get(namespace, keyspace) {
        return (schema.group_depth as usize, schema.feed_images);
    }
    if let Ok((schema, _)) = load_keyspace_schema(
        ctx.env.primary_store(),
        ctx.generation(),
        namespace,
        keyspace,
    )
    .await
    {
        return (schema.group_depth as usize, schema.feed_images);
    }
    (
        ctx.configured_group_depth.unwrap_or(0),
        FeedImagePolicy::NewAndOld,
    )
}

/// Ingests newly committed records from a locally owned dynamic, primary `Full`, or stateless
/// `OblogOwner` partition into `disp` while respecting `window_size` and `FeedImagePolicy`.
pub(crate) async fn ingest_partition_into_dispatcher(
    ctx: &ServerContext,
    key: &DispatcherKey,
    disp: &mut CompetingDispatcher,
) -> Result<LocalPartitionMeta, Status> {
    if let Some(part) = ctx.partitions.find_by_id(&key.partition_id).await {
        return ingest_dynamic_partition(part, key, disp).await;
    }

    if key.partition_id == ctx.partition_id
        && key.namespace == ctx.namespace
        && key.keyspace == ctx.keyspace
    {
        if let Some(store_arc) = ctx.owner_store().await {
            return ingest_primary_full_partition(ctx, &store_arc, disp).await;
        }
        if let Some(stateless) = ctx.stateless.read().await.clone() {
            return ingest_stateless_oblog_partition(key, &stateless, disp).await;
        }
    }

    Err(not_owner_status(
        String::new(),
        Vec::new(),
        format!(
            "partition {:?} ({}/{}) is not owned by this node",
            key.partition_id, key.namespace, key.keyspace
        ),
    ))
}

async fn ingest_dynamic_partition(
    part: std::sync::Arc<crate::grpc::partitions::MountedPartition>,
    key: &DispatcherKey,
    disp: &mut CompetingDispatcher,
) -> Result<LocalPartitionMeta, Status> {
    if part.namespace != key.namespace || part.keyspace != key.keyspace {
        return Err(not_owner_status(
            String::new(),
            Vec::new(),
            format!(
                "partition {:?} does not belong to {}/{}",
                key.partition_id, key.namespace, key.keyspace
            ),
        ));
    }
    if let Some(stateless) = part.as_stateless() {
        return ingest_stateless_oblog_partition(key, stateless, disp).await;
    }
    let Some((env, replica, store)) = part.as_full() else {
        return Err(Status::internal("unexpected dynamic partition backend"));
    };
    let head: PartitionHead = {
        let guard = store.lock().await;
        if guard.owner().is_stepped_down() {
            return Err(not_owner_status(
                String::new(),
                Vec::new(),
                format!("partition {:?} owner stepped down", key.partition_id),
            ));
        }
        guard.owner().head().clone()
    };
    let _ = disp
        .ingest_from_log(env.as_ref(), Some(&head), Some(replica.as_ref()))
        .await
        .map_err(|e| map_feed_error(&e))?;
    let tip = replica.commit_index().await;
    Ok(LocalPartitionMeta {
        epoch: head.epoch.0,
        tip,
    })
}

async fn ingest_primary_full_partition(
    ctx: &ServerContext,
    store_arc: &std::sync::Arc<tokio::sync::Mutex<strata_node::doc::PartitionDocumentStore>>,
    disp: &mut CompetingDispatcher,
) -> Result<LocalPartitionMeta, Status> {
    let head: PartitionHead = {
        let guard = store_arc.lock().await;
        if guard.owner().is_stepped_down() {
            return Err(not_owner_status(
                String::new(),
                Vec::new(),
                format!("partition {:?} owner stepped down", ctx.partition_id),
            ));
        }
        guard.owner().head().clone()
    };
    let replica = ctx.replica.as_deref();
    let _ = disp
        .ingest_from_log(ctx.env.as_ref(), Some(&head), replica)
        .await
        .map_err(|e| map_feed_error(&e))?;
    let tip = match replica {
        Some(r) => r.commit_index().await,
        None => LogPosition(disp.snapshot_state().acked_floor),
    };
    Ok(LocalPartitionMeta {
        epoch: head.epoch.0,
        tip,
    })
}

async fn ingest_stateless_oblog_partition(
    key: &DispatcherKey,
    stateless: &crate::grpc::StatelessRuntime,
    disp: &mut CompetingDispatcher,
) -> Result<LocalPartitionMeta, Status> {
    let capacity = disp.remaining_window_capacity();
    let feed_images = disp.config().feed_images;
    let loaded_through = disp.metrics(LogPosition(0)).loaded_through;
    let (epoch, tip, frames) = {
        let guard = stateless.owner.lock().await;
        if guard.is_stepped_down() {
            return Err(not_owner_status(
                String::new(),
                Vec::new(),
                format!("stateless partition {:?} owner fenced", key.partition_id),
            ));
        }
        let tip = guard.commit_index();
        let epoch = guard.head().epoch.0;
        let frames = if capacity == 0 || tip.0 <= loaded_through {
            Vec::new()
        } else {
            let start = LogPosition(loaded_through.saturating_add(1));
            guard
                .committed_frames()
                .iter()
                .filter(|f| f.position >= start)
                .take(capacity)
                .cloned()
                .collect()
        };
        (epoch, tip, frames)
    };
    if let Some(last_pos) = frames.last().map(|f| f.position) {
        let mut changes = Vec::new();
        for frame in &frames {
            for mut ch in decode_oblog_frame_changes(&key.partition_id, frame) {
                if feed_images == FeedImagePolicy::New
                    && let FeedChangeKind::Upsert {
                        ref mut old_json, ..
                    } = ch.kind
                {
                    *old_json = None;
                }
                changes.push(ch);
            }
        }
        let _ = disp
            .ingest_changes(changes, last_pos, None)
            .map_err(|e| map_feed_error(&e))?;
    }
    Ok(LocalPartitionMeta { epoch, tip })
}

/// Durably persists a poison record to `{ks}.deadletter.{consumer}` (or fallback object path)
/// using a deterministic `recorded_at_ms` derived from `committed_at_micros` so retries cleanly
/// deduplicate via idempotency without `IdempotencyConflict`.
pub(crate) async fn persist_dead_letter_record(
    ctx: &ServerContext,
    key: &DispatcherKey,
    dl: &PendingDeadLetter,
) -> Result<(), Status> {
    let deterministic_ms = u64::try_from(dl.change.committed_at_micros.max(0)).unwrap_or(0) / 1_000;
    let poison_doc = build_poison_doc(
        &dl.change,
        dl.reason,
        &dl.error_message,
        dl.attempts,
        deterministic_ms,
    );
    let dlq_ks = format!("{}.deadletter.{}", key.keyspace, key.consumer_group);
    let mounted = ctx
        .partitions
        .list_for_keyspace(&key.namespace, &dlq_ks)
        .await;
    if let Some(part) = mounted.into_iter().next()
        && let Some((env, _, store_arc)) = part.as_full()
    {
        let mut store = store_arc.lock().await;
        match write_dead_letter(env.as_ref(), &mut store, &dl.change.key, &poison_doc).await {
            Ok(_) | Err(DocError::IdempotencyConflict { .. }) => return Ok(()),
            Err(e) => return Err(map_doc_error(&e)),
        }
    }

    let path = ObjectPath::parse(format!(
        "gen-{}/consumers/{}/{}/deadletters/{}/{}/{:020}-{:06}.json",
        ctx.generation(),
        key.namespace,
        key.keyspace,
        key.consumer_group,
        key.partition_id,
        dl.record_id.position,
        dl.record_id.op_index,
    ))
    .map_err(|e| Status::invalid_argument(e.to_string()))?;
    let body = Bytes::from(
        serde_json::to_vec(&poison_doc)
            .map_err(|e| Status::internal(format!("encode poison doc: {e}")))?,
    );
    match ctx
        .env
        .primary_store()
        .put(&path, body, PutMode::Create)
        .await
    {
        Ok(_) | Err(StoreError::AlreadyExists(_)) => Ok(()),
        Err(err) => Err(Status::unavailable(format!(
            "persist competing-consumer dead letter: {err}"
        ))),
    }
}

/// Samples the live commit tip of `partition_id` without blocking on any data-plane mutex,
/// enabling accurate KEDA scale-from-zero (`0 -> N`) lag reporting when zero workers are connected.
#[must_use]
pub(crate) fn live_partition_tip_nonblocking(
    ctx: &ServerContext,
    partition_id: &str,
) -> Option<u64> {
    if partition_id == ctx.partition_id {
        if let Ok(slot) = ctx.store.try_read()
            && let Some(store_arc) = slot.as_ref()
            && let Ok(guard) = store_arc.try_lock()
        {
            return Some(guard.last_mutation_position().0);
        }
        if let Some(route) = ctx.owner_route()
            && let Some((_, pt, _)) = route.heartbeat()
        {
            return Some(pt.position.0);
        }
        if let Ok(slot) = ctx.stateless.try_read()
            && let Some(stateless) = slot.as_ref()
            && let Ok(guard) = stateless.owner.try_lock()
        {
            return Some(guard.commit_index().0);
        }
    }
    for part in ctx.partitions.list_all_active_nonblocking() {
        if part.partition_id == partition_id {
            return part.live_tip_nonblocking();
        }
    }
    None
}
