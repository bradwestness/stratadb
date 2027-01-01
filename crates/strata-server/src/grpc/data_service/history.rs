//! Time-travel `StrataData::History` and `GetRequest.as_of_micros` handlers.

use bytes::Bytes;
use strata_node::coord::{CoordError, PartitionHead, PartitionState, load_head};
use strata_node::doc::{CommittedMutation, DocLogRecord, DocumentExpiry, DocumentVersion};
use strata_node::oblog::CommittedOblogFrame;
use strata_node::query::history::{
    HistoryQuery, HistoryResult, HistoryVersionEntry, MAX_HISTORY_LIMIT, filter_and_limit_history,
    is_live_as_of, read_key_as_of, read_key_history, update_as_of_candidate,
};
use strata_node::repl::StleKind;
use strata_proto::v1;
use strata_proto::validate::{validate_keyspace_ref, validate_tuple_key};
use strata_substrate::{Env, LogPosition};
use tokio::sync::watch;
use tonic::{Response, Status};

use crate::grpc::convert::{
    encoded_bytes_to_tuple_key, ensure_hosted_keyspace, tuple_key_to_encoded_bytes,
    version_to_proto,
};
use crate::grpc::feed_proto::delete_reason_to_proto;
use crate::grpc::{
    ServerContext, StatelessRuntime, map_coord_error, map_doc_error, map_feed_error,
    map_proto_error, wait_for_shutdown,
};

use super::dynamic::{lock_dynamic_store_or_shutdown, moved_for_keyspace};
use super::oblog::map_oblog_error;
use super::routing_guard::{
    build_moved_status, build_not_owner_status, check_get_keys_in_range,
    ensure_active_keyspace_for, ensure_active_keyspace_for_get,
};
use super::{lock_owner_store_or_shutdown, run_store_op_or_cancel};

pub(super) async fn handle_history(
    ctx: &ServerContext,
    req: v1::HistoryRequest,
) -> Result<Response<v1::HistoryResponse>, Status> {
    let (ns, ks) = validate_keyspace_ref(req.keyspace.as_ref()).map_err(|e| map_proto_error(&e))?;
    validate_tuple_key(req.key.as_ref()).map_err(|e| map_proto_error(&e))?;
    if req.limit as usize > MAX_HISTORY_LIMIT {
        return Err(Status::invalid_argument(format!(
            "history limit {} exceeds maximum {MAX_HISTORY_LIMIT}",
            req.limit
        )));
    }
    let encoded_key = tuple_key_to_encoded_bytes(req.key.as_ref())?;
    let query = HistoryQuery {
        as_of_micros: req.as_of_micros,
        since_micros: req.since_micros,
        limit: req.limit as usize,
        reverse: req.reverse,
    };
    let result = load_key_history(
        ctx,
        req.keyspace.as_ref(),
        ns,
        ks,
        &encoded_key,
        query,
        v1::ReadConsistency::Linearizable as i32,
    )
    .await?;
    let entries = result
        .entries
        .into_iter()
        .map(history_entry_to_proto)
        .collect();
    Ok(Response::new(v1::HistoryResponse {
        entries,
        read_position: result.read_position.0,
    }))
}

pub(super) async fn handle_get_as_of(
    ctx: &ServerContext,
    req_ks: Option<&v1::KeyspaceRef>,
    ns: &str,
    ks: &str,
    encoded_key: Bytes,
    as_of_micros: i64,
    consistency: i32,
) -> Result<Response<v1::GetResponse>, Status> {
    let (entry, read_position) =
        load_key_as_of(ctx, req_ks, ns, ks, &encoded_key, as_of_micros, consistency).await?;
    let doc = entry
        .as_ref()
        .map(|e| history_entry_to_document(encoded_key, e))
        .transpose()?;
    Ok(Response::new(v1::GetResponse {
        document: doc,
        read_position: read_position.0,
    }))
}

async fn load_key_history(
    ctx: &ServerContext,
    req_ks: Option<&v1::KeyspaceRef>,
    ns: &str,
    ks: &str,
    encoded_key: &[u8],
    query: HistoryQuery,
    consistency: i32,
) -> Result<HistoryResult, Status> {
    let mut shutdown_rx = ctx.subscribe_shutdown();
    if ctx.partitions.has_keyspace(ns, ks).await {
        let part = confirm_dynamic_history_authority(
            ctx,
            ns,
            ks,
            encoded_key,
            consistency,
            &mut shutdown_rx,
        )
        .await?;
        if let Some(stateless) = part.as_stateless() {
            let (frames, read_position) =
                read_oblog_frames(ctx, stateless, consistency, &mut shutdown_rx).await?;
            return Ok(HistoryResult {
                entries: filter_and_limit_history(
                    collect_oblog_matching(&frames, encoded_key),
                    query,
                ),
                read_position,
            });
        }
        let Some((env, replica, _)) = part.as_full() else {
            return Err(Status::internal("unexpected dynamic partition backend"));
        };
        let head = load_head_or_shutdown(env.primary_store(), &part.partition_id, &mut shutdown_rx)
            .await?;
        return run_store_op_or_cancel(
            &mut shutdown_rx,
            read_key_history(
                env.as_ref(),
                head.as_ref(),
                Some(replica.as_ref()),
                &part.partition_id,
                encoded_key,
                query,
            ),
        )
        .await?
        .map_err(|e| map_feed_error(&e));
    }

    ensure_primary_history_routing(ctx, req_ks, encoded_key, consistency).await?;
    if let Some(stateless) = ctx.stateless.read().await.clone() {
        let (frames, read_position) =
            read_oblog_frames(ctx, &stateless, consistency, &mut shutdown_rx).await?;
        return Ok(HistoryResult {
            entries: filter_and_limit_history(collect_oblog_matching(&frames, encoded_key), query),
            read_position,
        });
    }

    confirm_primary_full_authority(ctx, consistency, &mut shutdown_rx).await?;
    let head =
        load_head_or_shutdown(ctx.env.primary_store(), &ctx.partition_id, &mut shutdown_rx).await?;
    run_store_op_or_cancel(
        &mut shutdown_rx,
        read_key_history(
            ctx.env.as_ref(),
            head.as_ref(),
            ctx.replica.as_deref(),
            &ctx.partition_id,
            encoded_key,
            query,
        ),
    )
    .await?
    .map_err(|e| map_feed_error(&e))
}

async fn load_key_as_of(
    ctx: &ServerContext,
    req_ks: Option<&v1::KeyspaceRef>,
    ns: &str,
    ks: &str,
    encoded_key: &[u8],
    as_of_micros: i64,
    consistency: i32,
) -> Result<(Option<HistoryVersionEntry>, LogPosition), Status> {
    let mut shutdown_rx = ctx.subscribe_shutdown();
    if ctx.partitions.has_keyspace(ns, ks).await {
        let part = confirm_dynamic_history_authority(
            ctx,
            ns,
            ks,
            encoded_key,
            consistency,
            &mut shutdown_rx,
        )
        .await?;
        if let Some(stateless) = part.as_stateless() {
            let (frames, read_position) =
                read_oblog_frames(ctx, stateless, consistency, &mut shutdown_rx).await?;
            return Ok((
                resolve_oblog_as_of(&frames, encoded_key, as_of_micros),
                read_position,
            ));
        }
        let Some((env, replica, _)) = part.as_full() else {
            return Err(Status::internal("unexpected dynamic partition backend"));
        };
        let head = load_head_or_shutdown(env.primary_store(), &part.partition_id, &mut shutdown_rx)
            .await?;
        return run_store_op_or_cancel(
            &mut shutdown_rx,
            read_key_as_of(
                env.as_ref(),
                head.as_ref(),
                Some(replica.as_ref()),
                &part.partition_id,
                encoded_key,
                as_of_micros,
            ),
        )
        .await?
        .map_err(|e| map_feed_error(&e));
    }

    ensure_primary_history_routing(ctx, req_ks, encoded_key, consistency).await?;
    if let Some(stateless) = ctx.stateless.read().await.clone() {
        let (frames, read_position) =
            read_oblog_frames(ctx, &stateless, consistency, &mut shutdown_rx).await?;
        return Ok((
            resolve_oblog_as_of(&frames, encoded_key, as_of_micros),
            read_position,
        ));
    }

    confirm_primary_full_authority(ctx, consistency, &mut shutdown_rx).await?;
    let head =
        load_head_or_shutdown(ctx.env.primary_store(), &ctx.partition_id, &mut shutdown_rx).await?;
    run_store_op_or_cancel(
        &mut shutdown_rx,
        read_key_as_of(
            ctx.env.as_ref(),
            head.as_ref(),
            ctx.replica.as_deref(),
            &ctx.partition_id,
            encoded_key,
            as_of_micros,
        ),
    )
    .await?
    .map_err(|e| map_feed_error(&e))
}

async fn confirm_dynamic_history_authority(
    ctx: &ServerContext,
    ns: &str,
    ks: &str,
    encoded_key: &[u8],
    consistency: i32,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<std::sync::Arc<crate::grpc::partitions::MountedPartition>, Status> {
    ensure_active_keyspace_for(ctx, ns, ks).await?;
    let Some(part) = ctx.partitions.find_for_key(ns, ks, encoded_key).await else {
        return Err(moved_for_keyspace(
            ctx,
            ns,
            ks,
            format!("no active local partition for {ns}/{ks} covers requested key"),
        )
        .await);
    };
    if let Some((env, _, _)) = part.as_full() {
        let mut store = lock_dynamic_store_or_shutdown(ctx, &part, shutdown_rx).await?;
        if consistency != v1::ReadConsistency::Eventual as i32 {
            run_store_op_or_cancel(shutdown_rx, store.confirm_gets(env.as_ref()))
                .await?
                .map_err(|e| map_doc_error(&e))?;
        }
        drop(store);
    }
    Ok(part)
}

async fn ensure_primary_history_routing(
    ctx: &ServerContext,
    req_ks: Option<&v1::KeyspaceRef>,
    encoded_key: &[u8],
    consistency: i32,
) -> Result<(), Status> {
    ensure_hosted_keyspace(req_ks, &ctx.namespace, &ctx.keyspace)?;
    ensure_active_keyspace_for_get(ctx, consistency).await?;
    check_get_keys_in_range(ctx, encoded_key, consistency).await
}

async fn confirm_primary_full_authority(
    ctx: &ServerContext,
    consistency: i32,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<(), Status> {
    if consistency == v1::ReadConsistency::Eventual as i32 {
        return Ok(());
    }
    let mut guard = lock_owner_store_or_shutdown(ctx).await?;
    if guard.owner().head().state == PartitionState::Split {
        let head = guard.owner().head().clone();
        drop(guard);
        return Err(build_moved_status(ctx, &head).await);
    }
    if guard.owner().is_stepped_down() {
        drop(guard);
        return Err(build_not_owner_status(ctx).await);
    }
    run_store_op_or_cancel(shutdown_rx, guard.confirm_gets(ctx.env.as_ref()))
        .await?
        .map_err(|e| map_doc_error(&e))?;
    drop(guard);
    Ok(())
}

async fn load_head_or_shutdown<S: strata_substrate::ObjectStore>(
    store: &S,
    partition_id: &str,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<Option<PartitionHead>, Status> {
    tokio::select! {
        biased;
        () = wait_for_shutdown(shutdown_rx) => Err(Status::unavailable("server shutting down")),
        res = load_head(store, partition_id) => match res {
            Ok((head, _)) => Ok(Some(head)),
            Err(CoordError::HeadNotFound(_)) => Ok(None),
            Err(err) => Err(map_coord_error(&err)),
        },
    }
}

async fn read_oblog_frames(
    ctx: &ServerContext,
    stateless: &StatelessRuntime,
    consistency: i32,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<(Vec<CommittedOblogFrame>, LogPosition), Status> {
    if consistency == v1::ReadConsistency::Eventual as i32
        && let Some(follower_arc) = &stateless.follower
    {
        let f = follower_arc.lock().await;
        return Ok((f.committed_frames().to_vec(), f.applied_position()));
    }
    if consistency != v1::ReadConsistency::Eventual as i32 {
        run_store_op_or_cancel(
            shutdown_rx,
            stateless.epoch_checker.confirm(ctx.env.as_ref()),
        )
        .await?
        .map_err(|e| map_oblog_error(&e))?;
    }
    let guard = stateless.owner.lock().await;
    if guard.is_stepped_down() {
        return Err(Status::unavailable("oblog owner stepped down"));
    }
    Ok((
        guard.committed_frames_from(LogPosition(1)),
        guard.commit_index(),
    ))
}

fn collect_oblog_matching(
    frames: &[CommittedOblogFrame],
    encoded_key: &[u8],
) -> Vec<HistoryVersionEntry> {
    let mut matching = Vec::new();
    for frame in frames {
        emit_oblog_frame_entries(frame, encoded_key, |entry| matching.push(entry));
    }
    matching
}

fn resolve_oblog_as_of(
    frames: &[CommittedOblogFrame],
    encoded_key: &[u8],
    as_of_micros: i64,
) -> Option<HistoryVersionEntry> {
    let mut best = None;
    for frame in frames {
        emit_oblog_frame_entries(frame, encoded_key, |entry| {
            update_as_of_candidate(&mut best, entry, as_of_micros);
        });
    }
    best.filter(|entry| is_live_as_of(entry, as_of_micros))
}

fn emit_oblog_frame_entries<F>(frame: &CommittedOblogFrame, encoded_key: &[u8], mut on_entry: F)
where
    F: FnMut(HistoryVersionEntry),
{
    if frame.kind != StleKind::Write {
        return;
    }
    let Ok(record) = DocLogRecord::decode(&frame.payload) else {
        return;
    };
    for m in record.mutations {
        if let Some(entry) = oblog_mutation_to_history(
            m,
            encoded_key,
            frame.epoch,
            frame.position,
            record.updated_at_micros,
        ) {
            on_entry(entry);
        }
    }
}

fn oblog_mutation_to_history(
    m: CommittedMutation,
    encoded_key: &[u8],
    epoch: strata_substrate::Epoch,
    position: LogPosition,
    committed_at_micros: i64,
) -> Option<HistoryVersionEntry> {
    match m {
        CommittedMutation::Put {
            key,
            new_json,
            expiry,
            ..
        }
        | CommittedMutation::Patch {
            key,
            new_json,
            expiry,
            ..
        } if key.as_ref() == encoded_key => Some(HistoryVersionEntry {
            epoch,
            position,
            committed_at_micros,
            deleted: false,
            json: Some(new_json),
            expiry,
            delete_reason: None,
        }),
        CommittedMutation::Delete {
            key,
            previous,
            reason,
        } if key.as_ref() == encoded_key => Some(HistoryVersionEntry {
            epoch,
            position,
            committed_at_micros,
            deleted: true,
            json: Some(previous.json),
            expiry: DocumentExpiry::NEVER,
            delete_reason: Some(reason),
        }),
        _ => None,
    }
}

fn history_entry_to_proto(entry: HistoryVersionEntry) -> v1::HistoryEntry {
    let delete_reason = entry
        .delete_reason
        .map_or(v1::DeleteReason::Unspecified as i32, |r| {
            delete_reason_to_proto(r) as i32
        });
    v1::HistoryEntry {
        version: Some(version_to_proto(DocumentVersion {
            epoch: entry.epoch,
            position: entry.position,
        })),
        committed_at_micros: entry.committed_at_micros,
        deleted: entry.deleted,
        json: entry.json,
        expires_at_micros: entry.expiry.expires_at_micros(),
        delete_reason,
    }
}

fn history_entry_to_document(
    encoded_key: Bytes,
    entry: &HistoryVersionEntry,
) -> Result<v1::Document, Status> {
    let tuple = encoded_bytes_to_tuple_key(&encoded_key)?;
    Ok(v1::Document {
        key: Some(tuple),
        encoded_key,
        json: entry.json.clone().unwrap_or_default(),
        version: Some(version_to_proto(DocumentVersion {
            epoch: entry.epoch,
            position: entry.position,
        })),
        updated_at_micros: entry.committed_at_micros,
        expires_at_micros: entry.expiry.expires_at_micros(),
    })
}
