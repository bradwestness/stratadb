//! Batched multi-partition `StrataData::GetMany` execution across owned dynamic (`Full` /
//! stateless), passive dynamic `Full` replicas, and remote `memory-object` warm followers.
//!
//! Groups requested keys by partition so each mounted `Full` or stateless partition executes ONE
//! batched `get_many` call (single lock acquisition and single read-index quorum) instead of
//! `O(K)` per-key round trips.

use std::collections::BTreeMap;
use std::sync::Arc;

use bytes::Bytes;
use strata_node::doc::{DocumentVersion, GetManyRequest, GetManyResult};
use strata_proto::v1;
use strata_substrate::{Clock, Env, Epoch};
use tokio::sync::{mpsc, watch};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Response, Status};

use crate::grpc::convert::{stored_doc_to_proto, tuple_key_to_encoded_bytes, version_to_proto};
use crate::grpc::partitions::{MountedPartition, PassiveFullReplica};
use crate::grpc::{ServerContext, map_doc_error};
use crate::runtime::warm_follower_runtime::MountedWarmFollower;

use super::dynamic::{lock_dynamic_store_or_shutdown, moved_for_keyspace};
use super::get_many::GetManyStream;
use super::routing_guard::ensure_active_keyspace_for;
use super::run_store_op_or_cancel;

enum PartitionBatchTarget {
    Owned(Arc<MountedPartition>),
    Passive(Arc<PassiveFullReplica>),
    Warm(Arc<MountedWarmFollower>),
}

struct PartitionKeyGroup {
    target: PartitionBatchTarget,
    orig_indices: Vec<usize>,
    keys: Vec<Bytes>,
}

pub(super) async fn dynamic_get_many(
    ctx: &ServerContext,
    ns: &str,
    ks: &str,
    req: v1::GetManyRequest,
) -> Result<Response<GetManyStream>, Status> {
    ensure_active_keyspace_for(ctx, ns, ks).await?;
    let mut encoded_keys = Vec::with_capacity(req.keys.len());
    for key in &req.keys {
        encoded_keys.push(tuple_key_to_encoded_bytes(Some(key))?);
    }
    let eventual = req.consistency == v1::ReadConsistency::Eventual as i32;
    let groups = group_keys_by_partition(ctx, ns, ks, encoded_keys, eventual).await?;

    let mut shutdown_rx = ctx.subscribe_shutdown();
    let mut items_by_idx: Vec<Option<v1::GetManyItem>> = vec![None; req.keys.len()];
    let mut filter_errors = 0_u64;

    for group in groups.into_values() {
        let (batch_items, errs) = execute_partition_group(
            ctx,
            group,
            req.filter_cel.as_deref(),
            eventual,
            &mut shutdown_rx,
        )
        .await?;
        filter_errors = filter_errors.saturating_add(errs);
        for item in batch_items {
            let idx = item.request_index as usize;
            if idx < items_by_idx.len() {
                items_by_idx[idx] = Some(item);
            }
        }
    }
    let ordered: Vec<v1::GetManyItem> = items_by_idx.into_iter().flatten().collect();
    Ok(build_dynamic_get_many_response(ordered, filter_errors))
}

async fn group_keys_by_partition(
    ctx: &ServerContext,
    ns: &str,
    ks: &str,
    encoded_keys: Vec<Bytes>,
    eventual: bool,
) -> Result<BTreeMap<String, PartitionKeyGroup>, Status> {
    let mut groups: BTreeMap<String, PartitionKeyGroup> = BTreeMap::new();
    for (orig_idx, key_bytes) in encoded_keys.into_iter().enumerate() {
        let (pid, target) =
            if let Some(part) = ctx.partitions.find_for_key(ns, ks, &key_bytes).await {
                (part.partition_id.clone(), PartitionBatchTarget::Owned(part))
            } else if eventual
                && let Some(passive) = ctx
                    .partitions
                    .find_passive_for_key(ns, ks, &key_bytes)
                    .await
            {
                (
                    passive.partition_id.clone(),
                    PartitionBatchTarget::Passive(passive),
                )
            } else if eventual
                && let Some(wf) = ctx.warm_followers.find_for_key(ns, ks, &key_bytes).await
            {
                (wf.partition_id.clone(), PartitionBatchTarget::Warm(wf))
            } else {
                return Err(moved_for_keyspace(
                    ctx,
                    ns,
                    ks,
                    format!("no active local partition for {ns}/{ks} covers requested key"),
                )
                .await);
            };
        let entry = groups.entry(pid).or_insert_with(|| PartitionKeyGroup {
            target,
            orig_indices: Vec::new(),
            keys: Vec::new(),
        });
        entry.orig_indices.push(orig_idx);
        entry.keys.push(key_bytes);
    }
    Ok(groups)
}

async fn execute_partition_group(
    ctx: &ServerContext,
    group: PartitionKeyGroup,
    filter_cel: Option<&str>,
    eventual: bool,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<(Vec<v1::GetManyItem>, u64), Status> {
    match group.target {
        PartitionBatchTarget::Owned(part) => {
            let domain_req = GetManyRequest {
                keys: group.keys,
                filter_cel: filter_cel.map(str::to_owned),
            };
            let (res, epoch) =
                execute_owned_batch(ctx, &part, &domain_req, eventual, shutdown_rx).await?;
            remap_batch_result(res, epoch, &group.orig_indices)
        }
        PartitionBatchTarget::Passive(passive) => {
            let log = passive
                .env
                .log_device()
                .ok_or_else(|| Status::unavailable("passive replica log unavailable"))?;
            let domain_req = GetManyRequest {
                keys: group.keys,
                filter_cel: filter_cel.map(str::to_owned),
            };
            let now_us = ctx.env.clock().wall().0;
            let res = run_store_op_or_cancel(
                shutdown_rx,
                passive.view.get_many_eventual(log, &domain_req, now_us),
            )
            .await?
            .map_err(|e| map_doc_error(&e))?
            .ok_or_else(|| Status::unavailable("replica has not applied a committed prefix"))?;
            let epoch = passive.replica.promised_epoch().await;
            remap_batch_result(res, epoch, &group.orig_indices)
        }
        PartitionBatchTarget::Warm(wf) => {
            let compiled_cel = filter_cel
                .map(strata_node::cel::CelProgram::compile)
                .transpose()
                .map_err(|e| Status::invalid_argument(format!("invalid filter_cel: {e}")))?;
            let mut items = Vec::with_capacity(group.keys.len());
            let mut filter_errors = 0_u64;
            for (orig_idx, key_bytes) in group.orig_indices.into_iter().zip(group.keys) {
                let (maybe_item, errs) = super::warm_follower_read::warm_get_many_item(
                    ctx,
                    &wf,
                    orig_idx,
                    key_bytes,
                    compiled_cel.as_ref(),
                )
                .await?;
                filter_errors = filter_errors.saturating_add(errs);
                if let Some(item) = maybe_item {
                    items.push(item);
                }
            }
            Ok((items, filter_errors))
        }
    }
}

async fn execute_owned_batch(
    ctx: &ServerContext,
    part: &MountedPartition,
    domain_req: &GetManyRequest,
    eventual: bool,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<(GetManyResult, Epoch), Status> {
    if let Some(stateless) = part.as_stateless() {
        let consistency = if eventual {
            v1::ReadConsistency::Eventual as i32
        } else {
            v1::ReadConsistency::Linearizable as i32
        };
        return super::oblog::queries::oblog_get_many(ctx, stateless, domain_req, consistency)
            .await;
    }
    let Some((env, _, _)) = part.as_full() else {
        return Err(Status::internal("unexpected dynamic partition backend"));
    };
    let mut store = lock_dynamic_store_or_shutdown(ctx, part, shutdown_rx).await?;
    let epoch = store.owner().head().epoch;
    let res = if eventual {
        run_store_op_or_cancel(
            shutdown_rx,
            store.get_many_eventual(env.as_ref(), domain_req),
        )
        .await?
    } else {
        run_store_op_or_cancel(
            shutdown_rx,
            store.get_many_linearizable(env.as_ref(), domain_req),
        )
        .await?
    }
    .map_err(|e| map_doc_error(&e))?;
    Ok((res, epoch))
}

fn remap_batch_result(
    res: GetManyResult,
    epoch: Epoch,
    orig_indices: &[usize],
) -> Result<(Vec<v1::GetManyItem>, u64), Status> {
    let read_pos = Some(version_to_proto(DocumentVersion {
        epoch,
        position: res.read_position,
    }));
    let mut items = Vec::with_capacity(res.entries.len());
    for entry in res.entries {
        let orig_idx = orig_indices
            .get(entry.request_index as usize)
            .copied()
            .unwrap_or(entry.request_index as usize);
        items.push(v1::GetManyItem {
            request_index: u32::try_from(orig_idx).unwrap_or(u32::MAX),
            document: entry.document.map(stored_doc_to_proto).transpose()?,
            read_position: read_pos,
            filter_error: entry.filter_error,
        });
    }
    Ok((items, res.filter_errors))
}

fn build_dynamic_get_many_response(
    items: Vec<v1::GetManyItem>,
    filter_errors: u64,
) -> Response<GetManyStream> {
    let (tx, rx) = mpsc::channel(items.len().clamp(1, 128));
    tokio::spawn(async move {
        for item in items {
            if tx.send(Ok(item)).await.is_err() {
                break;
            }
        }
    });
    let mut resp: Response<GetManyStream> = Response::new(Box::pin(ReceiverStream::new(rx)));
    if filter_errors > 0
        && let Ok(val) = tonic::metadata::MetadataValue::try_from(filter_errors.to_string())
    {
        resp.metadata_mut().insert("strata-filter-errors", val);
    }
    resp
}
