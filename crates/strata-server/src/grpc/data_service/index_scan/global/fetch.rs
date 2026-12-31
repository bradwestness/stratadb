//! Candidate document verification fetches and stale dead-marker cleanup for global secondary
//! index scans across both `Full` and stateless (`object` / `memory-object`) partitions (`X1`).

use std::collections::BTreeMap;
use std::sync::Arc;

use bytes::Bytes;
use strata_node::catalog::KeyspaceSchema;
use strata_node::coord::PartitionState;
use strata_node::doc::{GetManyRequest, MAX_GET_MANY_KEYS, StoredDocument};
use strata_node::index::{IndexEntryDoc, LiveCandidate, mark_index_entry_dead_if_unchanged};
use strata_proto::v1;
use tokio::sync::watch;
use tonic::Status;

use crate::grpc::data_service::dynamic::{lock_dynamic_store_or_shutdown, moved_for_keyspace};
use crate::grpc::data_service::routing_guard::{build_moved_status, head_rejects_keys};
use crate::grpc::data_service::{lock_owner_store_or_shutdown, run_store_op_or_cancel};
use crate::grpc::partitions::MountedPartition;
use crate::grpc::{ServerContext, map_doc_error};

use super::super::map_index_error;
use super::SourcePartitions;

pub(super) async fn fetch_source_docs_for_candidates(
    ctx: &ServerContext,
    schema: &KeyspaceSchema,
    sources: &SourcePartitions,
    candidates: &[LiveCandidate],
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<Vec<Option<StoredDocument>>, Status> {
    match sources {
        SourcePartitions::Primary => fetch_from_primary(ctx, candidates, shutdown_rx).await,
        SourcePartitions::Dynamic(parts) => {
            fetch_from_dynamic_parts(ctx, schema, parts, candidates, shutdown_rx).await
        }
    }
}

async fn fetch_from_primary(
    ctx: &ServerContext,
    candidates: &[LiveCandidate],
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<Vec<Option<StoredDocument>>, Status> {
    if let Some(stateless) = ctx.stateless.read().await.clone() {
        let mut docs = Vec::with_capacity(candidates.len());
        for chunk in candidates.chunks(MAX_GET_MANY_KEYS) {
            let keys = chunk.iter().map(|c| c.source_key.clone()).collect();
            let (fetched, _) = crate::grpc::data_service::oblog::queries::oblog_get_many(
                ctx,
                &stateless,
                &GetManyRequest {
                    keys,
                    filter_cel: None,
                },
                v1::ReadConsistency::Linearizable as i32,
            )
            .await?;
            docs.extend(fetched.entries.into_iter().map(|entry| entry.document));
        }
        return Ok(docs);
    }
    let mut store = lock_owner_store_or_shutdown(ctx).await?;
    let owner = store.owner();
    let head = owner.head();
    let key_refs: Vec<&[u8]> = candidates.iter().map(|c| c.source_key.as_ref()).collect();
    if head.state == PartitionState::Split
        || owner.is_stepped_down()
        || head_rejects_keys(head, &key_refs)
    {
        let head = head.clone();
        drop(store);
        return Err(build_moved_status(ctx, &head).await);
    }
    let mut docs = Vec::with_capacity(candidates.len());
    for chunk in candidates.chunks(MAX_GET_MANY_KEYS) {
        let keys = chunk.iter().map(|c| c.source_key.clone()).collect();
        let fetched = run_store_op_or_cancel(
            shutdown_rx,
            store.get_many_linearizable(
                ctx.env.as_ref(),
                &GetManyRequest {
                    keys,
                    filter_cel: None,
                },
            ),
        )
        .await?
        .map_err(|e| map_doc_error(&e))?;
        docs.extend(fetched.entries.into_iter().map(|entry| entry.document));
    }
    Ok(docs)
}

async fn fetch_from_dynamic_parts(
    ctx: &ServerContext,
    schema: &KeyspaceSchema,
    parts: &[Arc<MountedPartition>],
    candidates: &[LiveCandidate],
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<Vec<Option<StoredDocument>>, Status> {
    let mut by_part: BTreeMap<usize, Vec<usize>> = BTreeMap::new();
    for (cand_idx, cand) in candidates.iter().enumerate() {
        let Some(part_idx) = parts.iter().position(|p| p.covers_key(&cand.source_key)) else {
            return Err(moved_for_keyspace(
                ctx,
                &schema.namespace,
                &schema.keyspace,
                format!(
                    "no active local source partition for {}/{} covers global index candidate",
                    schema.namespace, schema.keyspace
                ),
            )
            .await);
        };
        by_part.entry(part_idx).or_default().push(cand_idx);
    }

    let mut out = vec![None; candidates.len()];
    for (part_idx, cand_indices) in by_part {
        fetch_dynamic_part_chunk(
            ctx,
            &parts[part_idx],
            &cand_indices,
            candidates,
            &mut out,
            shutdown_rx,
        )
        .await?;
    }
    Ok(out)
}

async fn fetch_dynamic_part_chunk(
    ctx: &ServerContext,
    part: &MountedPartition,
    cand_indices: &[usize],
    candidates: &[LiveCandidate],
    out: &mut [Option<StoredDocument>],
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<(), Status> {
    if let Some(stateless) = part.as_stateless() {
        for chunk in cand_indices.chunks(MAX_GET_MANY_KEYS) {
            let keys = chunk
                .iter()
                .map(|&idx| candidates[idx].source_key.clone())
                .collect();
            let (fetched, _) = crate::grpc::data_service::oblog::queries::oblog_get_many(
                ctx,
                stateless,
                &GetManyRequest {
                    keys,
                    filter_cel: None,
                },
                v1::ReadConsistency::Linearizable as i32,
            )
            .await?;
            for (&cand_idx, item) in chunk.iter().zip(fetched.entries) {
                out[cand_idx] = item.document;
            }
        }
        return Ok(());
    }
    let Some((env, _, _)) = part.as_full() else {
        return Err(Status::internal("unexpected dynamic partition backend"));
    };
    let mut store = lock_dynamic_store_or_shutdown(ctx, part, shutdown_rx).await?;
    for chunk in cand_indices.chunks(MAX_GET_MANY_KEYS) {
        let keys = chunk
            .iter()
            .map(|&idx| candidates[idx].source_key.clone())
            .collect();
        let fetched = run_store_op_or_cancel(
            shutdown_rx,
            store.get_many_linearizable(
                env.as_ref(),
                &GetManyRequest {
                    keys,
                    filter_cel: None,
                },
            ),
        )
        .await?
        .map_err(|e| map_doc_error(&e))?;
        for (&cand_idx, item) in chunk.iter().zip(fetched.entries) {
            out[cand_idx] = item.document;
        }
    }
    Ok(())
}

pub(super) async fn mark_stale_entries_dead(
    ctx: &ServerContext,
    idx_part: &MountedPartition,
    stale_entries: Vec<(Bytes, IndexEntryDoc)>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<(), Status> {
    if *shutdown_rx.borrow() || idx_part.is_stateless() {
        return Ok(());
    }
    let Some((env, _, _)) = idx_part.as_full() else {
        return Ok(());
    };
    let mut force_cancel = ctx.subscribe_force_cancel();
    for (index_key, entry) in stale_entries {
        if *shutdown_rx.borrow() {
            break;
        }
        let mut idx_store = lock_dynamic_store_or_shutdown(ctx, idx_part, shutdown_rx).await?;
        let _ = run_store_op_or_cancel(
            &mut force_cancel,
            mark_index_entry_dead_if_unchanged(&mut idx_store, env.as_ref(), index_key, entry),
        )
        .await?
        .map_err(|e| map_index_error(&e))?;
    }
    Ok(())
}
