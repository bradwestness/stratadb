//! `StrataData::GetMany` server-streaming handler for multi-key point fetches.

use std::pin::Pin;

use strata_node::coord::PartitionState;
use strata_node::doc::{DocumentVersion, GetManyRequest, GetManyResult};
use strata_proto::v1;
use strata_proto::validate::validate_get_many_request;
use strata_substrate::{Env, Epoch};
use tokio::sync::mpsc;
use tokio_stream::Stream;
use tokio_stream::wrappers::ReceiverStream;
use tonic::metadata::MetadataValue;
use tonic::{Response, Status};

use crate::grpc::convert::{
    ensure_hosted_keyspace, stored_doc_to_proto, tuple_key_to_encoded_bytes, version_to_proto,
};
use crate::grpc::{ServerContext, map_doc_error, map_proto_error};

use super::routing_guard::{build_moved_status, check_owner_keys_in_range, ensure_active_keyspace};
use super::{lock_owner_store_or_shutdown, run_store_op_or_cancel};

pub(super) type GetManyStream =
    Pin<Box<dyn Stream<Item = Result<v1::GetManyItem, Status>> + Send + 'static>>;

pub(super) async fn handle_get_many(
    ctx: &ServerContext,
    req: v1::GetManyRequest,
) -> Result<Response<GetManyStream>, Status> {
    if ctx.is_read_replica() {
        return super::replica_ops::handle_replica_get_many(ctx, req).await;
    }
    validate_get_many_request(&req).map_err(|e| map_proto_error(&e))?;
    let (ns, ks) = {
        let (ns, ks) = strata_proto::validate::validate_keyspace_ref(req.keyspace.as_ref())
            .map_err(|e| map_proto_error(&e))?;
        (ns.to_owned(), ks.to_owned())
    };
    if ctx.partitions.has_keyspace(&ns, &ks).await
        || ctx.partitions.has_passive_keyspace(&ns, &ks).await
        || ctx.warm_followers.has_keyspace(&ns, &ks).await
    {
        return super::dynamic_get_many::dynamic_get_many(ctx, &ns, &ks, req).await;
    }
    ensure_hosted_keyspace(req.keyspace.as_ref(), &ctx.namespace, &ctx.keyspace)?;
    ensure_active_keyspace(ctx).await?;

    let encoded_keys = encode_request_keys(&req.keys)?;
    if req.consistency != v1::ReadConsistency::Eventual as i32 {
        let key_refs: Vec<&[u8]> = encoded_keys.iter().map(AsRef::as_ref).collect();
        check_owner_keys_in_range(ctx, &key_refs).await?;
    }

    let domain_req = GetManyRequest {
        keys: encoded_keys,
        filter_cel: req.filter_cel,
    };
    let (result, epoch) = if let Some(stateless) = ctx.stateless.read().await.clone() {
        super::oblog::queries::oblog_get_many(ctx, &stateless, &domain_req, req.consistency).await?
    } else {
        execute_get_many_locked(ctx, &domain_req, req.consistency).await?
    };
    build_get_many_response(result, epoch)
}

fn encode_request_keys(keys: &[v1::TupleKey]) -> Result<Vec<bytes::Bytes>, Status> {
    let mut out = Vec::with_capacity(keys.len());
    for key in keys {
        out.push(tuple_key_to_encoded_bytes(Some(key))?);
    }
    Ok(out)
}

async fn execute_get_many_locked(
    ctx: &ServerContext,
    domain_req: &GetManyRequest,
    consistency: i32,
) -> Result<(GetManyResult, Epoch), Status> {
    let mut shutdown_rx = ctx.subscribe_shutdown();
    let serves_owner = ctx
        .owner_route()
        .and_then(|route| route.serving_epoch())
        .is_some();
    if consistency == v1::ReadConsistency::Eventual as i32
        && !serves_owner
        && let (Some(view), Some(log)) = (&ctx.replica_documents, ctx.env.log_device())
    {
        let now_us = strata_substrate::Clock::wall(ctx.env.clock()).0;
        let res = run_store_op_or_cancel(
            &mut shutdown_rx,
            view.get_many_eventual(log, domain_req, now_us),
        )
        .await?
        .map_err(|e| map_doc_error(&e))?
        .ok_or_else(|| Status::unavailable("replica has not applied a committed prefix"))?;
        let epoch = match &ctx.replica {
            Some(r) => r.promised_epoch().await,
            None => Epoch(0),
        };
        return Ok((res, epoch));
    }
    let mut guard = lock_owner_store_or_shutdown(ctx).await?;
    if guard.owner().head().state == PartitionState::Split {
        let head = guard.owner().head().clone();
        drop(guard);
        return Err(build_moved_status(ctx, &head).await);
    }
    let epoch = guard.owner().head().epoch;
    let op = if consistency == v1::ReadConsistency::Eventual as i32 {
        run_store_op_or_cancel(
            &mut shutdown_rx,
            guard.get_many_eventual(ctx.env.as_ref(), domain_req),
        )
        .await?
    } else {
        run_store_op_or_cancel(
            &mut shutdown_rx,
            guard.get_many_linearizable(ctx.env.as_ref(), domain_req),
        )
        .await?
    };
    let result = op.map_err(|e| map_doc_error(&e))?;
    Ok((result, epoch))
}

pub(super) fn build_get_many_response(
    result: GetManyResult,
    epoch: Epoch,
) -> Result<Response<GetManyStream>, Status> {
    let read_pos = Some(version_to_proto(DocumentVersion {
        epoch,
        position: result.read_position,
    }));
    let mut items = Vec::with_capacity(result.entries.len());
    for entry in result.entries {
        let document = entry.document.map(stored_doc_to_proto).transpose()?;
        items.push(v1::GetManyItem {
            request_index: entry.request_index,
            document,
            read_position: read_pos,
            filter_error: entry.filter_error,
        });
    }
    let (tx, rx) = mpsc::channel(items.len().clamp(1, 128));
    tokio::spawn(async move {
        for item in items {
            if tx.send(Ok(item)).await.is_err() {
                return;
            }
        }
    });
    let mut resp: Response<GetManyStream> = Response::new(Box::pin(ReceiverStream::new(rx)));
    if result.filter_errors > 0
        && let Ok(val) = MetadataValue::try_from(result.filter_errors.to_string())
    {
        resp.metadata_mut().insert("strata-filter-errors", val);
    }
    Ok(resp)
}
