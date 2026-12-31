//! Atomic primary-partition mutation helpers (`Put`, `Patch`, `Delete`, `Batch`) enforcing
//! `Durability::Archived`, `A5` degraded archive admission, write backpressure, `MutationReads`,
//! and synchronous local secondary index maintenance (`I4`, `I6`, `I11`, `A5`).

use strata_node::doc::{BatchRequest, DeleteRequest, DocError, PatchRequest, PutRequest};
use strata_node::index::IndexError;
use strata_proto::v1;
use strata_substrate::{Clock, Env};
use tonic::{Response, Status};

use crate::grpc::ServerContext;
use crate::grpc::convert::{
    batch_result_to_proto, delete_result_to_proto, patch_result_to_proto, put_result_to_proto,
};

fn index_err_to_doc_err(err: IndexError) -> DocError {
    match err {
        IndexError::Doc(e) => e,
        IndexError::Key(e) => DocError::from(e),
        IndexError::IndexNotQueryable { .. }
        | IndexError::InvalidSourceExpr { .. }
        | IndexError::ScopeMismatch { .. } => DocError::InvalidRequest(err.to_string()),
        IndexError::MalformedEntry(_)
        | IndexError::Catalog(_)
        | IndexError::Feed(_)
        | IndexError::Json(_) => DocError::Codec(err.to_string()),
    }
}

async fn maybe_pause_commit_hook(ctx: &ServerContext, idem_key: Option<&str>) {
    let Some(key) = idem_key else {
        return;
    };
    let delay_ms = ctx
        .test_hooks()
        .and_then(|h| h.snapshot().paused_commits.get(key).copied());
    if let Some(ms) = delay_ms
        && ms > 0
    {
        tokio::time::sleep(std::time::Duration::from_millis(ms.min(5_000))).await;
    }
}

pub(super) async fn execute_primary_put(
    ctx: &ServerContext,
    durability: v1::Durability,
    domain_req: PutRequest,
    return_previous: bool,
) -> Result<Response<v1::PutResponse>, Status> {
    if let Some(stateless) = ctx.stateless.read().await.clone() {
        let resp = super::oblog::oblog_put(
            ctx,
            &stateless,
            &ctx.namespace,
            &ctx.keyspace,
            domain_req,
            return_previous,
        )
        .await?;
        return Ok(Response::new(resp));
    }
    maybe_pause_commit_hook(ctx, domain_req.idempotency_key.as_deref()).await;
    let local_schema = ctx
        .index_schemas
        .local_index_schema(&ctx.namespace, &ctx.keyspace);
    let (result, mutation, mut archive) = super::mutation::mutate_with_reads(
        ctx,
        durability,
        domain_req.idempotency_key.is_some(),
        &domain_req,
        |store, env, req, reads, archive| {
            let schema = local_schema.clone();
            Box::pin(async move {
                match schema {
                    Some(schema) => store
                        .put_with_local_indexes_and_reads(env, &schema, req, Some(reads), |owner| {
                            archive.admit_write(owner)
                        })
                        .await
                        .map_err(index_err_to_doc_err),
                    None => {
                        store
                            .put_with_reads(env, req, Some(reads), |owner| {
                                archive.admit_write(owner)
                            })
                            .await
                    }
                }
            })
        },
    )
    .await?;
    let version = Some(result.version);
    archive.classify_commit(mutation.store.owner().head(), version);
    drop(mutation);
    ctx.metrics.partition_writes.record_write(
        &ctx.partition_id,
        1,
        ctx.env.clock().now().0 / 1_000_000,
    );
    let mut resp = put_result_to_proto(result, return_previous)?;
    resp.achieved_durability = archive.confirm(version).await?;
    Ok(Response::new(resp))
}

pub(super) async fn execute_primary_patch(
    ctx: &ServerContext,
    durability: v1::Durability,
    domain_req: PatchRequest,
) -> Result<Response<v1::PatchResponse>, Status> {
    if let Some(stateless) = ctx.stateless.read().await.clone() {
        let resp =
            super::oblog::oblog_patch(ctx, &stateless, &ctx.namespace, &ctx.keyspace, domain_req)
                .await?;
        return Ok(Response::new(resp));
    }
    maybe_pause_commit_hook(ctx, domain_req.idempotency_key.as_deref()).await;
    let local_schema = ctx
        .index_schemas
        .local_index_schema(&ctx.namespace, &ctx.keyspace);
    let (result, mutation, mut archive) = super::mutation::mutate_with_reads(
        ctx,
        durability,
        domain_req.idempotency_key.is_some(),
        &domain_req,
        |store, env, req, reads, archive| {
            let schema = local_schema.clone();
            Box::pin(async move {
                match schema {
                    Some(schema) => store
                        .patch_with_local_indexes_and_reads(
                            env,
                            &schema,
                            req,
                            Some(reads),
                            |owner| archive.admit_write(owner),
                        )
                        .await
                        .map_err(index_err_to_doc_err),
                    None => {
                        store
                            .patch_with_reads(env, req, Some(reads), |owner| {
                                archive.admit_write(owner)
                            })
                            .await
                    }
                }
            })
        },
    )
    .await?;
    let version = Some(result.version);
    archive.classify_commit(mutation.store.owner().head(), version);
    drop(mutation);
    ctx.metrics.partition_writes.record_write(
        &ctx.partition_id,
        1,
        ctx.env.clock().now().0 / 1_000_000,
    );
    let mut resp = patch_result_to_proto(result)?;
    resp.achieved_durability = archive.confirm(version).await?;
    Ok(Response::new(resp))
}

pub(super) async fn execute_primary_delete(
    ctx: &ServerContext,
    durability: v1::Durability,
    domain_req: DeleteRequest,
) -> Result<Response<v1::DeleteResponse>, Status> {
    if let Some(stateless) = ctx.stateless.read().await.clone() {
        let resp =
            super::oblog::oblog_delete(ctx, &stateless, &ctx.namespace, &ctx.keyspace, domain_req)
                .await?;
        return Ok(Response::new(resp));
    }
    maybe_pause_commit_hook(ctx, domain_req.idempotency_key.as_deref()).await;
    let local_schema = ctx
        .index_schemas
        .local_index_schema(&ctx.namespace, &ctx.keyspace);
    let (result, mutation, mut archive) = super::mutation::mutate_with_reads(
        ctx,
        durability,
        domain_req.idempotency_key.is_some(),
        &domain_req,
        |store, env, req, reads, archive| {
            let schema = local_schema.clone();
            Box::pin(async move {
                match schema {
                    Some(schema) => store
                        .delete_with_local_indexes_and_reads(
                            env,
                            &schema,
                            req,
                            Some(reads),
                            |owner| archive.admit_write(owner),
                        )
                        .await
                        .map_err(index_err_to_doc_err),
                    None => {
                        store
                            .delete_with_reads(env, req, Some(reads), |owner| {
                                archive.admit_write(owner)
                            })
                            .await
                    }
                }
            })
        },
    )
    .await?;
    let version = result.commit_version;
    archive.classify_commit(mutation.store.owner().head(), version);
    drop(mutation);
    ctx.metrics.partition_writes.record_write(
        &ctx.partition_id,
        1,
        ctx.env.clock().now().0 / 1_000_000,
    );
    let mut resp = delete_result_to_proto(result)?;
    resp.achieved_durability = archive.confirm(version).await?;
    Ok(Response::new(resp))
}

pub(super) async fn execute_primary_batch(
    ctx: &ServerContext,
    durability: v1::Durability,
    domain_req: BatchRequest,
    return_previous_flags: &[bool],
) -> Result<Response<v1::BatchResponse>, Status> {
    if let Some(stateless) = ctx.stateless.read().await.clone() {
        let resp = super::oblog::oblog_batch(
            ctx,
            &stateless,
            &ctx.namespace,
            &ctx.keyspace,
            domain_req,
            return_previous_flags,
        )
        .await?;
        return Ok(Response::new(resp));
    }
    maybe_pause_commit_hook(ctx, domain_req.idempotency_key.as_deref()).await;
    let local_schema = ctx
        .index_schemas
        .local_index_schema(&ctx.namespace, &ctx.keyspace);
    let (result, mutation, mut archive) = super::mutation::mutate_with_reads(
        ctx,
        durability,
        domain_req.idempotency_key.is_some(),
        &domain_req,
        |store, env, req, reads, archive| {
            let schema = local_schema.clone();
            Box::pin(async move {
                match schema {
                    Some(schema) => store
                        .batch_with_local_indexes_and_reads(
                            env,
                            &schema,
                            req,
                            Some(reads),
                            |owner| archive.admit_write(owner),
                        )
                        .await
                        .map_err(index_err_to_doc_err),
                    None => {
                        store
                            .batch_with_reads(env, req, Some(reads), |owner| {
                                archive.admit_write(owner)
                            })
                            .await
                    }
                }
            })
        },
    )
    .await?;
    let version = Some(result.version);
    let batch_ops = u64::try_from(result.results.len().max(1)).unwrap_or(1);
    archive.classify_commit(mutation.store.owner().head(), version);
    drop(mutation);
    ctx.metrics.partition_writes.record_write(
        &ctx.partition_id,
        batch_ops,
        ctx.env.clock().now().0 / 1_000_000,
    );
    let mut resp = batch_result_to_proto(result, return_previous_flags)?;
    resp.achieved_durability = archive.confirm(version).await?;
    Ok(Response::new(resp))
}

pub(super) fn ks_ref_parts<'a>(
    ks_ref: Option<&'a v1::KeyspaceRef>,
    ctx: &'a ServerContext,
) -> (&'a str, &'a str) {
    let ns = ks_ref
        .map(|k| k.namespace.as_str())
        .filter(|s| !s.is_empty())
        .unwrap_or(strata_proto::validate::DEFAULT_NAMESPACE);
    let ks = ks_ref
        .map(|k| k.keyspace.as_str())
        .filter(|s| !s.is_empty())
        .unwrap_or(ctx.keyspace.as_str());
    (ns, ks)
}
