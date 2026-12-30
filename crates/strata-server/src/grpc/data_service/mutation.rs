//! Resolves immutable before-images without holding the owner mutex.

use std::pin::Pin;
use std::sync::Arc;

use strata_node::doc::{DocError, MutationReads, PartitionDocumentStore};
use strata_proto::v1::Durability;
use tokio::sync::{Mutex, OwnedMutexGuard, watch};
use tonic::Status;

use crate::archive_runtime::durability::DEGRADED_WAIT_LIMIT;
use crate::env::ServerEnv;
use crate::grpc::mutation_durability::{MutationArchive, OwnerStore};
use crate::grpc::status::degraded_archive_unavailable;
use crate::grpc::{ServerContext, wait_for_shutdown};

use super::routing_guard::build_not_owner_status;

type MutationAttempt<'a, T> = Pin<Box<dyn Future<Output = Result<T, DocError>> + Send + 'a>>;

async fn require_owner_store(
    ctx: &ServerContext,
) -> Result<Arc<Mutex<PartitionDocumentStore>>, Status> {
    if let Some(store) = ctx.owner_store().await {
        return Ok(store);
    }
    Err(build_not_owner_status(ctx).await)
}

pub(super) async fn lock_owner_store_or_shutdown(
    ctx: &ServerContext,
) -> Result<OwnedMutexGuard<PartitionDocumentStore>, Status> {
    let mut shutdown_rx = ctx.subscribe_shutdown();
    if *shutdown_rx.borrow() {
        return Err(Status::unavailable("server shutting down"));
    }
    let store_handle = require_owner_store(ctx).await?;
    let lock_fut = store_handle.lock_owned();
    tokio::pin!(lock_fut);
    let mut guard = tokio::select! {
        biased;
        () = wait_for_shutdown(&mut shutdown_rx) => {
            return Err(Status::unavailable("server shutting down"));
        }
        guard = &mut lock_fut => guard,
    };
    if ctx.is_shutting_down() {
        return Err(Status::unavailable("server shutting down"));
    }
    ctx.flush_pending_external_wall(&mut guard);
    Ok(guard)
}

pub(super) async fn run_store_op_or_cancel<T>(
    cancel_rx: &mut watch::Receiver<bool>,
    op: impl Future<Output = T>,
) -> Result<T, Status> {
    if *cancel_rx.borrow() {
        return Err(Status::unavailable("server shutting down"));
    }
    tokio::select! {
        biased;
        () = wait_for_shutdown(cancel_rx) => Err(Status::unavailable("server shutting down")),
        res = op => Ok(res),
    }
}

pub(in crate::grpc) async fn lock_mutation_store(
    ctx: &ServerContext,
    durability: Durability,
    may_replay: bool,
) -> Result<(OwnerStore<'_>, MutationArchive<'_>), Status> {
    let mut archive = MutationArchive::new(ctx, durability).await?;
    let owner = admit_mutation_store(ctx, &mut archive, may_replay).await?;
    Ok((owner, archive))
}

pub(in crate::grpc) async fn run_mutation_op<T>(
    ctx: &ServerContext,
    bound_recovery: bool,
    op: impl Future<Output = T>,
) -> Result<T, Status> {
    let mut force_cancel = ctx.subscribe_force_cancel();
    tokio::pin!(op);
    let operation = async {
        if bound_recovery {
            tokio::time::timeout(DEGRADED_WAIT_LIMIT, &mut op)
                .await
                .map_err(|_| degraded_archive_unavailable())
        } else {
            Ok(op.await)
        }
    };
    run_store_op_or_cancel(&mut force_cancel, operation).await?
}

pub(super) async fn admit_mutation_store<'ctx>(
    ctx: &'ctx ServerContext,
    archive: &mut MutationArchive<'ctx>,
    may_replay: bool,
) -> Result<OwnerStore<'ctx>, Status> {
    let mut owner = OwnerStore::new(ctx, lock_owner_store_or_shutdown(ctx).await?);
    if let Some((delay_ms, signal)) = ctx.check_write_backpressure(&owner.store).retry_after() {
        return Err(crate::grpc::status::backpressure_status(delay_ms, signal));
    }
    archive.admit_owner(owner.store.owner())?;
    archive
        .reject_fresh_if_closed(&mut owner.store, may_replay)
        .await?;
    Ok(owner)
}

pub(super) async fn mutate_with_reads<'ctx, R, T>(
    ctx: &'ctx ServerContext,
    durability: Durability,
    may_replay: bool,
    request: &R,
    attempt: impl for<'op> Fn(
        &'op mut PartitionDocumentStore,
        &'op ServerEnv,
        &'op R,
        &'op MutationReads,
        &'op mut MutationArchive<'ctx>,
    ) -> MutationAttempt<'op, T>,
) -> Result<(T, OwnerStore<'ctx>, MutationArchive<'ctx>), Status> {
    let (mut owner, mut archive) = lock_mutation_store(ctx, durability, may_replay).await?;
    let mut reads = MutationReads::default();
    loop {
        reads.retain_current(&owner.store);
        let result = run_mutation_op(
            ctx,
            archive.bounds_recovery(owner.store.owner()),
            attempt(&mut owner.store, &ctx.env, request, &reads, &mut archive),
        )
        .await?;
        let read = match result {
            Ok(result) => return Ok((result, owner, archive)),
            Err(DocError::MutationReadRequired(read)) => read,
            Err(error) => return Err(archive.map_write_error(&error)),
        };
        drop(owner);
        let mut shutdown = ctx.subscribe_shutdown();
        run_store_op_or_cancel(&mut shutdown, reads.resolve(read))
            .await?
            .map_err(|err| archive.map_write_error(&err))?;
        owner = admit_mutation_store(ctx, &mut archive, may_replay).await?;
    }
}
