//! Resolves immutable before-images without holding the owner mutex.

use std::pin::Pin;

use strata_node::doc::{DocError, MutationReads, PartitionDocumentStore};
use strata_proto::v1::Durability;
use tonic::Status;

use crate::env::ServerEnv;

use super::{
    MutationArchive, OwnerStore, ServerContext, lock_mutation_store, lock_owner_store_or_shutdown,
    run_mutation_op, run_store_op_or_cancel,
};

type MutationAttempt<'a, T> = Pin<Box<dyn Future<Output = Result<T, DocError>> + Send + 'a>>;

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
