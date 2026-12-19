//! Installs a published base while confirming the same local owner is active.

use std::sync::Arc;

use strata_node::doc::{FoldAdoption, FoldError, PartitionDocumentStore, PublishedFold};
use tokio::sync::{Mutex, MutexGuard};

use crate::env::ConfiguredObjectStore;
use crate::grpc::ServerContext;

pub(super) type OwnerStore = Arc<Mutex<PartitionDocumentStore>>;
pub(super) type PublishedBase = PublishedFold<ConfiguredObjectStore>;

pub(super) async fn is_active(ctx: &ServerContext, owner: &OwnerStore) -> bool {
    ctx.owner_store()
        .await
        .is_some_and(|active| Arc::ptr_eq(&active, owner))
}

pub(super) async fn resume(
    ctx: &ServerContext,
    owner: &OwnerStore,
    mut documents: MutexGuard<'_, PartitionDocumentStore>,
    published: &PublishedBase,
) -> Result<FoldAdoption, FoldError> {
    let result = try_install(ctx, owner, &mut documents, published)?;
    if result != FoldAdoption::NeedsResync {
        return Ok(result);
    }
    drop(documents);
    published.resync_replica(ctx.env.as_ref()).await?;
    try_install(ctx, owner, &mut *owner.lock().await, published)
}

fn try_install(
    ctx: &ServerContext,
    owner: &OwnerStore,
    documents: &mut PartitionDocumentStore,
    published: &PublishedBase,
) -> Result<FoldAdoption, FoldError> {
    let Ok(active) = ctx.store.try_read() else {
        return Ok(FoldAdoption::Retry);
    };
    if !active
        .as_ref()
        .is_some_and(|active| Arc::ptr_eq(active, owner))
    {
        return Ok(FoldAdoption::Rejected);
    }
    published.try_adopt(ctx.env.as_ref(), documents)
}
