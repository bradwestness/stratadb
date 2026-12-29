//! Replays and publishes the document store while retaining owner state on failed installation.

use std::num::NonZeroU64;

use anyhow::{Context, Result};
use strata_node::TierProfile;
use strata_node::catalog::load_keyspace_schema;
use strata_node::coord::CoordError;
use strata_node::doc::{DocError, DocStoreConfig, PartitionDocumentStore};
use strata_node::repl::{PartitionOwner, ReplError};
use strata_node::sst::{SstStoreError, manifest::ManifestError};
use strata_substrate::{Env, StoreError};

use crate::archive_runtime::{BootstrapArchive, PreparedOwnerArchive};
use crate::grpc::ServerContext;

use super::{InstallFence, owner_head, with_cutover_retention};

type InstallResult = Result<(), (anyhow::Error, Option<Box<PartitionOwner>>)>;

pub(crate) async fn try_install_activated_store(
    ctx: &ServerContext,
    mut owner: PartitionOwner,
    group_depth: Option<usize>,
    archive: Option<&BootstrapArchive>,
) -> InstallResult {
    if ctx.shared_only_a5 && owner.head().degraded && !owner.head().uses_shared_a5() {
        let queue = match archive
            .context("shared A5 cutover requires the running journal uploader")
            .and_then(|archive| archive.queue(owner.head()))
        {
            Ok(queue) => queue,
            Err(err) => return Err((err, None)),
        };
        owner = match with_cutover_retention(ctx, owner)
            .with_shared_a5_archive(queue)
            .await
        {
            Ok(owner) => owner,
            Err(err) => return Err((err.into(), None)),
        };
        if let Err(err) = Box::pin(owner.recover_and_activate(ctx.env.as_ref()))
            .await
            .context("publish shared A5 cutover before installing recovered owner")
        {
            return Err((with_install_fence(err, || owner_head(&owner)), None));
        }
    }
    let (default_ttl_s, max_group_bytes) = load_keyspace_limits(ctx).await;
    let doc_cfg = DocStoreConfig {
        group_depth,
        default_ttl_s,
        max_group_bytes,
        ..DocStoreConfig::default()
    };
    let attempted = owner_head(&owner);
    Box::pin(recover_and_publish_store(ctx, owner, doc_cfg, archive))
        .await
        .map_err(|(err, owner)| (with_install_fence(err, || attempted), owner))
}

pub(super) fn with_install_fence(
    err: anyhow::Error,
    attempted: impl FnOnce() -> super::HeadRecord,
) -> anyhow::Error {
    if matches!(
        err.downcast_ref::<DocError>(),
        Some(DocError::Repl(ReplError::Fenced { .. }))
    ) || matches!(
        err.downcast_ref::<ReplError>(),
        Some(ReplError::Fenced { .. })
    ) {
        err.context(InstallFence(attempted()))
    } else {
        err
    }
}

async fn recover_and_publish_store(
    ctx: &ServerContext,
    owner: PartitionOwner,
    doc_cfg: DocStoreConfig,
    archive: Option<&BootstrapArchive>,
) -> InstallResult {
    let store = match owner.head().tier_profile {
        TierProfile::Full => PartitionDocumentStore::try_open_recovered_with_overlay(
            owner,
            ctx.env.as_ref(),
            doc_cfg,
        )
        .await
        .map_err(|(err, owner)| (err, Some(owner))),
        _ => PartitionDocumentStore::open_recovered(owner, doc_cfg)
            .await
            .map_err(|err| (err, None)),
    }
    .map_err(|(err, owner)| {
        (
            anyhow::Error::new(err).context("replay activated owner partition document store"),
            owner,
        )
    })?;
    prepare_and_install_store(ctx, store, archive).await
}

pub(super) async fn prepare_and_install_store(
    ctx: &ServerContext,
    store: PartitionDocumentStore,
    archive: Option<&BootstrapArchive>,
) -> InstallResult {
    let prepared = match Box::pin(PreparedOwnerArchive::prepare(ctx, &store, archive)).await {
        Ok(prepared) => prepared,
        Err(err) => return Err((err, Some(Box::new(store.into_owner())))),
    };
    ctx.install_recovered_store(store, prepared)
        .await
        .map_err(|(err, owner)| (err, Some(owner)))
}

async fn load_keyspace_limits(ctx: &ServerContext) -> (Option<u32>, Option<u64>) {
    let gen_id = NonZeroU64::MIN;
    match load_keyspace_schema(
        ctx.env.primary_store(),
        gen_id,
        &ctx.namespace,
        &ctx.keyspace,
    )
    .await
    {
        Ok((schema, _)) => {
            crate::grpc::data_service::routing_guard::update_cached_drop_state_from_schema(
                ctx, &schema,
            );
            (schema.default_ttl_s, schema.max_group_bytes)
        }
        Err(_) => (None, None),
    }
}

pub(crate) fn owner_recovery_unavailable(err: &anyhow::Error) -> bool {
    matches!(
        err.downcast_ref::<DocError>(),
        Some(
            DocError::BaseStore(
                SstStoreError::Store(StoreError::Unavailable(_))
                    | SstStoreError::Metadata(ManifestError::Store(StoreError::Unavailable(_)))
            ) | DocError::Repl(ReplError::Coord(CoordError::Store(
                StoreError::Unavailable(_)
            )))
        )
    )
}
