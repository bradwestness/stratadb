//! Local secondary index backfill (`Building`) and purge (`Dropping`) execution across
//! both `Full` and stateless (`object` / `memory-object`) partitions (`I11`).

use anyhow::Result;
use strata_node::catalog::{IndexDef, KeyspaceSchema};
use strata_node::index::{backfill_local_index_page, purge_local_index_page};
use tokio::sync::watch;

use crate::grpc::ServerContext;
use crate::grpc::data_service::oblog::local_index::{
    backfill_stateless_local_index, purge_stateless_local_index,
};

use super::SourcePartitionHandle;

const LOCAL_MAINTENANCE_PAGE_SIZE: usize = 64;

pub(super) async fn backfill_one_local_source(
    ctx: &ServerContext,
    schema: &KeyspaceSchema,
    idx: &IndexDef,
    src: &SourcePartitionHandle,
    shutdown_rx: &watch::Receiver<bool>,
) -> Result<bool> {
    if *shutdown_rx.borrow() {
        return Ok(false);
    }
    if let Some(runtime) = src.stateless_runtime() {
        backfill_stateless_local_index(ctx, runtime, schema, idx).await?;
        return Ok(true);
    }
    let Some(cut) = capture_local_backfill_cut(ctx, src).await? else {
        return Ok(true);
    };
    let mut resume_after = None;
    loop {
        if *shutdown_rx.borrow() {
            return Ok(false);
        }
        let (_, next_resume, done) =
            run_local_backfill_page(ctx, src, &cut, schema, idx, resume_after).await?;
        if done {
            return Ok(true);
        }
        resume_after = next_resume;
    }
}

async fn capture_local_backfill_cut(
    ctx: &ServerContext,
    src: &SourcePartitionHandle,
) -> Result<Option<strata_node::doc::FrozenSnapshotCut>> {
    match src {
        SourcePartitionHandle::Primary { store, .. } => {
            let mut guard = store.lock().await;
            Ok(Some(guard.capture_snapshot_cut(ctx.env.as_ref()).await?))
        }
        SourcePartitionHandle::Dynamic(part) => {
            let Some((env, _, store)) = part.as_full() else {
                return Ok(None);
            };
            let mut guard = store.lock().await;
            Ok(Some(guard.capture_snapshot_cut(env.as_ref()).await?))
        }
        SourcePartitionHandle::StatelessPrimary { .. } => Ok(None),
    }
}

async fn run_local_backfill_page(
    ctx: &ServerContext,
    src: &SourcePartitionHandle,
    cut: &strata_node::doc::FrozenSnapshotCut,
    schema: &KeyspaceSchema,
    idx: &IndexDef,
    resume_after: Option<bytes::Bytes>,
) -> Result<(u64, Option<bytes::Bytes>, bool)> {
    match src {
        SourcePartitionHandle::Primary { store, .. } => {
            let mut guard = store.lock().await;
            Ok(backfill_local_index_page(
                &mut guard,
                ctx.env.as_ref(),
                cut,
                schema,
                idx,
                resume_after,
                LOCAL_MAINTENANCE_PAGE_SIZE,
            )
            .await?)
        }
        SourcePartitionHandle::Dynamic(part) => {
            let Some((env, _, store)) = part.as_full() else {
                return Ok((0, None, true));
            };
            let mut guard = store.lock().await;
            Ok(backfill_local_index_page(
                &mut guard,
                env.as_ref(),
                cut,
                schema,
                idx,
                resume_after,
                LOCAL_MAINTENANCE_PAGE_SIZE,
            )
            .await?)
        }
        SourcePartitionHandle::StatelessPrimary { .. } => Ok((0, None, true)),
    }
}

pub(super) async fn purge_one_local_source(
    ctx: &ServerContext,
    schema: &KeyspaceSchema,
    index_name: &str,
    src: &SourcePartitionHandle,
    shutdown_rx: &watch::Receiver<bool>,
) -> Result<bool> {
    if let Some(runtime) = src.stateless_runtime() {
        purge_stateless_local_index(ctx, runtime, index_name).await?;
        return Ok(true);
    }
    loop {
        if *shutdown_rx.borrow() {
            return Ok(false);
        }
        let (_, done) = match src {
            SourcePartitionHandle::Primary { store, .. } => {
                let mut guard = store.lock().await;
                purge_local_index_page(
                    &mut guard,
                    ctx.env.as_ref(),
                    schema,
                    index_name,
                    LOCAL_MAINTENANCE_PAGE_SIZE,
                )
                .await?
            }
            SourcePartitionHandle::Dynamic(part) => {
                let Some((env, _, store)) = part.as_full() else {
                    return Ok(true);
                };
                let mut guard = store.lock().await;
                purge_local_index_page(
                    &mut guard,
                    env.as_ref(),
                    schema,
                    index_name,
                    LOCAL_MAINTENANCE_PAGE_SIZE,
                )
                .await?
            }
            SourcePartitionHandle::StatelessPrimary { .. } => return Ok(true),
        };
        if done {
            return Ok(true);
        }
    }
}
