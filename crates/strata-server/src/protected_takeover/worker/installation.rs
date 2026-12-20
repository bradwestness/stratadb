//! Installs a recovered owner and preserves verified reclaimed upload state during retries.

use std::fmt;

use anyhow::{Context, Result};
use strata_node::coord::{A5ArchiveMode, CoordError, load_head};
use strata_node::doc::DocError;
use strata_node::repl::{ArchiveCommitProof, PartitionOwner, ReplError};
use strata_substrate::{Env, LogPoint, StoreError};
use tokio::sync::watch;

use crate::archive_runtime::{BootstrapArchive, ProofCancelled};
use crate::grpc::{ServerContext, wait_for_shutdown};
use crate::runtime::{owner_recovery_unavailable, try_install_activated_store};

use super::RECOVERY_INTERVAL;

#[derive(Debug)]
pub(super) struct DocumentRecoveryFailed;

impl fmt::Display for DocumentRecoveryFailed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("recover owner documents")
    }
}

pub(super) async fn install_recovered_owner(
    ctx: &ServerContext,
    owner: PartitionOwner,
    group_depth: Option<usize>,
    archive: Option<&BootstrapArchive>,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<bool> {
    tokio::select! {
        biased;
        () = wait_for_shutdown(shutdown) => Ok(true),
        installed = Box::pin(install_with_retry(ctx, owner, group_depth, archive)) => installed,
    }
}

async fn install_with_retry(
    ctx: &ServerContext,
    mut owner: PartitionOwner,
    group_depth: Option<usize>,
    archive: Option<&BootstrapArchive>,
) -> Result<bool> {
    loop {
        let (err, retained) =
            match try_install_activated_store(ctx, owner, group_depth, archive).await {
                Ok(()) => {
                    ctx.set_ready(true);
                    return Ok(true);
                }
                Err((err, _)) if err.is::<ProofCancelled>() => return Ok(true),
                Err((err, retained)) => (err, retained),
            };
        let unavailable = owner_recovery_unavailable(&err);
        if !unavailable && fatal_document_recovery(&err) {
            return Err(err.context(DocumentRecoveryFailed));
        }
        #[cfg(all(test, unix))]
        if unavailable {
            ctx.protected_install_unavailable.notify_one();
        }
        tracing::warn!(%err, partition = %ctx.partition_id, "reloading head after owner installation deferred");
        let Some(retained) = retained.filter(|_| unavailable && archive.is_none()) else {
            return Ok(false);
        };
        if !is_reclaimed_legacy(&retained).await || !wait_for_retry(ctx, &retained).await? {
            return Ok(false);
        }
        // This controller carries the verified upload floor for the removed prefix.
        owner = *retained;
    }
}

fn fatal_document_recovery(err: &anyhow::Error) -> bool {
    err.downcast_ref::<DocError>()
        .is_some_and(|err| !matches!(err, DocError::Repl(ReplError::Fenced { .. })))
}

async fn is_reclaimed_legacy(owner: &PartitionOwner) -> bool {
    let head = owner.head();
    head.degraded
        && head.a5_archive_mode() == A5ArchiveMode::Legacy
        && head.shared_a5_since_epoch.is_none()
        && owner.local_replica().replay_base().await.position.0 != 0
}

async fn wait_for_retry(ctx: &ServerContext, owner: &PartitionOwner) -> Result<bool> {
    loop {
        tokio::time::sleep(RECOVERY_INTERVAL).await;
        let (head, token) = match load_head(ctx.env.primary_store(), &ctx.partition_id).await {
            Err(CoordError::Store(StoreError::Unavailable(_))) => continue,
            result => result.context(DocumentRecoveryFailed)?,
        };
        if &head != owner.head() || &token != owner.head_token() {
            return Ok(false);
        }
        match check_reclaimed_commit(ctx, owner).await {
            Ok(ArchiveCommitProof::Verified(())) => return Ok(true),
            Ok(ArchiveCommitProof::Rejected) | Err(ReplError::Fenced { .. }) => return Ok(false),
            Ok(ArchiveCommitProof::Unavailable | ArchiveCommitProof::NeedsResync) => {}
            Err(err) => return Err(err).context(DocumentRecoveryFailed),
        }
    }
}

async fn check_reclaimed_commit(
    ctx: &ServerContext,
    owner: &PartitionOwner,
) -> Result<ArchiveCommitProof<()>, ReplError> {
    let epoch = owner.head().epoch;
    let point = LogPoint {
        epoch,
        position: owner.commit_index(),
    };
    let log = ctx.env.log_device().ok_or(ReplError::MissingLogDevice)?;
    let replica = owner.local_replica();
    let proof = replica
        .try_with_archive_commit(log, epoch, point, |anchor| anchor.map(|_| ()))
        .await?;
    if matches!(proof, ArchiveCommitProof::NeedsResync) {
        replica.sync_promised_epoch(log).await?;
    }
    Ok(proof)
}
