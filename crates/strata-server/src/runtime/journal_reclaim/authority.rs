//! Obtains authority for a verified cut before queuing local reclamation.

use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::Duration;

use strata_host::FilesystemObjectStore;
use strata_host::filesystem::FilesystemWriteReservation;
use strata_node::doc::{DocumentReplayContext, PartitionDocumentStore};
use strata_node::repl::{JournalCutOwner, PartitionOwner};
use strata_node::sst::manifest::ManifestScope;
use strata_substrate::{Env, LogError, LogPosition};
use tokio::sync::{OwnedMutexGuard, OwnedRwLockReadGuard};
use tokio::time::{Instant, timeout, timeout_at};

use crate::config::CloudJournalReclaim;
use crate::env::ConfiguredObjectStore;
use crate::grpc::ServerContext;
use crate::runtime::base_adoption::OwnerStore;

use super::evidence::CutEvidence;

const LOCAL_AUTHORITY_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Clone)]
pub(in crate::runtime) enum ReclaimMode {
    Filesystem(FilesystemObjectStore),
    Pinned,
}

impl ReclaimMode {
    pub(in crate::runtime) fn for_context(ctx: &ServerContext) -> Option<Self> {
        match ctx.env.primary_store() {
            ConfiguredObjectStore::Filesystem(store) => Some(Self::Filesystem(store.clone())),
            ConfiguredObjectStore::Cloud(_)
                if ctx.cloud_journal_reclaim == CloudJournalReclaim::Enabled =>
            {
                Some(Self::Pinned)
            }
            _ => None,
        }
    }

    pub(in crate::runtime) async fn reserve(
        &self,
        ctx: &ServerContext,
        store: OwnerStore,
        owner: &JournalCutOwner,
        replay: DocumentReplayContext,
        evidence: Option<CutEvidence>,
    ) -> Result<Option<CutAuthority>, LogError> {
        let cut = replay.cut_point().position;
        let local_deadline = Instant::now() + LOCAL_AUTHORITY_TIMEOUT;
        let Some(mut local) = timeout_at(
            local_deadline,
            LocalOwner::reserve(ctx, Arc::clone(&store), cut, |current| {
                owner.matches(current)
            }),
        )
        .await
        .map_err(|_| LogError::Io("local journal cut authority check timed out".into()))?
        else {
            return Ok(None);
        };
        let filesystem = match self {
            Self::Filesystem(primary) => {
                let reserved = timeout_at(local_deadline, async {
                    reserve_filesystem(primary, ctx.env.as_ref(), owner, evidence).await
                })
                .await
                .map_err(|_| {
                    LogError::Io("filesystem journal cut authority check timed out".into())
                })??;
                Some(reserved)
            }
            Self::Pinned => {
                if !timeout(
                    ctx.cloud_journal_reclaim_authority_timeout,
                    local.documents.owner_mut().pin_live_journal_cut(
                        ctx.env.as_ref(),
                        owner,
                        &replay,
                    ),
                )
                .await
                .map_err(|_| LogError::Io("cloud journal cut pin timed out".into()))?
                .map_err(authority_error)?
                {
                    return Ok(None);
                }
                if let Some(evidence) = evidence {
                    let pinned = local.documents.owner().capture_live_journal_cut_owner();
                    drop(local);
                    return revalidate_pin(ctx, store, &pinned, cut, evidence).await;
                }
                None
            }
        };
        Ok(Some(CutAuthority {
            _local: local,
            _filesystem: filesystem,
        }))
    }
}

async fn revalidate_pin(
    ctx: &ServerContext,
    store: OwnerStore,
    pinned: &JournalCutOwner,
    cut: LogPosition,
    evidence: CutEvidence,
) -> Result<Option<CutAuthority>, LogError> {
    let head = pinned.head();
    let generation = NonZeroU64::new(head.generation)
        .ok_or_else(|| LogError::Io("journal cut generation must be positive".into()))?;
    let current = ManifestScope::new(generation, &head.partition_id)
        .and_then(|scope| scope.current_path())
        .map_err(authority_error)?;
    let primary = ctx.env.primary_store();
    // Immutable evidence may take many waves of requests. Each request is
    // bounded and shutdown cancels the scan. No owner lock is held here.
    let current = evidence
        .verify_after_pin(
            primary,
            current,
            ctx.cloud_journal_reclaim_authority_timeout,
        )
        .await
        .map_err(authority_error)?;
    let Some(local) = timeout(
        LOCAL_AUTHORITY_TIMEOUT,
        LocalOwner::reserve(ctx, store, cut, |owner| pinned.matches_installed_pin(owner)),
    )
    .await
    .map_err(|_| LogError::Io("local journal cut publication check timed out".into()))?
    else {
        return Ok(None);
    };
    timeout(ctx.cloud_journal_reclaim_authority_timeout, async {
        current.verify(primary).await.map_err(authority_error)?;
        pinned
            .verify_installed_pin(ctx.env.as_ref(), primary)
            .await
            .map_err(authority_error)
    })
    .await
    .map_err(|_| LogError::Io("cloud journal cut publication check timed out".into()))??;
    // The journal writer checks the original history guard in queue order.
    Ok(Some(CutAuthority {
        _local: local,
        _filesystem: None,
    }))
}

pub(in crate::runtime) async fn reserve_filesystem(
    primary: &FilesystemObjectStore,
    env: &impl Env,
    owner: &JournalCutOwner,
    evidence: Option<CutEvidence>,
) -> Result<FilesystemWriteReservation, LogError> {
    let reserved = primary.reserve_writes().await.map_err(authority_error)?;
    owner
        .verify_archive_authority(env, &reserved)
        .await
        .map_err(authority_error)?;
    if let Some(evidence) = evidence {
        evidence.verify(&reserved).await.map_err(authority_error)?;
    }
    Ok(reserved)
}

pub(in crate::runtime) struct CutAuthority {
    _local: LocalOwner,
    _filesystem: Option<FilesystemWriteReservation>,
}

struct LocalOwner {
    documents: OwnedMutexGuard<PartitionDocumentStore>,
    _active: OwnedRwLockReadGuard<Option<OwnerStore>>,
}

impl LocalOwner {
    async fn reserve(
        ctx: &ServerContext,
        store: OwnerStore,
        cut: LogPosition,
        matches: impl FnOnce(&PartitionOwner) -> bool,
    ) -> Option<Self> {
        let documents = Arc::clone(&store).lock_owned().await;
        let active = Arc::clone(&ctx.store).read_owned().await;
        if ctx.is_ready()
            && active
                .as_ref()
                .is_some_and(|current| Arc::ptr_eq(current, &store))
            && matches(documents.owner())
            && ctx.archive_durability.permits_reclamation(cut)
        {
            return Some(Self {
                documents,
                _active: active,
            });
        }
        None
    }
}

fn authority_error(error: impl std::fmt::Display) -> LogError {
    LogError::Io(format!("reserve owner authority for journal cut: {error}"))
}
