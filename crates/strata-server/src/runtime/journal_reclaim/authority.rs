//! Obtains authority for a verified cut before queuing local reclamation.

use std::sync::Arc;
use std::time::Duration;

use strata_host::FilesystemObjectStore;
use strata_host::filesystem::FilesystemWriteReservation;
use strata_node::doc::{DocumentReplayContext, PartitionDocumentStore};
use strata_node::repl::JournalCutOwner;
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

    pub(super) async fn reserve(
        &self,
        ctx: &ServerContext,
        store: OwnerStore,
        owner: &JournalCutOwner,
        replay: DocumentReplayContext,
        evidence: Option<CutEvidence>,
    ) -> Result<Option<CutAuthority>, LogError> {
        let cut = replay.cut_point().position;
        let local_deadline = Instant::now() + LOCAL_AUTHORITY_TIMEOUT;
        let Some(mut local) =
            timeout_at(local_deadline, LocalOwner::reserve(ctx, store, owner, cut))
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
                // The committed reference protects the exact replay evidence across later
                // head updates. The local owner and journal guard still gate publication.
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
                None
            }
        };
        Ok(Some(CutAuthority {
            _local: local,
            _filesystem: filesystem,
        }))
    }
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

pub(super) struct CutAuthority {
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
        captured: &JournalCutOwner,
        cut: LogPosition,
    ) -> Option<Self> {
        let documents = Arc::clone(&store).lock_owned().await;
        let active = Arc::clone(&ctx.store).read_owned().await;
        if ctx.is_ready()
            && active
                .as_ref()
                .is_some_and(|current| Arc::ptr_eq(current, &store))
            && captured.matches(documents.owner())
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
