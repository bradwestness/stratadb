//! Authority checks at staged recovery's local fence and head write boundaries.

use std::num::NonZeroU64;
use std::sync::Arc;

use strata_substrate::{Env, Epoch};
use tokio::sync::Mutex;

use crate::coord::{PartitionHead, liveness::require_current_boot};
use crate::doc::JournalUploadQueue;

use super::{PartitionOwner, ReplError};

#[derive(Clone)]
pub(super) enum StagedArchive {
    Configured(Arc<Mutex<JournalUploadQueue>>),
    Protected {
        queue: Arc<Mutex<JournalUploadQueue>>,
        enable_shared_a5: bool,
    },
}

impl StagedArchive {
    pub(super) fn queue(&self) -> &Mutex<JournalUploadQueue> {
        self.queue_handle()
    }

    pub(super) fn queue_handle(&self) -> &Arc<Mutex<JournalUploadQueue>> {
        match self {
            Self::Configured(queue) | Self::Protected { queue, .. } => queue,
        }
    }

    pub(super) fn protected_queue(&self) -> Option<&Mutex<JournalUploadQueue>> {
        self.requires_binding().then(|| self.queue())
    }

    pub(super) const fn requires_binding(&self) -> bool {
        matches!(self, Self::Protected { .. })
    }

    pub(super) const fn enables_shared_a5(&self) -> bool {
        matches!(
            self,
            Self::Protected {
                enable_shared_a5: true,
                ..
            }
        )
    }
}

impl PartitionOwner {
    pub(super) fn protected_staged_queue(&self) -> Option<&Mutex<JournalUploadQueue>> {
        self.staged_archive
            .as_ref()
            .and_then(StagedArchive::protected_queue)
    }
}

pub(super) async fn verify_admission<E: Env>(
    env: &E,
    queue: &Mutex<JournalUploadQueue>,
    head: &PartitionHead,
    node_id: &str,
    boot: NonZeroU64,
    target: Option<Epoch>,
) -> Result<(), ReplError> {
    let queue = queue.lock().await;
    require_current_boot(env.primary_store(), node_id, boot).await?;
    queue
        .verify_takeover_stream(env, head, node_id, boot.get())
        .and_then(|()| target.map_or(Ok(()), |epoch| queue.verify_takeover_target(epoch)))
        .map_err(|err| ReplError::StagedArchiveAdmission(Box::new(err)))
}
