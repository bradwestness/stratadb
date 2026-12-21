//! Captures the owner state needed for maintenance outside the document store lock.

use std::num::NonZeroU64;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Weak};

use strata_substrate::{Env, LogPoint, LogPosition, LogReplayAnchor, ObjectStore, VersionToken};
use tokio::sync::Mutex;

use crate::coord::{
    CoordError, PartitionHead, cut_scope, liveness::require_current_boot, load_head_for_readback,
    load_unreserved_cut_head,
};
use crate::doc::{ArchivedJournalCut, DocumentReplayContext, JournalUploadQueue};
use crate::sst::manifest::boot_fence;

use super::super::degraded::{StoreCheck, verify_authority_in};
use super::{PartitionOwner, ReplError, ReplicaState};

mod pin;

/// A partition owner and commit bound observed before verifying a journal cut.
#[derive(Clone)]
pub struct JournalCutOwner {
    pub(crate) head: PartitionHead,
    pub(crate) token: VersionToken,
    pub(crate) replica: Arc<ReplicaState>,
    pub(crate) committed: LogPosition,
    pub(crate) ready: bool,
    pub(crate) allow_acknowledgement_advance: bool,
    pub(crate) verified_quorum_tip: Option<LogPoint>,
    pub(in crate::repl) staged_archive: Option<Weak<Mutex<JournalUploadQueue>>>,
    pub(in crate::repl) attempt: Option<Arc<AtomicBool>>,
    pub(in crate::repl) verified_pin: Option<VerifiedJournalCutPin>,
}

#[derive(Clone)]
pub(in crate::repl) struct VerifiedJournalCutPin {
    replay: DocumentReplayContext,
    anchor: LogReplayAnchor,
}

impl PartitionOwner {
    /// Captures owner and replica state for readback without keeping an owner lock.
    #[must_use]
    pub fn capture_journal_cut_owner(&self) -> JournalCutOwner {
        JournalCutOwner {
            head: self.head.clone(),
            token: self.head_token.clone(),
            replica: Arc::clone(&self.local_replica),
            committed: self.commit_index,
            ready: self.is_ready(),
            allow_acknowledgement_advance: false,
            verified_quorum_tip: None,
            staged_archive: self
                .staged_archive
                .as_ref()
                .map(|archive| Arc::downgrade(archive.queue_handle())),
            attempt: None,
            verified_pin: None,
        }
    }
    /// Captures a live cut while allowing later legacy A5 acknowledgements.
    #[must_use]
    pub fn capture_live_journal_cut_owner(&self) -> JournalCutOwner {
        JournalCutOwner {
            // The shared proof covers the exact acknowledged archive suffix.
            allow_acknowledgement_advance: !self.head.uses_shared_a5(),
            attempt: Some(Arc::default()),
            ..self.capture_journal_cut_owner()
        }
    }
}

impl JournalCutOwner {
    pub(crate) fn bind_verified_pin(
        &mut self,
        replay: &DocumentReplayContext,
        anchor: &LogReplayAnchor,
    ) {
        self.verified_pin = Some(VerifiedJournalCutPin {
            replay: replay.clone(),
            anchor: anchor.clone(),
        });
    }

    pub(crate) fn bind_shared_cut_head(
        &mut self,
        head: PartitionHead,
        token: VersionToken,
    ) -> Result<(), ReplError> {
        self.require_same_head(&head, &token)?;
        self.committed = self
            .committed
            .max(head.acknowledged_a5_position().unwrap_or_default());
        self.head = head;
        self.token = token;
        self.allow_acknowledgement_advance = false;
        Ok(())
    }

    /// The head used to verify archive and fold evidence for this cut.
    #[must_use]
    pub const fn head(&self) -> &PartitionHead {
        &self.head
    }

    /// The expected head token from the same observation.
    #[must_use]
    pub const fn head_token(&self) -> &VersionToken {
        &self.token
    }

    /// The retained tip whose live archive stream was verified for a quorum cut.
    #[must_use]
    pub const fn verified_quorum_tip(&self) -> Option<LogPoint> {
        self.verified_quorum_tip
    }

    /// Checks whether the local owner still matches this capture.
    #[must_use]
    pub fn matches(&self, owner: &PartitionOwner) -> bool {
        self.matches_owner_state(owner) && self.accepts_head(owner.head(), owner.head_token())
    }

    /// Checks that a live owner still holds this installed pin, allowing later acknowledgements.
    #[must_use]
    pub fn matches_installed_pin(&self, owner: &PartitionOwner) -> bool {
        self.head.archived_journal_cut().is_some()
            && self.matches_owner_state(owner)
            && (self.accepts_head(owner.head(), owner.head_token())
                || self.head.acknowledgement_precedes(owner.head()))
    }

    /// Confirms the installed pin and boot against durable storage after the bulk evidence recheck.
    pub async fn verify_installed_pin(
        &self,
        env: &impl Env,
        store: &impl ObjectStore,
    ) -> Result<(), ReplError> {
        let head = &self.head;
        let reference = head
            .archived_journal_cut()
            .ok_or_else(|| ReplError::InvalidRequest("missing installed journal cut pin".into()))?;
        let boot = self.local_boot(env)?;
        let scope = cut_scope(head)?;
        ArchivedJournalCut::load(store, &scope, reference)
            .await
            .map_err(CoordError::from)?;
        require_current_boot(store, &head.owner, boot).await?;
        // A retry may have adopted the rewritten token while the old heartbeat
        // was still visible. The registry closes admission before the rewrite.
        boot_fence::require_cut_pin_admission(store, &head.owner, boot).await?;
        // Takeover writes the successor head before publishing its A6 marker.
        // Read the physical record so a pending retirement also revokes admission.
        let (current, token) = load_unreserved_cut_head(store, &head.partition_id).await?;
        if self.accepts_head(&current, &token) || head.acknowledgement_precedes(&current) {
            Ok(())
        } else {
            Err(ReplError::Fenced {
                promised_epoch: current.epoch.max(head.epoch),
            })
        }
    }

    fn matches_owner_state(&self, owner: &PartitionOwner) -> bool {
        owner.is_ready()
            && Arc::ptr_eq(owner.local_replica(), &self.replica)
            && owner.commit_index() >= self.committed
            && match (&owner.staged_archive, &self.staged_archive) {
                (None, None) => true,
                (Some(current), Some(captured)) => {
                    std::ptr::eq(Arc::as_ptr(current.queue_handle()), captured.as_ptr())
                }
                _ => false,
            }
    }

    pub(crate) async fn verify_staged_cut_queue(
        &self,
        env: &impl Env,
        cut: LogPoint,
    ) -> Result<(), ReplError> {
        let head = &self.head;
        let queue = self
            .staged_archive
            .as_ref()
            .and_then(Weak::upgrade)
            .ok_or(ReplError::StagedArchiveRequired { epoch: head.epoch })?;
        let queue = queue.lock().await;
        queue
            .verify_bound_cut(env, head, cut)
            .map_err(|err| ReplError::StagedArchiveAdmission(Box::new(err)))
    }

    pub(crate) fn accepts_head(&self, head: &PartitionHead, token: &VersionToken) -> bool {
        (head == &self.head && token == &self.token)
            || (self.allow_acknowledgement_advance && self.head.acknowledgement_precedes(head))
    }

    /// Confirms the head and boot through the store view held through cut publication.
    pub async fn verify_archive_authority(
        &self,
        env: &impl Env,
        store: &impl ObjectStore,
    ) -> Result<(), ReplError> {
        let head = &self.head;
        let boot = self.local_boot(env)?;
        let (current, token) =
            verify_authority_in(store, head, &head.owner, self.committed, StoreCheck::Live).await?;
        require_current_boot(store, &head.owner, boot).await?;
        self.require_same_head(&current, &token)?;
        let (latest, token) = load_head_for_readback(store, &head.partition_id).await?;
        self.require_same_head(&latest, &token)
    }

    fn local_boot(&self, env: &impl Env) -> Result<NonZeroU64, ReplError> {
        let head = &self.head;
        let Some(boot) = NonZeroU64::new(head.owner_node_epoch) else {
            return Err(ReplError::ActivationIncarnation { epoch: head.epoch });
        };
        if env
            .local_node_epoch(&head.owner)
            .is_some_and(|local| local != boot)
        {
            return Err(ReplError::ActivationIncarnation { epoch: head.epoch });
        }
        Ok(boot)
    }

    pub(crate) fn require_same_head(
        &self,
        head: &PartitionHead,
        token: &VersionToken,
    ) -> Result<(), ReplError> {
        if !self.accepts_head(head, token) {
            return Err(ReplError::Fenced {
                promised_epoch: head.epoch.max(self.head.epoch),
            });
        }
        Ok(())
    }
}
