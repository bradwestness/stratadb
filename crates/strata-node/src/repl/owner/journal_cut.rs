//! Captures the owner state needed for maintenance outside the document store lock.

use std::num::NonZeroU64;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use strata_substrate::{Env, LogPosition, ObjectStore, VersionToken};

use crate::coord::{PartitionHead, liveness::require_current_boot, load_head_for_readback};

use super::super::degraded::{StoreCheck, verify_authority_in};
use super::{PartitionOwner, ReplError, ReplicaState};

mod pin;

/// A partition owner and commit bound observed before verifying a journal cut.
pub struct JournalCutOwner {
    pub(crate) head: PartitionHead,
    pub(crate) token: VersionToken,
    pub(crate) replica: Arc<ReplicaState>,
    pub(crate) committed: LogPosition,
    pub(crate) ready: bool,
    pub(crate) allow_acknowledgement_advance: bool,
    pub(in crate::repl) has_staged_archive: bool,
    pub(in crate::repl) attempt: Option<Arc<AtomicBool>>,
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
            has_staged_archive: self.staged_archive.is_some(),
            attempt: None,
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

    /// Checks whether the local owner still matches this capture.
    #[must_use]
    pub fn matches(&self, owner: &PartitionOwner) -> bool {
        self.matches_owner_state(owner) && self.accepts_head(owner.head(), owner.head_token())
    }

    fn matches_owner_state(&self, owner: &PartitionOwner) -> bool {
        owner.is_ready()
            && Arc::ptr_eq(owner.local_replica(), &self.replica)
            && owner.commit_index() >= self.committed
            && owner.staged_archive.is_some() == self.has_staged_archive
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
        let Some(boot) = NonZeroU64::new(head.owner_node_epoch) else {
            return Err(ReplError::ActivationIncarnation { epoch: head.epoch });
        };
        if env
            .local_node_epoch(&head.owner)
            .is_some_and(|local| local != boot)
        {
            return Err(ReplError::ActivationIncarnation { epoch: head.epoch });
        }
        let (current, token) =
            verify_authority_in(store, head, &head.owner, self.committed, StoreCheck::Live).await?;
        require_current_boot(store, &head.owner, boot).await?;
        self.require_same_head(&current, &token)?;
        let (latest, token) = load_head_for_readback(store, &head.partition_id).await?;
        self.require_same_head(&latest, &token)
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
