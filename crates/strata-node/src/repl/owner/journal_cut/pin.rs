//! Installs a durable cut pin into the same live owner that prepared it.

use strata_substrate::{Env, LogDevice, ObjectStore, VersionToken};

use crate::coord::{
    ArchivedJournalCutBoundary, CoordError, HeadCasOutcome, PartitionHead,
    load_unreserved_cut_head, pin_archived_journal_cut, pin_verified_quorum_journal_cut,
    pin_verified_staged_journal_cut,
};
use crate::doc::{ArchivedJournalCut, ArchivedJournalCutRef, DocumentReplayContext};
use crate::repl::quorum_recovery::is_active_full_same_epoch_owner;
use crate::sst::manifest::ManifestScope;

use super::{JournalCutOwner, PartitionOwner, ReplError, StoreCheck, verify_authority_in};

impl PartitionOwner {
    /// Refreshes a cut pin that reached storage before the live owner installed its token.
    /// A newer pin must extend the locally observed pin in the same owner epoch and boot.
    pub async fn refresh_live_journal_cut_head(
        &mut self,
        env: &impl Env,
    ) -> Result<bool, ReplError> {
        let captured = self.capture_live_journal_cut_owner();
        let Some((head, token)) = self.read_journal_cut_head(env, &captured).await? else {
            return Ok(false);
        };
        if head == self.head && token == self.head_token {
            return Ok(true);
        }
        if !self.verify_observed_cut(env.primary_store(), &head).await? {
            return Ok(false);
        }
        self.verify_owner_boot(env, head.owner_node_epoch).await?;
        self.set_head(head, token);
        Ok(true)
    }

    async fn verify_observed_cut(
        &self,
        store: &impl ObjectStore,
        head: &PartitionHead,
    ) -> Result<bool, CoordError> {
        let previous = self.head.archived_journal_cut();
        let Some(reference) = head.archived_journal_cut() else {
            return Ok(previous.is_none());
        };
        if Some(reference) == previous {
            return Ok(true);
        }
        let scope = crate::coord::cut_scope(head)?;
        let pinned = ArchivedJournalCut::load(store, &scope, reference).await?;
        let (owner, boot, epoch) = pinned.owner();
        let replay = pinned.replay_context(&scope)?;
        let committed = if head.degraded {
            head.acknowledged_a5_position()
        } else {
            Some(self.commit_index)
        };
        Ok(owner == head.owner
            && boot.get() == head.owner_node_epoch
            && epoch == head.epoch
            && pinned.previous() == previous
            && self.permits_pinned_cut(head, &replay, true)
            && committed >= Some(replay.expiration_point().position))
    }

    /// Publishes a verified replay context and pins it to this owner's head.
    /// A retry can reuse an already pinned identical context. The owner adopts
    /// the durable head token before returning success, so later writes retain the pin.
    /// Returns `false` if authority moved or an existing cut must be handled first.
    pub async fn pin_live_journal_cut(
        &mut self,
        env: &impl Env,
        captured: &JournalCutOwner,
        replay: &DocumentReplayContext,
    ) -> Result<bool, ReplError> {
        let scope = replay.manifest_scope();
        let verified = captured
            .verified_pin
            .as_ref()
            .filter(|proof| &proof.replay == replay);
        if !self
            .can_pin_live_cut(captured, replay, scope, verified.is_some())
            .await
        {
            return Ok(false);
        }
        let Some((head, token)) = self.read_journal_cut_head(env, captured).await? else {
            return Ok(false);
        };
        if !captured.matches_cut_pin_snapshot(&head, &token, verified.is_some()) {
            return Ok(false);
        }

        let store = env.primary_store();
        let action =
            cut_pin_action(store, captured.head.archived_journal_cut(), &head, replay).await?;
        if action == CutPinAction::Defer {
            return Ok(false);
        }

        self.verify_owner_boot(env, head.owner_node_epoch).await?;
        if let Some(proof) = verified {
            let log = env.log_device().ok_or(ReplError::MissingLogDevice)?;
            if log.with_promised_replay_anchor(head.epoch, |anchor| {
                anchor.as_ref() == Some(&proof.anchor)
            })? != Some(true)
            {
                return Ok(false);
            }
        }
        if action == CutPinAction::Reuse {
            if head != self.head || token != self.head_token {
                self.set_head(head, token);
            }
            return Ok(true);
        }

        self.finish_cut_pin(publish_cut_pin(store, &head, &token, replay, verified.is_some()).await)
    }

    fn finish_cut_pin(
        &mut self,
        outcome: Result<HeadCasOutcome, ReplError>,
    ) -> Result<bool, ReplError> {
        match self.map_fenced(outcome)? {
            HeadCasOutcome::Committed { head, token } => {
                self.set_head(head, token);
                Ok(true)
            }
            HeadCasOutcome::Conflict { current, .. } => {
                if !is_active_full_same_epoch_owner(&current, self.head.epoch, &self.node_id)
                    || current.owner_node_epoch != self.head.owner_node_epoch
                {
                    return self.map_fenced(Err(ReplError::Fenced {
                        promised_epoch: current.epoch.max(self.head.epoch),
                    }));
                }
                Ok(false)
            }
        }
    }

    async fn can_pin_live_cut(
        &self,
        captured: &JournalCutOwner,
        replay: &DocumentReplayContext,
        scope: &ManifestScope,
        verified: bool,
    ) -> bool {
        captured.matches_owner_state(self)
            && captured.accepts_local_cut_pin_head(&self.head, &self.head_token, verified)
            && self.permits_pinned_cut(&self.head, replay, verified)
            && replay.expiration_point().position <= self.commit_index
            && scope.partition_id() == self.head.partition_id
            && scope.generation().get() == self.head.generation
            && match captured.verified_quorum_tip() {
                Some(tip) => self.local_replica.last_point().await == tip,
                None => true,
            }
    }

    fn permits_pinned_cut(
        &self,
        head: &PartitionHead,
        replay: &DocumentReplayContext,
        verified: bool,
    ) -> bool {
        let cut = replay.cut_point();
        self.cut_boundary(head).is_some_and(|boundary| {
            (head.degraded || verified)
                && (boundary.permits(cut.position)
                    || verified && head.covered_staged_activation_barrier(cut).is_some())
        })
    }

    async fn read_journal_cut_head(
        &mut self,
        env: &impl Env,
        captured: &JournalCutOwner,
    ) -> Result<Option<(PartitionHead, VersionToken)>, ReplError> {
        self.require_ready_not_fenced(env).await?;
        let observed = if self.head.degraded {
            verify_authority_in(
                env.primary_store(),
                &self.head,
                &self.node_id,
                self.commit_index,
                StoreCheck::Live,
            )
            .await
        } else {
            self.read_quorum_cut_head(env.primary_store()).await
        };
        let (head, token) = self.map_fenced(observed)?;
        Ok(self
            .matches_journal_cut_head(captured, &head)
            .then_some((head, token)))
    }

    async fn read_quorum_cut_head(
        &self,
        store: &impl ObjectStore,
    ) -> Result<(PartitionHead, VersionToken), ReplError> {
        let (head, token) = load_unreserved_cut_head(store, &self.head.partition_id).await?;
        if !is_active_full_same_epoch_owner(&head, self.head.epoch, &self.node_id)
            || head.owner_node_epoch != self.head.owner_node_epoch
        {
            return Err(ReplError::Fenced {
                promised_epoch: head.epoch.max(self.head.epoch),
            });
        }
        Ok((head, token))
    }

    fn matches_journal_cut_head(&self, captured: &JournalCutOwner, head: &PartitionHead) -> bool {
        let local_pin = self.head.archived_journal_cut();
        self.cut_boundary(head).is_some()
            && head.acknowledged_a5_position() <= Some(self.commit_index)
            && (local_pin == captured.head.archived_journal_cut()
                || local_pin == head.archived_journal_cut())
            && (head == &self.head
                || self.head.acknowledgement_precedes(head)
                || head_after_cut_pin(&self.head, head))
    }

    fn cut_boundary(&self, head: &PartitionHead) -> Option<ArchivedJournalCutBoundary> {
        head.local_journal_cut_boundary().filter(|boundary| {
            !head.degraded
                || matches!(boundary, ArchivedJournalCutBoundary::BeforeBarrier(_))
                    == self.staged_archive.is_some()
        })
    }
}

impl JournalCutOwner {
    pub(crate) fn accepts_local_cut_pin_head(
        &self,
        head: &PartitionHead,
        token: &VersionToken,
        verified: bool,
    ) -> bool {
        let quorum_receipt = verified && !self.head.degraded && self.head.revision == head.revision;
        self.accepts_head(head, token)
            || (self.allow_acknowledgement_advance || quorum_receipt)
                && head_after_cut_pin(&self.head, head)
    }

    fn matches_cut_pin_snapshot(
        &self,
        head: &PartitionHead,
        token: &VersionToken,
        verified: bool,
    ) -> bool {
        // The protected proof uses the head from the same revision. A pin
        // receipt alone may have changed the token before its caller observed it.
        !(self.head.uses_shared_a5() || verified)
            || self.accepts_head(head, token)
            || (self.head.revision == head.revision && head_after_cut_pin(&self.head, head))
    }
}

#[derive(PartialEq, Eq)]
enum CutPinAction {
    Publish,
    Reuse,
    Defer,
}

async fn publish_cut_pin(
    store: &impl ObjectStore,
    head: &PartitionHead,
    token: &VersionToken,
    replay: &DocumentReplayContext,
    verified: bool,
) -> Result<HeadCasOutcome, ReplError> {
    let cut = ArchivedJournalCut::new(head, replay, head.archived_journal_cut())
        .map_err(CoordError::from)?;
    let reference = cut
        .publish(store, replay.manifest_scope())
        .await
        .map_err(CoordError::from)?;
    let outcome = if !head.degraded && verified {
        pin_verified_quorum_journal_cut(store, &head.partition_id, token, reference, replay).await
    } else if verified {
        pin_verified_staged_journal_cut(
            store,
            &head.partition_id,
            token,
            reference,
            replay.cut_point(),
        )
        .await
    } else {
        pin_archived_journal_cut(store, &head.partition_id, token, reference).await
    };
    outcome.map_err(ReplError::from)
}

async fn cut_pin_action(
    store: &impl ObjectStore,
    captured_pin: Option<ArchivedJournalCutRef>,
    head: &PartitionHead,
    replay: &DocumentReplayContext,
) -> Result<CutPinAction, CoordError> {
    let Some(reference) = head.archived_journal_cut() else {
        return Ok(CutPinAction::Publish);
    };
    let scope = replay.manifest_scope();
    let pinned = ArchivedJournalCut::load(store, scope, reference).await?;
    let pinned_replay = pinned.replay_context(scope)?;
    let (owner, boot, epoch) = pinned.owner();
    let exact = owner == head.owner
        && boot.get() == head.owner_node_epoch
        && epoch == head.epoch
        && pinned_replay == *replay;
    if Some(reference) != captured_pin && (!exact || pinned.previous() != captured_pin) {
        return Ok(CutPinAction::Defer);
    }
    if exact {
        return Ok(CutPinAction::Reuse);
    }
    if reference.head_revision().get() == head.revision
        && pinned_replay.cut_point().position >= replay.cut_point().position
    {
        return Ok(CutPinAction::Defer);
    }
    Ok(CutPinAction::Publish)
}

// The evidence read separately checks the predecessor and the exact replay context.
fn head_after_cut_pin(prior: &PartitionHead, head: &PartitionHead) -> bool {
    let Some(reference) = head.archived_journal_cut() else {
        return false;
    };
    if reference.head_revision().get() < prior.revision
        || Some(reference) == prior.archived_journal_cut()
    {
        return false;
    }
    let mut without_pin = head.clone();
    without_pin
        .archived_journal_cut
        .clone_from(&prior.archived_journal_cut);
    &without_pin == prior || prior.acknowledgement_precedes(&without_pin)
}
