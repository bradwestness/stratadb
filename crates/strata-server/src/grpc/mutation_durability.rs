//! Admission and archive acknowledgement for document mutations.

use std::time::Duration;

use strata_node::TierProfile;
use strata_node::coord::{PartitionHead, load_a5_commit};
use strata_node::doc::{DocError, DocumentVersion, PartitionDocumentStore};
use strata_node::repl::PartitionOwner;
use strata_proto::v1::Durability;
use strata_substrate::{Clock, Env, LogPoint};
use tokio::sync::{OwnedMutexGuard, SemaphorePermit};
use tokio::time::Instant;
use tonic::Status;

use crate::archive_runtime::advisory_filesystem_store;
use crate::archive_runtime::durability::{ArchiveDurability, DEGRADED_WAIT_LIMIT, confirm_within};

use super::{ServerContext, map_doc_error, status::degraded_archive_unavailable};

pub(super) struct MutationArchive<'a> {
    ctx: &'a ServerContext,
    requested: bool,
    degraded: bool,
    permit: Option<SemaphorePermit<'a>>,
    checkpoint_head: Option<PartitionHead>,
}

impl<'a> MutationArchive<'a> {
    pub(super) async fn new(
        ctx: &'a ServerContext,
        durability: Durability,
    ) -> Result<Self, Status> {
        let requested = durability == Durability::Archived;
        // A full-profile owner can shrink during the operation, and a healthy
        // owner can replay a degraded commit. Reserve before the owner lock.
        let may_require_archive = requested
            || (ctx.require_degraded_archive && ctx.archive_source.read().await.is_some());
        let permit = may_require_archive
            .then(|| ctx.archive_durability.admit())
            .transpose()?;
        Ok(Self {
            ctx,
            requested,
            degraded: false,
            permit,
            checkpoint_head: None,
        })
    }

    pub(super) fn admit_owner(&mut self, owner: &PartitionOwner) -> Result<(), Status> {
        record_degraded_progress(self.ctx, owner);
        let head = owner.head();
        self.record_owner(head);
        if self.requested {
            ArchiveDurability::check_profile(head.tier_profile)?;
        }
        if self.degraded {
            self.ensure_permit()?;
        }
        Ok(())
    }

    pub(super) fn degraded_admission_closed(&self) -> bool {
        self.degraded && !self.ctx.archive_durability.accepts_degraded_writes()
    }

    pub(super) fn bounds_recovery(&self, owner: &PartitionOwner) -> bool {
        self.degraded_admission_closed()
            || (self.degraded
                && owner
                    .a5_attempt()
                    .is_some_and(|(position, _)| position > owner.commit_index()))
    }

    pub(super) async fn reject_fresh_if_closed(
        &self,
        store: &mut PartitionDocumentStore,
        may_replay: bool,
    ) -> Result<(), Status> {
        if !self.degraded_admission_closed() || may_replay {
            return Ok(());
        }
        // A live membership operation can commit a tail outside the document
        // store. Publish that local prefix so the uploader can reopen admission.
        store
            .sync_applied_log()
            .await
            .map_err(|err| map_doc_error(&err))?;
        Err(degraded_archive_unavailable())
    }

    pub(super) fn admit_write(&mut self, owner: &PartitionOwner) -> bool {
        // Pending-tail recovery runs before this callback and can advance A5
        // progress or shrink the owner. Account for it before another append.
        record_degraded_progress(self.ctx, owner);
        self.record_owner(owner.head());
        self.allows_write()
    }

    fn record_owner(&mut self, head: &PartitionHead) {
        self.degraded |= self.ctx.require_degraded_archive && is_degraded_full(head);
    }

    pub(super) fn classify_commit(
        &mut self,
        head: &PartitionHead,
        version: Option<DocumentVersion>,
    ) {
        self.record_owner(head);
        if !self.ctx.require_degraded_archive
            || self.degraded
            || head.tier_profile != TierProfile::Full
        {
            return;
        }
        let Some(version) = version.filter(|version| version.epoch < head.epoch) else {
            return;
        };
        match head.inline_a5_commit(log_point(version)) {
            Some(covered) => self.degraded = covered,
            None => self.checkpoint_head = Some(head.clone()),
        }
    }

    pub(super) fn map_write_error(&self, error: &DocError) -> Status {
        if self.degraded && matches!(error, DocError::WriteAdmissionClosed) {
            return degraded_archive_unavailable();
        }
        map_doc_error(error)
    }

    pub(super) fn allows_write(&self) -> bool {
        let available = if self.degraded {
            self.ctx.archive_durability.accepts_degraded_writes()
        } else if self.requested {
            self.ctx.archive_durability.accepts_new_writes()
        } else {
            return true;
        };
        available && !self.ctx.is_shutting_down()
    }

    pub(super) async fn confirm(self, version: Option<DocumentVersion>) -> Result<i32, Status> {
        let ctx = self.ctx;
        self.confirm_with_history(version, |head, version| async move {
            let store = ctx.env.primary_store();
            let advisory = advisory_filesystem_store(store);
            load_a5_commit(
                advisory.as_ref().unwrap_or(store),
                &head,
                log_point(version),
            )
            .await
            .map_err(|err| {
                tracing::warn!(error = %err, partition = %head.partition_id,
                        epoch = version.epoch.0, "could not confirm mutation owner history");
                degraded_archive_unavailable()
            })
        })
        .await
    }

    async fn confirm_with_history<F>(
        mut self,
        version: Option<DocumentVersion>,
        lookup: impl FnOnce(PartitionHead, DocumentVersion) -> F,
    ) -> Result<i32, Status>
    where
        F: Future<Output = Result<bool, Status>>,
    {
        let started = Instant::now();
        if let (Some(head), Some(version)) = (self.checkpoint_head.take(), version) {
            self.ensure_permit()?;
            self.degraded = confirm_within(self.ctx, started, true, async {
                lookup(head, version).await
            })
            .await?;
        }
        if !self.requested && !self.degraded {
            return Ok(Durability::Replicated as i32);
        }
        if let Some(version) = version {
            self.ensure_permit()?;
            self.ctx
                .archive_durability
                .wait_from(self.ctx, version, started, self.degraded)
                .await?;
        }
        Ok(Durability::Archived as i32)
    }

    fn ensure_permit(&mut self) -> Result<(), Status> {
        if self.permit.is_none() {
            self.permit = Some(self.ctx.archive_durability.admit()?);
        }
        Ok(())
    }
}

fn is_degraded_full(head: &PartitionHead) -> bool {
    head.tier_profile == TierProfile::Full && head.degraded
}

/// Records A5 progress before unlocking the owner, including an ambiguous CAS.
pub(super) struct OwnerStore<'a> {
    pub(super) store: OwnedMutexGuard<PartitionDocumentStore>,
    ctx: &'a ServerContext,
}

impl<'a> OwnerStore<'a> {
    pub(super) fn new(
        ctx: &'a ServerContext,
        store: OwnedMutexGuard<PartitionDocumentStore>,
    ) -> Self {
        Self { store, ctx }
    }
}

impl Drop for OwnerStore<'_> {
    fn drop(&mut self) {
        self.ctx.record_memtable_bytes(self.store.memtable_bytes());
        record_degraded_progress(self.ctx, self.store.owner());
    }
}

fn record_degraded_progress(ctx: &ServerContext, owner: &PartitionOwner) {
    if ctx.require_degraded_archive
        && let Some((attempt, started)) = owner.a5_attempt()
    {
        let age = Duration::from_nanos(ctx.env.clock().now().0.saturating_sub(started.0));
        // The owner clock measures elapsed host time. Anchor its remaining
        // budget to that same clock before comparing against the Tokio deadline.
        let deadline =
            Instant::from_std(std::time::Instant::now()) + DEGRADED_WAIT_LIMIT.saturating_sub(age);
        ctx.archive_durability
            .record_degraded_commit(attempt, deadline);
    }
}

fn log_point(version: DocumentVersion) -> LogPoint {
    LogPoint {
        epoch: version.epoch,
        position: version.position,
    }
}

#[cfg(test)]
mod tests {
    use std::future::pending;
    use std::sync::Arc;
    use std::time::Duration;

    use futures::poll;
    use strata_host::{TonicPeerTransport, TonicTransportConfig};
    use strata_substrate::memory::MemoryObjectStore;
    use strata_substrate::{Epoch, LogPosition, ObjectPath};
    use tonic::Code;

    use crate::env::{ConfiguredObjectStore, ServerEnv};

    use super::*;

    const HISTORIC: DocumentVersion = DocumentVersion {
        epoch: Epoch(1),
        position: LogPosition(2),
    };

    fn test_context() -> Arc<ServerContext> {
        let env = ServerEnv::new(
            ConfiguredObjectStore::Memory(MemoryObjectStore::default()),
            None,
            TonicPeerTransport::new(TonicTransportConfig::default()),
        );
        let mut ctx = ServerContext::new(
            "node-a".into(),
            "zone-a".into(),
            "http://127.0.0.1:9000".into(),
            "p0".into(),
            "default".into(),
            "default".into(),
            Arc::new(env),
            None,
        );
        ctx.require_degraded_archive = true;
        Arc::new(ctx)
    }

    async fn checkpointed_retry(ctx: &ServerContext) -> MutationArchive<'_> {
        let replicas = ["node-a".into(), "node-b".into()].into();
        let mut head = PartitionHead::initial("p0", "node-a", replicas, 1).unwrap();
        head.epoch = Epoch(2);
        head.owner_history.clear();
        head.history_checkpoint =
            Some(ObjectPath::parse("gen-1/partitions/p0/history/e-000000000001.json").unwrap());
        let mut archive = MutationArchive::new(ctx, Durability::Replicated)
            .await
            .unwrap();
        archive.classify_commit(&head, Some(HISTORIC));
        assert!(archive.checkpoint_head.is_some());
        archive
    }

    #[tokio::test]
    async fn missing_history_checkpoint_returns_retryable_durability_error() {
        let ctx = test_context();
        let status = checkpointed_retry(&ctx)
            .await
            .confirm(Some(HISTORIC))
            .await
            .unwrap_err();
        assert_eq!(status.code(), Code::Unavailable);
        let detail = strata_proto::decode_error_detail(status.details()).unwrap();
        assert_eq!(detail.info.unwrap().reason, "NO_QUORUM");
    }

    #[tokio::test(start_paused = true)]
    async fn stalled_history_lookup_times_out_and_releases_admission() {
        let ctx = test_context();
        let _permits: Vec<_> = (0..7)
            .map(|_| ctx.archive_durability.admit().unwrap())
            .collect();
        let mut retry = Box::pin(
            checkpointed_retry(&ctx)
                .await
                .confirm_with_history(Some(HISTORIC), |_, _| pending()),
        );
        assert!(poll!(&mut retry).is_pending());
        assert_eq!(
            ctx.archive_durability.admit().unwrap_err().code(),
            Code::ResourceExhausted
        );
        tokio::time::advance(Duration::from_secs(2)).await;
        let status = retry.as_mut().await.unwrap_err();
        assert_eq!(status.code(), Code::Unavailable);
        let detail = strata_proto::decode_error_detail(status.details()).unwrap();
        assert_eq!(detail.info.unwrap().reason, "NO_QUORUM");
        assert!(ctx.archive_durability.admit().is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn force_shutdown_cancels_history_lookup_and_unblocks_rpc_drain() {
        let ctx = test_context();
        let tracked = ctx.track_rpc().unwrap();
        let retry = async move {
            let tracked = tracked;
            checkpointed_retry(&tracked.ctx)
                .await
                .confirm_with_history(Some(HISTORIC), |_, _| pending())
                .await
        };
        tokio::pin!(retry);
        assert!(poll!(&mut retry).is_pending());
        assert_eq!(ctx.in_flight_rpcs(), 1);
        ctx.trigger_force_cancel();
        let std::task::Poll::Ready(Err(status)) = poll!(&mut retry) else {
            panic!("force cancellation must interrupt the pending history read");
        };
        assert_eq!(status.code(), Code::Unavailable);
        let drain = ctx.drain_rpcs();
        tokio::pin!(drain);
        assert!(poll!(&mut drain).is_ready());
    }

    #[tokio::test(start_paused = true)]
    async fn historic_a5_confirmation_shares_its_budget_with_history_lookup() {
        let ctx = test_context();
        let retry =
            checkpointed_retry(&ctx)
                .await
                .confirm_with_history(Some(HISTORIC), |_, _| async {
                    tokio::time::sleep(Duration::from_millis(1_500)).await;
                    Ok(true)
                });
        tokio::pin!(retry);
        assert!(poll!(&mut retry).is_pending());
        tokio::time::advance(Duration::from_millis(1_500)).await;
        assert!(poll!(&mut retry).is_pending());
        tokio::time::advance(Duration::from_millis(500)).await;
        let std::task::Poll::Ready(Err(status)) = poll!(&mut retry) else {
            panic!("segment confirmation must expire at the original deadline");
        };
        assert_eq!(status.code(), Code::Unavailable);
    }
}

#[cfg(test)]
#[path = "mutation_durability/cancellation.rs"]
pub(super) mod cancellation;
