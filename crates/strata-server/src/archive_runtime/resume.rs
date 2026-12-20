//! Bounded restart search for cataloged entries that match the local committed journal.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use strata_node::archive::{ArchiveCandidate, ArchiveRecovery, RecoveryError, RecoveryStep};
use strata_node::coord::{CoordError, PartitionHead};
use strata_node::doc::DocError;
use strata_node::repl::{ArchiveCommitProof, ReplError, ReplicaState};
use strata_substrate::{
    Clock, Env, Epoch, LogEntry, LogPoint, LogPosition, LogReplayAnchor, LogReplayBase, StoreError,
};

use crate::env::ConfiguredObjectStore;
use crate::grpc::{ServerContext, wait_for_shutdown};

use super::slot::{SlotStream, VerifiedSlot};

const RESUME_BUDGET: Duration = Duration::from_secs(2);
const MAX_RESUMED_SLOTS: usize = 4096;
const PROOF_BUDGET: Duration = Duration::from_secs(2);
const PROOF_RETRY_DELAY: Duration = Duration::from_millis(100);

#[derive(Debug)]
pub(crate) struct ProofUnavailable;

impl std::fmt::Display for ProofUnavailable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("archive resume proof remained temporarily unavailable")
    }
}

impl std::error::Error for ProofUnavailable {}

#[derive(Debug)]
pub(crate) struct ProofCancelled;

impl std::fmt::Display for ProofCancelled {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("archive resume proof cancelled by shutdown")
    }
}

impl std::error::Error for ProofCancelled {}

/// The cut publisher establishes coverage through the recovered base.
/// Startup keeps a direct read location for each additional skipped entry.
#[derive(Default)]
pub(super) struct ResumePlan {
    slots: Vec<VerifiedSlot>,
    point: LogPoint,
}

impl ResumePlan {
    /// Starts a new stream after the base covered by a verified protected cut.
    pub(super) fn from_verified_base(point: LogPoint) -> Self {
        Self {
            point,
            ..Self::default()
        }
    }

    pub(super) const fn point(&self) -> LogPoint {
        self.point
    }

    fn record(&mut self, head: &PartitionHead, candidate: &ArchiveCandidate) -> bool {
        let has_capacity = self.slots.len() < MAX_RESUMED_SLOTS;
        let point = LogPoint {
            position: candidate.entry.position,
            epoch: candidate.entry.epoch,
        };
        let mut same_stream = self
            .slots
            .last_mut()
            .filter(|slot| slot.stream.incarnation == *candidate.incarnation);
        let same_slot = same_stream
            .as_deref_mut()
            .filter(|slot| slot.sequence == candidate.sequence);
        if let Some(slot) = same_slot {
            slot.through = point.position;
        } else {
            if !has_capacity {
                return false;
            }
            let stream = same_stream.map_or_else(
                || {
                    Arc::new(SlotStream {
                        generation: head.generation,
                        retention_class: head.retention_class,
                        incarnation: (*candidate.incarnation).clone(),
                    })
                },
                |slot| Arc::clone(&slot.stream),
            );
            self.slots.push(VerifiedSlot {
                stream,
                sequence: candidate.sequence,
                after: self.point,
                through: point.position,
            });
        }
        self.point = point;
        true
    }

    pub(super) fn slot(&self, position: LogPosition) -> Option<VerifiedSlot> {
        let index = self.slots.partition_point(|slot| slot.through < position);
        self.slots
            .get(index)
            .filter(|slot| slot.after.position < position)
            .cloned()
    }
}

pub(super) struct CommittedResume {
    pub(super) proof: ResumeProof,
    plan: ResumePlan,
}

impl CommittedResume {
    pub(super) async fn install<T, F: Future<Output = Result<()>> + Send>(
        self,
        ctx: &ServerContext,
        epoch: Epoch,
        before_attempt: impl FnMut() -> F + Send,
        install: impl FnOnce(ResumePlan) -> Result<T>,
    ) -> Result<Option<T>> {
        self.proof
            .install(ctx, epoch, before_attempt, || install(self.plan))
            .await
    }
}

#[derive(Clone)]
pub(super) struct ResumeProof {
    anchor: Option<LogReplayAnchor>,
    point: LogPoint,
}

impl ResumeProof {
    pub(super) async fn install<T, F: Future<Output = Result<()>> + Send>(
        self,
        ctx: &ServerContext,
        epoch: Epoch,
        before_attempt: impl FnMut() -> F + Send,
        install: impl FnOnce() -> Result<T>,
    ) -> Result<Option<T>> {
        let Self { anchor, point } = self;
        let mut pending = Some(install);
        retry_proof(ctx, epoch, point, before_attempt, |live| {
            if live != anchor {
                return None;
            }
            pending.take().map(|install| install())
        })
        .await?
        .transpose()
    }
}

pub(super) async fn find(
    ctx: &ServerContext,
    head: &PartitionHead,
    applied: LogPosition,
    recovered_base: Option<&LogReplayBase>,
) -> Result<Option<CommittedResume>> {
    let point = recovered_base.map_or_else(LogPoint::default, |base| base.point);
    if point.position > applied {
        return Ok(None);
    }
    let anchor = retry_proof(
        ctx,
        head.epoch,
        point,
        || std::future::ready(Ok(())),
        |anchor| {
            let live_cut = anchor
                .as_ref()
                .map(|anchor| &anchor.base)
                .filter(|base| base.point.position.0 != 0);
            (live_cut == recovered_base).then_some(anchor)
        },
    )
    .await?;
    let Some(anchor) = anchor else {
        return Ok(None);
    };
    Ok(search(ctx, head, applied, Proof::Committed, point)
        .await
        .map(|plan| CommittedResume {
            proof: ResumeProof {
                anchor,
                point: plan.point(),
            },
            plan,
        }))
}

pub(super) async fn find_for_restart(
    ctx: &ServerContext,
    head: &PartitionHead,
) -> Option<ResumePlan> {
    let published = restart_published_position(head);
    search(ctx, head, published, Proof::Restart, LogPoint::default()).await
}

pub(super) async fn find_for_reclaimed_restart(
    ctx: &ServerContext,
    head: &PartitionHead,
    expected: &LogReplayAnchor,
    promise: Epoch,
) -> Result<Option<CommittedResume>> {
    let point = expected.base.point;
    let anchor = retry_proof(
        ctx,
        promise,
        point,
        || std::future::ready(Ok(())),
        |live| (live.as_ref() == Some(expected)).then_some(live),
    )
    .await?;
    let Some(anchor) = anchor else {
        return Ok(None);
    };
    Ok(search(
        ctx,
        head,
        restart_published_position(head),
        Proof::CommittedRestart,
        point,
    )
    .await
    .map(|plan| CommittedResume {
        proof: ResumeProof {
            anchor,
            point: plan.point(),
        },
        plan,
    }))
}

fn restart_published_position(head: &PartitionHead) -> LogPosition {
    head.owner_history
        .get(&head.epoch.0)
        .and_then(|entry| entry.last_position.or(entry.first_position))
        .unwrap_or(LogPosition(0))
}

async fn retry_proof<T, F: Future<Output = Result<()>> + Send>(
    ctx: &ServerContext,
    epoch: Epoch,
    point: LogPoint,
    mut before_attempt: impl FnMut() -> F + Send,
    mut inspect: impl FnMut(Option<LogReplayAnchor>) -> Option<T>,
) -> Result<Option<T>> {
    let replica = ctx
        .replica
        .as_deref()
        .context("archive owner has no replica")?;
    let log = ctx
        .env
        .log_device()
        .context("archive owner has no journal")?;
    let mut shutdown = ctx.subscribe_shutdown();
    let check = async {
        loop {
            if let Err(error) = before_attempt().await {
                if !temporary_head_read(&error) {
                    return Err(error);
                }
                ctx.env.clock().sleep(PROOF_RETRY_DELAY).await;
                continue;
            }
            match replica
                .try_with_archive_commit(log, epoch, point, &mut inspect)
                .await?
            {
                ArchiveCommitProof::Verified(proof) => return Ok(Some(proof)),
                ArchiveCommitProof::Rejected => return Ok(None),
                ArchiveCommitProof::NeedsResync => match replica.resync(log).await {
                    Ok(()) => continue,
                    Err(ReplError::ReplayAnchorChanged) => {}
                    Err(err) => return Err(err.into()),
                },
                ArchiveCommitProof::Unavailable => {}
            }
            ctx.env.clock().sleep(PROOF_RETRY_DELAY).await;
        }
    };
    tokio::select! {
        biased;
        () = wait_for_shutdown(&mut shutdown) => Err(ProofCancelled.into()),
        () = ctx.env.clock().sleep(PROOF_BUDGET) => Err(ProofUnavailable.into()),
        result = check => result,
    }
}

fn temporary_head_read(error: &anyhow::Error) -> bool {
    matches!(
        error.downcast_ref::<DocError>(),
        Some(DocError::Repl(
            ReplError::Store(StoreError::Unavailable(_))
                | ReplError::Coord(CoordError::Store(StoreError::Unavailable(_)))
        ))
    )
}

async fn search(
    ctx: &ServerContext,
    head: &PartitionHead,
    published: LogPosition,
    proof: Proof,
    point: LogPoint,
) -> Option<ResumePlan> {
    let replica = ctx.replica.as_deref()?;
    let store = ctx.env.primary_store();
    let advisory_store = super::advisory_filesystem_store(store);
    let mut search = Search {
        ctx,
        store: advisory_store.as_ref().unwrap_or(store),
        replica,
        head,
        published,
        proof,
        plan: ResumePlan {
            point,
            ..ResumePlan::default()
        },
    };
    let mut shutdown = ctx.subscribe_shutdown();
    let result = tokio::select! {
        biased;
        () = wait_for_shutdown(&mut shutdown) => Ok(()),
        () = ctx.env.clock().sleep(RESUME_BUDGET) => Ok(()),
        result = search.run() => result,
    };
    if let Err(err) = result {
        tracing::warn!(%err, partition = %ctx.partition_id, "could not search prior archive history");
        if matches!(err, RecoveryError::GenerationChanged) {
            return None;
        }
    }
    Some(search.plan)
}

struct Search<'a> {
    ctx: &'a ServerContext,
    store: &'a ConfiguredObjectStore,
    replica: &'a ReplicaState,
    head: &'a PartitionHead,
    published: LogPosition,
    proof: Proof,
    plan: ResumePlan,
}

impl Search<'_> {
    async fn run(&mut self) -> Result<(), RecoveryError> {
        let mut replay = match self.proof {
            Proof::Committed => {
                ArchiveRecovery::open(self.store, self.head, self.plan.point).await?
            }
            Proof::Restart | Proof::CommittedRestart => {
                ArchiveRecovery::open_for_restart_after(self.store, self.head, self.plan.point)
                    .await?
            }
        };
        while self.plan.point.position < self.published {
            match replay.next().await {
                Ok(RecoveryStep::Candidate(candidate)) => {
                    if !self.matches_published(&candidate.entry).await {
                        replay.skip_incarnation();
                    } else if !self.plan.record(self.head, &candidate) {
                        break;
                    } else {
                        replay.accept();
                    }
                }
                Ok(RecoveryStep::Continue) => tokio::task::yield_now().await,
                Ok(RecoveryStep::Complete) => break,
                Ok(RecoveryStep::Gap { .. } | RecoveryStep::Fenced(_)) => replay.skip_incarnation(),
                Err(err @ RecoveryError::GenerationChanged) => return Err(err),
                Err(err) => {
                    tracing::warn!(%err, partition = %self.ctx.partition_id, incarnation = ?replay.incarnation(), "could not verify prior archive stream");
                    replay.skip_incarnation();
                }
            }
        }
        Ok(())
    }

    async fn matches_published(&self, entry: &LogEntry) -> bool {
        if entry.position > self.published {
            return false;
        }
        match self.proof {
            Proof::Committed | Proof::CommittedRestart => {
                self.replica
                    .matches_cached_commit(self.head.epoch, entry)
                    .await
            }
            Proof::Restart => {
                self.replica
                    .matches_restart_entry(self.head.epoch, entry)
                    .await
            }
        }
    }
}

enum Proof {
    Committed,
    CommittedRestart,
    Restart,
}
