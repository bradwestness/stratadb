//! Bounded restart search for cataloged entries that match the local committed journal.

use std::sync::Arc;
use std::time::Duration;

use strata_node::archive::{ArchiveCandidate, ArchiveRecovery, RecoveryError, RecoveryStep};
use strata_node::coord::PartitionHead;
use strata_node::repl::ReplicaState;
use strata_substrate::{Clock, Env, LogEntry, LogPoint, LogPosition};

use crate::env::ConfiguredObjectStore;
use crate::grpc::{ServerContext, wait_for_shutdown};

use super::slot::{SlotStream, VerifiedSlot};

const RESUME_BUDGET: Duration = Duration::from_secs(2);
const MAX_RESUMED_SLOTS: usize = 4096;

/// Startup only skips entries for which it can keep a direct read location.
#[derive(Default)]
pub(super) struct ResumePlan {
    slots: Vec<VerifiedSlot>,
    point: LogPoint,
}

impl ResumePlan {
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
        self.slots.get(index).cloned()
    }
}

pub(super) async fn find(
    ctx: &ServerContext,
    head: &PartitionHead,
    applied: LogPosition,
) -> Option<ResumePlan> {
    search(ctx, head, applied, Proof::Committed).await
}

pub(super) async fn find_for_restart(
    ctx: &ServerContext,
    head: &PartitionHead,
) -> Option<ResumePlan> {
    let published = head
        .owner_history
        .get(&head.epoch.0)
        .and_then(|entry| entry.last_position.or(entry.first_position))
        .unwrap_or(LogPosition(0));
    search(ctx, head, published, Proof::Restart).await
}

async fn search(
    ctx: &ServerContext,
    head: &PartitionHead,
    published: LogPosition,
    proof: Proof,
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
        plan: ResumePlan::default(),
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
            Proof::Restart => ArchiveRecovery::open_for_restart(self.store, self.head).await?,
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
            Proof::Committed => {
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
    Restart,
}
