//! Bounded restart search for cataloged entries that match the local committed journal.

use std::sync::Arc;
use std::time::Duration;

use strata_node::archive::{ArchiveCandidate, ArchiveRecovery, RecoveryError, RecoveryStep};
use strata_node::coord::PartitionHead;
use strata_node::repl::ReplicaState;
use strata_substrate::{Clock, Env, LogPoint, LogPosition};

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
    let replica = ctx.replica.as_deref()?;
    let store = ctx.env.primary_store();
    let advisory_store = super::advisory_filesystem_store(store);
    let mut search = Search {
        ctx,
        store: advisory_store.as_ref().unwrap_or(store),
        replica,
        head,
        applied,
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
    applied: LogPosition,
    plan: ResumePlan,
}

impl Search<'_> {
    async fn run(&mut self) -> Result<(), RecoveryError> {
        let mut replay = ArchiveRecovery::open(self.store, self.head, self.plan.point).await?;
        while self.plan.point.position < self.applied {
            match replay.next().await {
                Ok(RecoveryStep::Candidate(candidate)) => {
                    if !self
                        .replica
                        .matches_cached_commit(self.head.epoch, &candidate.entry)
                        .await
                    {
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
}
