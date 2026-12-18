//! Bounded restart search for cataloged entries that match the local committed journal.

use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use strata_node::archive::{
    ArchiveIncarnation, CatalogDiscovery, CatalogDiscoveryStep, CatalogReplay, ReplayStep,
    prior_archive_incarnations,
};
use strata_node::coord::PartitionHead;
use strata_substrate::{Clock, Env, LogPoint, LogPosition, ObjectStore};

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

    fn record(&mut self, stream: &Arc<SlotStream>, sequence: u64, point: LogPoint) -> bool {
        let Some(sequence) = NonZeroU64::new(sequence) else {
            return false;
        };
        let same_slot = self
            .slots
            .last_mut()
            .filter(|slot| slot.sequence == sequence && Arc::ptr_eq(&slot.stream, stream));
        if let Some(slot) = same_slot {
            slot.through = point.position;
        } else {
            if self.slots.len() == MAX_RESUMED_SLOTS {
                return false;
            }
            self.slots.push(VerifiedSlot {
                stream: Arc::clone(stream),
                sequence,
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
) -> ResumePlan {
    let store = ctx.env.primary_store();
    let advisory_store = super::advisory_filesystem_store(store);
    let mut search = Search {
        ctx,
        store: advisory_store.as_ref().unwrap_or(store),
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
    }
    search.plan
}

struct Search<'a> {
    ctx: &'a ServerContext,
    store: &'a ConfiguredObjectStore,
    head: &'a PartitionHead,
    applied: LogPosition,
    plan: ResumePlan,
}

impl Search<'_> {
    async fn run(&mut self) -> Result<()> {
        for incarnation in prior_archive_incarnations(self.store, self.head).await? {
            if self.plan.point.position >= self.applied
                || self.plan.slots.len() == MAX_RESUMED_SLOTS
            {
                break;
            }
            if let Err(err) = self.scan_incarnation(incarnation).await {
                tracing::warn!(%err, partition = %self.ctx.partition_id, "could not verify prior archive stream");
            }
        }
        Ok(())
    }

    async fn scan_incarnation(&mut self, incarnation: ArchiveIncarnation) -> Result<()> {
        let store = self.store;
        let stream = Arc::new(SlotStream {
            generation: self.head.generation,
            retention_class: self.head.retention_class,
            incarnation,
        });
        let mut discovery = CatalogDiscovery::new(
            self.head.generation,
            &stream.incarnation.node_id,
            stream.incarnation.node_epoch,
        )?;
        let mut replay = None;
        loop {
            let catalog = match discovery.next(store).await? {
                CatalogDiscoveryStep::Catalog(catalog) => catalog,
                CatalogDiscoveryStep::Complete => break,
                CatalogDiscoveryStep::Continue
                | CatalogDiscoveryStep::Invalid { .. }
                | CatalogDiscoveryStep::Missing(_) => continue,
            };
            let reader = if let Some(reader) = &mut replay {
                CatalogReplay::extend_window(reader, &catalog)?;
                reader
            } else {
                let reader = CatalogReplay::open(
                    store,
                    &self.head.partition_id,
                    self.head.retention_class,
                    &catalog,
                    self.plan.point,
                )
                .await?;
                ensure!(
                    reader.generation() == self.head.generation,
                    "archive generation changed during restart search"
                );
                replay.insert(reader)
            };
            if !self.verify_window(reader, &stream).await? {
                break;
            }
        }
        Ok(())
    }

    async fn verify_window(
        &mut self,
        replay: &mut CatalogReplay<'_, impl ObjectStore>,
        stream: &Arc<SlotStream>,
    ) -> Result<bool> {
        let replica = self
            .ctx
            .replica
            .as_ref()
            .context("archive owner has no replica")?;
        loop {
            match replay.next().await? {
                ReplayStep::Entry(entry) => {
                    if entry.position > self.applied
                        || !replica.matches_cached_commit(self.head.epoch, &entry).await
                    {
                        return Ok(false);
                    }
                    if !self
                        .plan
                        .record(stream, replay.slot_sequence(), replay.last_point())
                        || self.plan.point.position == self.applied
                    {
                        return Ok(false);
                    }
                }
                ReplayStep::HistoryPending { .. } | ReplayStep::SegmentEnd { .. } => {
                    tokio::task::yield_now().await;
                }
                ReplayStep::CatalogEnd => return Ok(true),
                ReplayStep::Gap { .. } | ReplayStep::Fenced(_) => return Ok(false),
            }
        }
    }
}
