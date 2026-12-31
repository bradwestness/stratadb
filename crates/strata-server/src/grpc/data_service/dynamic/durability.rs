//! Pre-commit archive durability admission, A5 progress tracking, and post-commit confirmation
//! for dynamic `Full`-profile partitions (`C1`).

use std::time::Duration;

use strata_node::TierProfile;
use strata_node::doc::{DocumentVersion, PartitionDocumentStore};
use strata_node::repl::PartitionOwner;
use strata_proto::v1;
use strata_substrate::{Clock, Env};
use tokio::sync::{MutexGuard, SemaphorePermit, watch};
use tokio::time::Instant;
use tonic::Status;

use crate::archive_runtime::durability::{
    ArchiveDurability, DEGRADED_WAIT_LIMIT, PartitionArchiveTarget,
};
use crate::grpc::ServerContext;
use crate::grpc::partitions::MountedPartition;
use crate::grpc::status::degraded_archive_unavailable;

use super::lock_dynamic_store_or_shutdown;

pub(in crate::grpc::data_service) struct DynamicArchiveAdmission<'a> {
    requested: bool,
    degraded: bool,
    permit: Option<SemaphorePermit<'a>>,
    started: Instant,
}

impl DynamicArchiveAdmission<'_> {
    pub(in crate::grpc::data_service) fn admit_chunk(
        ctx: &ServerContext,
        part: &MountedPartition,
        owner: &PartitionOwner,
    ) -> bool {
        if !ctx.require_degraded_archive || !owner.head().degraded {
            return true;
        }
        part.full_archive_durability()
            .is_some_and(|d| d.accepts_degraded_writes())
    }

    pub(in crate::grpc::data_service) fn observe_post_write(
        &mut self,
        ctx: &ServerContext,
        part: &MountedPartition,
        owner: &PartitionOwner,
    ) {
        record_dynamic_a5_progress(ctx, part, owner);
        if ctx.require_degraded_archive && owner.head().degraded {
            self.degraded = true;
        }
    }
}

pub(super) fn record_dynamic_a5_progress(
    ctx: &ServerContext,
    part: &MountedPartition,
    owner: &PartitionOwner,
) {
    let Some(tracker) = part.full_archive_durability() else {
        return;
    };
    if ctx.require_degraded_archive
        && let Some((attempt, started)) = owner.a5_attempt()
    {
        let age = Duration::from_nanos(ctx.env.clock().now().0.saturating_sub(started.0));
        let deadline =
            Instant::from_std(std::time::Instant::now()) + DEGRADED_WAIT_LIMIT.saturating_sub(age);
        tracker.record_degraded_commit(attempt, deadline);
    }
}

/// Locks a dynamic `Full` partition's document store, evaluates backpressure, and enforces
/// pre-commit archive admission BEFORE appending any mutation (`C1`).
pub(in crate::grpc::data_service) async fn lock_and_admit_dynamic_full<'a>(
    ctx: &ServerContext,
    part: &'a MountedPartition,
    durability: v1::Durability,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<
    (
        MutexGuard<'a, PartitionDocumentStore>,
        DynamicArchiveAdmission<'a>,
    ),
    Status,
> {
    let store = lock_dynamic_store_or_shutdown(ctx, part, shutdown_rx).await?;
    if let Some((delay_ms, signal)) = ctx.check_write_backpressure(&store).retry_after() {
        return Err(crate::grpc::status::backpressure_status(delay_ms, signal));
    }
    let admission = admit_dynamic_full_write(ctx, part, &store, durability)?;
    Ok((store, admission))
}

fn admit_dynamic_full_write<'a>(
    ctx: &ServerContext,
    part: &'a MountedPartition,
    store: &PartitionDocumentStore,
    durability: v1::Durability,
) -> Result<DynamicArchiveAdmission<'a>, Status> {
    let owner = store.owner();
    record_dynamic_a5_progress(ctx, part, owner);
    let head = owner.head();
    let requested = durability == v1::Durability::Archived;
    let degraded =
        ctx.require_degraded_archive && head.tier_profile == TierProfile::Full && head.degraded;
    if requested {
        ArchiveDurability::check_profile(head.tier_profile)?;
    }
    let permit = if requested || degraded {
        let tracker = part
            .full_archive_durability()
            .ok_or_else(|| Status::unavailable("partition archive durability unavailable"))?;
        let permit = tracker.admit()?;
        if ctx.is_shutting_down() {
            return Err(Status::unavailable("server shutting down"));
        }
        if degraded && !tracker.accepts_degraded_writes() {
            return Err(degraded_archive_unavailable());
        }
        if requested && !degraded && !tracker.accepts_new_writes() {
            return Err(Status::unavailable(
                "archive durability unavailable: uploader not accepting writes",
            ));
        }
        Some(permit)
    } else {
        None
    };
    Ok(DynamicArchiveAdmission {
        requested,
        degraded,
        permit,
        started: Instant::now(),
    })
}

pub(in crate::grpc::data_service) async fn confirm_dynamic_full_durability(
    ctx: &ServerContext,
    part: &MountedPartition,
    mut admission: DynamicArchiveAdmission<'_>,
    version: Option<DocumentVersion>,
) -> Result<i32, Status> {
    if !admission.requested && !admission.degraded {
        return Ok(v1::Durability::Replicated as i32);
    }
    let Some((env, replica, _)) = part.as_full() else {
        return Err(Status::internal("unexpected dynamic partition backend"));
    };
    let tracker = part
        .full_archive_durability()
        .ok_or_else(|| Status::unavailable("partition archive durability unavailable"))?;
    let log = env
        .log_device()
        .ok_or_else(|| Status::unavailable("partition log device unavailable"))?;
    if admission.permit.is_none() {
        admission.permit = Some(tracker.admit()?);
    }
    if let Some(ver) = version {
        tracker
            .wait_for_partition(
                ctx,
                PartitionArchiveTarget {
                    partition_id: &part.partition_id,
                    replica,
                    log,
                },
                ver,
                admission.started,
                admission.degraded,
            )
            .await?;
    }
    Ok(v1::Durability::Archived as i32)
}
