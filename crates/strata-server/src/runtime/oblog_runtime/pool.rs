//! Node-wide pool of stateless [`SegmentUploader`] tasks multiplexed by archive stream scope.
//!
//! All `ArchivePartition::Canonical` (16-hex-digit) partitions on a node share the node-wide
//! archive stream (`gen-{g}/segments/{class}/{node}/{incarnation}/{seq:012}.stsg`), while `p0`
//! and named partitions each have their own stream. Pooling uploaders per stream key both
//! prevents `AlreadyExists` collisions across canonical partitions or same-boot profile switches
//! and multiplexes multi-partition writes onto one object-store PUT stream (`O1`).

use std::collections::BTreeMap;
use std::num::NonZeroU64;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use anyhow::{Context, Result};
use strata_node::archive::{ArchivePartition, SegmentUploader, UploadHandle, UploaderConfig};
use strata_node::coord::RetentionClass;
use strata_node::oblog::OblogConfig;
use tokio::sync::Mutex;
use tokio::task::JoinHandle;

use crate::grpc::ServerContext;

const UPLOADER_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum StreamScopeKey {
    Canonical,
    P0,
    Named(String),
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct OblogStreamKey {
    generation: u64,
    retention_class: RetentionClass,
    incarnation: u64,
    scope: StreamScopeKey,
}

struct PooledUploader {
    handle: UploadHandle,
    task: JoinHandle<Result<()>>,
}

/// Shared pool of stateless [`SegmentUploader`] workers owned by [`ServerContext`].
#[derive(Default)]
pub(crate) struct OblogUploaderPool {
    acquire_lock: Mutex<()>,
    entries: StdMutex<BTreeMap<OblogStreamKey, PooledUploader>>,
}

impl OblogUploaderPool {
    /// Returns a cloned [`UploadHandle`] for the archive stream covering `partition_id`,
    /// spawning (or resuming) the underlying [`SegmentUploader`] if not already running.
    pub(crate) async fn acquire(
        &self,
        ctx: &ServerContext,
        generation: NonZeroU64,
        incarnation: NonZeroU64,
        partition_id: &str,
        config: OblogConfig,
    ) -> Result<UploadHandle> {
        let partition = ArchivePartition::parse(partition_id)
            .ok_or_else(|| anyhow::anyhow!("invalid partition id {partition_id}"))?;
        let (scope_key, archive_scope) = match partition {
            ArchivePartition::Canonical(_) => (StreamScopeKey::Canonical, None),
            ArchivePartition::P0 => (StreamScopeKey::P0, Some(ArchivePartition::P0)),
            ArchivePartition::Named(name) => (
                StreamScopeKey::Named(partition_id.to_owned()),
                Some(ArchivePartition::Named(name)),
            ),
        };
        let key = OblogStreamKey {
            generation: generation.get(),
            retention_class: config.retention_class,
            incarnation: incarnation.get(),
            scope: scope_key,
        };

        if archive_scope.is_none()
            && ctx.archive_source.read().await.is_some()
            && matches!(
                ArchivePartition::parse(&ctx.partition_id),
                Some(ArchivePartition::Canonical(_))
            )
            && partition_id != ctx.partition_id
        {
            anyhow::bail!(
                "cannot co-locate canonical stateless partition {partition_id} with active Full canonical archive stream {}",
                ctx.partition_id
            );
        }

        let _guard = self.acquire_lock.lock().await;
        if let Some(handle) = self.live_handle(&key) {
            return Ok(handle);
        }

        config
            .validate()
            .with_context(|| format!("validate oblog config for {partition_id}"))?;
        let uploader_cfg = UploaderConfig {
            generation: generation.get(),
            retention_class: config.retention_class,
            node_id: ctx.node_id.clone(),
            node_epoch: incarnation.get(),
            flush_tick: config.flush_tick,
            max_in_flight: config.max_in_flight,
        };
        let (handle, uploader) =
            SegmentUploader::resume(Arc::clone(&ctx.env), uploader_cfg, archive_scope)
                .await
                .with_context(|| format!("resume/spawn stateless uploader for {partition_id}"))?;
        let task = tokio::spawn(async move { uploader.run().await.map_err(anyhow::Error::from) });
        let cloned = handle.clone();
        self.entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(key, PooledUploader { handle, task });
        Ok(cloned)
    }

    fn live_handle(&self, key: &OblogStreamKey) -> Option<UploadHandle> {
        let mut guard = self
            .entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(entry) = guard.get(key) {
            if !entry.task.is_finished() {
                return Some(entry.handle.clone());
            }
            guard.remove(key);
        }
        None
    }

    /// Gracefully flushes and joins all pooled stateless uploaders after owners have dropped
    /// their [`UploadHandle`]s during node shutdown.
    pub(crate) async fn shutdown_all(&self) {
        let drained: Vec<PooledUploader> = {
            let mut guard = self
                .entries
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            std::mem::take(&mut *guard).into_values().collect()
        };
        let mut tasks = Vec::with_capacity(drained.len());
        for entry in drained {
            drop(entry.handle);
            tasks.push(entry.task);
        }
        for mut task in tasks {
            if tokio::time::timeout(UPLOADER_SHUTDOWN_TIMEOUT, &mut task)
                .await
                .is_err()
            {
                task.abort();
                let _ = task.await;
            }
        }
    }

    /// Synchronously aborts any remaining pooled uploader tasks on `Drop`.
    pub(crate) fn abort_all_sync(&self) {
        if let Ok(mut guard) = self.entries.lock() {
            for entry in std::mem::take(&mut *guard).into_values() {
                entry.task.abort();
            }
        }
    }
}
