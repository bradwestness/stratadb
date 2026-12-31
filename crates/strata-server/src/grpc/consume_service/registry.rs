//! Lazy per-`(namespace, keyspace, consumer_group, partition_id)` registry of live
//! [`CompetingDispatcher`] instances with RAII stream worker guards, config conflict checks,
//! serialized DLQ flushing, non-blocking KEDA metrics mirroring, and bounded eviction.

use std::collections::BTreeMap;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use strata_node::feed::{
    CompetingDispatcher, DEFAULT_HANDLER_MAX_ATTEMPTS, DEFAULT_VISIBILITY_TIMEOUT,
    DispatchMetricsSnapshot, DispatchMode, DispatcherConfig,
};
use strata_substrate::{Clock, Env, LogPosition};
use tokio::sync::RwLock;
use tonic::Status;

use crate::grpc::{ServerContext, map_feed_error};

use super::ingest::{
    ingest_partition_into_dispatcher, persist_dead_letter_record, resolve_keyspace_dispatch_policy,
};
pub(crate) use super::managed::{
    DispatcherKey, ManagedDispatcher, RequestedConsumeConfig, WorkerLeaseGuard,
};

/// Default idle eviction timeout for inactive competing-consumer dispatchers with zero workers.
pub(crate) const DEFAULT_DISPATCHER_IDLE_TIMEOUT: Duration = Duration::from_secs(300);

/// Hard upper bound on concurrently resident dispatcher instances per node.
pub(crate) const MAX_DISPATCHER_ENTRIES: usize = 256;

/// Registry of active [`CompetingDispatcher`] instances mounted inside [`ServerContext`].
#[derive(Default)]
pub(crate) struct DispatcherRegistry {
    entries: RwLock<BTreeMap<DispatcherKey, Arc<ManagedDispatcher>>>,
    metrics_mirror: StdMutex<BTreeMap<DispatcherKey, DispatchMetricsSnapshot>>,
}

impl DispatcherRegistry {
    /// Looks up an already-resident dispatcher without creating a new one.
    pub(crate) async fn get_existing(&self, key: &DispatcherKey) -> Option<Arc<ManagedDispatcher>> {
        self.entries.read().await.get(key).cloned()
    }

    /// Opens or attaches to a [`ManagedDispatcher`] and returns an RAII [`WorkerLeaseGuard`]
    /// whose `active_workers` increment happens atomically under the registry lock.
    pub(crate) async fn attach_stream_worker(
        &self,
        ctx: &ServerContext,
        key: &DispatcherKey,
        req_cfg: RequestedConsumeConfig,
    ) -> Result<WorkerLeaseGuard, Status> {
        let managed = self.open_inner(ctx, key, req_cfg, true).await?;
        Ok(WorkerLeaseGuard { managed })
    }

    /// Returns an existing [`ManagedDispatcher`] or opens one for HTTP pull requests.
    pub(crate) async fn get_or_open(
        &self,
        ctx: &ServerContext,
        key: &DispatcherKey,
        req_cfg: RequestedConsumeConfig,
    ) -> Result<Arc<ManagedDispatcher>, Status> {
        self.open_inner(ctx, key, req_cfg, false).await
    }

    async fn open_inner(
        &self,
        ctx: &ServerContext,
        key: &DispatcherKey,
        req_cfg: RequestedConsumeConfig,
        increment_worker: bool,
    ) -> Result<Arc<ManagedDispatcher>, Status> {
        req_cfg.validate()?;
        let now_ns = ctx.env.clock().now().0;
        {
            let guard = self.entries.read().await;
            if let Some(existing) = guard.get(key).cloned() {
                existing.check_config_compat(req_cfg)?;
                existing.touch(now_ns);
                if increment_worker {
                    existing.active_workers.fetch_add(1, Ordering::AcqRel);
                }
                return Ok(existing);
            }
            if guard.len() >= MAX_DISPATCHER_ENTRIES {
                return Err(Status::resource_exhausted(format!(
                    "maximum active competing-consumer dispatchers ({MAX_DISPATCHER_ENTRIES}) reached"
                )));
            }
        }

        // Open object-store state outside the global write lock (avoids stalling other groups).
        let (group_depth, feed_images) =
            resolve_keyspace_dispatch_policy(ctx, &key.namespace, &key.keyspace).await;
        let cfg = DispatcherConfig {
            mode: req_cfg.mode.unwrap_or(DispatchMode::KeySticky),
            group_depth,
            visibility_timeout: if req_cfg.visibility_timeout_ms == 0 {
                DEFAULT_VISIBILITY_TIMEOUT
            } else {
                Duration::from_millis(u64::from(req_cfg.visibility_timeout_ms))
            },
            max_delivery_attempts: if req_cfg.max_delivery_attempts == 0 {
                DEFAULT_HANDLER_MAX_ATTEMPTS
            } else {
                req_cfg.max_delivery_attempts
            },
            feed_images,
            ..DispatcherConfig::default()
        };
        let opened = CompetingDispatcher::open(
            ctx.env.primary_store(),
            ctx.generation(),
            &key.namespace,
            &key.keyspace,
            &key.consumer_group,
            &key.partition_id,
            cfg,
        )
        .await
        .map_err(|e| map_feed_error(&e))?;

        let mut guard = self.entries.write().await;
        if let Some(existing) = guard.get(key).cloned() {
            existing.check_config_compat(req_cfg)?;
            existing.touch(now_ns);
            if increment_worker {
                existing.active_workers.fetch_add(1, Ordering::AcqRel);
            }
            return Ok(existing);
        }
        if guard.len() >= MAX_DISPATCHER_ENTRIES {
            return Err(Status::resource_exhausted(format!(
                "maximum active competing-consumer dispatchers ({MAX_DISPATCHER_ENTRIES}) reached"
            )));
        }
        let managed = Arc::new(ManagedDispatcher::new(opened, now_ns));
        if increment_worker {
            managed.active_workers.fetch_add(1, Ordering::AcqRel);
        }
        guard.insert(key.clone(), Arc::clone(&managed));
        Ok(managed)
    }

    /// Ingests newly committed records, flushes pending DLQ records durably under a per-dispatcher
    /// flush lock, persists dirty window state, and refreshes the non-blocking KEDA metrics mirror.
    pub(crate) async fn refresh_and_flush_dlq(
        &self,
        ctx: &ServerContext,
        key: &DispatcherKey,
        managed: &ManagedDispatcher,
    ) -> Result<DispatchMetricsSnapshot, Status> {
        let meta = {
            let mut disp = managed.dispatcher.lock().await;
            let meta = ingest_partition_into_dispatcher(ctx, key, &mut disp).await?;
            let _ = disp.reclaim_expired(ctx.env.clock().now());
            meta
        };
        managed.record_tip(meta.epoch, meta.tip);
        self.flush_pending_dlq(ctx, key, managed).await?;

        let snap = {
            let mut disp = managed.dispatcher.lock().await;
            let _ = disp
                .persist(ctx.env.primary_store())
                .await
                .map_err(|e| map_feed_error(&e))?;
            disp.metrics(meta.tip)
        };
        managed.touch(ctx.env.clock().now().0);
        self.update_metrics_mirror(key, snap);
        Ok(snap)
    }

    /// Serializes durable DLQ writes for `managed` before advancing ack bits via
    /// `confirm_dead_lettered`.
    pub(crate) async fn flush_pending_dlq(
        &self,
        ctx: &ServerContext,
        key: &DispatcherKey,
        managed: &ManagedDispatcher,
    ) -> Result<(), Status> {
        let _dlq_guard = managed.dlq_flush_lock.lock().await;
        let pending = {
            let disp = managed.dispatcher.lock().await;
            disp.pending_dead_letters()
        };
        for dl in pending {
            persist_dead_letter_record(ctx, key, &dl).await?;
            let mut disp = managed.dispatcher.lock().await;
            let _ = disp
                .confirm_dead_lettered(dl.record_id)
                .map_err(|e| map_feed_error(&e))?;
        }
        Ok(())
    }

    /// Persists dirty window state and refreshes the KEDA metrics mirror for one dispatcher.
    pub(crate) async fn persist_and_record_metrics(
        &self,
        ctx: &ServerContext,
        key: &DispatcherKey,
        managed: &ManagedDispatcher,
        tip: LogPosition,
    ) -> Result<DispatchMetricsSnapshot, Status> {
        let mut disp = managed.dispatcher.lock().await;
        let _ = disp
            .persist(ctx.env.primary_store())
            .await
            .map_err(|e| map_feed_error(&e))?;
        let effective_tip = tip.max(managed.last_known_tip());
        let snap = disp.metrics(effective_tip);
        drop(disp);
        self.update_metrics_mirror(key, snap);
        Ok(snap)
    }

    /// Wakes all active `Consume` streams (e.g., when `DrainNode` marks the node draining).
    pub(crate) async fn notify_all(&self) {
        let list: Vec<Arc<ManagedDispatcher>> =
            self.entries.read().await.values().cloned().collect();
        for managed in list {
            managed.notify.notify_waiters();
        }
    }

    /// Flushes all dirty competing-consumer dispatcher checkpoints to object storage.
    pub(crate) async fn flush_all(&self, ctx: &ServerContext) -> Result<(), Status> {
        let snapshot: Vec<(DispatcherKey, Arc<ManagedDispatcher>)> = self
            .entries
            .read()
            .await
            .iter()
            .map(|(k, v)| (k.clone(), Arc::clone(v)))
            .collect();
        let mut first_err: Option<Status> = None;
        for (key, managed) in snapshot {
            if let Err(err) = self.flush_pending_dlq(ctx, &key, &managed).await
                && first_err.is_none()
            {
                first_err = Some(err);
            }
            let mut disp = managed.dispatcher.lock().await;
            if let Err(err) = disp.persist(ctx.env.primary_store()).await {
                let st = map_feed_error(&err);
                tracing::warn!(
                    partition_id = %key.partition_id,
                    consumer_group = %key.consumer_group,
                    error = %st,
                    "failed to flush competing-consumer dispatcher state"
                );
                if first_err.is_none() {
                    first_err = Some(st);
                }
            }
        }
        match first_err {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }

    /// Evicts all dispatchers matching a partition (called after handoff or partition removal).
    pub(crate) async fn evict_partition(&self, partition_id: &str) {
        let mut guard = self.entries.write().await;
        guard.retain(|k, m| {
            let remove = k.partition_id == partition_id;
            if remove {
                m.notify.notify_waiters();
            }
            !remove
        });
        if let Ok(mut mirror) = self.metrics_mirror.lock() {
            mirror.retain(|k, _| k.partition_id != partition_id);
        }
    }

    /// Evicts all dispatchers matching a dropped consumer group.
    pub(crate) async fn evict_consumer(&self, namespace: &str, keyspace: &str, group: &str) {
        let mut guard = self.entries.write().await;
        guard.retain(|k, m| {
            let remove =
                k.namespace == namespace && k.keyspace == keyspace && k.consumer_group == group;
            if remove {
                m.notify.notify_waiters();
            }
            !remove
        });
        if let Ok(mut mirror) = self.metrics_mirror.lock() {
            mirror.retain(|k, _| {
                !(k.namespace == namespace && k.keyspace == keyspace && k.consumer_group == group)
            });
        }
    }

    /// Flushes and evicts truly idle dispatchers with zero active workers, zero in-flight
    /// leases, and zero pending DLQ items older than `idle_timeout`.
    pub(crate) async fn evict_idle(&self, ctx: &ServerContext, idle_timeout: Duration) -> usize {
        let now_ns = ctx.env.clock().now().0;
        let cutoff_ns = u64::try_from(idle_timeout.as_nanos()).unwrap_or(u64::MAX);
        let candidates: Vec<(DispatcherKey, Arc<ManagedDispatcher>)> = self
            .entries
            .read()
            .await
            .iter()
            .filter(|(_, m)| {
                m.active_workers.load(Ordering::Acquire) == 0
                    && now_ns.saturating_sub(m.last_activity_ns.load(Ordering::Relaxed))
                        >= cutoff_ns
            })
            .map(|(k, v)| (k.clone(), Arc::clone(v)))
            .collect();

        let mut evicted = 0usize;
        for (key, managed) in candidates {
            let persisted_ok = {
                let mut disp = managed.dispatcher.lock().await;
                disp.persist(ctx.env.primary_store()).await.is_ok()
            };
            if !persisted_ok {
                continue;
            }
            let recheck_now = ctx.env.clock().now().0;
            let mut guard = self.entries.write().await;
            let can_remove = guard.get(&key).is_some_and(|cur| {
                if !Arc::ptr_eq(cur, &managed)
                    || cur.active_workers.load(Ordering::Acquire) != 0
                    || recheck_now.saturating_sub(cur.last_activity_ns.load(Ordering::Relaxed))
                        < cutoff_ns
                {
                    return false;
                }
                cur.dispatcher.try_lock().is_ok_and(|d| {
                    let m = d.metrics(cur.last_known_tip());
                    m.in_flight == 0 && m.pending_dead_letters == 0
                })
            });
            if can_remove {
                guard.remove(&key);
                if let Ok(mut mirror) = self.metrics_mirror.lock() {
                    mirror.remove(&key);
                }
                evicted += 1;
            }
        }
        evicted
    }

    /// Non-blocking snapshot of all active KEDA consumer lag/in-flight/DLQ gauges.
    #[must_use]
    pub(crate) fn snapshot_metrics_nonblocking(
        &self,
    ) -> Vec<(DispatcherKey, DispatchMetricsSnapshot)> {
        self.metrics_mirror
            .lock()
            .map_or_default(|m| m.iter().map(|(k, v)| (k.clone(), *v)).collect())
    }

    pub(crate) fn update_metrics_mirror(&self, key: &DispatcherKey, snap: DispatchMetricsSnapshot) {
        if let Ok(mut mirror) = self.metrics_mirror.lock() {
            mirror.insert(key.clone(), snap);
        }
    }
}
