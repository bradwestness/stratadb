//! Control-plane operational helpers on [`ServerContext`]: liveness draining propagation,
//! test hooks, zero-seed peer discovery refresh, DR mirroring, membership reconciliation,
//! failover trigger, expiry sweep, and idle consumer cleanup.

use std::num::NonZeroU64;
use std::sync::Arc;

use anyhow::Result;
use strata_node::catalog::{
    DEFAULT_CONSUMER_GROUP_TTL_MS, KeyspaceState, deadletter_keyspace_name, is_internal_keyspace,
    lease_keyspace_name, list_all_keyspace_schemas, sweep_idle_consumers,
};
use strata_node::coord::{LivenessRenewer, LivenessTracker, StormGuard};
use strata_node::dr::{MirrorFlushReport, ReplicaSyncReport, StandbyReplicaStatus};
use strata_node::repl::{ReconfigAction, ReconfigPolicy};
use strata_substrate::{Clock, Env};
use tokio::sync::Mutex;

use crate::observability::PartitionMetricsSnapshot;
use crate::observability::prometheus::sample_store_nonblocking;
use crate::runtime::{
    discovery_runtime, dr_runtime, expiry_runtime, repl_runtime, replica_runtime,
};

use super::ServerContext;
use super::test_control::TestHooksState;

impl ServerContext {
    /// Returns this node's active cluster generation (`dr_config.generation`, default `1`).
    #[must_use]
    pub(crate) const fn generation(&self) -> NonZeroU64 {
        self.dr_config.generation
    }
    /// Attaches the node's shared [`LivenessRenewer`] so `DrainNode` publishes draining status
    /// immediately to `cluster/nodes/{node_id}`.
    pub(crate) async fn attach_liveness_renewer(&self, renewer: Arc<Mutex<LivenessRenewer>>) {
        *self.liveness_renewer.write().await = Some(renewer);
    }

    /// Updates `capabilities.draining` on the shared [`LivenessRenewer`] and publishes an
    /// immediate liveness renewal to object storage if attached, rolling back on failure.
    pub(crate) async fn publish_draining_liveness(&self, draining: bool) -> Result<()> {
        let maybe_renewer = self.liveness_renewer.read().await.clone();
        if let Some(renewer) = maybe_renewer {
            let mut guard = renewer.lock().await;
            let previous = guard.is_draining();
            guard.set_draining(draining);
            if let Err(err) = guard.renew(self.env.as_ref()).await {
                guard.set_draining(previous);
                return Err(err.into());
            }
        }
        Ok(())
    }

    /// Attaches conformance [`TestHooksState`] to this server context.
    pub fn attach_test_hooks(&self, hooks: TestHooksState) {
        let mut guard = self
            .test_hooks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *guard = Some(hooks);
    }

    /// Returns a cloned handle to attached [`TestHooksState`], if mounted.
    #[must_use]
    pub fn test_hooks(&self) -> Option<TestHooksState> {
        self.test_hooks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// Returns `true` if `peer_node_id` is currently severed by a `TestControl::CutPeerLink` hook.
    #[must_use]
    pub fn is_peer_cut(&self, peer_node_id: &str) -> bool {
        self.test_hooks()
            .is_some_and(|hooks| hooks.snapshot().cut_peers.contains(peer_node_id))
    }

    /// Runs one deterministic zero-seed peer discovery pass from `cluster/nodes/*`.
    pub async fn refresh_discovered_peers_once(&self) -> Result<usize> {
        discovery_runtime::refresh_peers_once(self).await
    }

    /// Runs one deterministic DR mirroring pass to `[substrate.secondary]`, if configured.
    pub async fn run_dr_mirror_once(&self) -> Result<Option<MirrorFlushReport>> {
        dr_runtime::mirror_once(self).await
    }

    /// Returns `true` when this node is running in strictly read-only cross-region replica mode.
    #[must_use]
    pub const fn is_read_replica(&self) -> bool {
        self.read_replica.is_some()
    }

    /// Runs one deterministic read-only sync pass on the cross-region standby replica, if mounted.
    pub async fn sync_read_replica_once(&self) -> Result<Option<ReplicaSyncReport>> {
        replica_runtime::sync_read_replica_once(self).await
    }

    /// Returns the current cross-region standby replica status and lag telemetry, if mounted.
    pub async fn read_replica_status(&self) -> Option<StandbyReplicaStatus> {
        let replica = self.read_replica.as_ref()?.read().await;
        Some(replica.status(self.env.clock().wall().0))
    }

    /// Runs one deterministic replication membership reconciliation pass on the primary owner.
    pub async fn run_membership_reconcile_once(
        &self,
        policy: &ReconfigPolicy,
    ) -> Result<ReconfigAction> {
        repl_runtime::reconcile_membership_once(self, policy).await
    }

    /// Runs one standard RF=2/RF=3 failover attempt on a non-owner replica.
    pub async fn try_standard_failover_once(
        &self,
        tracker: &mut LivenessTracker,
        storm_guard: &mut StormGuard,
    ) -> Result<bool> {
        repl_runtime::try_standard_failover_once(
            self,
            tracker,
            storm_guard,
            self.configured_group_depth,
        )
        .await
    }

    /// Runs one TTL expiry sweep across the primary partition and all dynamically mounted
    /// partitions, returning the total number of expired documents deleted.
    pub async fn run_expiry_sweep_all_once(&self) -> Result<u64> {
        expiry_runtime::sweep_all_once(self).await
    }

    /// Folds dirty stateless `oblog` overlays into SST manifests across all mounted stateless
    /// partitions on this node, returning the number of partitions folded.
    pub async fn run_stateless_fold_once(&self, force: bool) -> Result<usize> {
        crate::runtime::oblog_runtime::fold_all_stateless_once(self, force).await
    }

    /// Evaluates locally owned catalog partitions against `policy` and auto-splits hot
    /// partitions, assigning right children to least-loaded live peers.
    pub async fn run_auto_split_once(
        &self,
        policy: &strata_node::ops::AutoSplitPolicy,
    ) -> Result<Vec<String>> {
        crate::runtime::elasticity_runtime::run_auto_split_once(self, policy).await
    }

    /// Adopts any catalog partitions assigned to this node that are not yet mounted locally.
    pub async fn adopt_assigned_partitions_once(&self) -> Result<usize> {
        crate::runtime::elasticity_runtime::adopt_assigned_partitions_once(self).await
    }

    /// Runs one decentralized rebalance pass (`plan_rebalance`) handing off imbalanced partitions
    /// currently owned by this node to the idlest live peer.
    pub async fn run_rebalance_once(
        &self,
        min_imbalance_delta: usize,
    ) -> Result<Option<strata_node::ops::RebalancePlan>> {
        crate::runtime::elasticity_runtime::run_rebalance_once(self, min_imbalance_delta).await
    }

    /// Runs one stateless failover watchdog pass taking over orphaned dead-pod partitions where
    /// this node is highest-priority according to `select_oblog_takeover_order`.
    pub async fn run_stateless_failover_once(&self) -> Result<Vec<String>> {
        crate::runtime::elasticity_runtime::run_stateless_failover_once(self).await
    }

    /// Runs idle consumer cleanup across all active catalog keyspaces using the default
    /// `DEFAULT_CONSUMER_GROUP_TTL_MS`, unmounting internal lease/dead-letter keyspaces for
    /// dropped groups and returning the total number of dropped consumer groups.
    pub async fn run_consumer_cleanup_once(&self) -> Result<u64> {
        self.run_consumer_cleanup_with_ttl(DEFAULT_CONSUMER_GROUP_TTL_MS)
            .await
    }

    /// Runs idle consumer cleanup across all active catalog keyspaces with an explicit idle TTL
    /// (`0` disables cleanup), unmounting internal keyspaces for any dropped groups.
    pub async fn run_consumer_cleanup_with_ttl(&self, consumer_group_ttl_ms: u64) -> Result<u64> {
        let generation = self.generation();
        let schemas = list_all_keyspace_schemas(self.env.primary_store(), generation).await?;
        let mut total_dropped = 0_u64;
        let mut first_err: Option<anyhow::Error> = None;
        for schema in schemas {
            if schema.state != KeyspaceState::Active || is_internal_keyspace(&schema.keyspace) {
                continue;
            }
            let dropped = match sweep_idle_consumers(
                self.env.as_ref(),
                generation,
                &schema.namespace,
                &schema.keyspace,
                consumer_group_ttl_ms,
            )
            .await
            {
                Ok(dropped) => dropped,
                Err(err) => {
                    tracing::warn!(
                        namespace = %schema.namespace,
                        keyspace = %schema.keyspace,
                        error = %err,
                        "idle consumer cleanup failed for keyspace"
                    );
                    if first_err.is_none() {
                        first_err = Some(err.into());
                    }
                    continue;
                }
            };
            for consumer in &dropped {
                let lease_ks = lease_keyspace_name(&schema.keyspace, consumer);
                let dl_ks = deadletter_keyspace_name(&schema.keyspace, consumer);
                self.unmount_internal_keyspace(&schema.namespace, &lease_ks)
                    .await;
                self.unmount_internal_keyspace(&schema.namespace, &dl_ks)
                    .await;
            }
            total_dropped = total_dropped.saturating_add(dropped.len() as u64);
        }
        if total_dropped == 0
            && let Some(err) = first_err
        {
            return Err(err);
        }
        Ok(total_dropped)
    }

    /// Unmounts an internal keyspace (such as `{ks}.leases.{c}` or `{ks}.deadletter.{c}`)
    /// only if it is actually absent or non-active in object storage, preventing races with a
    /// concurrent `EnsureConsumer` recreating the group.
    pub(crate) async fn unmount_internal_keyspace(&self, namespace: &str, keyspace: &str) {
        if self
            .partitions
            .unmount_keyspace_if_absent(self, namespace, keyspace)
            .await
        {
            self.index_schemas.remove(namespace, keyspace);
        }
    }

    /// Physically purges any soft-dropped keyspaces past `purge_after_ms` and unmounts them.
    pub async fn run_keyspace_purge_once(
        &self,
    ) -> Result<strata_node::catalog::PurgeReport, strata_node::catalog::CatalogError> {
        self.partitions.purge_expired_keyspaces(self).await
    }

    pub(super) fn push_external_wall_to_owners(
        &self,
        wall_us: u64,
        now: strata_substrate::MonoTime,
    ) {
        if let Ok(store_guard) = self.store.try_read()
            && let Some(owner_store) = store_guard.as_ref()
            && let Ok(mut store) = owner_store.try_lock()
        {
            self.flush_pending_external_wall(&mut store);
        }
        if let Ok(stateless_guard) = self.stateless.try_read()
            && let Some(rt) = stateless_guard.as_ref()
            && let Ok(mut owner) = rt.owner.try_lock()
        {
            owner.observe_external_wall(wall_us, now);
        }
        for part in self.partitions.list_all_active_nonblocking() {
            if let Some(rt) = part.as_stateless()
                && let Ok(mut owner) = rt.owner.try_lock()
            {
                owner.observe_external_wall(wall_us, now);
            }
        }
    }

    /// Captures non-blocking runtime gauges for the bootstrap partition and every dynamically
    /// mounted catalog/split partition without ever blocking on a data-plane store mutex.
    #[must_use]
    pub fn snapshot_partition_metrics_nonblocking(&self) -> Vec<PartitionMetricsSnapshot> {
        let mut out = Vec::new();
        let primary = self.sample_primary_partition_nonblocking();
        out.push(primary);
        for part in self.partitions.list_all_active_nonblocking() {
            if part.partition_id == self.partition_id {
                continue;
            }
            if let Some((_, _, store_arc)) = part.as_full()
                && let Some(snap) = sample_store_nonblocking(part.partition_id.clone(), store_arc)
            {
                out.push(snap);
            } else if let Some(rt) = part.as_stateless()
                && let Ok(owner) = rt.owner.try_lock()
            {
                let head = owner.head();
                out.push(PartitionMetricsSnapshot {
                    partition_id: part.partition_id.clone(),
                    degraded: head.degraded,
                    epoch: head.epoch.0,
                    replicas: u64::try_from(head.replicas.len()).unwrap_or(1),
                    memtable_bytes: owner.overlay_bytes() as u64,
                    fold_lag_entries: owner.overlay_len() as u64,
                    clock_skew_clamps: owner.hlc().skew_clamps(),
                });
            }
        }
        out
    }

    fn sample_primary_partition_nonblocking(&self) -> PartitionMetricsSnapshot {
        if let Ok(slot) = self.store.try_read()
            && let Some(store_arc) = slot.as_ref()
            && let Some(snap) = sample_store_nonblocking(self.partition_id.clone(), store_arc)
        {
            self.record_memtable_bytes(snap.memtable_bytes);
            self.metrics.update_primary_partition(
                snap.degraded,
                snap.epoch,
                snap.replicas,
                snap.fold_lag_entries,
            );
            self.metrics
                .set_primary_clock_skew_clamps(snap.clock_skew_clamps);
            return snap;
        }
        if let Ok(stateless) = self.stateless.try_read()
            && let Some(rt) = stateless.as_ref()
            && let Ok(owner) = rt.owner.try_lock()
        {
            let head = owner.head();
            let replicas = u64::try_from(head.replicas.len()).unwrap_or(1);
            let overlay_bytes = owner.overlay_bytes() as u64;
            let overlay_len = owner.overlay_len() as u64;
            let clamps = owner.hlc().skew_clamps();
            self.record_memtable_bytes(overlay_bytes);
            self.metrics.update_primary_partition(
                head.degraded,
                head.epoch.0,
                replicas,
                overlay_len,
            );
            self.metrics.set_primary_clock_skew_clamps(clamps);
            return PartitionMetricsSnapshot {
                partition_id: self.partition_id.clone(),
                degraded: head.degraded,
                epoch: head.epoch.0,
                replicas,
                memtable_bytes: overlay_bytes,
                fold_lag_entries: overlay_len,
                clock_skew_clamps: clamps,
            };
        }
        let (degraded, epoch, replicas, fold_lag_entries) = self.metrics.primary_partition_cached();
        PartitionMetricsSnapshot {
            partition_id: self.partition_id.clone(),
            degraded,
            epoch,
            replicas,
            memtable_bytes: self.memtable_bytes_nonblocking(),
            fold_lag_entries,
            clock_skew_clamps: self.metrics.primary_clock_skew_clamps(),
        }
    }

    /// Returns `(upload_lag_ms, retained_journal_bytes)` for metrics exposition.
    #[must_use]
    pub fn backpressure_gauges(&self) -> (u64, u64) {
        self.backpressure.snapshot_gauges()
    }

    /// Flushes any deferred external wall-clock sample into `store`'s bounded HLC (`H1`).
    pub(crate) fn flush_pending_external_wall(
        &self,
        store: &mut strata_node::doc::PartitionDocumentStore,
    ) {
        let sample = {
            let mut pending = self
                .pending_external_wall
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            pending.take()
        };
        if let Some((wall_us, now)) = sample {
            store.observe_external_wall_at(wall_us, now);
        }
    }

    /// Applies the latest external wall-clock sample (if any) to a stateless `OblogOwner`'s HLC.
    pub(crate) fn observe_pending_external_wall_on_oblog(
        &self,
        owner: &mut strata_node::oblog::OblogOwner,
    ) {
        let sample = *self
            .pending_external_wall
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some((wall_us, now)) = sample {
            owner.observe_external_wall(wall_us, now);
        }
    }

    /// Reconciles remote `memory-object` warm follower `PeerReplication::Follow` streams once.
    pub async fn reconcile_warm_followers_once(self: &Arc<Self>) -> anyhow::Result<usize> {
        crate::runtime::warm_follower_runtime::reconcile_warm_followers_once(self).await
    }

    /// Returns the number of remote partitions currently mounted as warm followers on this pod.
    pub async fn warm_follower_count(&self) -> usize {
        self.warm_followers.mounted_count().await
    }

    /// Returns the number of remote warm followers with an active connected `Follow` stream.
    pub async fn ready_warm_follower_count(&self) -> usize {
        self.warm_followers.ready_partition_ids().await.len()
    }

    /// Runs one SST fold/compaction pass across all dynamically mounted `Full` partitions.
    pub async fn run_dynamic_full_maintenance_once(&self, force_fold: bool) -> Result<usize> {
        crate::runtime::dynamic_full_runtime::run_dynamic_full_maintenance_once(self, force_fold)
            .await
    }

    /// Runs one commit-heartbeat broadcast + passive replica read-view sync pass for dynamic `Full` partitions.
    pub async fn sync_dynamic_replicas_once(&self, refresh_sst_base: bool) {
        crate::runtime::dynamic_full_runtime::sync_dynamic_replicas_once(self, refresh_sst_base)
            .await;
    }

    /// Publishes the node's live degraded RF-1 partition list to `LivenessRenewer::set_degraded_owned`.
    pub async fn sync_degraded_owned_liveness(&self) {
        crate::runtime::repl_runtime::sync_degraded_owned_liveness(self).await;
    }

    /// Scans all cluster partitions owned by expired peers via [`strata_node::coord::ArchiveTakeoverScan`].
    pub async fn scan_cluster_archive_takeover_candidates(
        &self,
        tracker: &mut LivenessTracker,
    ) -> Result<Vec<strata_node::coord::PartitionHead>> {
        crate::runtime::repl_runtime::scan_cluster_archive_takeover_candidates(self, tracker).await
    }
}
