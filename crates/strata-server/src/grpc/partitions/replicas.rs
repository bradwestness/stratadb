//! Passive (non-owner) dynamic `Full`-profile replica mounts inside [`PartitionRegistry`].
//!
//! Allows any node in a multi-zone `Full` cluster to serve peer replication (`Append`, `Probe`,
//! `ReadIndex`, `FetchLog`, `Heartbeat`), serve local `EVENTUAL` reads via `ReplicaDocumentView`,
//! and perform standard RF=2/RF=3 failover for dynamically created keyspaces and split children.

use std::num::NonZeroU64;
use std::sync::Arc;

use anyhow::{Context, Result};
use bytes::Bytes;
use strata_node::TierProfile;
use strata_node::catalog::{KeyspaceSchema, PartitionRoutingEntry};
use strata_node::coord::{CoordError, PartitionHead, PartitionState, load_head};
use strata_node::doc::{DocStoreConfig, PartitionDocumentStore, ReplicaDocumentView};
use strata_node::repl::{PartitionOwner, ReplicaState};
use strata_substrate::Env;
use tokio::sync::Mutex;
use tonic::Status;

use crate::archive_runtime::durability::ArchiveDurability;
use crate::env::{ConfiguredLogDevice, PartitionEnv};
use crate::grpc::ServerContext;

use super::PartitionRegistry;
use super::lifecycle::decode_head_range;
use super::mounted::{MountedBackend, MountedPartition};
use super::transitions::{open_passive_replica, resolve_catalog_keyspace_for_partition};

/// One passive (non-owner) `Full`-profile replica hosted on this node for a dynamic partition.
///
/// `namespace` and `keyspace` are `None` when lazily mounted from `PeerReplication` before the
/// catalog routing entry is visible; unresolved passive replicas still serve peer replication
/// (`Append`, `Probe`, `ReadIndex`, `FetchLog`, `Heartbeat`) without ever hijacking another
/// keyspace's data-plane reads (`C3`).
pub struct PassiveFullReplica {
    pub namespace: Option<String>,
    pub keyspace: Option<String>,
    pub partition_id: String,
    pub min_key: Bytes,
    pub max_key: Bytes,
    pub env: Arc<PartitionEnv>,
    pub replica: Arc<ReplicaState>,
    pub view: Arc<ReplicaDocumentView>,
}

impl PassiveFullReplica {
    /// Returns `true` when `encoded_key` lies within `[min_key, max_key)`.
    #[must_use]
    pub fn covers_key(&self, encoded_key: &[u8]) -> bool {
        encoded_key >= self.min_key.as_ref()
            && (self.max_key.is_empty() || encoded_key < self.max_key.as_ref())
    }

    fn matches_keyspace(&self, namespace: &str, keyspace: &str) -> bool {
        self.namespace.as_deref() == Some(namespace) && self.keyspace.as_deref() == Some(keyspace)
    }

    fn with_keyspace_metadata(&self, namespace: &str, keyspace: &str) -> Arc<Self> {
        Arc::new(Self {
            namespace: Some(namespace.to_owned()),
            keyspace: Some(keyspace.to_owned()),
            partition_id: self.partition_id.clone(),
            min_key: self.min_key.clone(),
            max_key: self.max_key.clone(),
            env: Arc::clone(&self.env),
            replica: Arc::clone(&self.replica),
            view: Arc::clone(&self.view),
        })
    }
}

/// Resolved `(ReplicaState, ConfiguredLogDevice)` for `PeerReplicationService` handlers.
pub(crate) enum PeerReplicaHandle {
    Primary {
        env: Arc<crate::env::ServerEnv>,
        replica: Arc<ReplicaState>,
    },
    Dynamic {
        env: Arc<PartitionEnv>,
        replica: Arc<ReplicaState>,
    },
}

impl PeerReplicaHandle {
    #[must_use]
    pub(crate) fn replica(&self) -> &ReplicaState {
        match self {
            Self::Primary { replica, .. } | Self::Dynamic { replica, .. } => replica,
        }
    }

    #[must_use]
    pub(crate) fn log(&self) -> &ConfiguredLogDevice {
        match self {
            Self::Primary { env, .. } => env.log_device().expect("primary env has log"),
            Self::Dynamic { env, .. } => env.log_device().expect("dynamic Full env has log"),
        }
    }
}

impl PartitionRegistry {
    /// Returns `true` if this node hosts at least one passive `Full` replica for `(ns, ks)`.
    pub async fn has_passive_keyspace(&self, namespace: &str, keyspace: &str) -> bool {
        self.inner
            .read()
            .await
            .passive_replicas
            .values()
            .any(|p| p.matches_keyspace(namespace, keyspace))
    }

    /// Finds the passive `Full` replica covering `encoded_key` for `(namespace, keyspace)`.
    pub async fn find_passive_for_key(
        &self,
        namespace: &str,
        keyspace: &str,
        encoded_key: &[u8],
    ) -> Option<Arc<PassiveFullReplica>> {
        self.inner
            .read()
            .await
            .passive_replicas
            .values()
            .find(|p| p.matches_keyspace(namespace, keyspace) && p.covers_key(encoded_key))
            .cloned()
    }

    /// Lists all passive `Full` replicas for `(namespace, keyspace)` ordered by `min_key`.
    pub async fn list_passive_for_keyspace(
        &self,
        namespace: &str,
        keyspace: &str,
    ) -> Vec<Arc<PassiveFullReplica>> {
        let mut out: Vec<Arc<PassiveFullReplica>> = self
            .inner
            .read()
            .await
            .passive_replicas
            .values()
            .filter(|p| p.matches_keyspace(namespace, keyspace))
            .cloned()
            .collect();
        out.sort_by(|a, b| a.min_key.cmp(&b.min_key));
        out
    }

    /// Lists all mounted passive `Full` replicas across all keyspaces.
    pub async fn list_all_passive(&self) -> Vec<Arc<PassiveFullReplica>> {
        self.inner
            .read()
            .await
            .passive_replicas
            .values()
            .cloned()
            .collect()
    }

    /// Returns the passive `Full` replica for `partition_id`, if mounted.
    pub async fn find_passive_by_id(&self, partition_id: &str) -> Option<Arc<PassiveFullReplica>> {
        self.inner
            .read()
            .await
            .passive_replicas
            .get(partition_id)
            .cloned()
    }

    /// Removes a passive `Full` replica from the registry.
    pub async fn remove_passive_replica(
        &self,
        partition_id: &str,
    ) -> Option<Arc<PassiveFullReplica>> {
        self.inner
            .write()
            .await
            .passive_replicas
            .remove(partition_id)
    }

    /// Ensures a passive `Full` replica is mounted for a catalog routing entry whose `replicas`
    /// include `ctx.node_id` (and `owner != ctx.node_id`). Caller MUST hold `self.mount_lock`.
    pub(super) async fn ensure_passive_from_routing_locked(
        &self,
        ctx: &ServerContext,
        schema: &KeyspaceSchema,
        part: &PartitionRoutingEntry,
    ) -> Result<Option<Arc<PassiveFullReplica>>> {
        if !routing_entry_needs_passive(ctx, schema, part) {
            return Ok(None);
        }
        if let Some(existing) = self
            .reuse_or_upgrade_passive(
                &part.partition_id,
                Some(&schema.namespace),
                Some(&schema.keyspace),
            )
            .await
        {
            return Ok(Some(existing));
        }
        if self.find_by_id(&part.partition_id).await.is_some() {
            return Ok(None);
        }
        let min_key = strata_node::catalog::decode_hex(&part.min_key_hex)
            .context("decode passive replica min_key_hex")?;
        let max_key = strata_node::catalog::decode_hex(&part.max_key_hex)
            .context("decode passive replica max_key_hex")?;
        let passive = open_passive_replica(
            ctx,
            Some(&schema.namespace),
            Some(&schema.keyspace),
            &part.partition_id,
            ctx.generation(),
            min_key,
            max_key,
        )
        .await?;
        Ok(self
            .insert_passive_if_not_owned(&part.partition_id, passive)
            .await)
    }

    async fn reuse_or_upgrade_passive(
        &self,
        partition_id: &str,
        namespace: Option<&str>,
        keyspace: Option<&str>,
    ) -> Option<Arc<PassiveFullReplica>> {
        let existing = self.find_passive_by_id(partition_id).await?;
        if existing.namespace.is_none()
            && let (Some(ns), Some(ks)) = (namespace, keyspace)
        {
            let upgraded = existing.with_keyspace_metadata(ns, ks);
            self.inner
                .write()
                .await
                .passive_replicas
                .insert(partition_id.to_owned(), Arc::clone(&upgraded));
            return Some(upgraded);
        }
        Some(existing)
    }

    async fn insert_passive_if_not_owned(
        &self,
        partition_id: &str,
        passive: Arc<PassiveFullReplica>,
    ) -> Option<Arc<PassiveFullReplica>> {
        let mut guard = self.inner.write().await;
        if guard.by_id.contains_key(partition_id) {
            return None;
        }
        let entry = guard
            .passive_replicas
            .entry(partition_id.to_owned())
            .or_insert_with(|| Arc::clone(&passive));
        Some(Arc::clone(entry))
    }

    /// Ensures a passive `Full` replica is mounted from an authoritative [`PartitionHead`],
    /// serialized under `self.mount_lock` (`H2`).
    pub(crate) async fn ensure_passive_from_head(
        &self,
        ctx: &ServerContext,
        namespace: Option<&str>,
        keyspace: Option<&str>,
        head: &PartitionHead,
    ) -> Result<Option<Arc<PassiveFullReplica>>> {
        let _mount_guard = self.mount_lock.lock().await;
        self.ensure_passive_from_head_locked(ctx, namespace, keyspace, head)
            .await
    }

    /// Inner helper for [`Self::ensure_passive_from_head`]; caller MUST hold `self.mount_lock`.
    pub(super) async fn ensure_passive_from_head_locked(
        &self,
        ctx: &ServerContext,
        namespace: Option<&str>,
        keyspace: Option<&str>,
        head: &PartitionHead,
    ) -> Result<Option<Arc<PassiveFullReplica>>> {
        if !head_needs_passive(ctx, head) {
            return Ok(None);
        }
        if let Some(existing) = self
            .reuse_or_upgrade_passive(&head.partition_id, namespace, keyspace)
            .await
        {
            return Ok(Some(existing));
        }
        if self.find_by_id(&head.partition_id).await.is_some() {
            return Ok(None);
        }
        let (min_key, max_key) = decode_head_range(head.range.as_ref())?;
        let generation = NonZeroU64::new(head.generation).unwrap_or_else(|| ctx.generation());
        let passive = open_passive_replica(
            ctx,
            namespace,
            keyspace,
            &head.partition_id,
            generation,
            min_key,
            max_key,
        )
        .await?;
        Ok(self
            .insert_passive_if_not_owned(&head.partition_id, passive)
            .await)
    }

    /// Promotes a passive `Full` replica into an active owned [`MountedPartition`] after
    /// failover or graceful handoff activation, serialized under `self.mount_lock` and
    /// preserving the same `PartitionEnv` and `ReplicaState` (`H2`, `C1`).
    pub(crate) async fn promote_passive_to_owned(
        &self,
        ctx: &ServerContext,
        namespace: &str,
        keyspace: &str,
        passive: &PassiveFullReplica,
        owner: PartitionOwner,
        doc_cfg: DocStoreConfig,
    ) -> Result<Arc<MountedPartition>> {
        let _mount_guard = self.mount_lock.lock().await;
        let store = PartitionDocumentStore::try_open_recovered_with_overlay(
            owner,
            passive.env.as_ref(),
            doc_cfg,
        )
        .await
        .map_err(|(err, _)| err)
        .with_context(|| format!("open promoted Full store for {}", passive.partition_id))?;
        let owner_progress = store.owner().watch_progress();
        let archive_durability = Arc::new(ArchiveDurability::default());
        if ctx.require_degraded_archive {
            archive_durability
                .record_recovered_a5(store.owner().head(), store.last_mutation_position());
        }
        let mounted = Arc::new(MountedPartition {
            namespace: namespace.to_owned(),
            keyspace: keyspace.to_owned(),
            partition_id: passive.partition_id.clone(),
            min_key: passive.min_key.clone(),
            max_key: passive.max_key.clone(),
            backend: MountedBackend::Full {
                env: Arc::clone(&passive.env),
                replica: Arc::clone(&passive.replica),
                store: Arc::new(Mutex::new(store)),
                archive_durability,
                owner_progress,
            },
        });
        let replaced = {
            let mut guard = self.inner.write().await;
            guard.passive_replicas.remove(&passive.partition_id);
            let old = guard
                .by_id
                .insert(passive.partition_id.clone(), Arc::clone(&mounted));
            let entry = guard
                .by_keyspace
                .entry((namespace.to_owned(), keyspace.to_owned()))
                .or_default();
            if !entry.contains(&passive.partition_id) {
                entry.push(passive.partition_id.clone());
            }
            old
        };
        if let Some(old) = replaced {
            old.step_down_and_stop().await;
        }
        Ok(mounted)
    }

    /// Resolves `(ReplicaState, ConfiguredLogDevice)` for `PeerReplicationService` across:
    /// 1. Primary partition (`ctx.partition_id`)
    /// 2. Owned dynamic `Full` partitions
    /// 3. Passive dynamic `Full` replicas
    /// 4. On-demand lazy mount when `head.json` lists this node as a `Full` replica or learner.
    pub(crate) async fn resolve_peer_replica(
        &self,
        ctx: &ServerContext,
        partition_id: &str,
    ) -> Result<PeerReplicaHandle, Status> {
        if partition_id == ctx.partition_id {
            let replica = ctx.replica.as_ref().ok_or_else(|| {
                Status::failed_precondition("node has no local partition replica configured")
            })?;
            if ctx.env.log_device().is_none() {
                return Err(Status::failed_precondition(
                    "node has no local log device configured",
                ));
            }
            return Ok(PeerReplicaHandle::Primary {
                env: Arc::clone(&ctx.env),
                replica: Arc::clone(replica),
            });
        }
        if let Some(part) = self.find_by_id(partition_id).await
            && let Some((env, replica, _)) = part.as_full()
        {
            return Ok(PeerReplicaHandle::Dynamic {
                env: Arc::clone(env),
                replica: Arc::clone(replica),
            });
        }
        if let Some(passive) = self.find_passive_by_id(partition_id).await {
            return Ok(PeerReplicaHandle::Dynamic {
                env: Arc::clone(&passive.env),
                replica: Arc::clone(&passive.replica),
            });
        }
        if ctx.env.log_device().is_none() {
            return Err(Status::failed_precondition(
                "node has no local log device configured",
            ));
        }
        // Lazy-mount on first peer RPC (e.g. Probe/Append immediately after CreateKeyspace or regrow).
        let (head, _) = match load_head(ctx.env.primary_store(), partition_id).await {
            Ok(loaded) => loaded,
            Err(CoordError::HeadNotFound(_)) => {
                return Err(Status::not_found(format!(
                    "partition {partition_id:?} is not hosted on this replica"
                )));
            }
            Err(err) => {
                return Err(Status::unavailable(format!(
                    "load partition head {partition_id:?}: {err}"
                )));
            }
        };
        let resolved = resolve_catalog_keyspace_for_partition(ctx, partition_id).await;
        let (ns, ks) = match &resolved {
            Some((n, k)) => (Some(n.as_str()), Some(k.as_str())),
            None => (None, None),
        };
        if let Some(passive) = self
            .ensure_passive_from_head(ctx, ns, ks, &head)
            .await
            .map_err(|e| Status::internal(format!("mount passive replica {partition_id}: {e}")))?
        {
            return Ok(PeerReplicaHandle::Dynamic {
                env: Arc::clone(&passive.env),
                replica: Arc::clone(&passive.replica),
            });
        }
        Err(Status::not_found(format!(
            "partition {partition_id:?} is not hosted on this replica"
        )))
    }
}

fn routing_entry_needs_passive(
    ctx: &ServerContext,
    schema: &KeyspaceSchema,
    part: &PartitionRoutingEntry,
) -> bool {
    if schema.tier_profile != TierProfile::Full
        || ctx.env.log_device().is_none()
        || part.sealed
        || part.owner == ctx.node_id
        || !part.replicas.iter().any(|r| r == &ctx.node_id)
    {
        return false;
    }
    !(part.partition_id == ctx.partition_id
        && schema.namespace == ctx.namespace
        && schema.keyspace == ctx.keyspace)
}

fn head_needs_passive(ctx: &ServerContext, head: &PartitionHead) -> bool {
    head.tier_profile == TierProfile::Full
        && head.state == PartitionState::Active
        && head.partition_id != ctx.partition_id
        && ctx.env.log_device().is_some()
        && head.owner != ctx.node_id
        && (head.replicas.contains(&ctx.node_id) || head.learners.contains(&ctx.node_id))
}
