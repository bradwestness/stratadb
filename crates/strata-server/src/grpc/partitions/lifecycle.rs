//! Startup catalog mounting and physical keyspace purge + unmount reconciliation
//! for [`PartitionRegistry`].

use std::collections::BTreeSet;
use std::sync::Arc;

use anyhow::{Context, Result};
use bytes::Bytes;
use strata_node::TierProfile;
use strata_node::catalog::{
    CatalogError, KeyspaceSchema, KeyspaceState, PartitionRoutingEntry, PurgeReport, RoutingTable,
    decode_hex, list_all_keyspace_schemas, load_keyspace_schema, load_latest_routing,
    purge_expired_keyspace,
};
use strata_node::coord::{KeyRangeHex, PartitionHead, PartitionState, create_head, load_head};
use strata_node::doc::DocStoreConfig;
use strata_substrate::{Clock, Env, StoreError, VersionToken};

use crate::grpc::ServerContext;
use crate::runtime::oblog_runtime::sync_oblog_owned_liveness;

use super::opener::build_initial_dynamic_head;
use super::split_recovery::reconcile_pending_splits;
use super::{
    MountedPartition, PartitionRegistry, open_and_activate_partition, validate_existing_owner,
};

impl PartitionRegistry {
    /// Mounts all active partitions for `(schema, routing)` owned by `ctx.node_id` atomically,
    /// reconciling any unfinished split intents or sealed parents first.
    pub async fn mount_keyspace_partitions(
        &self,
        ctx: &ServerContext,
        schema: &KeyspaceSchema,
        routing: &RoutingTable,
    ) -> Result<()> {
        if schema.state != KeyspaceState::Active {
            self.set_keyspace_dropped(&schema.namespace, &schema.keyspace, schema.purge_after_ms)
                .await;
            return Ok(());
        }
        self.set_keyspace_dropped(&schema.namespace, &schema.keyspace, None)
            .await;

        ctx.index_schemas.upsert(schema.clone());
        let routing = reconcile_pending_splits(ctx, schema, routing.clone()).await?;
        let doc_cfg = doc_config_from_schema(schema);
        let mount_guard = self.mount_lock.lock().await;
        let prepared = self
            .prepare_active_partitions(ctx, schema, &routing, &doc_cfg)
            .await?;
        let has_stateless = prepared.iter().any(|p| p.is_stateless());
        self.register_prepared_partitions(&schema.namespace, &schema.keyspace, &prepared)
            .await?;
        for part in &routing.partitions {
            let _ = self
                .ensure_passive_from_routing_locked(ctx, schema, part)
                .await?;
        }
        drop(mount_guard);
        if has_stateless {
            sync_oblog_owned_liveness(ctx).await;
        }
        Ok(())
    }

    async fn prepare_active_partitions(
        &self,
        ctx: &ServerContext,
        schema: &KeyspaceSchema,
        routing: &RoutingTable,
        doc_cfg: &DocStoreConfig,
    ) -> Result<Vec<Arc<MountedPartition>>> {
        let mut prepared = Vec::new();
        for part in &routing.partitions {
            if let Some(mounted) = self
                .prepare_one_active_partition(ctx, schema, part, doc_cfg)
                .await?
            {
                prepared.push(mounted);
            }
        }
        Ok(prepared)
    }

    async fn prepare_one_active_partition(
        &self,
        ctx: &ServerContext,
        schema: &KeyspaceSchema,
        part: &PartitionRoutingEntry,
        doc_cfg: &DocStoreConfig,
    ) -> Result<Option<Arc<MountedPartition>>> {
        if part.sealed || part.owner != ctx.node_id {
            return Ok(None);
        }
        if part.partition_id == ctx.partition_id
            && schema.namespace == ctx.namespace
            && schema.keyspace == ctx.keyspace
        {
            return Ok(None);
        }
        let (head, token) = ensure_or_load_dynamic_head(ctx, schema, part).await?;
        if head.state != PartitionState::Active
            || head.owner != ctx.node_id
            || (head.tier_profile == TierProfile::Full && ctx.env.log_device().is_none())
        {
            return Ok(None);
        }
        self.mount_or_reuse_active(ctx, schema, head, token, doc_cfg)
            .await
    }

    async fn mount_or_reuse_active(
        &self,
        ctx: &ServerContext,
        schema: &KeyspaceSchema,
        head: PartitionHead,
        token: VersionToken,
        doc_cfg: &DocStoreConfig,
    ) -> Result<Option<Arc<MountedPartition>>> {
        if let Some(existing) = self.find_by_id(&head.partition_id).await
            && !existing.is_stepped_down().await
        {
            validate_existing_owner(&existing, &schema.namespace, &schema.keyspace)?;
            return Ok(Some(existing));
        }
        let existing_passive = self.find_passive_by_id(&head.partition_id).await;
        open_and_activate_partition(
            ctx,
            &schema.namespace,
            &schema.keyspace,
            head,
            token,
            doc_cfg.clone(),
            existing_passive,
        )
        .await
    }

    async fn register_prepared_partitions(
        &self,
        namespace: &str,
        keyspace: &str,
        prepared: &[Arc<MountedPartition>],
    ) -> Result<()> {
        if prepared.is_empty() {
            return Ok(());
        }
        let mut replaced_old = Vec::new();
        {
            let mut guard = self.inner.write().await;
            for part in prepared {
                guard.passive_replicas.remove(&part.partition_id);
                if let Some(existing) = guard.by_id.get(&part.partition_id) {
                    validate_existing_owner(existing, namespace, keyspace)?;
                    if !Arc::ptr_eq(existing, part) {
                        replaced_old.extend(
                            guard
                                .by_id
                                .insert(part.partition_id.clone(), Arc::clone(part)),
                        );
                    }
                } else {
                    guard
                        .by_id
                        .insert(part.partition_id.clone(), Arc::clone(part));
                }
            }
            let entry = guard
                .by_keyspace
                .entry((namespace.to_owned(), keyspace.to_owned()))
                .or_default();
            for part in prepared {
                if !entry.contains(&part.partition_id) {
                    entry.push(part.partition_id.clone());
                }
            }
        }
        for old in replaced_old {
            old.step_down_and_stop().await;
        }
        Ok(())
    }

    /// Removes a single mounted partition from both `by_keyspace` and `by_id` under `mount_lock`
    /// and steps down its local owner (e.g. after profile switch or graceful handoff).
    pub async fn remove_partition(&self, partition_id: &str) -> Option<Arc<MountedPartition>> {
        let _mount_guard = self.mount_lock.lock().await;
        let removed = {
            let mut guard = self.inner.write().await;
            let part = guard.by_id.remove(partition_id)?;
            if let Some(ids) = guard
                .by_keyspace
                .get_mut(&(part.namespace.clone(), part.keyspace.clone()))
            {
                ids.retain(|id| id != partition_id);
            }
            part
        };
        removed.step_down_and_stop().await;
        Some(removed)
    }

    /// Replaces or removes a dynamic partition after `UnsafeRecover` under `mount_lock`:
    /// steps down and removes any stale mount from both `by_id` and `by_keyspace`, and when
    /// `new_owner == ctx.node_id` immediately re-opens and activates a fresh owner.
    pub async fn replace_after_unsafe_recover(
        &self,
        ctx: &ServerContext,
        partition_id: &str,
        new_owner: &str,
    ) -> Result<()> {
        let _mount_guard = self.mount_lock.lock().await;
        let old = {
            let mut guard = self.inner.write().await;
            let removed = guard.by_id.remove(partition_id);
            if let Some(ref part) = removed
                && let Some(ids) = guard
                    .by_keyspace
                    .get_mut(&(part.namespace.clone(), part.keyspace.clone()))
            {
                ids.retain(|id| id != partition_id);
            }
            removed
        };
        let Some(old) = old else {
            return Ok(());
        };
        old.step_down_and_stop().await;
        let (ns, ks) = (old.namespace.clone(), old.keyspace.clone());
        drop(old);

        if new_owner != ctx.node_id {
            sync_oblog_owned_liveness(ctx).await;
            return Ok(());
        }
        let (head, token) = load_head(ctx.env.primary_store(), partition_id)
            .await
            .with_context(|| format!("reload recovered head for {partition_id}"))?;
        if head.state != PartitionState::Active || head.owner != ctx.node_id {
            return Ok(());
        }
        if head.tier_profile == TierProfile::Full && ctx.env.log_device().is_none() {
            return Ok(());
        }
        let doc_cfg = ctx
            .index_schemas
            .get(&ns, &ks)
            .map_or_else(DocStoreConfig::default, |s| doc_config_from_schema(&s));
        let existing_passive = self.find_passive_by_id(partition_id).await;
        let Some(fresh) =
            open_and_activate_partition(ctx, &ns, &ks, head, token, doc_cfg, existing_passive)
                .await?
        else {
            sync_oblog_owned_liveness(ctx).await;
            return Ok(());
        };
        let mut guard = self.inner.write().await;
        guard.passive_replicas.remove(partition_id);
        guard.by_id.insert(partition_id.to_owned(), fresh);
        let entry = guard.by_keyspace.entry((ns, ks)).or_default();
        if !entry.iter().any(|id| id == partition_id) {
            entry.push(partition_id.to_owned());
        }
        drop(guard);
        sync_oblog_owned_liveness(ctx).await;
        Ok(())
    }

    /// Discovers and mounts active catalog keyspaces and split children owned by `ctx.node_id` on
    /// startup, propagating catalog/mount errors rather than exposing a half-mounted node.
    pub async fn mount_catalog_on_startup(&self, ctx: &ServerContext) -> Result<()> {
        crate::grpc::admin_service::access_ops::load_persisted_namespace_accesses(ctx).await;
        let schemas = list_all_keyspace_schemas(ctx.env.primary_store(), ctx.generation())
            .await
            .context("list catalog keyspace schemas on startup")?;
        for schema in schemas {
            ctx.index_schemas.upsert(schema.clone());
            if schema.state != KeyspaceState::Active {
                self.set_keyspace_dropped(
                    &schema.namespace,
                    &schema.keyspace,
                    schema.purge_after_ms,
                )
                .await;
                continue;
            }
            let routing = match load_latest_routing(
                ctx.env.primary_store(),
                ctx.generation(),
                &schema.namespace,
                &schema.keyspace,
            )
            .await
            {
                Ok((routing, _)) => routing,
                Err(CatalogError::RoutingNotFound { .. }) => continue,
                Err(err) => {
                    return Err(err).with_context(|| {
                        format!(
                            "load routing for {}/{} on startup",
                            schema.namespace, schema.keyspace
                        )
                    });
                }
            };
            self.mount_keyspace_partitions(ctx, &schema, &routing)
                .await
                .with_context(|| {
                    format!(
                        "mount catalog keyspace {}/{} on startup",
                        schema.namespace, schema.keyspace
                    )
                })?;
        }
        Ok(())
    }

    /// Physically purges any soft-dropped keyspaces past `purge_after_ms`, unmounting each
    /// keyspace as soon as its purge completes and reconciling keyspaces purged by peer nodes.
    pub async fn purge_expired_keyspaces(
        &self,
        ctx: &ServerContext,
    ) -> Result<PurgeReport, CatalogError> {
        let store = ctx.env.primary_store();
        let now_ms = ctx.env.clock().wall().0 / 1_000;
        let schemas = list_all_keyspace_schemas(store, ctx.generation()).await?;

        let mut report = PurgeReport::default();
        let mut surviving = BTreeSet::new();
        let mut first_err: Option<CatalogError> = None;

        for schema in schemas {
            let key = (schema.namespace.clone(), schema.keyspace.clone());
            let eligible = schema.state == KeyspaceState::Purging
                || (schema.state == KeyspaceState::Dropped
                    && schema.purge_after_ms.is_some_and(|p| p <= now_ms));
            if !eligible {
                surviving.insert(key);
                continue;
            }
            match purge_expired_keyspace(
                ctx.env.as_ref(),
                ctx.generation(),
                &schema.namespace,
                &schema.keyspace,
                now_ms,
            )
            .await
            {
                Ok(Some(deleted)) => {
                    self.unmount_purged_keyspace(ctx, &schema.namespace, &schema.keyspace)
                        .await;
                    report.deleted_objects = report.deleted_objects.saturating_add(deleted);
                    report.purged_keyspaces.push(key);
                }
                Ok(None) => {
                    surviving.insert(key);
                }
                Err(err) => {
                    surviving.insert(key);
                    if first_err.is_none() {
                        first_err = Some(err);
                    }
                }
            }
        }

        self.reconcile_peer_purged_keyspaces(ctx, &surviving).await;
        if let Some(err) = first_err {
            return Err(err);
        }
        Ok(report)
    }

    /// Unmounts `(namespace, keyspace)` under `mount_lock` ONLY if object storage confirms the
    /// keyspace schema is missing or no longer `Active`, preventing a racing `DropConsumer` or
    /// idle sweep from clobbering a concurrently recreated live consumer keyspace.
    pub async fn unmount_keyspace_if_absent(
        &self,
        ctx: &ServerContext,
        namespace: &str,
        keyspace: &str,
    ) -> bool {
        let _mount_guard = self.mount_lock.lock().await;
        let still_active = matches!(
            load_keyspace_schema(
                ctx.env.primary_store(),
                ctx.generation(),
                namespace,
                keyspace,
            )
            .await,
            Ok((schema, _)) if schema.state == KeyspaceState::Active
        );
        if still_active {
            return false;
        }
        self.unmount_keyspace_locked(Some(ctx.env.as_ref()), namespace, keyspace)
            .await;
        true
    }

    async fn unmount_purged_keyspace(&self, ctx: &ServerContext, ns: &str, ks: &str) {
        self.unmount_keyspace_with_env(Some(ctx.env.as_ref()), ns, ks)
            .await;
        ctx.index_schemas.remove(ns, ks);
        if ns == ctx.namespace && ks == ctx.keyspace {
            ctx.clear_owner_store().await;
        }
    }

    async fn reconcile_peer_purged_keyspaces(
        &self,
        ctx: &ServerContext,
        surviving: &BTreeSet<(String, String)>,
    ) {
        let store = ctx.env.primary_store();
        for (ns, ks) in self.tracked_keyspaces().await {
            if surviving.contains(&(ns.clone(), ks.clone())) {
                continue;
            }
            if ns == ctx.namespace
                && ks == ctx.keyspace
                && !self.has_keyspace(&ns, &ks).await
                && self.cached_drop_state(&ns, &ks).await.is_none()
            {
                continue;
            }
            if matches!(
                load_keyspace_schema(store, ctx.generation(), &ns, &ks).await,
                Err(CatalogError::KeyspaceNotFound { .. })
            ) {
                self.unmount_purged_keyspace(ctx, &ns, &ks).await;
            }
        }
    }
}

pub(super) fn doc_config_from_schema(schema: &KeyspaceSchema) -> DocStoreConfig {
    DocStoreConfig {
        group_depth: (schema.group_depth > 0).then_some(schema.group_depth as usize),
        default_ttl_s: schema.default_ttl_s,
        max_group_bytes: schema.max_group_bytes,
        ..DocStoreConfig::default()
    }
}

pub(super) fn decode_head_range(range: Option<&KeyRangeHex>) -> Result<(Bytes, Bytes)> {
    match range {
        Some(r) => Ok((
            decode_hex(&r.min_key_hex).context("decode partition min_key_hex")?,
            decode_hex(&r.max_key_hex).context("decode partition max_key_hex")?,
        )),
        None => Ok((Bytes::new(), Bytes::new())),
    }
}

async fn ensure_or_load_dynamic_head(
    ctx: &ServerContext,
    schema: &KeyspaceSchema,
    part: &PartitionRoutingEntry,
) -> Result<(PartitionHead, VersionToken)> {
    let store = ctx.env.primary_store();
    match load_head(store, &part.partition_id).await {
        Ok(loaded) => Ok(loaded),
        Err(strata_node::coord::CoordError::HeadNotFound(_)) => {
            let mut head = build_initial_dynamic_head(ctx, schema, part)?;
            head.generation = ctx.generation().get();
            head.range = Some(KeyRangeHex {
                min_key_hex: part.min_key_hex.clone(),
                max_key_hex: part.max_key_hex.clone(),
            });
            match create_head(store, &head).await {
                Ok(tok) => Ok((head, tok)),
                Err(strata_node::coord::CoordError::Store(StoreError::AlreadyExists(_))) => {
                    load_head(store, &part.partition_id)
                        .await
                        .context("reload concurrent dynamic head")
                }
                Err(err) => Err(err).context("create dynamic partition head"),
            }
        }
        Err(err) => Err(err).context("load dynamic partition head"),
    }
}
