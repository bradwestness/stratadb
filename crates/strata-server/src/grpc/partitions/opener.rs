//! Dynamic partition opening, activation, and boot-time `ProfileSeal` roll-forward.

use std::collections::BTreeSet;
use std::num::NonZeroU64;
use std::sync::Arc;

use anyhow::{Context, Result};
use bytes::Bytes;
use rand::RngCore;
use strata_node::TierProfile;
use strata_node::catalog::{KeyspaceSchema, PartitionRoutingEntry};
use strata_node::coord::{PartitionHead, load_head};
use strata_node::doc::{DocStoreConfig, PartitionDocumentStore};
use strata_node::oblog::OblogConfig;
use strata_node::repl::{PartitionOwner, ReplicaState};
use strata_substrate::{Clock, Env, VersionToken};
use tokio::sync::Mutex;

use crate::env::PartitionEnv;
use crate::grpc::ServerContext;
use crate::runtime::oblog_runtime::{
    OpenStatelessOutcome, open_stateless_partition, roll_forward_full_profile_seal_if_needed,
};

use super::lifecycle::decode_head_range;
use super::mounted::{MountedBackend, MountedPartition};

enum OpenAttempt {
    Mounted(Arc<MountedPartition>),
    Reload(Box<PartitionHead>, VersionToken),
    NotOwnedLocally,
}

pub(super) async fn open_and_activate_partition(
    ctx: &ServerContext,
    namespace: &str,
    keyspace: &str,
    mut head: PartitionHead,
    mut token: VersionToken,
    doc_cfg: DocStoreConfig,
) -> Result<Option<Arc<MountedPartition>>> {
    let pid = head.partition_id.clone();
    for _ in 0..2 {
        if head.owner != ctx.node_id
            || (head.tier_profile == TierProfile::Full && ctx.env.log_device().is_none())
        {
            return Ok(None);
        }
        let (min_key, max_key) = decode_head_range(head.range.as_ref())?;
        let attempt = if matches!(
            head.tier_profile,
            TierProfile::Object | TierProfile::MemoryObject
        ) {
            open_stateless_attempt(ctx, namespace, keyspace, head, token, min_key, max_key).await?
        } else {
            open_full_attempt(
                ctx,
                namespace,
                keyspace,
                head,
                token,
                min_key,
                max_key,
                doc_cfg.clone(),
            )
            .await?
        };
        match attempt {
            OpenAttempt::Mounted(part) => return Ok(Some(part)),
            OpenAttempt::NotOwnedLocally => return Ok(None),
            OpenAttempt::Reload(next_head, next_tok) => {
                head = *next_head;
                token = next_tok;
            }
        }
    }
    anyhow::bail!("exceeded ProfileSeal roll-forward retries while mounting {pid}")
}

async fn open_stateless_attempt(
    ctx: &ServerContext,
    namespace: &str,
    keyspace: &str,
    head: PartitionHead,
    token: VersionToken,
    min_key: Bytes,
    max_key: Bytes,
) -> Result<OpenAttempt> {
    let pid = head.partition_id.clone();
    let cfg = OblogConfig {
        retention_class: head.retention_class,
        ..OblogConfig::default()
    };
    match open_stateless_partition(ctx, head, token, cfg).await? {
        OpenStatelessOutcome::Mounted { runtime } => {
            Ok(OpenAttempt::Mounted(Arc::new(MountedPartition {
                namespace: namespace.to_owned(),
                keyspace: keyspace.to_owned(),
                partition_id: pid,
                min_key,
                max_key,
                backend: MountedBackend::Stateless { runtime },
            })))
        }
        OpenStatelessOutcome::ProfileRolledForward(_) => {
            let (reloaded, fresh_tok) = load_head(ctx.env.primary_store(), &pid).await?;
            if reloaded.owner != ctx.node_id
                || (reloaded.tier_profile == TierProfile::Full && ctx.env.log_device().is_none())
            {
                return Ok(OpenAttempt::NotOwnedLocally);
            }
            Ok(OpenAttempt::Reload(Box::new(reloaded), fresh_tok))
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn open_full_attempt(
    ctx: &ServerContext,
    namespace: &str,
    keyspace: &str,
    head: PartitionHead,
    token: VersionToken,
    min_key: Bytes,
    max_key: Bytes,
    doc_cfg: DocStoreConfig,
) -> Result<OpenAttempt> {
    let pid = head.partition_id.clone();
    let log = ctx
        .env
        .open_dynamic_partition_log(&pid)
        .with_context(|| format!("open log for dynamic partition {pid}"))?;
    let part_env = Arc::new(PartitionEnv::new(Arc::clone(&ctx.env), pid.clone(), log));
    let log_ref = part_env.log_device().context("dynamic partition log")?;
    let replica = Arc::new(
        ReplicaState::open(&pid, log_ref)
            .await
            .with_context(|| format!("open replica state for {pid}"))?,
    );
    if roll_forward_full_profile_seal_if_needed(ctx, part_env.as_ref(), &replica, &head)
        .await?
        .is_some()
    {
        let (reloaded, fresh_tok) = load_head(ctx.env.primary_store(), &pid).await?;
        if reloaded.owner != ctx.node_id
            || (reloaded.tier_profile == TierProfile::Full && ctx.env.log_device().is_none())
        {
            return Ok(OpenAttempt::NotOwnedLocally);
        }
        return Ok(OpenAttempt::Reload(Box::new(reloaded), fresh_tok));
    }
    let mut owner = PartitionOwner::new(&ctx.node_id, head, token, Arc::clone(&replica))
        .with_context(|| format!("construct owner for {pid}"))?;
    Box::pin(owner.recover_and_activate(part_env.as_ref()))
        .await
        .with_context(|| format!("activate dynamic partition {pid}"))?;
    let store =
        PartitionDocumentStore::try_open_recovered_with_overlay(owner, part_env.as_ref(), doc_cfg)
            .await
            .map_err(|(err, _)| err)
            .with_context(|| format!("open document store for {pid}"))?;

    Ok(OpenAttempt::Mounted(Arc::new(MountedPartition {
        namespace: namespace.to_owned(),
        keyspace: keyspace.to_owned(),
        partition_id: pid,
        min_key,
        max_key,
        backend: MountedBackend::Full {
            env: part_env,
            replica,
            store: Arc::new(Mutex::new(store)),
        },
    })))
}

pub(super) fn build_initial_dynamic_head(
    ctx: &ServerContext,
    schema: &KeyspaceSchema,
    part: &PartitionRoutingEntry,
) -> Result<PartitionHead> {
    if matches!(
        schema.tier_profile,
        TierProfile::Object | TierProfile::MemoryObject
    ) {
        let incarnation = ctx
            .env
            .local_node_epoch(&ctx.node_id)
            .unwrap_or(NonZeroU64::MIN);
        let nonce = ctx.env.with_rng(RngCore::next_u64);
        let head = PartitionHead::initial_stateless(
            part.partition_id.clone(),
            ctx.node_id.clone(),
            incarnation,
            schema.tier_profile,
            schema.retention_class,
            Vec::new(),
            nonce,
        )?;
        return Ok(head);
    }
    let now_ms = (ctx.env.clock().wall().0 / 1_000).max(1);
    let mut replicas: BTreeSet<String> = part.replicas.iter().cloned().collect();
    replicas.insert(ctx.node_id.clone());
    Ok(PartitionHead::initial(
        &part.partition_id,
        &ctx.node_id,
        replicas,
        now_ms,
    )?)
}
