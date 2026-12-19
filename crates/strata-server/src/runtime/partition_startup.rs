//! Recovers an exclusive local partition before admitting it to the cluster.

use std::collections::BTreeSet;
use std::sync::Arc;

use anyhow::{Context, Result, ensure};
use rand::RngCore;
use strata_node::coord::{CoordError, PartitionHead, create_head, load_head};
use strata_node::doc::ReclaimedJournalStartup;
use strata_node::repl::ReplicaState;
use strata_substrate::{Env, LogReplayAnchor, VersionToken};

use crate::config::NetworkConfig;
use crate::env::ServerEnv;

pub(super) struct StartupPartition {
    pub(super) replica: Arc<ReplicaState>,
    pub(super) head: (PartitionHead, VersionToken),
    pub(super) reclaimed: Option<LogReplayAnchor>,
}

impl StartupPartition {
    pub(super) async fn open(
        env: &ServerEnv,
        node_id: &str,
        network: &NetworkConfig,
    ) -> Result<Option<Self>> {
        let Some(log) = env.log_device() else {
            return Ok(None);
        };
        let replica = ReplicaState::open(&network.partition_id, log)
            .await
            .context("open partition replica state")?;
        let base = replica.replay_base().await;
        let (head, reclaimed) = if base.position.0 == 0 {
            (
                ensure_partition_head(env, node_id, network, &replica).await?,
                None,
            )
        } else {
            let (head, anchor) = recover_reclaimed_partition(env, node_id, network, &replica)
                .await
                .with_context(|| {
                    format!(
                        "server startup requires document and metadata history through journal replay base ({}, {})",
                        base.position.0, base.epoch.0
                    )
                })?
            ;
            (head, Some(anchor))
        };
        Ok(Some(Self {
            replica: Arc::new(replica),
            head,
            reclaimed,
        }))
    }
}

async fn recover_reclaimed_partition(
    env: &ServerEnv,
    node_id: &str,
    network: &NetworkConfig,
    replica: &ReplicaState,
) -> Result<((PartitionHead, VersionToken), LogReplayAnchor)> {
    ensure!(
        network.protected_archive.is_none(),
        "protected archive startup requires a complete local journal prefix"
    );
    let proof = ReclaimedJournalStartup::prepare_for_node(env, replica, node_id)
        .await?
        .context("reclaimed journal changed during startup")?;
    let anchor = proof.replay_anchor().clone();
    let installed = if proof.head().owner == node_id {
        proof.install_for_owner(env, replica).await?
    } else {
        proof.install(env, replica).await?
    };
    Ok((installed, anchor))
}

pub(super) async fn ensure_partition_head(
    env: &ServerEnv,
    node_id: &str,
    network: &NetworkConfig,
    replica: &ReplicaState,
) -> Result<(PartitionHead, VersionToken)> {
    let store = env.primary_store();
    match load_head(store, &network.partition_id).await {
        Ok(existing) => Ok(existing),
        Err(CoordError::HeadNotFound(_)) => {
            let promised = replica.promised_epoch().await;
            let last_point = replica.last_point().await;
            if promised.0 > 0 || last_point.position.0 > 0 {
                anyhow::bail!(
                    "refusing to bootstrap fresh epoch-1 PartitionHead for {:?}: object store head is missing while local journal already has durable state (promised_epoch={}, last_pos={}, last_epoch={})",
                    network.partition_id,
                    promised.0,
                    last_point.position.0,
                    last_point.epoch.0
                );
            }
            let owner = network
                .initial_owner
                .clone()
                .unwrap_or_else(|| node_id.to_owned());
            let mut replicas: BTreeSet<String> = network.replicas.clone();
            replicas.insert(owner.clone());
            let nonce = env.with_rng(RngCore::next_u64);
            let initial = PartitionHead::initial(&network.partition_id, owner, replicas, nonce)
                .context("construct initial PartitionHead")?;
            match create_head(store, &initial).await {
                Ok(token) => Ok((initial, token)),
                Err(CoordError::HeadAlreadyExists(_)) => load_head(store, &network.partition_id)
                    .await
                    .context("reload PartitionHead after concurrent create"),
                Err(err) => Err(err).context("create initial PartitionHead"),
            }
        }
        Err(err) => Err(err).context("load PartitionHead"),
    }
}
