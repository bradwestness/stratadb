//! Recovers an exclusive local partition before admitting it to the cluster.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use rand::RngCore;
use strata_node::archive::CheckpointRetentionPolicy;
use strata_node::coord::{
    CoordError, PartitionHead, create_head, load_head, load_head_for_readback,
};
use strata_node::doc::{
    DocError, DocumentReplayContext, ReclaimedJournalStartup, ReclaimedReplayError,
    SealedRecoveryCut,
};
use strata_node::repl::{PartitionOwner, ReplError, ReplicaState};
use strata_node::sst::{SstStoreError, manifest::ManifestError};
use strata_substrate::{Env, LogReplayAnchor, SharedPrimaryStore, StoreError, VersionToken};
use tokio::time::{Instant, sleep_until};

use crate::config::{NetworkConfig, ServerConfig};
use crate::env::ServerEnv;
use crate::protected_takeover::{ProtectedStreams, TakeoverPolicy};

#[cfg(test)]
mod tests;

type HeadRecord = (PartitionHead, VersionToken);
type ReclaimedPartition = (HeadRecord, LogReplayAnchor);

pub(crate) enum ReclaimedStartupTarget<'a> {
    LocalNode(&'a str),
    Replica,
    PendingSealedOwner(&'a str, &'a CheckpointRetentionPolicy),
    ActiveSharedOwner(&'a str, &'a CheckpointRetentionPolicy),
    SharedStandby(&'a str, &'a CheckpointRetentionPolicy),
    SharedCutover(&'a str, &'a CheckpointRetentionPolicy),
}

const RECLAIMED_PROOF_ATTEMPTS: usize = 4;
const RECLAIMED_STORAGE_RETRIES: usize = 3;
const RECLAIMED_STORAGE_RETRY_WINDOW: Duration = Duration::from_secs(60);
const HEAD_READ_TIMEOUT: Duration = Duration::from_secs(10);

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
        protected_streams: Option<&ProtectedStreams>,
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
            let (head, anchor) =
                recover_reclaimed_partition(env, node_id, network, &replica, protected_streams)
                    .await
                    .with_context(|| {
                        format!(
                            "server startup requires document and metadata history through journal replay base ({}, {})",
                            base.position.0, base.epoch.0
                        )
                    })?;
            (head, Some(anchor))
        };
        Ok(Some(Self {
            replica: Arc::new(replica),
            head,
            reclaimed,
        }))
    }
}

pub(super) async fn recover_reclaimed_partition<E: SharedPrimaryStore>(
    env: &E,
    node_id: &str,
    network: &NetworkConfig,
    replica: &ReplicaState,
    protected_streams: Option<&ProtectedStreams>,
) -> Result<ReclaimedPartition> {
    let promised = replica.promised_epoch().await;
    Box::pin(retry_reclaimed_proof(env, replica, |head| {
        if let Some(streams) = protected_streams {
            verify_protected_restart(network, streams, head, node_id)?;
            if head.owner == node_id && head.sealed_recovery_required {
                return Ok(Some(ReclaimedStartupTarget::PendingSealedOwner(
                    node_id,
                    streams.retention(),
                )));
            }
            if head.uses_shared_a5() {
                if head.owner == node_id {
                    return Ok(Some(ReclaimedStartupTarget::ActiveSharedOwner(
                        node_id,
                        streams.retention(),
                    )));
                }
                if promised > head.epoch {
                    return Ok(Some(ReclaimedStartupTarget::SharedStandby(
                        node_id,
                        streams.retention(),
                    )));
                }
            }
            if network.shared_only_a5 && head.shared_a5_since_epoch.is_none() {
                return Ok(Some(ReclaimedStartupTarget::SharedCutover(
                    node_id,
                    streams.retention(),
                )));
            }
        }
        Ok(Some(ReclaimedStartupTarget::LocalNode(node_id)))
    }))
    .await?
    .context("missing reclaimed startup partition")
}

pub(crate) async fn retry_reclaimed_proof<'a, E: SharedPrimaryStore>(
    env: &E,
    replica: &ReplicaState,
    admit: impl Fn(&PartitionHead) -> Result<Option<ReclaimedStartupTarget<'a>>>,
) -> Result<Option<ReclaimedPartition>> {
    // A fresh proof reloads the head and repeats admission after waiting.
    retry_on_storage_outage(|| prove_reclaimed_partition(env, replica, &admit)).await
}

async fn retry_on_storage_outage<T, F>(mut attempt: impl FnMut() -> F) -> Result<T>
where
    F: Future<Output = Result<T>>,
{
    let mut error = match attempt().await {
        Err(error) if is_storage_outage(&error) => error,
        result => return result,
    };

    // Bound when a retry may start. An admitted proof runs with its own request
    // timeouts and replay limits, even if the archive scan takes longer.
    let deadline = Instant::now() + RECLAIMED_STORAGE_RETRY_WINDOW;
    let mut backoff = Duration::from_millis(50);
    for _ in 0..RECLAIMED_STORAGE_RETRIES {
        sleep_until((Instant::now() + backoff).min(deadline)).await;
        if Instant::now() >= deadline {
            return Err(error).context("reclaimed startup storage retry deadline elapsed");
        }
        match attempt().await {
            Err(next) if is_storage_outage(&next) => error = next,
            result => return result,
        }
        backoff *= 2;
    }
    Err(error)
}

async fn prove_reclaimed_partition<'a, E: SharedPrimaryStore>(
    env: &E,
    replica: &ReplicaState,
    admit: &impl Fn(&PartitionHead) -> Result<Option<ReclaimedStartupTarget<'a>>>,
) -> Result<Option<ReclaimedPartition>> {
    let load = || load_reclaimed_head(env, replica.partition_id());
    let mut record = load().await.context("read reclaimed startup head")?;
    let mut remaining_retries = RECLAIMED_PROOF_ATTEMPTS - 1;
    loop {
        let Some(target) = admit(&record.0)? else {
            return Ok(None);
        };
        match install_reclaimed_proof(env, replica, target, record.clone()).await {
            Err(err) if is_proof_fence(&err) && remaining_retries > 0 => {
                let current = load()
                    .await
                    .context("reload fenced reclaimed startup head")?;
                if current == record {
                    return Err(err);
                }
                record = current;
                remaining_retries -= 1;
            }
            result => return result.map(Some),
        }
    }
}

async fn load_reclaimed_head<E: Env>(env: &E, partition: &str) -> Result<HeadRecord, DocError> {
    tokio::time::timeout(
        HEAD_READ_TIMEOUT,
        load_head_for_readback(env.primary_store(), partition),
    )
    .await
    .map_err(|_| {
        ReplError::Store(StoreError::Unavailable(
            "reclaimed startup head read timed out".into(),
        ))
    })?
    .map_err(ReplError::from)
    .map_err(DocError::from)
}

fn is_proof_fence(err: &anyhow::Error) -> bool {
    matches!(
        err.downcast_ref::<DocError>(),
        Some(DocError::Repl(ReplError::Fenced { .. }))
    )
}

fn is_storage_outage(err: &anyhow::Error) -> bool {
    match err.downcast_ref::<DocError>() {
        Some(DocError::ReclaimedReplay(ReclaimedReplayError::StartupSealedCheckpoint(err))) => {
            err.is_store_outage()
        }
        Some(
            DocError::Repl(ReplError::Store(err) | ReplError::Coord(CoordError::Store(err)))
            | DocError::BaseStore(
                SstStoreError::Store(err) | SstStoreError::Metadata(ManifestError::Store(err)),
            ),
        ) => matches!(err, StoreError::Unavailable(_)),
        _ => false,
    }
}

async fn install_reclaimed_proof<E: SharedPrimaryStore>(
    env: &E,
    replica: &ReplicaState,
    target: ReclaimedStartupTarget<'_>,
    record: HeadRecord,
) -> Result<ReclaimedPartition> {
    let node_id = match target {
        ReclaimedStartupTarget::LocalNode(node_id)
        | ReclaimedStartupTarget::SharedCutover(node_id, _) => Some(node_id),
        _ => None,
    };
    let proof = match target {
        ReclaimedStartupTarget::PendingSealedOwner(node_id, retention) => {
            ReclaimedJournalStartup::prepare_pending_sealed_owner_with_retention(
                env, replica, node_id, record, retention,
            )
            .await?
        }
        ReclaimedStartupTarget::ActiveSharedOwner(node_id, retention) => {
            ReclaimedJournalStartup::prepare_active_shared_owner_at_head(
                env, replica, node_id, record, retention,
            )
            .await?
        }
        ReclaimedStartupTarget::SharedStandby(node_id, retention) => {
            ReclaimedJournalStartup::prepare_shared_standby_with_retention(
                env, replica, node_id, record, retention,
            )
            .await?
        }
        ReclaimedStartupTarget::SharedCutover(node_id, retention) => {
            ReclaimedJournalStartup::prepare_shared_cutover_at_head(
                env, replica, node_id, record, retention,
            )
            .await?
        }
        _ => ReclaimedJournalStartup::prepare_at_head(env, replica, node_id, record).await?,
    }
    .context("reclaimed journal changed during startup")?;
    let anchor = proof.replay_anchor().clone();
    let installed = if node_id == Some(proof.head().owner.as_str()) {
        proof.install_for_owner(env, replica).await?
    } else {
        proof.install(env, replica).await?
    };
    Ok((installed, anchor))
}

/// Captures an archive-backed trim proof using the same admission rules as server restart.
pub async fn capture_archived_recovery_prefix<E: SharedPrimaryStore>(
    config: &ServerConfig,
    owner: &PartitionOwner,
    env: &E,
    context: DocumentReplayContext,
) -> Result<SealedRecoveryCut> {
    ensure!(
        owner.head().owner == config.node.node_id
            && owner.head().partition_id == config.network.partition_id,
        "journal trim configuration does not match the local owner"
    );
    let policy = TakeoverPolicy::configured(config)?;
    if let Some(policy) = &policy {
        verify_protected_restart(
            &config.network,
            policy.streams(),
            owner.head(),
            &config.node.node_id,
        )?;
    }
    Ok(context
        .capture_archived_recovery_prefix(
            owner,
            env,
            policy.map_or_else(Default::default, |policy| {
                policy.historical_classes().clone()
            }),
        )
        .await?)
}

fn verify_protected_restart(
    network: &NetworkConfig,
    streams: &ProtectedStreams,
    head: &PartitionHead,
    node_id: &str,
) -> Result<()> {
    if head.uses_shared_a5() {
        ensure!(
            network.stages_a5()
                && head.owner_node_epoch != 0
                && head.requires_protected_a5_recovery()
                && streams.includes(head),
            "reclaimed shared A5 startup requires matching protected archive settings"
        );
        return Ok(());
    }
    ensure!(
        !network.shared_only_a5
            || (head.owner == node_id
                && !head.sealed_recovery_required
                && head.prev_quorum.is_none()),
        "protected archive startup requires a complete local journal prefix"
    );
    ensure!(
        network.staged_a5 || head.shared_a5_since_epoch.is_none(),
        "protected archive startup requires a complete local journal prefix"
    );
    if head.owner != node_id {
        return Ok(());
    }
    ensure!(
        head.degraded && head.shared_a5_since_epoch.is_none(),
        "protected archive startup requires a complete local journal prefix"
    );
    ensure!(
        streams.includes(head),
        "protected archive startup requires continuous protection for the head generation and retention class"
    );
    Ok(())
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
