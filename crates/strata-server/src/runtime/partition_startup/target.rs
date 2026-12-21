//! Selects the evidence required by each reclaimed startup path.

use anyhow::{Context, Result, ensure};
use strata_node::archive::CheckpointRetentionPolicy;
use strata_node::coord::{A5ArchiveMode, PartitionHead};
use strata_node::doc::{DocError, ReclaimedJournalStartup};
use strata_node::repl::ReplicaState;
use strata_substrate::{Epoch, LogPoint, LogPosition, SharedPrimaryStore};

use crate::config::NetworkConfig;
use crate::protected_takeover::ProtectedStreams;

use super::{HeadRecord, verify_protected_restart};

pub(crate) enum ReclaimedStartupTarget<'a> {
    LocalNode(&'a str),
    PendingLegacyRegrow(&'a str, LogPosition),
    PendingStagedRegrow(&'a str, LogPosition, &'a CheckpointRetentionPolicy),
    StagedOwnerWithLocalSuffix(&'a str, &'a CheckpointRetentionPolicy),
    Replica,
    PendingSealedOwner(&'a str, &'a CheckpointRetentionPolicy),
    ActiveStagedOwner(&'a str, &'a CheckpointRetentionPolicy),
    ActiveSharedOwner(&'a str, &'a CheckpointRetentionPolicy),
    SharedQuorumOwner(&'a str, &'a CheckpointRetentionPolicy),
    SharedQuorumReplica(&'a CheckpointRetentionPolicy),
    SharedStandby(&'a str, &'a CheckpointRetentionPolicy),
    SharedCutover(&'a str, &'a CheckpointRetentionPolicy),
}

impl<'a> ReclaimedStartupTarget<'a> {
    pub(super) fn for_node(
        network: &NetworkConfig,
        streams: Option<&'a ProtectedStreams>,
        head: &PartitionHead,
        node_id: &'a str,
        base: LogPoint,
        promised: Epoch,
    ) -> Result<Self> {
        let local_owner = head.owner == node_id;
        if local_owner && head.covered_staged_activation_barrier(base).is_some() {
            return Self::for_covered_staged_barrier(network, streams, head, node_id);
        }
        let Some(streams) = streams else {
            return Ok(Self::LocalNode(node_id));
        };
        if let Some(target) = Self::for_shared_quorum(network, streams, head, node_id, base)? {
            return Ok(target);
        }
        if let Some(watermark) =
            verify_protected_restart(network, streams, head, node_id, Some(base))?
        {
            return Ok(if network.staged_a5 {
                Self::PendingStagedRegrow(node_id, watermark, streams.retention())
            } else {
                Self::PendingLegacyRegrow(node_id, watermark)
            });
        }
        if local_owner {
            return Ok(Self::for_protected_owner(network, streams, head, node_id));
        }
        if head.uses_shared_a5() && promised > head.epoch {
            return Ok(Self::SharedStandby(node_id, streams.retention()));
        }
        Ok(Self::LocalNode(node_id))
    }

    fn for_shared_quorum(
        network: &NetworkConfig,
        streams: &'a ProtectedStreams,
        head: &PartitionHead,
        node_id: &'a str,
        base: LogPoint,
    ) -> Result<Option<Self>> {
        let retention = streams.retention();
        let target = if head.owner == node_id {
            head.shared_quorum_replay_epoch(base)
                .map(|_| Self::SharedQuorumOwner(node_id, retention))
        } else {
            (network.shared_only_a5
                && !head.degraded
                && !head.sealed_recovery_required
                && head.shared_a5_since_epoch.is_some())
            .then_some(Self::SharedQuorumReplica(retention))
        };
        ensure!(
            target.is_none() || (network.stages_a5() && streams.includes(head)),
            "reclaimed shared quorum startup requires matching protected archive settings"
        );
        Ok(target)
    }

    fn for_protected_owner(
        network: &NetworkConfig,
        streams: &'a ProtectedStreams,
        head: &PartitionHead,
        node_id: &'a str,
    ) -> Self {
        let retention = streams.retention();
        if head.sealed_recovery_required {
            Self::PendingSealedOwner(node_id, retention)
        } else if head.uses_shared_a5() {
            Self::ActiveSharedOwner(node_id, retention)
        } else if network.shared_only_a5 && head.shared_a5_since_epoch.is_none() {
            Self::SharedCutover(node_id, retention)
        } else if network.staged_a5
            && (!head.degraded
                || !head.activated
                || head.a5_archive_mode() == A5ArchiveMode::Staged)
        {
            Self::StagedOwnerWithLocalSuffix(node_id, retention)
        } else {
            Self::LocalNode(node_id)
        }
    }

    fn for_covered_staged_barrier(
        network: &NetworkConfig,
        streams: Option<&'a ProtectedStreams>,
        head: &PartitionHead,
        node_id: &'a str,
    ) -> Result<Self> {
        let streams = streams
            .context("startup with a reclaimed staged A5 barrier requires a protected archive")?;
        ensure!(
            network.stages_a5(),
            "startup with a reclaimed staged A5 barrier requires staged archive recovery"
        );
        verify_protected_restart(network, streams, head, node_id, None)?;
        let retention = streams.retention();
        Ok(if network.shared_only_a5 {
            Self::SharedCutover(node_id, retention)
        } else {
            Self::ActiveStagedOwner(node_id, retention)
        })
    }

    pub(super) const fn ordinary_owner(&self) -> Option<&'a str> {
        match self {
            Self::LocalNode(node_id)
            | Self::PendingLegacyRegrow(node_id, _)
            | Self::PendingStagedRegrow(node_id, _, _)
            | Self::StagedOwnerWithLocalSuffix(node_id, _)
            | Self::SharedQuorumOwner(node_id, _)
            | Self::ActiveStagedOwner(node_id, _)
            | Self::SharedCutover(node_id, _) => Some(node_id),
            _ => None,
        }
    }

    pub(super) async fn prepare<E: SharedPrimaryStore>(
        self,
        env: &E,
        replica: &ReplicaState,
        record: HeadRecord,
    ) -> Result<Option<ReclaimedJournalStartup>, DocError> {
        match self {
            Self::StagedOwnerWithLocalSuffix(node_id, retention) => {
                ReclaimedJournalStartup::prepare_staged_owner_with_local_suffix(
                    env, replica, node_id, record, retention,
                )
                .await
            }
            Self::PendingLegacyRegrow(node_id, watermark) => {
                ReclaimedJournalStartup::prepare_legacy_regrow_at_head(
                    env, replica, node_id, record, watermark,
                )
                .await
            }
            Self::PendingStagedRegrow(node_id, watermark, retention) => {
                ReclaimedJournalStartup::prepare_staged_regrow_at_head(
                    env, replica, node_id, record, watermark, retention,
                )
                .await
            }
            Self::PendingSealedOwner(node_id, retention) => {
                ReclaimedJournalStartup::prepare_pending_sealed_owner_with_retention(
                    env, replica, node_id, record, retention,
                )
                .await
            }
            Self::ActiveStagedOwner(node_id, retention) => {
                ReclaimedJournalStartup::prepare_staged_owner_with_archived_barrier(
                    env, replica, node_id, record, retention,
                )
                .await
            }
            Self::ActiveSharedOwner(node_id, retention) => {
                ReclaimedJournalStartup::prepare_active_shared_owner_at_head(
                    env, replica, node_id, record, retention,
                )
                .await
            }
            Self::SharedQuorumOwner(node_id, retention) => {
                ReclaimedJournalStartup::prepare_shared_quorum_owner_at_head(
                    env, replica, node_id, record, retention,
                )
                .await
            }
            Self::SharedQuorumReplica(retention) => {
                ReclaimedJournalStartup::prepare_shared_quorum_replica_at_head(
                    env, replica, record, retention,
                )
                .await
            }
            Self::SharedStandby(node_id, retention) => {
                ReclaimedJournalStartup::prepare_shared_standby_with_retention(
                    env, replica, node_id, record, retention,
                )
                .await
            }
            Self::SharedCutover(node_id, retention) => {
                ReclaimedJournalStartup::prepare_shared_cutover_at_head(
                    env, replica, node_id, record, retention,
                )
                .await
            }
            Self::Replica | Self::LocalNode(_) => {
                ReclaimedJournalStartup::prepare_at_head(
                    env,
                    replica,
                    self.ordinary_owner(),
                    record,
                )
                .await
            }
        }
    }
}
