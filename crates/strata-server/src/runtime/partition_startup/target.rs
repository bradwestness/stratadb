//! Selects the evidence required by each reclaimed startup path.

use anyhow::{Context, Result, ensure};
use strata_node::archive::CheckpointRetentionPolicy;
use strata_node::coord::PartitionHead;
use strata_node::doc::{DocError, ReclaimedJournalStartup};
use strata_node::repl::ReplicaState;
use strata_substrate::{LogPosition, SharedPrimaryStore};

use crate::config::NetworkConfig;
use crate::protected_takeover::ProtectedStreams;

use super::{HeadRecord, verify_protected_restart};

pub(crate) enum ReclaimedStartupTarget<'a> {
    LocalNode(&'a str),
    PendingLegacyRegrow(&'a str, LogPosition),
    Replica,
    PendingSealedOwner(&'a str, &'a CheckpointRetentionPolicy),
    ActiveStagedOwner(&'a str, &'a CheckpointRetentionPolicy),
    ActiveSharedOwner(&'a str, &'a CheckpointRetentionPolicy),
    SharedStandby(&'a str, &'a CheckpointRetentionPolicy),
    SharedCutover(&'a str, &'a CheckpointRetentionPolicy),
}

impl<'a> ReclaimedStartupTarget<'a> {
    pub(super) fn for_covered_staged_barrier(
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
            Self::PendingLegacyRegrow(node_id, watermark) => {
                ReclaimedJournalStartup::prepare_legacy_regrow_at_head(
                    env, replica, node_id, record, watermark,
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
