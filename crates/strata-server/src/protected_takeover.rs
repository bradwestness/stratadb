//! Automatic protected recovery for the partition hosted by this server.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;
use std::sync::Arc;

use anyhow::{Context, Result, ensure};
use strata_node::TierProfile;
use strata_node::archive::CheckpointRetentionPolicy;
use strata_node::coord::{PartitionHead, PartitionState, RetentionClass, load_head};
use strata_node::repl::{ReplError, ReplicaState};
use strata_substrate::{Env, Epoch, LogPoint, VersionToken};

use crate::config::{ProtectedArchiveConfig, ServerConfig};
use crate::grpc::ServerContext;

mod worker;
pub(crate) use worker::run_until_owner;

#[derive(Clone)]
pub(crate) struct TakeoverPolicy {
    streams: ProtectedStreams,
}

#[derive(Clone)]
pub(crate) struct ProtectedStreams {
    generation: NonZeroU64,
    retention: Arc<CheckpointRetentionPolicy>,
}

impl ProtectedStreams {
    pub(crate) fn includes(&self, head: &PartitionHead) -> bool {
        head.generation == self.generation.get()
            && head.state == PartitionState::Active
            && head.tier_profile == TierProfile::Full
            && self.retention.protects(head.retention_class)
    }

    pub(crate) fn retention(&self) -> &Arc<CheckpointRetentionPolicy> {
        &self.retention
    }
}

impl TryFrom<&ProtectedArchiveConfig> for TakeoverPolicy {
    type Error = anyhow::Error;

    fn try_from(config: &ProtectedArchiveConfig) -> Result<Self> {
        ensure!(
            !config.retention_classes.is_empty(),
            "network.protected_archive.retention_classes must contain a protected class"
        );
        let mut historical = BTreeMap::new();
        for assignment in &config.historical {
            ensure!(
                !assignment.retention_classes.is_empty()
                    && assignment
                        .retention_classes
                        .is_subset(&config.retention_classes),
                "historical retention classes for epoch {} require protection",
                assignment.epoch
            );
            ensure!(
                historical
                    .insert(
                        Epoch(assignment.epoch.get()),
                        assignment.retention_classes.clone()
                    )
                    .is_none(),
                "historical retention classes for epoch {} are configured twice",
                assignment.epoch
            );
        }
        Ok(Self {
            streams: ProtectedStreams {
                generation: config.generation,
                retention: Arc::new(CheckpointRetentionPolicy::new(
                    config.retention_classes.clone(),
                    historical,
                )),
            },
        })
    }
}

impl TakeoverPolicy {
    pub(crate) fn configured(config: &ServerConfig) -> Result<Option<Self>> {
        let Some(protected) = &config.network.protected_archive else {
            ensure!(
                !config.network.stages_a5(),
                "network.staged_a5 and network.shared_only_a5 require network.protected_archive"
            );
            return Ok(None);
        };
        ensure!(
            config.node.default_profile == TierProfile::Full,
            "network.protected_archive requires the full storage profile"
        );
        Ok(Some(Self::try_from(protected)?))
    }

    pub(crate) fn streams(&self) -> &ProtectedStreams {
        &self.streams
    }

    pub(crate) fn historical_classes(&self) -> &BTreeMap<Epoch, BTreeSet<RetentionClass>> {
        self.streams.retention.historical_classes()
    }

    pub(crate) async fn recovers_on_startup(
        &self,
        ctx: &ServerContext,
        head: &PartitionHead,
        token: &VersionToken,
        replica: &ReplicaState,
    ) -> Result<bool, ReplError> {
        if !self.allows_head(head) || head.owner_node_epoch == 0 {
            return Ok(false);
        }
        if head.requires_protected_a5_recovery() {
            return Ok(true);
        }
        if !head.activated {
            return Ok(head.sealed_recovery_required);
        }
        if ctx
            .bootstrap_archive
            .as_ref()
            .is_some_and(|archive| archive.can_resume_reclaimed_owner(token))
            || replica.has_intact_barrier_for_epoch(head.epoch).await
        {
            return Ok(false);
        }
        if ctx.staged_a5.is_some()
            || head.shared_a5_since_epoch.is_some()
            || replica.replay_base().await.position.0 == 0
        {
            return Ok(true);
        }
        let Some(position) = head
            .owner_history
            .get(&head.epoch.0)
            .and_then(|entry| entry.first_position)
        else {
            return Ok(true);
        };
        let log = ctx.env.log_device().ok_or(ReplError::MissingLogDevice)?;
        let barrier = LogPoint {
            position,
            epoch: head.epoch,
        };
        Ok(!replica
            .confirms_reclaimed_owner_barrier(log, head.generation, barrier)
            .await?)
    }

    /// Admits a pending claim after ordinary startup recovery has restamped it.
    pub(crate) async fn admits_pending_claim(
        &self,
        ctx: &ServerContext,
        epoch: Epoch,
    ) -> Result<bool> {
        let (head, _) = load_head(ctx.env.primary_store(), &ctx.partition_id)
            .await
            .context("reload partition head after incomplete A5 recovery")?;
        Ok(self.allows_head(&head)
            && !head.activated
            && head.archive_fence.is_some()
            && head.epoch == epoch
            && head.owner == ctx.node_id
            && ctx
                .env
                .local_node_epoch(&ctx.node_id)
                .is_some_and(|boot| boot.get() == head.owner_node_epoch))
    }

    fn allows_head(&self, head: &PartitionHead) -> bool {
        self.streams.includes(head)
            && (head.degraded || head.requires_protected_a5_recovery())
            && head.prev_quorum.is_none()
    }
}

#[cfg(all(test, unix))]
mod live_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::NetworkConfig;

    #[test]
    fn protection_matches_only_the_configured_generation_and_classes() {
        let network: NetworkConfig = toml::from_str(
            r#"
            [protected_archive]
            generation = 1
            retention_classes = ["standard", "archive"]

            [[protected_archive.historical]]
            epoch = 1
            retention_classes = ["archive"]
            "#,
        )
        .unwrap();
        let policy = TakeoverPolicy::try_from(network.protected_archive.as_ref().unwrap()).unwrap();
        assert_eq!(
            policy.historical_classes()[&Epoch(1)],
            BTreeSet::from([RetentionClass::Archive])
        );
        let mut head =
            PartitionHead::initial("p0", "owner", BTreeSet::from(["owner".to_owned()]), 1).unwrap();
        assert!(policy.allows_head(&head));
        head.retention_class = RetentionClass::Hot;
        assert!(!policy.allows_head(&head));
        head.retention_class = RetentionClass::Standard;
        head.generation = 2;
        assert!(!policy.allows_head(&head));
    }
}
