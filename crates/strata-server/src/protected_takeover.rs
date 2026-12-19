//! Automatic protected recovery for the partition hosted by this server.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;

use anyhow::{Context, Result, ensure};
use strata_node::TierProfile;
use strata_node::coord::{PartitionHead, PartitionState, RetentionClass, load_head};
use strata_node::repl::ReplicaState;
use strata_substrate::{Env, Epoch};

use crate::config::{ProtectedArchiveConfig, ServerConfig};
use crate::grpc::ServerContext;

mod worker;
pub(crate) use worker::run_until_owner;

pub(crate) struct TakeoverPolicy {
    streams: ProtectedStreams,
    historical: BTreeMap<Epoch, BTreeSet<RetentionClass>>,
}

#[derive(Clone)]
pub(crate) struct ProtectedStreams {
    generation: NonZeroU64,
    classes: BTreeSet<RetentionClass>,
}

impl ProtectedStreams {
    pub(crate) fn includes(&self, head: &PartitionHead) -> bool {
        head.generation == self.generation.get()
            && head.state == PartitionState::Active
            && head.tier_profile == TierProfile::Full
            && self.classes.contains(&head.retention_class)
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
                classes: config.retention_classes.clone(),
            },
            historical,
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

    pub(crate) async fn recovers_on_startup(
        &self,
        head: &PartitionHead,
        replica: &ReplicaState,
        verified_reclaimed_restart: bool,
    ) -> bool {
        if !self.allows_head(head) || head.owner_node_epoch == 0 {
            return false;
        }
        if head.requires_protected_a5_recovery() {
            true
        } else if head.activated {
            !verified_reclaimed_restart && !replica.has_intact_barrier_for_epoch(head.epoch).await
        } else {
            head.sealed_recovery_required
        }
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
            policy.historical[&Epoch(1)],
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
