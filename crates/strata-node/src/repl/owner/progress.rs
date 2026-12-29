//! Publishes owner progress for follower routing and commit heartbeats.

use std::sync::Arc;

use strata_substrate::{Epoch, LogPoint, VersionToken};
use tokio::sync::watch;

use crate::{TierProfile, coord::PartitionHead};

use super::PartitionOwner;

/// Cached owner authority and the exact log point eligible for heartbeat advertisement.
pub struct OwnerProgress {
    epoch: Epoch,
    stepped_down: bool,
    advertises: bool,
    peers: Arc<[String]>,
    committed: Option<LogPoint>,
}

impl OwnerProgress {
    pub(super) fn new(head: &PartitionHead, node_id: &str) -> Self {
        Self {
            epoch: head.epoch,
            stepped_down: false,
            advertises: false,
            peers: peers(head, node_id),
            committed: None,
        }
    }

    /// Returns the published owner epoch while the owner has not stepped down.
    #[must_use]
    pub fn serving_epoch(&self) -> Option<Epoch> {
        (!self.stepped_down).then_some(self.epoch)
    }

    /// Returns the owner epoch, exact committed point and active peers for a heartbeat.
    #[must_use]
    pub fn heartbeat(&self) -> Option<(Epoch, LogPoint, Arc<[String]>)> {
        if !self.advertises || self.stepped_down || self.peers.is_empty() {
            return None;
        }
        Some((self.epoch, self.committed?, Arc::clone(&self.peers)))
    }
}

impl PartitionOwner {
    /// Watches owner progress without acquiring the document-store or replica mutex.
    #[must_use]
    pub fn watch_progress(&self) -> watch::Receiver<OwnerProgress> {
        self.progress.subscribe()
    }

    /// Marks this partition owner stepped down so no further writes or heartbeats proceed.
    pub fn step_down(&mut self) {
        self.stepped_down = true;
        self.progress
            .send_modify(|progress| progress.stepped_down = true);
    }

    pub(in crate::repl) fn set_ready(&mut self, ready: bool) {
        self.ready = ready;
        self.progress.send_modify(|progress| {
            progress.advertises = ready && advertises(&self.head);
        });
    }

    pub(in crate::repl) fn set_head(&mut self, head: PartitionHead, token: VersionToken) {
        let membership_changed = head.replicas != self.head.replicas;
        self.head = head;
        self.head_token = token;
        self.progress.send_modify(|progress| {
            if self.head.epoch != progress.epoch {
                progress.committed = None;
                progress.epoch = self.head.epoch;
            }
            if membership_changed {
                progress.peers = peers(&self.head, &self.node_id);
            }
            progress.advertises = self.ready && advertises(&self.head);
        });
    }

    pub(in crate::repl) async fn publish_commit(&self) {
        if let Some(point) = self
            .local_replica
            .commit_as_owner(self.head.epoch, self.commit_index)
            .await
        {
            self.progress
                .send_modify(|progress| progress.committed = Some(point));
        }
    }
}

fn peers(head: &PartitionHead, owner: &str) -> Arc<[String]> {
    head.replicas
        .iter()
        .filter(|id| *id != owner)
        .cloned()
        .collect()
}

fn advertises(head: &PartitionHead) -> bool {
    head.tier_profile == TierProfile::Full && head.activated && !head.degraded
}
