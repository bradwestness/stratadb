//! Live `{ks}.leases.{consumer}` lease & monotonic-liveness coordinator wired directly
//! to [`strata_node::feed`] models (`LeaseDoc`, `InstanceHeartbeatDoc`, `DeliveryAttempt`,
//! `GapRecord`, `MonotonicLivenessTracker`, `plan_rebalance_action`, and
//! `apply_position_expired_policy`) (`specs/client-behavior.md` §6.1).

mod ops;

use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use strata_keys::{KeyElement, KeyPattern};
use strata_node::feed::{
    DeliveryAttempt, InstanceHeartbeatDoc, LeaseDoc, MonotonicLivenessTracker, ObservedLease,
    RebalanceAction, plan_rebalance_action,
};
use strata_substrate::MonoTime;

use crate::client::StrataClient;
use crate::error::ClientError;
use crate::feed::OnPositionExpired;
use crate::types::{DeleteOptions, DocVersion, KeyspaceRef, PutOptions, ScanOptions};

use self::ops::{
    apply_gap_policy, apply_split_lineage_op, encode_json, from_node_ver, seed_initial_leases_op,
    str_pair, to_node_ver,
};

/// Outcome of one [`crate::LiveFeedProcessor::rebalance_once`] cycle.
#[non_exhaustive]
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RebalanceReport {
    pub owned_partitions: BTreeSet<String>,
    pub live_instances: BTreeSet<String>,
    pub claimed_or_stolen: Option<String>,
    pub replay_requested: bool,
}

/// Live client-side coordinator for strict partition-ordered `{ks}.leases.{consumer}` processing.
pub(crate) struct LeaseCoordinator {
    client: StrataClient,
    lease_ks: KeyspaceRef,
    instance_id: String,
    instance_liveness: MonotonicLivenessTracker,
    lease_liveness: MonotonicLivenessTracker,
    owned_versions: BTreeMap<String, (LeaseDoc, DocVersion)>,
}

impl LeaseCoordinator {
    pub(crate) fn new(client: StrataClient, lease_ks: KeyspaceRef, instance_id: String) -> Self {
        Self {
            client,
            lease_ks,
            instance_id,
            instance_liveness: MonotonicLivenessTracker::new(),
            lease_liveness: MonotonicLivenessTracker::new(),
            owned_versions: BTreeMap::new(),
        }
    }

    pub(crate) fn set_lease_keyspace(&mut self, lease_ks: KeyspaceRef) {
        self.lease_ks = lease_ks;
    }

    pub(crate) fn owned_partitions(&self) -> BTreeSet<String> {
        self.owned_versions.keys().cloned().collect()
    }

    /// Idempotently seeds partition leases (`if_not_exists`) FIRST and writes `("init", "init")`
    /// LAST so a mid-seed crash never leaves partitions permanently unseeded.
    pub(crate) async fn seed_initial_leases(
        &self,
        partition_ids: &[String],
    ) -> Result<bool, ClientError> {
        seed_initial_leases_op(&self.client, &self.lease_ks, partition_ids).await
    }

    /// Writes `("instance", instance_id)` heartbeat to advance its `DocumentVersion`.
    pub(crate) async fn heartbeat_instance(&self) -> Result<DocVersion, ClientError> {
        let body = encode_json(&InstanceHeartbeatDoc {
            instance_id: self.instance_id.clone(),
        })?;
        let key = str_pair("instance", &self.instance_id);
        let out = self
            .client
            .put(&self.lease_ks, &key, body, PutOptions::default())
            .await?;
        Ok(out.version)
    }

    /// Executes one 10s rebalance & renew cycle: heartbeats instance, updates monotonic 30s
    /// liveness, renews owned leases via CAS (updating observed versions & liveness before
    /// planning), runs `plan_rebalance_action`, and checks `("control", "replay")`.
    pub(crate) async fn rebalance_and_renew(
        &mut self,
        now: MonoTime,
    ) -> Result<RebalanceReport, ClientError> {
        let hb_ver = self.heartbeat_instance().await?;
        self.instance_liveness
            .observe(&self.instance_id, to_node_ver(hb_ver), now);

        let live_instances = self.scan_live_instances(now).await?;
        let mut leases = self.scan_leases(now).await?;
        for obs in &mut leases {
            if obs.doc.owner.as_deref() != Some(self.instance_id.as_str()) {
                continue;
            }
            let expected = from_node_ver(obs.version);
            if let Some(new_ver) = self
                .put_lease_cas(&obs.doc.partition_id, &obs.doc, expected, true)
                .await?
            {
                let nv = to_node_ver(new_ver);
                obs.version = nv;
                self.lease_liveness.observe(&obs.doc.partition_id, nv, now);
            } else {
                obs.doc.owner = None;
            }
        }

        let action = plan_rebalance_action(
            &self.instance_id,
            &live_instances,
            &leases,
            &self.lease_liveness,
            now,
        );
        let claimed_or_stolen = self.apply_rebalance_action(action, &leases).await?;
        let replay_requested = self.get_replay_control_version().await?.is_some();
        Ok(RebalanceReport {
            owned_partitions: self.owned_partitions(),
            live_instances,
            claimed_or_stolen,
            replay_requested,
        })
    }

    async fn scan_live_instances(
        &mut self,
        now: MonoTime,
    ) -> Result<BTreeSet<String>, ClientError> {
        let pattern = KeyPattern::default()
            .eq(KeyElement::String("instance".to_owned()))
            .any();
        let mut active_ids = BTreeSet::new();
        let mut live = BTreeSet::from([self.instance_id.clone()]);
        for doc in self.scan_all_pages(&pattern).await? {
            let Ok(hb) = serde_json::from_slice::<InstanceHeartbeatDoc>(&doc.json) else {
                continue;
            };
            active_ids.insert(hb.instance_id.clone());
            self.instance_liveness
                .observe(&hb.instance_id, to_node_ver(doc.version), now);
            if !self.instance_liveness.is_expired(&hb.instance_id, now) {
                live.insert(hb.instance_id);
            }
        }
        self.instance_liveness.retain_ids(&active_ids);
        Ok(live)
    }

    async fn scan_leases(&mut self, now: MonoTime) -> Result<Vec<ObservedLease>, ClientError> {
        let pattern = KeyPattern::default()
            .eq(KeyElement::String("lease".to_owned()))
            .any();
        let docs = self.scan_all_pages(&pattern).await?;
        let mut active_pids = BTreeSet::new();
        let mut out = Vec::with_capacity(docs.len());
        self.owned_versions.clear();
        for doc in docs {
            let Ok(lease) = serde_json::from_slice::<LeaseDoc>(&doc.json) else {
                continue;
            };
            active_pids.insert(lease.partition_id.clone());
            self.lease_liveness
                .observe(&lease.partition_id, to_node_ver(doc.version), now);
            if lease.owner.as_deref() == Some(self.instance_id.as_str()) {
                self.owned_versions
                    .insert(lease.partition_id.clone(), (lease.clone(), doc.version));
            }
            out.push(ObservedLease {
                doc: lease,
                version: to_node_ver(doc.version),
            });
        }
        self.lease_liveness.retain_ids(&active_pids);
        out.sort_by(|a, b| a.doc.partition_id.cmp(&b.doc.partition_id));
        Ok(out)
    }

    async fn apply_rebalance_action(
        &mut self,
        action: RebalanceAction,
        leases: &[ObservedLease],
    ) -> Result<Option<String>, ClientError> {
        let (pid, expected_ver) = match action {
            RebalanceAction::None => return Ok(None),
            RebalanceAction::Claim {
                partition_id,
                expected_version,
            }
            | RebalanceAction::Steal {
                partition_id,
                expected_version,
                ..
            } => (partition_id, from_node_ver(expected_version)),
        };
        let Some(target) = leases.iter().find(|l| l.doc.partition_id == pid) else {
            return Ok(None);
        };
        let mut updated = target.doc.clone();
        updated.owner = Some(self.instance_id.clone());
        Ok(self
            .put_lease_cas(&pid, &updated, expected_ver, false)
            .await?
            .map(|_| pid))
    }

    /// Updates checkpoint `(epoch, position)` on an owned lease and clears `delivery`.
    pub(crate) async fn checkpoint_lease(
        &mut self,
        partition_id: &str,
        epoch: u64,
        position: u64,
    ) -> Result<(), ClientError> {
        let Some((mut doc, expected)) = self.owned_versions.get(partition_id).cloned() else {
            return Ok(());
        };
        doc.epoch = epoch;
        doc.position = doc.position.max(position);
        doc.delivery = None;
        let _ = self
            .put_lease_cas(partition_id, &doc, expected, true)
            .await?;
        Ok(())
    }

    /// Persists crash-safe single-record `delivery` attempt tracking (accumulating across
    /// retries on the same `position`).
    pub(crate) async fn record_delivery_attempt(
        &mut self,
        partition_id: &str,
        position: u64,
        attempts_delta: u32,
    ) -> Result<(), ClientError> {
        let Some((mut doc, expected)) = self.owned_versions.get(partition_id).cloned() else {
            return Ok(());
        };
        let prior = doc
            .delivery
            .as_ref()
            .filter(|d| d.position == position)
            .map_or(0, |d| d.attempts);
        doc.delivery = Some(DeliveryAttempt {
            position,
            attempts: prior.saturating_add(attempts_delta),
        });
        let _ = self
            .put_lease_cas(partition_id, &doc, expected, true)
            .await?;
        Ok(())
    }

    /// Executes ONE atomic `Batch` deleting the sealed parent lease (`if_version`) and creating
    /// each child lease (`if_not_exists`, `position = 0`, `owner = self.instance_id`).
    pub(crate) async fn apply_split_lineage(
        &mut self,
        parent_pid: &str,
        child_pids: &[String],
    ) -> Result<bool, ClientError> {
        let Some(parent_ver) = self.owned_versions.get(parent_pid).map(|(_, v)| *v) else {
            return Ok(false);
        };
        if let Some((children, ver)) = apply_split_lineage_op(
            &self.client,
            &self.lease_ks,
            &self.instance_id,
            parent_pid,
            parent_ver,
            child_pids,
        )
        .await?
        {
            self.owned_versions.remove(parent_pid);
            for child in children {
                self.owned_versions
                    .insert(child.partition_id.clone(), (child, ver));
            }
            Ok(true)
        } else {
            self.owned_versions.remove(parent_pid);
            Ok(false)
        }
    }

    /// Records an opt-in `OnPositionExpired` restart gap on the partition lease (`gaps`, max 10).
    pub(crate) async fn record_position_expired_gap(
        &mut self,
        partition_id: &str,
        policy: OnPositionExpired,
        earliest_available: u64,
        latest_position: u64,
        now_ms: u64,
    ) -> Result<u64, ClientError> {
        let Some((mut doc, expected)) = self.owned_versions.get(partition_id).cloned() else {
            return Err(ClientError::PositionExpired { earliest_available });
        };
        let next = apply_gap_policy(
            &mut doc,
            policy,
            earliest_available,
            latest_position,
            now_ms,
        )?;
        if self
            .put_lease_cas(partition_id, &doc, expected, true)
            .await?
            .is_none()
        {
            return Err(ClientError::VersionConflict {
                expected: Some((expected.epoch, expected.position)),
                actual: None,
                exists: true,
                op_index: None,
            });
        }
        Ok(next)
    }

    /// Returns the `DocumentVersion` of `("control", "replay")` if present.
    pub(crate) async fn get_replay_control_version(
        &self,
    ) -> Result<Option<DocVersion>, ClientError> {
        Ok(self
            .client
            .get(&self.lease_ks, &str_pair("control", "replay"), None)
            .await?
            .map(|doc| doc.version))
    }

    /// Deletes `("control", "replay")` conditionally using CAS `if_version`.
    pub(crate) async fn clear_replay_control_if_version(
        &self,
        expected: DocVersion,
    ) -> Result<(), ClientError> {
        let opts = DeleteOptions {
            if_version: Some(expected),
            ..DeleteOptions::default()
        };
        match self
            .client
            .delete(&self.lease_ks, &str_pair("control", "replay"), opts)
            .await
        {
            Ok(_)
            | Err(ClientError::VersionConflict { .. } | ClientError::DocumentNotFound { .. }) => {
                Ok(())
            }
            Err(err) => Err(err),
        }
    }

    /// Gracefully releases every lease owned by `self.instance_id` (`owner = None` via CAS)
    /// and deletes `("instance", self.instance_id)` for instant takeover.
    pub(crate) async fn release_all_gracefully(&mut self) -> Result<usize, ClientError> {
        let owned = std::mem::take(&mut self.owned_versions);
        let mut released = 0usize;
        let mut first_err: Option<ClientError> = None;
        for (pid, (mut doc, expected)) in owned {
            let prev_doc = doc.clone();
            doc.owner = None;
            let opts = PutOptions {
                if_version: Some(expected),
                ..PutOptions::default()
            };
            let key = str_pair("lease", &pid);
            match self
                .client
                .put(&self.lease_ks, &key, encode_json(&doc)?, opts)
                .await
            {
                Ok(_) => released += 1,
                Err(ClientError::VersionConflict { .. }) => {}
                Err(err) => {
                    self.owned_versions.insert(pid, (prev_doc, expected));
                    if first_err.is_none() {
                        first_err = Some(err);
                    }
                }
            }
        }
        let inst_key = str_pair("instance", &self.instance_id);
        if let Err(err) = self
            .client
            .delete(&self.lease_ks, &inst_key, DeleteOptions::default())
            .await
            && !matches!(err, ClientError::DocumentNotFound { .. })
            && first_err.is_none()
        {
            first_err = Some(err);
        }
        match first_err {
            Some(err) => Err(err),
            None => Ok(released),
        }
    }

    async fn put_lease_cas(
        &mut self,
        partition_id: &str,
        doc: &LeaseDoc,
        expected: DocVersion,
        evict_on_conflict: bool,
    ) -> Result<Option<DocVersion>, ClientError> {
        let opts = PutOptions {
            if_version: Some(expected),
            ..PutOptions::default()
        };
        let key = str_pair("lease", partition_id);
        match self
            .client
            .put(&self.lease_ks, &key, encode_json(doc)?, opts)
            .await
        {
            Ok(res) => {
                self.owned_versions
                    .insert(partition_id.to_owned(), (doc.clone(), res.version));
                Ok(Some(res.version))
            }
            Err(ClientError::VersionConflict { .. }) => {
                if evict_on_conflict {
                    self.owned_versions.remove(partition_id);
                }
                Ok(None)
            }
            Err(err) => Err(err),
        }
    }

    async fn scan_all_pages(
        &self,
        pattern: &KeyPattern,
    ) -> Result<Vec<crate::types::Document>, ClientError> {
        let mut out = Vec::new();
        let mut page_token = Bytes::new();
        loop {
            let opts = ScanOptions {
                page_token: page_token.clone(),
                ..ScanOptions::default()
            };
            let page = self.client.scan(&self.lease_ks, pattern, opts).await?;
            out.extend(page.documents);
            if page.next_page_token.is_empty() || page.next_page_token == page_token {
                break;
            }
            page_token = page.next_page_token;
        }
        Ok(out)
    }
}
