//! True point-in-time restore (`RestoreToPoint`) reconstructing exact historical document state
//! at `target_timestamp_us` across SST bases, archived segments, and live partition commit logs.

use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use strata_substrate::{Clock, Env, LogPosition};

use crate::catalog::FeedImagePolicy;
use crate::coord::PartitionHead;
use crate::doc::{
    CommittedMutation, DocLogRecord, DocRecordKind, DocumentExpiry, PartitionDocumentStore,
    PutRequest, ScanRequest,
};
use crate::feed::{
    FeedChange, FeedChangeKind, FeedError, FeedItem, FeedReadRequest, read_feed_batch,
};
use crate::index::is_local_index_key;
use crate::oblog::OblogOwner;
use crate::repl::ReplicaState;

use super::OpsError;
use super::audit::{AuditAction, AuditActor, AuditRecord, write_audit_record};

/// Summary returned by [`restore_to_point`] and [`restore_changes_to_point`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RestorePointReport {
    pub source_partition_id: String,
    pub target_partition_id: String,
    pub target_timestamp_us: u64,
    pub restored_documents: u64,
    pub skipped_after_target: u64,
    pub audit_path: String,
}

/// Point-in-time restore (`RestoreToPoint`): reconstructs exact document state at
/// `target_timestamp_us` across SST base, archived segments, and live commit log
/// (resurrecting documents overwritten or deleted after `target_timestamp_us`, excluding docs
/// created after or deleted/expired before `target_timestamp_us`), writes them into
/// `target_store`, and records an [`AuditRecord`].
#[allow(clippy::too_many_arguments)]
pub async fn restore_to_point<ES: Env, ET: Env>(
    source_env: &ES,
    target_env: &ET,
    generation: u64,
    source_store: &mut PartitionDocumentStore,
    target_store: &mut PartitionDocumentStore,
    target_timestamp_us: u64,
    actor: AuditActor,
    reason: &str,
) -> Result<RestorePointReport, OpsError> {
    if reason.trim().is_empty() {
        return Err(OpsError::InvalidArgument(
            "restore_to_point requires a non-empty reason".to_owned(),
        ));
    }
    let source_pid = source_store.owner().head().partition_id.clone();
    let target_pid = target_store.owner().head().partition_id.clone();

    let (reconstructed, skipped_after_target) =
        reconstruct_partition_as_of(source_env, source_store, target_timestamp_us).await?;
    write_restored_documents_and_audit(
        source_env,
        target_env,
        generation,
        &source_pid,
        &target_pid,
        target_store,
        target_timestamp_us,
        reconstructed,
        skipped_after_target,
        actor,
        reason,
    )
    .await
}

/// Point-in-time restore from an ordered sequence of decoded [`FeedChange`] events (e.g.
/// stateless `OblogOwner` committed frames) into `target_store`, recording an [`AuditRecord`].
#[allow(clippy::too_many_arguments)]
pub async fn restore_changes_to_point<ES: Env, ET: Env>(
    source_env: &ES,
    target_env: &ET,
    generation: u64,
    source_pid: &str,
    target_store: &mut PartitionDocumentStore,
    changes: Vec<FeedChange>,
    target_timestamp_us: u64,
    actor: AuditActor,
    reason: &str,
) -> Result<RestorePointReport, OpsError> {
    if reason.trim().is_empty() {
        return Err(OpsError::InvalidArgument(
            "restore_to_point requires a non-empty reason".to_owned(),
        ));
    }
    let target_pid = target_store.owner().head().partition_id.clone();
    let mut state = PitrReplayState::default();
    for ch in changes {
        state.apply_change(ch, target_timestamp_us);
    }
    let (reconstructed, skipped_after_target) = state.finalize();
    write_restored_documents_and_audit(
        source_env,
        target_env,
        generation,
        source_pid,
        &target_pid,
        target_store,
        target_timestamp_us,
        reconstructed,
        skipped_after_target,
        actor,
        reason,
    )
    .await
}

/// Point-in-time restore from an ordered sequence of decoded [`FeedChange`] events into a
/// stateless [`OblogOwner`] target partition, recording an [`AuditRecord`].
#[allow(clippy::too_many_arguments)]
pub async fn restore_changes_to_oblog_point<ES: Env, ET: Env>(
    source_env: &ES,
    target_env: &ET,
    generation: u64,
    source_pid: &str,
    target_owner: &mut OblogOwner,
    changes: Vec<FeedChange>,
    target_timestamp_us: u64,
    actor: AuditActor,
    reason: &str,
) -> Result<RestorePointReport, OpsError> {
    if reason.trim().is_empty() {
        return Err(OpsError::InvalidArgument(
            "restore_to_point requires a non-empty reason".to_owned(),
        ));
    }
    let target_pid = target_owner.head().partition_id.clone();
    let mut state = PitrReplayState::default();
    for ch in changes {
        state.apply_change(ch, target_timestamp_us);
    }
    let (reconstructed, skipped_after_target) = state.finalize();
    let now_us = target_env.clock().wall().0;
    let now_i64 = i64::try_from(now_us).unwrap_or(i64::MAX);
    let mut restored_documents = 0_u64;
    let mut payloads = Vec::new();
    for (key, json) in reconstructed {
        let rec = DocLogRecord {
            kind: DocRecordKind::Put,
            idempotency_key: None,
            request_fingerprint: 0,
            updated_at_micros: now_i64,
            mutations: vec![CommittedMutation::Put {
                key,
                new_json: json,
                previous: None,
                expiry: DocumentExpiry::default(),
            }],
        };
        payloads.push(rec.encode()?);
        restored_documents = restored_documents.saturating_add(1);
    }
    if !payloads.is_empty() {
        target_owner
            .commit_batch(target_env, payloads)
            .await
            .map_err(|e| OpsError::InvalidArgument(format!("stateless restore commit: {e}")))?;
    }
    write_restore_audit(
        source_env,
        generation,
        source_pid,
        &target_pid,
        target_timestamp_us,
        restored_documents,
        skipped_after_target,
        actor,
        reason,
    )
    .await
}

#[derive(Default)]
pub(super) struct PitrReplayState {
    reconstructed: BTreeMap<Bytes, Bytes>,
    seen_at_or_before: BTreeSet<Bytes>,
    first_after_before_image: BTreeMap<Bytes, Option<Bytes>>,
}

impl PitrReplayState {
    fn seed_live_doc(
        &mut self,
        key: Bytes,
        json: Bytes,
        updated_at_micros: i64,
        expiry: DocumentExpiry,
        target_us: u64,
    ) {
        if is_local_index_key(&key) || expiry.is_expired(target_us) {
            return;
        }
        let updated_us = u64::try_from(updated_at_micros).unwrap_or(0);
        if updated_us <= target_us {
            self.reconstructed.insert(key, json);
        }
    }

    fn apply_change(&mut self, ch: FeedChange, target_us: u64) {
        if is_local_index_key(&ch.key) {
            return;
        }
        let committed_us = u64::try_from(ch.committed_at_micros).unwrap_or(0);
        if committed_us <= target_us {
            self.seen_at_or_before.insert(ch.key.clone());
            match ch.kind {
                FeedChangeKind::Upsert {
                    new_json, expiry, ..
                } => {
                    if expiry.is_expired(target_us) {
                        self.reconstructed.remove(&ch.key);
                    } else {
                        self.reconstructed.insert(ch.key, new_json);
                    }
                }
                FeedChangeKind::Delete { .. } => {
                    self.reconstructed.remove(&ch.key);
                }
            }
            return;
        }
        let previous_expiry = ch.previous_expiry;
        self.first_after_before_image
            .entry(ch.key)
            .or_insert_with(|| {
                if previous_expiry.is_expired(target_us) {
                    None
                } else {
                    match ch.kind {
                        FeedChangeKind::Upsert { old_json, .. } => old_json,
                        FeedChangeKind::Delete { old_json, .. } => Some(old_json),
                    }
                }
            });
    }

    fn finalize(mut self) -> (BTreeMap<Bytes, Bytes>, u64) {
        let mut skipped_after_target = 0_u64;
        for (key, maybe_before) in self.first_after_before_image {
            skipped_after_target = skipped_after_target.saturating_add(1);
            if self.seen_at_or_before.contains(&key) {
                continue;
            }
            match maybe_before {
                Some(old_json) => {
                    self.reconstructed.insert(key, old_json);
                }
                None => {
                    self.reconstructed.remove(&key);
                }
            }
        }
        (self.reconstructed, skipped_after_target)
    }
}

async fn reconstruct_partition_as_of<ES: Env>(
    source_env: &ES,
    source_store: &mut PartitionDocumentStore,
    target_timestamp_us: u64,
) -> Result<(BTreeMap<Bytes, Bytes>, u64), OpsError> {
    let mut state = PitrReplayState::default();
    let mut page_token: Option<Bytes> = None;
    loop {
        let page = source_store
            .scan_linearizable_at(
                source_env,
                &ScanRequest {
                    limit: 256,
                    page_token,
                    ..ScanRequest::default()
                },
                target_timestamp_us,
            )
            .await?;
        for doc in page.documents {
            state.seed_live_doc(
                doc.key,
                doc.json,
                doc.updated_at_micros,
                doc.expiry,
                target_timestamp_us,
            );
        }
        if page.next_page_token.is_none() {
            break;
        }
        page_token = page.next_page_token;
    }

    let head = source_store.owner().head().clone();
    let replica = source_store.owner().replica();
    replay_feed_history_into_state(source_env, &head, replica, target_timestamp_us, &mut state)
        .await?;
    Ok(state.finalize())
}

pub(super) async fn replay_feed_history_into_state<ES: Env>(
    source_env: &ES,
    head: &PartitionHead,
    replica: &ReplicaState,
    target_timestamp_us: u64,
    state: &mut PitrReplayState,
) -> Result<(), OpsError> {
    let tip = replica.commit_index().await;
    if tip.0 == 0 {
        return Ok(());
    }
    let mut after = LogPosition(0);
    let mut had_initial_gap = false;
    let mut first_observed_committed_us: Option<u64> = None;
    while after < tip {
        let req = FeedReadRequest {
            partition_id: &head.partition_id,
            after_position: after,
            max_entries: 512,
            feed_images: FeedImagePolicy::NewAndOld,
        };
        let batch = match read_feed_batch(source_env, Some(head), Some(replica), &req).await {
            Ok(batch) => batch,
            Err(FeedError::PositionExpired { earliest_available })
                if after.0 == 0 && earliest_available.0 > 1 =>
            {
                had_initial_gap = true;
                after = LogPosition(earliest_available.0.saturating_sub(1));
                continue;
            }
            Err(err) => {
                return Err(OpsError::InvalidArgument(format!(
                    "read source history for PITR: {err}"
                )));
            }
        };
        for item in batch.items {
            if let FeedItem::Change(ch) = item {
                if first_observed_committed_us.is_none() {
                    first_observed_committed_us =
                        Some(u64::try_from(ch.committed_at_micros).unwrap_or(0));
                }
                state.apply_change(ch, target_timestamp_us);
            }
        }
        if batch.last_position <= after || batch.sealed {
            break;
        }
        after = batch.last_position;
    }
    if had_initial_gap && first_observed_committed_us.is_none_or(|ts| ts > target_timestamp_us) {
        return Err(OpsError::InvalidArgument(
            "source log history before target_timestamp_us has expired; cannot guarantee exact PITR"
                .to_owned(),
        ));
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn write_restored_documents_and_audit<ES: Env, ET: Env>(
    source_env: &ES,
    target_env: &ET,
    generation: u64,
    source_pid: &str,
    target_pid: &str,
    target_store: &mut PartitionDocumentStore,
    target_timestamp_us: u64,
    reconstructed: BTreeMap<Bytes, Bytes>,
    skipped_after_target: u64,
    actor: AuditActor,
    reason: &str,
) -> Result<RestorePointReport, OpsError> {
    let mut restored_documents = 0_u64;
    for (key, json) in reconstructed {
        target_store
            .put(
                target_env,
                PutRequest {
                    key,
                    json,
                    ..PutRequest::default()
                },
            )
            .await?;
        restored_documents = restored_documents.saturating_add(1);
    }

    write_restore_audit(
        source_env,
        generation,
        source_pid,
        target_pid,
        target_timestamp_us,
        restored_documents,
        skipped_after_target,
        actor,
        reason,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn write_restore_audit<ES: Env>(
    source_env: &ES,
    generation: u64,
    source_pid: &str,
    target_pid: &str,
    target_timestamp_us: u64,
    restored_documents: u64,
    skipped_after_target: u64,
    actor: AuditActor,
    reason: &str,
) -> Result<RestorePointReport, OpsError> {
    let now_us = source_env.clock().wall().0;
    let mut details = BTreeMap::new();
    details.insert("target_partition".to_owned(), target_pid.to_owned());
    details.insert(
        "target_timestamp_us".to_owned(),
        target_timestamp_us.to_string(),
    );
    details.insert(
        "restored_documents".to_owned(),
        restored_documents.to_string(),
    );
    let record = AuditRecord {
        record_id: AuditRecord::deterministic_id(now_us, 4),
        generation,
        timestamp_us: now_us,
        actor,
        action: AuditAction::RestoreToPoint,
        target: source_pid.to_owned(),
        reason: reason.to_owned(),
        outcome: "restored".to_owned(),
        details,
    };
    let audit_path = write_audit_record(source_env.primary_store(), &record).await?;
    Ok(RestorePointReport {
        source_partition_id: source_pid.to_owned(),
        target_partition_id: target_pid.to_owned(),
        target_timestamp_us,
        restored_documents,
        skipped_after_target,
        audit_path: audit_path.as_str().to_owned(),
    })
}
