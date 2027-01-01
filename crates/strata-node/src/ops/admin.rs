//! Operator control-plane operations: rolling-upgrade gate, partition scrubbing (`Scrub`),
//! and audited break-glass head recovery (`UnsafeRecover`).

use std::collections::BTreeMap;
use std::num::NonZeroU64;

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use strata_substrate::{Clock, Env, ObjectPath, ObjectStore, PutMode, StoreError};

use crate::coord::{
    ArchiveFenceRef, HeadCasOutcome, cas_update_head, load_head, retire_node_incarnation,
};
use crate::sst::SstReader;
use crate::sst::manifest::{ManifestScope, ManifestStore};

use super::OpsError;
use super::audit::{
    AuditAction, AuditActor, AuditRecord, MAX_AUDIT_RECORD_BYTES, write_audit_record,
};

/// Rolling-upgrade pause marker stored at `gen-{g}/cluster/upgrade_gate.json`.
///
/// While `paused == true`, automated background rebalancers, auto-splitters, and regrow loops
/// defer non-emergency reconfigurations so operators can roll binaries cleanly.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpgradeGate {
    pub paused: bool,
    pub target_version: String,
    pub updated_at_us: u64,
    pub reason: String,
}

/// Object-store path for the cluster rolling-upgrade gate (`gen-{g}/cluster/upgrade_gate.json`).
pub fn upgrade_gate_path(generation: u64) -> Result<ObjectPath, OpsError> {
    if generation == 0 {
        return Err(OpsError::InvalidArgument(
            "generation must be >= 1".to_owned(),
        ));
    }
    ObjectPath::parse(format!("gen-{generation}/cluster/upgrade_gate.json"))
        .map_err(|e| OpsError::InvalidArgument(e.to_string()))
}

/// Persists `gate` and records an immutable [`AuditRecord`].
pub async fn set_upgrade_gate<S: ObjectStore>(
    store: &S,
    generation: u64,
    gate: &UpgradeGate,
    actor: AuditActor,
) -> Result<ObjectPath, OpsError> {
    let path = upgrade_gate_path(generation)?;
    let bytes = serde_json::to_vec(gate)
        .map_err(|e| OpsError::Codec(format!("encode upgrade gate: {e}")))?;
    let mode = match store.head(&path).await {
        Ok(meta) => PutMode::Update(meta.token),
        Err(StoreError::NotFound(_)) => PutMode::Create,
        Err(err) => return Err(OpsError::Store(err)),
    };
    let payload = Bytes::from(bytes);
    match store.put(&path, payload.clone(), mode).await {
        Ok(_) => {}
        Err(err @ StoreError::Indeterminate(_)) => {
            let obj = store
                .get_for_readback(&path, Some(0..MAX_AUDIT_RECORD_BYTES as u64 + 1))
                .await
                .map_err(|_| OpsError::Store(err.clone()))?;
            if obj.bytes != payload {
                return Err(OpsError::Store(err));
            }
        }
        Err(err) => return Err(OpsError::Store(err)),
    }
    let mut details = BTreeMap::new();
    details.insert("paused".to_owned(), gate.paused.to_string());
    details.insert("target_version".to_owned(), gate.target_version.clone());
    let record = AuditRecord {
        record_id: AuditRecord::deterministic_id(gate.updated_at_us, 1),
        generation,
        timestamp_us: gate.updated_at_us,
        actor,
        action: AuditAction::UpgradeGateChanged,
        target: path.as_str().to_owned(),
        reason: gate.reason.clone(),
        outcome: "ok".to_owned(),
        details,
    };
    write_audit_record(store, &record).await
}

/// Loads the current rolling-upgrade gate, returning `Ok(None)` if never configured.
pub async fn load_upgrade_gate<S: ObjectStore>(
    store: &S,
    generation: u64,
) -> Result<Option<UpgradeGate>, OpsError> {
    let path = upgrade_gate_path(generation)?;
    match store
        .get(&path, Some(0..MAX_AUDIT_RECORD_BYTES as u64 + 1))
        .await
    {
        Ok(obj) => {
            if obj.bytes.len() > MAX_AUDIT_RECORD_BYTES {
                return Err(OpsError::Codec(format!(
                    "upgrade gate exceeds {MAX_AUDIT_RECORD_BYTES} bytes"
                )));
            }
            serde_json::from_slice(&obj.bytes)
                .map(Some)
                .map_err(|e| OpsError::Codec(format!("decode upgrade gate: {e}")))
        }
        Err(StoreError::NotFound(_)) => Ok(None),
        Err(err) => Err(OpsError::Store(err)),
    }
}

/// Returns `true` when automated background operations are paused by an active [`UpgradeGate`].
pub async fn is_automation_paused<S: ObjectStore>(
    store: &S,
    generation: u64,
) -> Result<bool, OpsError> {
    Ok(load_upgrade_gate(store, generation)
        .await?
        .is_some_and(|gate| gate.paused))
}

/// Integrity verification summary returned by [`scrub_partition`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScrubReport {
    pub partition_id: String,
    pub head_revision: u64,
    pub manifest_version: Option<u64>,
    pub ssts_checked: u64,
    pub bytes_checked: u64,
    pub issues: Vec<String>,
    pub audit_path: String,
}

/// Verifies partition head readability, manifest integrity, and every referenced SST table's
/// checksums and data blocks, recording an immutable [`AuditRecord`].
pub async fn scrub_partition<E: Env>(
    env: &E,
    generation: NonZeroU64,
    partition_id: &str,
    actor: AuditActor,
) -> Result<ScrubReport, OpsError> {
    let (head, _) = load_head(env.primary_store(), partition_id).await?;
    let scope = ManifestScope::new(generation, partition_id)?;
    let manifest = ManifestStore::new(env, scope)?
        .load()
        .await?
        .and_then(|snap| snap.manifest);

    let mut ssts_checked = 0_u64;
    let mut bytes_checked = 0_u64;
    let mut issues = Vec::new();
    let manifest_version = manifest.as_ref().map(|m| m.manifest_version.get());

    if let Some(m) = manifest {
        for table in m.levels.into_iter().flatten() {
            verify_sst_table(
                env.primary_store(),
                &table.path,
                table.size_bytes,
                table.content_sha256.as_deref(),
                &mut ssts_checked,
                &mut bytes_checked,
                &mut issues,
            )
            .await;
        }
    }

    let now_us = env.clock().wall().0;
    let mut details = BTreeMap::new();
    details.insert("ssts_checked".to_owned(), ssts_checked.to_string());
    details.insert("bytes_checked".to_owned(), bytes_checked.to_string());
    details.insert("issue_count".to_owned(), issues.len().to_string());
    let record = AuditRecord {
        record_id: AuditRecord::deterministic_id(now_us, 2),
        generation: generation.get(),
        timestamp_us: now_us,
        actor,
        action: AuditAction::Scrub,
        target: partition_id.to_owned(),
        reason: "operator scrub".to_owned(),
        outcome: if issues.is_empty() {
            "clean".to_owned()
        } else {
            "issues-found".to_owned()
        },
        details,
    };
    let audit_path = write_audit_record(env.primary_store(), &record).await?;
    Ok(ScrubReport {
        partition_id: partition_id.to_owned(),
        head_revision: head.revision,
        manifest_version,
        ssts_checked,
        bytes_checked,
        issues,
        audit_path: audit_path.as_str().to_owned(),
    })
}

async fn verify_sst_table<S: ObjectStore>(
    store: &S,
    path: &ObjectPath,
    expected_size: u64,
    expected_sha256: Option<&str>,
    ssts_checked: &mut u64,
    bytes_checked: &mut u64,
    issues: &mut Vec<String>,
) {
    *ssts_checked = ssts_checked.saturating_add(1);
    let obj = match store.get(path, None).await {
        Ok(obj) => obj,
        Err(err) => {
            issues.push(format!("{path}: read failed: {err}"));
            return;
        }
    };
    let len = obj.bytes.len() as u64;
    *bytes_checked = bytes_checked.saturating_add(len);
    if len != expected_size {
        issues.push(format!(
            "{path}: size mismatch (manifest={expected_size}, actual={len})"
        ));
    }
    if let Some(expected_digest) = expected_sha256 {
        let digest = Sha256::digest(&obj.bytes);
        let actual_digest = crate::catalog::encode_hex(&digest);
        if actual_digest != expected_digest {
            issues.push(format!(
                "{path}: content_sha256 mismatch (manifest={expected_digest}, actual={actual_digest})"
            ));
        }
    }
    match SstReader::open(obj.bytes) {
        Ok(reader) => {
            for idx in 0..reader.block_count() {
                if let Err(err) = reader.read_block(idx) {
                    issues.push(format!("{path}: block {idx} corrupt: {err}"));
                }
            }
        }
        Err(err) => issues.push(format!("{path}: invalid SST format/checksum: {err}")),
    }
}

/// Summary returned by [`unsafe_recover_head`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnsafeRecoverReport {
    pub partition_id: String,
    pub previous_epoch: u64,
    pub new_epoch: u64,
    pub new_owner: String,
    pub audit_path: String,
}

/// Break-glass operator recovery (`UnsafeRecover`): forcibly bumps the partition epoch and
/// transfers ownership to `new_owner` when normal quorum recovery is impossible.
///
/// Requires a non-empty operator `reason` and always records an immutable [`AuditRecord`].
pub async fn unsafe_recover_head<E: Env>(
    env: &E,
    generation: u64,
    partition_id: &str,
    new_owner: &str,
    reason: &str,
    actor: AuditActor,
) -> Result<UnsafeRecoverReport, OpsError> {
    if reason.trim().is_empty() {
        return Err(OpsError::InvalidArgument(
            "unsafe_recover requires an explicit non-empty operator reason".to_owned(),
        ));
    }
    let (head, token) = load_head(env.primary_store(), partition_id).await?;
    let previous_epoch = head.epoch.0;
    let fence = if head.degraded || head.replicas.len() == 1 {
        let min_next_seq = head.archive_fence.as_ref().map_or(1, |f| f.next_seq).max(1);
        Some(ArchiveFenceRef {
            survivor_node: head.owner.clone(),
            next_seq: min_next_seq,
        })
    } else {
        None
    };
    let next = head.next_takeover(new_owner, head.write_nonce.saturating_add(1), fence)?;
    let retired_owner_epoch = if head.owner_node_epoch > 0 && head.owner != new_owner {
        retire_node_incarnation(env.primary_store(), &head.owner, head.owner_node_epoch).await?;
        Some(head.owner_node_epoch)
    } else {
        None
    };
    let committed = match cas_update_head(env.primary_store(), &token, &next).await? {
        HeadCasOutcome::Committed { head, .. } => head,
        HeadCasOutcome::Conflict { .. } => {
            return Err(OpsError::HeadCasConflict(partition_id.to_owned()));
        }
    };
    let now_us = env.clock().wall().0;
    let mut details = BTreeMap::new();
    details.insert("previous_epoch".to_owned(), previous_epoch.to_string());
    details.insert("new_epoch".to_owned(), committed.epoch.0.to_string());
    details.insert("new_owner".to_owned(), committed.owner.clone());
    if let Some(retired) = retired_owner_epoch {
        details.insert("retired_owner_epoch".to_owned(), retired.to_string());
    }
    let record = AuditRecord {
        record_id: AuditRecord::deterministic_id(now_us, 5),
        generation,
        timestamp_us: now_us,
        actor,
        action: AuditAction::UnsafeRecover,
        target: partition_id.to_owned(),
        reason: reason.to_owned(),
        outcome: "recovered".to_owned(),
        details,
    };
    let audit_path = write_audit_record(env.primary_store(), &record).await?;
    Ok(UnsafeRecoverReport {
        partition_id: partition_id.to_owned(),
        previous_epoch,
        new_epoch: committed.epoch.0,
        new_owner: committed.owner,
        audit_path: audit_path.as_str().to_owned(),
    })
}
