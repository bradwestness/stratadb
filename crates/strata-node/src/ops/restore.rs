//! Disaster-recovery cluster restore (`RestoreCluster`) and point-in-time restore
//! (`RestoreToPoint`) engines with immutable operator audit logging.

use std::collections::BTreeMap;

use bytes::Bytes;
use strata_substrate::{Clock, Env, ObjectPath, ObjectStore, PutMode, StoreError};

use crate::catalog::KeyspaceSchema;
use crate::coord::PartitionHead;
use crate::doc::{PartitionDocumentStore, PutRequest, ScanRequest};
use crate::dr::should_mirror_path;

use super::OpsError;
use super::audit::{AuditAction, AuditActor, AuditRecord, write_audit_record};

/// Summary returned by [`restore_cluster_from_secondary`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RestoreClusterReport {
    pub restored_heads: usize,
    pub restored_schemas: usize,
    pub copied_objects: usize,
    pub audit_path: String,
}

#[derive(Default)]
struct ClusterRestorePlan {
    immutable_paths: Vec<ObjectPath>,
    latest_heads: BTreeMap<String, (u64, ObjectPath)>,
    latest_schemas: BTreeMap<String, ((u64, u64), ObjectPath)>,
}

/// Cold-restores cluster immutable artifacts, latest versioned partition heads (`head/v-*`),
/// and latest versioned keyspace schemas (`schema/v-*`) from a secondary DR [`ObjectStore`]
/// into `primary`, writing an immutable [`AuditRecord`].
pub async fn restore_cluster_from_secondary<P: ObjectStore, S: ObjectStore>(
    primary: &P,
    secondary: &S,
    generation: u64,
    timestamp_us: u64,
    dry_run: bool,
    actor: AuditActor,
    reason: &str,
) -> Result<RestoreClusterReport, OpsError> {
    if generation == 0 {
        return Err(OpsError::InvalidArgument(
            "generation must be >= 1".to_owned(),
        ));
    }
    if reason.trim().is_empty() {
        return Err(OpsError::InvalidArgument(
            "restore_cluster requires a non-empty reason".to_owned(),
        ));
    }
    let all_paths = list_all_paths(secondary).await?;
    let plan = build_restore_plan(all_paths);
    let (restored_heads, restored_schemas, copied_objects) = if dry_run {
        (
            plan.latest_heads.len(),
            plan.latest_schemas.len(),
            plan.immutable_paths.len(),
        )
    } else {
        apply_restore_plan(primary, secondary, &plan).await?
    };
    let audit_path = record_restore_cluster_audit(
        primary,
        generation,
        timestamp_us,
        dry_run,
        actor,
        reason,
        restored_heads,
        restored_schemas,
        copied_objects,
    )
    .await?;
    Ok(RestoreClusterReport {
        restored_heads,
        restored_schemas,
        copied_objects,
        audit_path: audit_path.as_str().to_owned(),
    })
}

fn build_restore_plan(paths: Vec<ObjectPath>) -> ClusterRestorePlan {
    let mut plan = ClusterRestorePlan::default();
    for path in paths {
        let s = path.as_str();
        if let Some((pid, rev)) = parse_versioned_head_path(s) {
            update_latest(&mut plan.latest_heads, pid, rev, path);
        } else if let Some((schema_target, ver)) = parse_versioned_schema_path(s) {
            update_latest(&mut plan.latest_schemas, schema_target, ver, path);
        } else if should_mirror_path(s) {
            plan.immutable_paths.push(path);
        }
    }
    plan
}

async fn apply_restore_plan<P: ObjectStore, S: ObjectStore>(
    primary: &P,
    secondary: &S,
    plan: &ClusterRestorePlan,
) -> Result<(usize, usize, usize), OpsError> {
    let mut copied_objects = 0usize;
    for path in &plan.immutable_paths {
        if copy_create_idempotent(secondary, primary, path, path).await? {
            copied_objects += 1;
        }
    }
    let mut restored_heads = 0usize;
    for (pid, (_, src_path)) in &plan.latest_heads {
        let dst = ObjectPath::parse(format!("partitions/{pid}/head"))
            .map_err(|e| OpsError::InvalidArgument(e.to_string()))?;
        if restore_head_object(secondary, primary, src_path, &dst).await? {
            restored_heads += 1;
        }
    }
    let mut restored_schemas = 0usize;
    for (target_key, (_, src_path)) in &plan.latest_schemas {
        let dst = ObjectPath::parse(target_key.clone())
            .map_err(|e| OpsError::InvalidArgument(e.to_string()))?;
        if restore_schema_object(secondary, primary, src_path, &dst).await? {
            restored_schemas += 1;
        }
    }
    Ok((restored_heads, restored_schemas, copied_objects))
}

#[allow(clippy::too_many_arguments)]
async fn record_restore_cluster_audit<P: ObjectStore>(
    primary: &P,
    generation: u64,
    timestamp_us: u64,
    dry_run: bool,
    actor: AuditActor,
    reason: &str,
    restored_heads: usize,
    restored_schemas: usize,
    copied_objects: usize,
) -> Result<ObjectPath, OpsError> {
    let mut details = BTreeMap::new();
    details.insert("dry_run".to_owned(), dry_run.to_string());
    details.insert("restored_heads".to_owned(), restored_heads.to_string());
    details.insert("restored_schemas".to_owned(), restored_schemas.to_string());
    details.insert("copied_objects".to_owned(), copied_objects.to_string());
    let record = AuditRecord {
        record_id: AuditRecord::deterministic_id(timestamp_us, 3),
        generation,
        timestamp_us,
        actor,
        action: AuditAction::RestoreCluster,
        target: format!("gen-{generation}"),
        reason: reason.to_owned(),
        outcome: if dry_run { "dry-run" } else { "restored" }.to_owned(),
        details,
    };
    write_audit_record(primary, &record).await
}

/// Summary returned by [`restore_to_point`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RestorePointReport {
    pub source_partition_id: String,
    pub target_partition_id: String,
    pub target_timestamp_us: u64,
    pub restored_documents: u64,
    pub skipped_after_target: u64,
    pub audit_path: String,
}

/// Point-in-time restore (`RestoreToPoint`): copies live documents from `source_store` whose
/// `updated_at_micros <= target_timestamp_us` into `target_store`, and records an [`AuditRecord`].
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
    let mut restored_documents = 0_u64;
    let mut skipped_after_target = 0_u64;
    let mut page_token: Option<Bytes> = None;

    loop {
        let page = source_store
            .scan_linearizable(
                source_env,
                &ScanRequest {
                    limit: 256,
                    page_token,
                    ..ScanRequest::default()
                },
            )
            .await?;
        for doc in page.documents {
            let updated_us = u64::try_from(doc.updated_at_micros).unwrap_or(0);
            if updated_us <= target_timestamp_us {
                target_store
                    .put(
                        target_env,
                        PutRequest {
                            key: doc.key,
                            json: doc.json,
                            ..PutRequest::default()
                        },
                    )
                    .await?;
                restored_documents = restored_documents.saturating_add(1);
            } else {
                skipped_after_target = skipped_after_target.saturating_add(1);
            }
        }
        if page.next_page_token.is_none() {
            break;
        }
        page_token = page.next_page_token;
    }

    let now_us = source_env.clock().wall().0;
    let mut details = BTreeMap::new();
    details.insert("target_partition".to_owned(), target_pid.clone());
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
        target: source_pid.clone(),
        reason: reason.to_owned(),
        outcome: "restored".to_owned(),
        details,
    };
    let audit_path = write_audit_record(source_env.primary_store(), &record).await?;
    Ok(RestorePointReport {
        source_partition_id: source_pid,
        target_partition_id: target_pid,
        target_timestamp_us,
        restored_documents,
        skipped_after_target,
        audit_path: audit_path.as_str().to_owned(),
    })
}

async fn list_all_paths<S: ObjectStore>(store: &S) -> Result<Vec<ObjectPath>, OpsError> {
    let mut paths = Vec::new();
    let mut start_after: Option<ObjectPath> = None;
    loop {
        let page = store.list(None, start_after.as_ref()).await?;
        if page.is_empty() {
            break;
        }
        let last_path = page.last().map(|m| m.path.clone());
        for obj in page {
            paths.push(obj.path);
        }
        start_after = last_path;
    }
    Ok(paths)
}

async fn copy_create_idempotent<S: ObjectStore, P: ObjectStore>(
    src: &S,
    dst: &P,
    src_path: &ObjectPath,
    dst_path: &ObjectPath,
) -> Result<bool, OpsError> {
    let obj = src.get(src_path, None).await?;
    match dst.put(dst_path, obj.bytes, PutMode::Create).await {
        Ok(_) => Ok(true),
        Err(StoreError::AlreadyExists(_)) => Ok(false),
        Err(err) => Err(OpsError::Store(err)),
    }
}

async fn restore_head_object<S: ObjectStore, P: ObjectStore>(
    src: &S,
    dst: &P,
    src_path: &ObjectPath,
    dst_path: &ObjectPath,
) -> Result<bool, OpsError> {
    let backup = src.get(src_path, None).await?;
    match dst
        .put(dst_path, backup.bytes.clone(), PutMode::Create)
        .await
    {
        Ok(_) => return Ok(true),
        Err(StoreError::AlreadyExists(_)) => {}
        Err(err) => return Err(OpsError::Store(err)),
    }
    let existing = dst.get(dst_path, None).await?;
    if existing.bytes == backup.bytes {
        return Ok(false);
    }
    let backup_head: Option<PartitionHead> = serde_json::from_slice(&backup.bytes).ok();
    let existing_head: Option<PartitionHead> = serde_json::from_slice(&existing.bytes).ok();
    if let (Some(bh), Some(eh)) = (backup_head, existing_head)
        && (bh.epoch, bh.revision) > (eh.epoch, eh.revision)
    {
        return cas_overwrite_restored(dst, dst_path, backup.bytes, existing.token).await;
    }
    Err(OpsError::HeadCasConflict(format!(
        "{dst_path} already exists with different non-older head"
    )))
}

async fn restore_schema_object<S: ObjectStore, P: ObjectStore>(
    src: &S,
    dst: &P,
    src_path: &ObjectPath,
    dst_path: &ObjectPath,
) -> Result<bool, OpsError> {
    let backup = src.get(src_path, None).await?;
    match dst
        .put(dst_path, backup.bytes.clone(), PutMode::Create)
        .await
    {
        Ok(_) => return Ok(true),
        Err(StoreError::AlreadyExists(_)) => {}
        Err(err) => return Err(OpsError::Store(err)),
    }
    let existing = dst.get(dst_path, None).await?;
    if existing.bytes == backup.bytes {
        return Ok(false);
    }
    let backup_schema: Option<KeyspaceSchema> = serde_json::from_slice(&backup.bytes).ok();
    let existing_schema: Option<KeyspaceSchema> = serde_json::from_slice(&existing.bytes).ok();
    if let (Some(bs), Some(es)) = (backup_schema, existing_schema)
        && (bs.schema_version, bs.state_version) > (es.schema_version, es.state_version)
    {
        return cas_overwrite_restored(dst, dst_path, backup.bytes, existing.token).await;
    }
    Err(OpsError::HeadCasConflict(format!(
        "{dst_path} already exists with different non-older schema"
    )))
}

async fn cas_overwrite_restored<P: ObjectStore>(
    dst: &P,
    dst_path: &ObjectPath,
    bytes: Bytes,
    token: strata_substrate::VersionToken,
) -> Result<bool, OpsError> {
    match dst.put(dst_path, bytes, PutMode::Update(token)).await {
        Ok(_) => Ok(true),
        Err(StoreError::Precondition(_) | StoreError::AlreadyExists(_)) => {
            Err(OpsError::HeadCasConflict(dst_path.as_str().to_owned()))
        }
        Err(err) => Err(OpsError::Store(err)),
    }
}

fn update_latest<V: Ord>(
    map: &mut BTreeMap<String, (V, ObjectPath)>,
    key: String,
    ver: V,
    path: ObjectPath,
) {
    match map.get(&key) {
        Some((cur, _)) if *cur >= ver => {}
        _ => {
            map.insert(key, (ver, path));
        }
    }
}

fn parse_versioned_head_path(path: &str) -> Option<(String, u64)> {
    let rest = path.strip_prefix("partitions/")?;
    let (pid, tail) = rest.split_once("/head/v-")?;
    let rev_str = tail.strip_suffix(".json")?;
    let rev = rev_str.parse::<u64>().ok()?;
    Some((pid.to_owned(), rev))
}

fn parse_versioned_schema_path(path: &str) -> Option<(String, (u64, u64))> {
    let rest = path.strip_prefix("gen-")?;
    let (gen_str, tail) = rest.split_once('/')?;
    let gen_num = gen_str.parse::<u64>().ok().filter(|&g| g >= 1)?;
    let ks_tail = tail
        .strip_prefix("keyspaces/")
        .or_else(|| tail.strip_prefix("catalog/"))?;
    let (ns_ks, ver_tail) = ks_tail.split_once("/schema/v-")?;
    let (ns, ks) = ns_ks.split_once('/')?;
    if ns.is_empty() || ks.is_empty() || ks.contains('/') {
        return None;
    }
    let ver_pair = ver_tail.strip_suffix(".json")?;
    let (sv, stv) = ver_pair.split_once('-')?;
    let schema_ver = sv.parse::<u64>().ok()?;
    let state_ver = stv.parse::<u64>().ok()?;
    Some((
        format!("gen-{gen_num}/keyspaces/{ns}/{ks}/schema.json"),
        (schema_ver, state_ver),
    ))
}
