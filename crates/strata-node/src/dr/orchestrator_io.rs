//! Object-store discovery, schema promotion, audit recording, and RPO-0 drain helpers for
//! [`super::orchestrator`].

use std::collections::BTreeMap;
use std::num::NonZeroU64;

use bytes::Bytes;
use strata_substrate::{ObjectPath, ObjectStore, PutMode, StoreError};

use crate::catalog::KeyspaceSchema;
use crate::coord::PartitionHead;
use crate::ops::{AuditAction, AuditActor, AuditRecord, write_audit_record};
use crate::security::NamespaceAccess;

use super::DrError;
use super::mirror::{
    DualUploadMirror, should_mirror_path, versioned_access_mirror_path,
    versioned_schema_mirror_path,
};

pub(super) type SchemaTargets = BTreeMap<(String, String), ((u64, u64), ObjectPath)>;
pub(super) type AccessTargets = BTreeMap<String, (u64, ObjectPath)>;

#[derive(Default)]
pub(super) struct PromotionTargets {
    pub(super) heads: BTreeMap<String, (u64, ObjectPath)>,
    pub(super) schemas: SchemaTargets,
    pub(super) access: AccessTargets,
}

/// Drains all eligible immutable objects, latest partition heads, and latest schemas from
/// `primary` to `standby`, returning total objects uploaded or failing if any remain pending.
pub async fn drain_primary_to_standby<P: ObjectStore, S: ObjectStore>(
    primary: &P,
    standby: &S,
    mirror: &mut DualUploadMirror,
) -> Result<usize, DrError> {
    let paths = list_all_paths(primary).await?;
    for path in paths {
        enqueue_primary_path_for_drain(primary, mirror, path).await?;
    }
    let report = mirror.flush_all(primary, standby).await;
    let pending = mirror.stats().pending;
    if report.failed > 0 || pending > 0 {
        return Err(DrError::MirrorDrainIncomplete {
            pending,
            failed: report.failed,
        });
    }
    Ok(report.uploaded)
}

async fn enqueue_primary_path_for_drain<P: ObjectStore>(
    primary: &P,
    mirror: &mut DualUploadMirror,
    path: ObjectPath,
) -> Result<(), DrError> {
    let raw = path.as_str();
    if let Some(pid) = parse_live_head_path(raw) {
        return enqueue_live_head_for_drain(primary, mirror, &path, pid).await;
    }
    if let Some((gen_num, ns, ks)) = parse_live_schema_path(raw) {
        return enqueue_live_schema_for_drain(primary, mirror, &path, gen_num, ns, ks).await;
    }
    if let Some((gen_num, ns)) = parse_live_access_path(raw) {
        return enqueue_live_access_for_drain(primary, mirror, &path, gen_num, ns).await;
    }
    if should_mirror_path(raw) {
        let _ = mirror.enqueue_immutable(path)?;
    }
    Ok(())
}

async fn enqueue_live_head_for_drain<P: ObjectStore>(
    primary: &P,
    mirror: &mut DualUploadMirror,
    path: &ObjectPath,
    pid: &str,
) -> Result<(), DrError> {
    let obj = primary.get(path, None).await?;
    let head: PartitionHead = serde_json::from_slice(&obj.bytes)
        .map_err(|e| DrError::InvalidPath(format!("decode head {}: {e}", path.as_str())))?;
    if head.revision > 0 {
        let _ = mirror.enqueue_head_snapshot(pid, head.revision, obj.bytes)?;
    }
    Ok(())
}

async fn enqueue_live_schema_for_drain<P: ObjectStore>(
    primary: &P,
    mirror: &mut DualUploadMirror,
    path: &ObjectPath,
    gen_num: u64,
    ns: &str,
    ks: &str,
) -> Result<(), DrError> {
    let obj = primary.get(path, None).await?;
    let schema: KeyspaceSchema = serde_json::from_slice(&obj.bytes)
        .map_err(|e| DrError::InvalidPath(format!("decode schema {}: {e}", path.as_str())))?;
    let _ = mirror.enqueue_schema_snapshot(
        gen_num,
        ns,
        ks,
        schema.schema_version.get(),
        schema.state_version.get(),
        obj.bytes,
    )?;
    Ok(())
}

async fn enqueue_live_access_for_drain<P: ObjectStore>(
    primary: &P,
    mirror: &mut DualUploadMirror,
    path: &ObjectPath,
    gen_num: u64,
    ns: &str,
) -> Result<(), DrError> {
    let obj = primary.get(path, None).await?;
    let _access: NamespaceAccess = serde_json::from_slice(&obj.bytes)
        .map_err(|e| DrError::InvalidPath(format!("decode access {}: {e}", path.as_str())))?;
    let _ = mirror.enqueue_access_snapshot(gen_num, ns, 1, obj.bytes)?;
    Ok(())
}

pub(super) async fn discover_promotion_targets<S: ObjectStore>(
    store: &S,
    prev_gen: u64,
) -> Result<PromotionTargets, DrError> {
    let paths = list_all_paths(store).await?;
    let gen_prefix = format!("gen-{prev_gen}/keyspaces/");
    let access_prefix = format!("gen-{prev_gen}/catalog/");
    let mut out = PromotionTargets::default();
    for path in paths {
        let s = path.as_str();
        if let Some((pid, rev)) = parse_versioned_head_any(s) {
            let replace = out.heads.get(&pid).is_none_or(|(cur, _)| rev > *cur);
            if replace {
                out.heads.insert(pid, (rev, path));
            }
        } else if let Some((ns, ks, ver)) = parse_versioned_schema_any(s, &gen_prefix) {
            let scope = (ns, ks);
            let replace = out.schemas.get(&scope).is_none_or(|(cur, _)| ver > *cur);
            if replace {
                out.schemas.insert(scope, (ver, path));
            }
        } else if let Some((ns, ver)) = parse_access_target_any(s, &access_prefix) {
            let replace = out.access.get(&ns).is_none_or(|(cur, _)| ver > *cur);
            if replace {
                out.access.insert(ns, (ver, path));
            }
        }
    }
    Ok(out)
}

pub(super) async fn promote_access_policies<S: ObjectStore>(
    store: &S,
    access_targets: &AccessTargets,
    new_gen: NonZeroU64,
) -> Result<(), DrError> {
    for (ns, (_, src_path)) in access_targets {
        let obj = store.get(src_path, None).await?;
        let policy: NamespaceAccess = serde_json::from_slice(&obj.bytes).map_err(|e| {
            DrError::InvalidPath(format!("decode access {}: {e}", src_path.as_str()))
        })?;
        let encoded = Bytes::from(
            serde_json::to_vec(&policy)
                .map_err(|e| DrError::InvalidOrchestration(format!("encode access: {e}")))?,
        );
        let live_path =
            ObjectPath::parse(format!("gen-{}/catalog/{ns}/_access.json", new_gen.get()))
                .map_err(|e| DrError::InvalidPath(e.to_string()))?;
        put_create_idempotent(store, &live_path, encoded.clone()).await?;
        let ver_path = versioned_access_mirror_path(new_gen.get(), ns, 1)?;
        put_create_idempotent(store, &ver_path, encoded).await?;
    }
    Ok(())
}

pub(super) async fn promote_schemas<S: ObjectStore>(
    store: &S,
    schemas: &SchemaTargets,
    new_gen: NonZeroU64,
) -> Result<(), DrError> {
    for ((ns, ks), (_, src_path)) in schemas {
        let obj = store.get(src_path, None).await?;
        let mut schema: KeyspaceSchema = serde_json::from_slice(&obj.bytes).map_err(|e| {
            DrError::InvalidPath(format!("decode schema {}: {e}", src_path.as_str()))
        })?;
        schema.generation = new_gen;
        let encoded = Bytes::from(
            serde_json::to_vec(&schema)
                .map_err(|e| DrError::InvalidOrchestration(format!("encode schema: {e}")))?,
        );
        let live_path = ObjectPath::parse(format!(
            "gen-{}/keyspaces/{ns}/{ks}/schema.json",
            new_gen.get()
        ))
        .map_err(|e| DrError::InvalidPath(e.to_string()))?;
        put_create_idempotent(store, &live_path, encoded.clone()).await?;
        let ver_path = versioned_schema_mirror_path(
            new_gen.get(),
            ns,
            ks,
            schema.schema_version.get(),
            schema.state_version.get(),
        )?;
        put_create_idempotent(store, &ver_path, encoded).await?;
    }
    Ok(())
}

async fn put_create_idempotent<S: ObjectStore>(
    store: &S,
    path: &ObjectPath,
    body: Bytes,
) -> Result<(), DrError> {
    match store.put(path, body, PutMode::Create).await {
        Ok(_) | Err(StoreError::AlreadyExists(_)) => Ok(()),
        Err(err) => Err(DrError::Store(err)),
    }
}

pub(super) async fn list_all_paths<S: ObjectStore>(store: &S) -> Result<Vec<ObjectPath>, DrError> {
    let mut out = Vec::new();
    let mut cursor: Option<ObjectPath> = None;
    loop {
        let page = store.list(None, cursor.as_ref()).await?;
        if page.is_empty() {
            break;
        }
        let next = page.last().map(|m| m.path.clone());
        out.extend(page.into_iter().map(|m| m.path));
        if next.as_ref() <= cursor.as_ref() {
            break;
        }
        cursor = next;
    }
    Ok(out)
}

pub(super) struct DrAuditEvent<'a> {
    pub(super) generation: u64,
    pub(super) timestamp_us: u64,
    pub(super) nonce: u32,
    pub(super) actor: AuditActor,
    pub(super) action: AuditAction,
    pub(super) target: &'a str,
    pub(super) reason: &'a str,
    pub(super) outcome: &'a str,
    pub(super) details: BTreeMap<String, String>,
}

pub(super) async fn record_dr_audit<S: ObjectStore>(
    store: &S,
    event: DrAuditEvent<'_>,
) -> Result<String, DrError> {
    let record = AuditRecord {
        record_id: AuditRecord::deterministic_id(event.timestamp_us, event.nonce),
        generation: event.generation,
        timestamp_us: event.timestamp_us,
        actor: event.actor,
        action: event.action,
        target: event.target.to_owned(),
        reason: event.reason.to_owned(),
        outcome: event.outcome.to_owned(),
        details: event.details,
    };
    let path = write_audit_record(store, &record).await?;
    Ok(path.as_str().to_owned())
}

pub(super) fn validate_non_empty(field: &str, value: &str) -> Result<(), DrError> {
    if value.trim().is_empty() {
        return Err(DrError::InvalidOrchestration(format!(
            "{field} must be non-empty"
        )));
    }
    Ok(())
}

fn parse_live_head_path(path: &str) -> Option<&str> {
    let pid = path.strip_prefix("partitions/")?.strip_suffix("/head")?;
    (!pid.is_empty() && !pid.contains('/')).then_some(pid)
}

fn parse_live_schema_path(path: &str) -> Option<(u64, &str, &str)> {
    let rest = path.strip_prefix("gen-")?;
    let (gen_s, tail) = rest.split_once('/')?;
    let gen_num = gen_s.parse::<u64>().ok().filter(|&g| g >= 1)?;
    let ks_tail = tail
        .strip_prefix("catalog/")
        .or_else(|| tail.strip_prefix("keyspaces/"))?;
    let (ns, ks) = ks_tail.strip_suffix("/schema.json")?.split_once('/')?;
    (!ns.is_empty() && !ks.is_empty() && !ks.contains('/')).then_some((gen_num, ns, ks))
}

fn parse_live_access_path(path: &str) -> Option<(u64, &str)> {
    let rest = path.strip_prefix("gen-")?;
    let (gen_s, tail) = rest.split_once('/')?;
    let gen_num = gen_s.parse::<u64>().ok().filter(|&g| g >= 1)?;
    let ns = tail
        .strip_prefix("catalog/")?
        .strip_suffix("/_access.json")?;
    (!ns.is_empty() && !ns.contains('/')).then_some((gen_num, ns))
}

fn parse_access_target_any(path: &str, access_prefix: &str) -> Option<(String, u64)> {
    let rest = path.strip_prefix(access_prefix)?;
    if let Some(ns) = rest.strip_suffix("/_access.json") {
        return (!ns.is_empty() && !ns.contains('/')).then_some((ns.to_owned(), 0));
    }
    let (ns, tail) = rest.split_once("/access/v-")?;
    let ver = tail.strip_suffix(".json")?.parse::<u64>().ok()?;
    (!ns.is_empty() && !ns.contains('/') && ver >= 1).then_some((ns.to_owned(), ver))
}

fn parse_versioned_head_any(path: &str) -> Option<(String, u64)> {
    let rest = path.strip_prefix("partitions/")?;
    let (pid, tail) = rest.split_once("/head/v-")?;
    let rev = tail.strip_suffix(".json")?.parse::<u64>().ok()?;
    (!pid.is_empty() && !pid.contains('/')).then_some((pid.to_owned(), rev))
}

fn parse_versioned_schema_any(
    path: &str,
    gen_prefix: &str,
) -> Option<(String, String, (u64, u64))> {
    let rest = path.strip_prefix(gen_prefix)?;
    let mut parts = rest.split('/');
    let ns = parts.next()?;
    let ks = parts.next()?;
    if parts.next()? != "schema" {
        return None;
    }
    let file = parts.next()?;
    if parts.next().is_some() {
        return None;
    }
    let (sv, stv) = file
        .strip_prefix("v-")?
        .strip_suffix(".json")?
        .split_once('-')?;
    Some((
        ns.to_owned(),
        ks.to_owned(),
        (sv.parse().ok()?, stv.parse().ok()?),
    ))
}
