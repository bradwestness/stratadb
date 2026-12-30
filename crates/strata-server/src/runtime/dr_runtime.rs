//! Background cross-region/cross-cloud DR dual-upload mirroring worker (`specs/formats.md` §5.4).
//!
//! When `[substrate.secondary]` is configured, periodically scans eligible immutable primary
//! artifacts (`should_mirror_path`), versioned `PartitionHead` snapshots (`head/v-*`), and
//! versioned `KeyspaceSchema` snapshots (`schema/v-*`), enqueues them into
//! [`strata_node::dr::DualUploadMirror`], and flushes them idempotently via `PutMode::Create`.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Result;
use bytes::Bytes;
use strata_node::catalog::KeyspaceSchema;
use strata_node::coord::PartitionHead;
use strata_node::dr::{
    DrError, DualUploadMirror, MirrorFlushReport, should_mirror_path, versioned_head_mirror_path,
    versioned_schema_mirror_path,
};
use strata_substrate::{Env, ObjectPath, ObjectStore};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::grpc::{ServerContext, wait_for_shutdown};
use crate::observability::ObjectStoreOp;

const DR_MIRROR_INTERVAL: Duration = Duration::from_secs(5);
const DEFAULT_GENERATION: NonZeroU64 = NonZeroU64::MIN;
const MAX_CONFIRMED_IMMUTABLE: usize = 200_000;

/// Persistent incremental state for DR mirroring across ticks so confirmed artifacts are never
/// re-enqueued and bulk immutable backfill cannot starve partition heads or schemas.
#[derive(Default)]
pub(crate) struct DrMirrorState {
    mirror: DualUploadMirror,
    confirmed_immutable: BTreeSet<String>,
    mirrored_heads: BTreeMap<String, u64>,
    mirrored_schemas: BTreeMap<(u64, String, String), (u64, u64)>,
    immutable_resume_after: Option<ObjectPath>,
}

type SchemaKey = (u64, String, String);
type SchemaVersionPair = (u64, u64);
type InFlightSchema = (SchemaKey, SchemaVersionPair, String);

struct InFlightBatch {
    immutable: Vec<String>,
    heads: Vec<(String, u64, String)>,
    schemas: Vec<InFlightSchema>,
    hit_queue_full: bool,
    last_immutable_cursor: Option<ObjectPath>,
}

/// Spawns the periodic secondary-store DR mirroring worker if `[substrate.secondary]` is configured.
pub(super) fn spawn_dr_mirror_task(
    ctx: Arc<ServerContext>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> Option<JoinHandle<()>> {
    ctx.env.secondary_store()?;
    Some(tokio::spawn(async move {
        loop {
            tokio::select! {
                biased;
                () = wait_for_shutdown(&mut shutdown_rx) => break,
                () = tokio::time::sleep(DR_MIRROR_INTERVAL) => {}
            }
            if *shutdown_rx.borrow() {
                break;
            }
            let step = mirror_once(&ctx);
            tokio::select! {
                biased;
                () = wait_for_shutdown(&mut shutdown_rx) => break,
                res = step => {
                    if let Err(err) = res {
                        tracing::warn!(error = %err, "DR secondary mirror pass failed");
                    }
                }
            }
        }
    }))
}

/// Runs one deterministic DR mirroring pass from `ctx.env.primary_store()` to
/// `ctx.env.secondary_store()`. Returns `Ok(None)` when no secondary store is configured.
pub(crate) async fn mirror_once(ctx: &ServerContext) -> Result<Option<MirrorFlushReport>> {
    let Some(secondary) = ctx.env.secondary_store() else {
        return Ok(None);
    };
    let primary = ctx.env.primary_store();
    let list_start = Instant::now();
    let list_res = list_all_primary_paths(primary).await;
    ctx.metrics
        .record_object_store_op(ObjectStoreOp::List, list_start.elapsed(), list_res.is_ok());
    let paths = list_res?;
    let (metadata_paths, immutable_paths) = partition_mirror_paths(paths);

    let mut state = ctx.dr_mirror.lock().await;
    let mut batch = InFlightBatch {
        immutable: Vec::new(),
        heads: Vec::new(),
        schemas: Vec::new(),
        hit_queue_full: false,
        last_immutable_cursor: None,
    };

    // Priority 1: mirror updated partition heads and keyspace schemas before bulk immutable objects.
    for path in metadata_paths {
        enqueue_metadata_path(primary, &mut state, path, &mut batch).await?;
    }

    // Priority 2: mirror unconfirmed immutable objects, resuming after the previous cursor if capped.
    enqueue_immutable_paths(&mut state, immutable_paths, &mut batch)?;
    ctx.metrics
        .set_dr_mirror_pending(state.mirror.stats().pending);

    let flush_start = Instant::now();
    let report = state.mirror.flush_all(primary, secondary).await;
    if report.uploaded > 0 || report.failed > 0 {
        ctx.metrics.record_object_store_op(
            ObjectStoreOp::Put,
            flush_start.elapsed(),
            report.failed == 0,
        );
    }
    confirm_flushed_items(&mut state, batch);
    ctx.metrics
        .set_dr_mirror_pending(state.mirror.stats().pending);
    Ok(Some(report))
}

fn partition_mirror_paths(paths: Vec<ObjectPath>) -> (Vec<ObjectPath>, Vec<ObjectPath>) {
    let mut metadata = Vec::new();
    let mut immutable = Vec::new();
    for path in paths {
        let raw = path.as_str();
        if parse_head_path(raw).is_some() || parse_schema_path(raw).is_some() {
            metadata.push(path);
        } else if should_mirror_path(raw) {
            immutable.push(path);
        }
    }
    (metadata, immutable)
}

async fn enqueue_metadata_path<S: ObjectStore>(
    primary: &S,
    state: &mut DrMirrorState,
    path: ObjectPath,
    batch: &mut InFlightBatch,
) -> Result<()> {
    let raw = path.as_str();
    if let Some(pid) = parse_head_path(raw) {
        return enqueue_head_metadata(primary, state, &path, pid, batch).await;
    }
    if let Some((gen_num, ns, ks)) = parse_schema_path(raw) {
        return enqueue_schema_metadata(primary, state, &path, gen_num, ns, ks, batch).await;
    }
    Ok(())
}

async fn enqueue_head_metadata<S: ObjectStore>(
    primary: &S,
    state: &mut DrMirrorState,
    path: &ObjectPath,
    pid: &str,
    batch: &mut InFlightBatch,
) -> Result<()> {
    let Ok(obj) = primary.get(path, None).await else {
        return Ok(());
    };
    let Ok(head) = serde_json::from_slice::<PartitionHead>(&obj.bytes) else {
        return Ok(());
    };
    if head.revision == 0 || state.mirrored_heads.get(pid).copied() >= Some(head.revision) {
        return Ok(());
    }
    let key = versioned_head_mirror_path(pid, head.revision)?
        .as_str()
        .to_owned();
    if accept_enqueue(
        state
            .mirror
            .enqueue_head_snapshot(pid, head.revision, obj.bytes),
    )? {
        batch.heads.push((pid.to_owned(), head.revision, key));
    }
    Ok(())
}

async fn enqueue_schema_metadata<S: ObjectStore>(
    primary: &S,
    state: &mut DrMirrorState,
    path: &ObjectPath,
    gen_num: u64,
    ns: &str,
    ks: &str,
    batch: &mut InFlightBatch,
) -> Result<()> {
    let Ok(obj) = primary.get(path, None).await else {
        return Ok(());
    };
    let Ok(schema) = serde_json::from_slice::<KeyspaceSchema>(&obj.bytes) else {
        return Ok(());
    };
    let ver = (schema.schema_version.get(), schema.state_version.get());
    let scope = (gen_num, ns.to_owned(), ks.to_owned());
    if state.mirrored_schemas.get(&scope).copied() >= Some(ver) {
        return Ok(());
    }
    let key = versioned_schema_mirror_path(gen_num, ns, ks, ver.0, ver.1)?
        .as_str()
        .to_owned();
    if accept_enqueue(state.mirror.enqueue_schema_snapshot(
        gen_num,
        ns,
        ks,
        ver.0,
        ver.1,
        Bytes::from(obj.bytes.to_vec()),
    ))? {
        batch.schemas.push((scope, ver, key));
    }
    Ok(())
}

fn enqueue_immutable_paths(
    state: &mut DrMirrorState,
    immutable_paths: Vec<ObjectPath>,
    batch: &mut InFlightBatch,
) -> Result<()> {
    let resume_after = state.immutable_resume_after.clone();
    for path in immutable_paths {
        if resume_after
            .as_ref()
            .is_some_and(|cursor| path.as_str() <= cursor.as_str())
        {
            continue;
        }
        if state.confirmed_immutable.contains(path.as_str()) {
            continue;
        }
        let raw = path.as_str().to_owned();
        match state.mirror.enqueue_immutable(path.clone()) {
            Ok(true) => {
                batch.immutable.push(raw);
                batch.last_immutable_cursor = Some(path);
            }
            Ok(false) => {}
            Err(DrError::MirrorQueueFull) => {
                batch.hit_queue_full = true;
                break;
            }
            Err(err) => return Err(err.into()),
        }
    }
    Ok(())
}

fn confirm_flushed_items(state: &mut DrMirrorState, batch: InFlightBatch) {
    for (pid, rev, mirror_key) in batch.heads {
        if !state.mirror.is_pending(&mirror_key) {
            let entry = state.mirrored_heads.entry(pid).or_insert(0);
            *entry = (*entry).max(rev);
        }
    }
    for (scope, ver, mirror_key) in batch.schemas {
        if !state.mirror.is_pending(&mirror_key) {
            let entry = state.mirrored_schemas.entry(scope).or_insert((0, 0));
            if ver > *entry {
                *entry = ver;
            }
        }
    }
    for raw in batch.immutable {
        if !state.mirror.is_pending(&raw) {
            if state.confirmed_immutable.len() >= MAX_CONFIRMED_IMMUTABLE {
                let _ = state.confirmed_immutable.pop_first();
            }
            state.confirmed_immutable.insert(raw);
        }
    }
    state.immutable_resume_after = if batch.hit_queue_full {
        batch.last_immutable_cursor
    } else {
        None
    };
}

fn accept_enqueue(res: Result<bool, DrError>) -> Result<bool> {
    match res {
        Ok(added) => Ok(added),
        Err(DrError::MirrorQueueFull) => Ok(false),
        Err(err) => Err(err.into()),
    }
}

async fn list_all_primary_paths<S: ObjectStore>(store: &S) -> Result<Vec<ObjectPath>> {
    let mut out = Vec::new();
    let mut start_after: Option<ObjectPath> = None;
    loop {
        let page = store.list(None, start_after.as_ref()).await?;
        if page.is_empty() {
            break;
        }
        let next = page.last().map(|m| m.path.clone());
        for meta in page {
            out.push(meta.path);
        }
        if next.as_ref() <= start_after.as_ref() {
            break;
        }
        start_after = next;
    }
    Ok(out)
}

fn parse_head_path(path: &str) -> Option<&str> {
    let rest = path.strip_prefix("partitions/")?;
    let pid = rest.strip_suffix("/head")?;
    (!pid.is_empty() && !pid.contains('/')).then_some(pid)
}

fn parse_schema_path(path: &str) -> Option<(u64, &str, &str)> {
    let rest = path.strip_prefix("gen-")?;
    let (gen_str, tail) = rest.split_once('/')?;
    let gen_num = gen_str
        .parse::<u64>()
        .ok()
        .filter(|&g| g >= DEFAULT_GENERATION.get())?;
    let ks_tail = tail
        .strip_prefix("catalog/")
        .or_else(|| tail.strip_prefix("keyspaces/"))?;
    let without_suffix = ks_tail.strip_suffix("/schema.json")?;
    let (ns, ks) = without_suffix.split_once('/')?;
    (!ns.is_empty() && !ks.is_empty() && !ks.contains('/')).then_some((gen_num, ns, ks))
}
