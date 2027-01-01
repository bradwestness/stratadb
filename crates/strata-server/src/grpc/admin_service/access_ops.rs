//! Declarative namespace RBAC (`ApplySchema.access`) validation, anti-self-lockout
//! enforcement (`AC-05`), object-store persistence, startup reload, and periodic peer sync.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use bytes::Bytes;
use strata_node::dr::versioned_access_mirror_path;
use strata_node::security::NamespaceAccess;
use strata_proto::v1;
use strata_substrate::{Env, ObjectPath, ObjectStore, PutMode, StoreError};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tonic::Status;

use crate::grpc::auth::VerifiedCaller;
use crate::grpc::{ServerContext, wait_for_shutdown};

/// Maximum persisted `_access.json` payload size (`64 KiB`).
const MAX_ACCESS_RECORD_BYTES: usize = 64 * 1024;

/// Polling cadence for syncing persisted `_access.json` RBAC updates across peer nodes.
const RBAC_SYNC_INTERVAL: Duration = Duration::from_secs(2);

/// Converts a proto [`v1::NamespaceAccessSpec`] into a domain [`NamespaceAccess`].
pub(super) fn proto_access_to_domain(spec: &v1::NamespaceAccessSpec) -> NamespaceAccess {
    NamespaceAccess {
        read: spec.read.iter().cloned().collect::<BTreeSet<_>>(),
        write: spec.write.iter().cloned().collect::<BTreeSet<_>>(),
        admin: spec.admin.iter().cloned().collect::<BTreeSet<_>>(),
    }
}

/// Validates anti-self-lockout (`check_no_self_lockout`) and produces the planned
/// [`v1::SchemaChange`] for a declarative `ApplySchema.access` update.
pub(super) async fn plan_namespace_access_change(
    ctx: &ServerContext,
    namespace: &str,
    caller: Option<&VerifiedCaller>,
    spec: &v1::NamespaceAccessSpec,
) -> Result<(NamespaceAccess, v1::SchemaChange), Status> {
    let proposed = proto_access_to_domain(spec);
    let auth = ctx.auth.lock().await;
    if let Some(caller) = caller {
        auth.check_no_self_lockout(&caller.identity, namespace, &proposed)?;
    }
    let unchanged = auth.namespace_access(namespace) == Some(&proposed);
    drop(auth);
    let change = v1::SchemaChange {
        target: format!("{namespace}.access"),
        action: if unchanged {
            "UNCHANGED".to_owned()
        } else {
            "ALTER".to_owned()
        },
        detail: format!(
            "read={}, write={}, admin={}",
            proposed.read.len(),
            proposed.write.len(),
            proposed.admin.len()
        ),
    };
    Ok((proposed, change))
}

/// Persists `access` to `gen-{g}/catalog/{namespace}/_access.json` and installs it live in
/// [`ServerContext::auth`].
pub(super) async fn apply_namespace_access(
    ctx: &ServerContext,
    namespace: &str,
    access: NamespaceAccess,
) -> Result<(), Status> {
    let path = access_object_path(ctx.generation().get(), namespace)?;
    let bytes = serde_json::to_vec(&access)
        .map_err(|e| Status::internal(format!("encode namespace access: {e}")))?;
    if bytes.len() > MAX_ACCESS_RECORD_BYTES {
        return Err(Status::invalid_argument(format!(
            "namespace access spec exceeds {MAX_ACCESS_RECORD_BYTES} bytes"
        )));
    }
    let payload = Bytes::from(bytes);
    let store = ctx.env.primary_store();
    let mode = match store.head(&path).await {
        Ok(meta) => PutMode::Update(meta.token),
        Err(StoreError::NotFound(_)) => PutMode::Create,
        Err(err) => return Err(Status::unavailable(format!("head namespace access: {err}"))),
    };
    match store.put(&path, payload.clone(), mode).await {
        Ok(_) => {}
        Err(StoreError::Precondition(_)) => {
            return Err(Status::aborted("concurrent namespace access update; retry"));
        }
        Err(StoreError::Indeterminate(msg)) => {
            let confirmed = store
                .get_for_readback(&path, Some(0..MAX_ACCESS_RECORD_BYTES as u64 + 1))
                .await
                .is_ok_and(|obj| obj.bytes == payload);
            if !confirmed {
                return Err(Status::unavailable(format!(
                    "persist namespace access indeterminate: {msg}"
                )));
            }
        }
        Err(other) => {
            return Err(Status::unavailable(format!(
                "persist namespace access: {other}"
            )));
        }
    }
    persist_versioned_access_snapshot(store, ctx.generation().get(), namespace, &payload).await?;
    let mut auth = ctx.auth.lock().await;
    ctx.rbac_generation.fetch_add(1, Ordering::AcqRel);
    auth.set_namespace_access(namespace, access);
    drop(auth);
    Ok(())
}

async fn persist_versioned_access_snapshot<S: ObjectStore>(
    store: &S,
    generation: u64,
    namespace: &str,
    payload: &Bytes,
) -> Result<(), Status> {
    let prefix = ObjectPath::parse(format!("gen-{generation}/catalog/{namespace}/access"))
        .map_err(|e| Status::invalid_argument(format!("invalid access snapshot prefix: {e}")))?;
    let mut next_ver = latest_access_snapshot_version(store, &prefix)
        .await?
        .saturating_add(1)
        .max(1);
    for _ in 0..8 {
        let snap_path = versioned_access_mirror_path(generation, namespace, next_ver)
            .map_err(|e| Status::internal(format!("build access snapshot path: {e}")))?;
        match store
            .put(&snap_path, payload.clone(), PutMode::Create)
            .await
        {
            Ok(_) => return Ok(()),
            Err(StoreError::AlreadyExists(_)) => {
                next_ver = next_ver.saturating_add(1);
            }
            Err(StoreError::Indeterminate(msg)) => {
                let confirmed = store
                    .get_for_readback(&snap_path, Some(0..MAX_ACCESS_RECORD_BYTES as u64 + 1))
                    .await
                    .is_ok_and(|obj| obj.bytes == *payload);
                if confirmed {
                    return Ok(());
                }
                return Err(Status::unavailable(format!(
                    "persist versioned namespace access indeterminate: {msg}"
                )));
            }
            Err(other) => {
                return Err(Status::unavailable(format!(
                    "persist versioned namespace access: {other}"
                )));
            }
        }
    }
    Err(Status::aborted(
        "concurrent namespace access snapshot updates; retry",
    ))
}

async fn latest_access_snapshot_version<S: ObjectStore>(
    store: &S,
    prefix: &ObjectPath,
) -> Result<u64, Status> {
    let slash_prefix = format!("{}/v-", prefix.as_str());
    let mut max_ver = 0_u64;
    let mut start_after: Option<ObjectPath> = None;
    for _ in 0..64 {
        let listing = store
            .list(Some(prefix), start_after.as_ref())
            .await
            .map_err(|e| Status::unavailable(format!("list access snapshots: {e}")))?;
        if listing.is_empty() {
            break;
        }
        for meta in &listing {
            if let Some(ver) = meta
                .path
                .as_str()
                .strip_prefix(&slash_prefix)
                .and_then(|s| s.strip_suffix(".json"))
                .and_then(|s| s.parse::<u64>().ok())
            {
                max_ver = max_ver.max(ver);
            }
        }
        let next = listing.last().map(|m| m.path.clone());
        if next == start_after {
            break;
        }
        start_after = next;
    }
    Ok(max_ver)
}

async fn load_access_entry<S: ObjectStore>(
    store: &S,
    path: &ObjectPath,
) -> Result<Option<NamespaceAccess>, ()> {
    let Ok(obj) = store
        .get(path, Some(0..MAX_ACCESS_RECORD_BYTES as u64 + 1))
        .await
    else {
        return Err(());
    };
    if obj.bytes.len() > MAX_ACCESS_RECORD_BYTES {
        tracing::warn!(path = %path, "ignoring oversized _access.json record");
        return Ok(None);
    }
    match serde_json::from_slice::<NamespaceAccess>(&obj.bytes) {
        Ok(access) => Ok(Some(access)),
        Err(err) => {
            tracing::warn!(path = %path, error = %err, "ignoring malformed _access.json");
            Ok(None)
        }
    }
}

/// Loads all persisted `gen-{g}/catalog/{namespace}/_access.json` (or mirrored versioned
/// `gen-{g}/catalog/{namespace}/access/v-*.json` snapshots on read-replicas) and reconciles
/// them into [`ServerContext::auth`] so additions and revocations propagate across peers and DR.
pub(crate) async fn load_persisted_namespace_accesses(ctx: &ServerContext) {
    let start_gen = ctx.rbac_generation.load(Ordering::Acquire);
    let store = ctx.env.primary_store();
    let Ok(prefix) = ObjectPath::parse(format!("gen-{}/catalog", ctx.generation().get())) else {
        return;
    };
    let Some(targets) = discover_persisted_access_paths(store, &prefix).await else {
        return;
    };
    let mut persisted: BTreeMap<String, NamespaceAccess> = BTreeMap::new();
    for (ns, path) in targets {
        let Ok(maybe_access) = load_access_entry(store, &path).await else {
            return;
        };
        if let Some(access) = maybe_access {
            persisted.insert(ns, access);
        }
    }
    let mut auth = ctx.auth.lock().await;
    if ctx.rbac_generation.load(Ordering::Acquire) != start_gen {
        return;
    }
    auth.reconcile_persisted_namespaces(persisted);
}

async fn discover_persisted_access_paths<S: ObjectStore>(
    store: &S,
    prefix: &ObjectPath,
) -> Option<BTreeMap<String, ObjectPath>> {
    let slash_prefix = format!("{}/", prefix.as_str());
    let mut live_paths: BTreeMap<String, ObjectPath> = BTreeMap::new();
    let mut versioned_paths: BTreeMap<String, (u64, ObjectPath)> = BTreeMap::new();
    let mut start_after: Option<ObjectPath> = None;
    let mut completed = false;
    for _ in 0..256 {
        let listing = store.list(Some(prefix), start_after.as_ref()).await.ok()?;
        if listing.is_empty() {
            completed = true;
            break;
        }
        for meta in &listing {
            classify_access_object_path(
                meta.path.as_str(),
                &slash_prefix,
                &meta.path,
                &mut live_paths,
                &mut versioned_paths,
            );
        }
        let next_cursor = listing.last().map(|m| m.path.clone());
        if next_cursor == start_after {
            completed = true;
            break;
        }
        start_after = next_cursor;
    }
    if !completed {
        tracing::warn!("RBAC sync listing exceeded page budget; skipping partial reconciliation");
        return None;
    }
    let mut resolved = BTreeMap::new();
    for (ns, (_, path)) in versioned_paths {
        resolved.insert(ns, path);
    }
    for (ns, path) in live_paths {
        resolved.insert(ns, path);
    }
    Some(resolved)
}

fn classify_access_object_path(
    raw: &str,
    slash_prefix: &str,
    path: &ObjectPath,
    live_paths: &mut BTreeMap<String, ObjectPath>,
    versioned_paths: &mut BTreeMap<String, (u64, ObjectPath)>,
) {
    let Some(rest) = raw.strip_prefix(slash_prefix) else {
        return;
    };
    if let Some(ns) = rest
        .strip_suffix("/_access.json")
        .filter(|ns| !ns.is_empty() && !ns.contains('/'))
    {
        live_paths.insert(ns.to_owned(), path.clone());
        return;
    }
    if let Some((ns, tail)) = rest.split_once("/access/v-")
        && !ns.is_empty()
        && !ns.contains('/')
        && let Some(ver) = tail
            .strip_suffix(".json")
            .and_then(|s| s.parse::<u64>().ok())
        && versioned_paths.get(ns).is_none_or(|(cur, _)| ver > *cur)
    {
        versioned_paths.insert(ns.to_owned(), (ver, path.clone()));
    }
}

/// Spawns a lightweight background loop that periodically refreshes persisted `_access.json`
/// namespace RBAC policies from primary object storage whenever auth is enabled on this node.
pub(crate) fn spawn_rbac_sync_task(
    ctx: Arc<ServerContext>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(RBAC_SYNC_INTERVAL);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        interval.tick().await;
        loop {
            tokio::select! {
                biased;
                () = wait_for_shutdown(&mut shutdown_rx) => break,
                _ = interval.tick() => {
                    if ctx.is_auth_enabled_fast() {
                        load_persisted_namespace_accesses(&ctx).await;
                    }
                }
            }
        }
    })
}

fn access_object_path(generation: u64, namespace: &str) -> Result<ObjectPath, Status> {
    ObjectPath::parse(format!("gen-{generation}/catalog/{namespace}/_access.json"))
        .map_err(|e| Status::invalid_argument(format!("invalid namespace access path: {e}")))
}
