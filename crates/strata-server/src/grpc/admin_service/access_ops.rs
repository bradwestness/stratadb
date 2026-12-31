//! Declarative namespace RBAC (`ApplySchema.access`) validation, anti-self-lockout
//! enforcement (`AC-05`), object-store persistence, and startup reload.

use std::collections::BTreeSet;

use bytes::Bytes;
use strata_node::security::NamespaceAccess;
use strata_proto::v1;
use strata_substrate::{Env, ObjectPath, ObjectStore, PutMode, StoreError};
use tonic::Status;

use crate::grpc::ServerContext;
use crate::grpc::auth::VerifiedCaller;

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
    let store = ctx.env.primary_store();
    let mode = match store.head(&path).await {
        Ok(meta) => PutMode::Update(meta.token),
        Err(StoreError::NotFound(_)) => PutMode::Create,
        Err(err) => return Err(Status::unavailable(format!("head namespace access: {err}"))),
    };
    store
        .put(&path, Bytes::from(bytes), mode)
        .await
        .map_err(|err| match err {
            StoreError::Precondition(_) => {
                Status::aborted("concurrent namespace access update; retry")
            }
            other => Status::unavailable(format!("persist namespace access: {other}")),
        })?;
    ctx.auth
        .lock()
        .await
        .set_namespace_access(namespace, access);
    Ok(())
}

/// Loads all persisted `gen-{g}/catalog/{namespace}/_access.json` RBAC policies on startup.
pub(crate) async fn load_persisted_namespace_accesses(ctx: &ServerContext) {
    let store = ctx.env.primary_store();
    let Ok(prefix) = ObjectPath::parse(format!("gen-{}/catalog", ctx.generation().get())) else {
        return;
    };
    let slash_prefix = format!("{}/", prefix.as_str());
    let mut start_after: Option<ObjectPath> = None;
    for _ in 0..64 {
        let Ok(listing) = store.list(Some(&prefix), start_after.as_ref()).await else {
            return;
        };
        if listing.is_empty() {
            break;
        }
        for meta in &listing {
            let Some(rest) = meta.path.as_str().strip_prefix(&slash_prefix) else {
                continue;
            };
            let Some(ns) = rest.strip_suffix("/_access.json") else {
                continue;
            };
            if ns.is_empty() || ns.contains('/') {
                continue;
            }
            if let Ok(obj) = store.get(&meta.path, None).await
                && let Ok(access) = serde_json::from_slice::<NamespaceAccess>(&obj.bytes)
            {
                ctx.auth.lock().await.set_namespace_access(ns, access);
            }
        }
        let next_cursor = listing.last().map(|m| m.path.clone());
        if next_cursor == start_after {
            break;
        }
        start_after = next_cursor;
    }
}

fn access_object_path(generation: u64, namespace: &str) -> Result<ObjectPath, Status> {
    ObjectPath::parse(format!("gen-{generation}/catalog/{namespace}/_access.json"))
        .map_err(|e| Status::invalid_argument(format!("invalid namespace access path: {e}")))
}
