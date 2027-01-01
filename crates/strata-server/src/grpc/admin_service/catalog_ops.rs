//! Keyspace catalog and versioned routing operations for `StrataAdminService`.

mod routes;

pub(super) use self::routes::single_head_route;
pub(crate) use self::routes::{resolve_node_addr, routing_table_to_proto_partitions};

use std::num::NonZeroU64;
use std::time::Duration;

use strata_node::TierProfile;
use strata_node::catalog::{
    CatalogError, CreateKeyspaceParams, FeedImagePolicy, IndexDef, IndexKeyLevelDef, IndexScope,
    IndexState, KeyLevelDef, KeyLevelKind, KeyspaceSchema, RoutingTable, create_keyspace_catalog,
    list_keyspaces, load_keyspace_schema, load_latest_routing, load_routing_version,
};
use strata_node::coord::RetentionClass;
use strata_proto::v1;
use strata_proto::validate::{normalize_namespace, validate_keyspace_ref, validate_keyspace_spec};
use strata_substrate::{Clock, Env};
use tokio::sync::watch;
use tonic::Status;

use crate::grpc::{ServerContext, map_catalog_error, map_proto_error, wait_for_shutdown};

const MIN_VERSION_WAIT_CAP: Duration = Duration::from_secs(2);
const MIN_VERSION_POLL_STEP: Duration = Duration::from_millis(25);

pub(super) fn schema_to_proto(schema: &KeyspaceSchema) -> v1::KeyspaceSpec {
    let tier_profile = match schema.tier_profile {
        TierProfile::Full => v1::TierProfile::Full,
        TierProfile::MemoryObject => v1::TierProfile::MemoryObject,
        TierProfile::Object => v1::TierProfile::Object,
    };
    let feed_images = match schema.feed_images {
        FeedImagePolicy::New => v1::FeedImageMode::NewOnly,
        FeedImagePolicy::NewAndOld => v1::FeedImageMode::NewAndOld,
    };
    let key_levels = schema
        .key_levels
        .iter()
        .map(|lvl| v1::KeyLevelSpec {
            name: lvl.name.clone(),
            level_type: key_level_kind_to_proto(lvl.level_type) as i32,
        })
        .collect();
    let indexes = schema.indexes.iter().map(index_def_to_proto).collect();
    v1::KeyspaceSpec {
        keyspace: Some(v1::KeyspaceRef {
            namespace: schema.namespace.clone(),
            keyspace: schema.keyspace.clone(),
        }),
        tier_profile: tier_profile as i32,
        key_levels,
        group_depth: schema.group_depth,
        feed_images: feed_images as i32,
        default_ttl_seconds: schema.default_ttl_s.map(u64::from),
        indexes,
        max_group_bytes: schema.max_group_bytes,
    }
}

pub(crate) fn index_def_to_proto(idx: &IndexDef) -> v1::IndexSpec {
    let scope = match idx.scope {
        IndexScope::Local => v1::IndexScope::Local,
        IndexScope::Global => v1::IndexScope::Global,
    };
    let state = match idx.state {
        IndexState::Building => v1::IndexState::Building,
        IndexState::Active => v1::IndexState::Active,
        IndexState::Dropping => v1::IndexState::Dropping,
    };
    let key_levels = idx
        .key_levels
        .iter()
        .map(|lvl| v1::IndexKeyLevelSpec {
            name: lvl.name.clone(),
            level_type: key_level_kind_to_proto(lvl.level_type) as i32,
            source_expr: lvl.source_expr.clone(),
        })
        .collect();
    v1::IndexSpec {
        name: idx.name.clone(),
        scope: scope as i32,
        key_levels,
        state: state as i32,
    }
}

pub(crate) fn index_def_from_proto(spec: v1::IndexSpec) -> Result<IndexDef, Status> {
    let scope = match v1::IndexScope::try_from(spec.scope) {
        Ok(v1::IndexScope::Local) => IndexScope::Local,
        Ok(v1::IndexScope::Global) => IndexScope::Global,
        _ => {
            return Err(Status::invalid_argument(format!(
                "unsupported index scope {}",
                spec.scope
            )));
        }
    };
    let state = match v1::IndexState::try_from(spec.state) {
        Ok(v1::IndexState::Active) => IndexState::Active,
        Ok(v1::IndexState::Dropping) => IndexState::Dropping,
        Ok(v1::IndexState::Building | v1::IndexState::Unspecified) => IndexState::Building,
        Err(_) => {
            return Err(Status::invalid_argument(format!(
                "unsupported index state {}",
                spec.state
            )));
        }
    };
    let key_levels = spec
        .key_levels
        .into_iter()
        .map(|lvl| {
            Ok(IndexKeyLevelDef {
                name: lvl.name,
                level_type: key_level_kind_from_proto(lvl.level_type)?,
                source_expr: lvl.source_expr,
            })
        })
        .collect::<Result<Vec<_>, Status>>()?;
    Ok(IndexDef {
        name: spec.name,
        scope,
        key_levels,
        state,
    })
}

fn key_level_kind_to_proto(kind: KeyLevelKind) -> v1::KeyLevelType {
    match kind {
        KeyLevelKind::String => v1::KeyLevelType::String,
        KeyLevelKind::Int64 => v1::KeyLevelType::Int64,
        KeyLevelKind::Uint64 => v1::KeyLevelType::Uint64,
        KeyLevelKind::Float64 => v1::KeyLevelType::Float64,
        KeyLevelKind::Bool => v1::KeyLevelType::Bool,
        KeyLevelKind::Bytes => v1::KeyLevelType::Bytes,
        KeyLevelKind::Uuid => v1::KeyLevelType::Uuid,
        KeyLevelKind::Timestamp => v1::KeyLevelType::Timestamp,
    }
}

pub(super) fn key_level_kind_from_proto(raw: i32) -> Result<KeyLevelKind, Status> {
    match v1::KeyLevelType::try_from(raw) {
        Ok(v1::KeyLevelType::String) => Ok(KeyLevelKind::String),
        Ok(v1::KeyLevelType::Int64) => Ok(KeyLevelKind::Int64),
        Ok(v1::KeyLevelType::Uint64) => Ok(KeyLevelKind::Uint64),
        Ok(v1::KeyLevelType::Float64) => Ok(KeyLevelKind::Float64),
        Ok(v1::KeyLevelType::Bool) => Ok(KeyLevelKind::Bool),
        Ok(v1::KeyLevelType::Bytes) => Ok(KeyLevelKind::Bytes),
        Ok(v1::KeyLevelType::Uuid) => Ok(KeyLevelKind::Uuid),
        Ok(v1::KeyLevelType::Timestamp) => Ok(KeyLevelKind::Timestamp),
        _ => Err(Status::invalid_argument(format!(
            "unsupported key level_type {raw}"
        ))),
    }
}

pub(super) fn tier_profile_from_proto(raw: i32) -> Result<TierProfile, Status> {
    match v1::TierProfile::try_from(raw) {
        Ok(v1::TierProfile::Full) => Ok(TierProfile::Full),
        Ok(v1::TierProfile::MemoryObject) => Ok(TierProfile::MemoryObject),
        Ok(v1::TierProfile::Object) => Ok(TierProfile::Object),
        _ => Err(Status::invalid_argument(format!(
            "unsupported tier_profile {raw}"
        ))),
    }
}

pub(super) fn feed_images_from_proto(raw: i32) -> FeedImagePolicy {
    match v1::FeedImageMode::try_from(raw) {
        Ok(v1::FeedImageMode::NewOnly) => FeedImagePolicy::New,
        _ => FeedImagePolicy::NewAndOld,
    }
}

async fn run_or_shutdown<T>(
    shutdown_rx: &mut watch::Receiver<bool>,
    fut: impl std::future::Future<Output = T>,
) -> Result<T, Status> {
    if *shutdown_rx.borrow() {
        return Err(Status::unavailable("server shutting down"));
    }
    let out = tokio::select! {
        biased;
        () = wait_for_shutdown(shutdown_rx) => {
            return Err(Status::unavailable("server shutting down"));
        }
        res = fut => res,
    };
    if *shutdown_rx.borrow() {
        return Err(Status::unavailable("server shutting down"));
    }
    Ok(out)
}

pub(super) async fn create_keyspace_op(
    ctx: &ServerContext,
    req: v1::CreateKeyspaceRequest,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<v1::CreateKeyspaceResponse, Status> {
    let spec = req
        .spec
        .ok_or_else(|| Status::invalid_argument("missing keyspace spec"))?;
    validate_keyspace_spec(&spec).map_err(|e| map_proto_error(&e))?;
    let (namespace, keyspace) =
        validate_keyspace_ref(spec.keyspace.as_ref()).map_err(|e| map_proto_error(&e))?;
    let tier_profile = tier_profile_from_proto(spec.tier_profile)?;
    let default_ttl_s = spec
        .default_ttl_seconds
        .map(|s| {
            u32::try_from(s)
                .map_err(|_| Status::invalid_argument("default_ttl_seconds exceeds u32::MAX"))
        })
        .transpose()?;
    let key_levels = spec
        .key_levels
        .into_iter()
        .map(|lvl| {
            Ok(KeyLevelDef {
                name: lvl.name,
                level_type: key_level_kind_from_proto(lvl.level_type)?,
            })
        })
        .collect::<Result<Vec<_>, Status>>()?;
    let indexes = spec
        .indexes
        .into_iter()
        .map(index_def_from_proto)
        .collect::<Result<Vec<_>, Status>>()?;
    let (initial_partition_id, owner_node_id, replica_node_ids) =
        resolve_create_placement(ctx, namespace, keyspace, tier_profile).await?;
    let params = CreateKeyspaceParams {
        generation: ctx.generation(),
        namespace: namespace.to_owned(),
        keyspace: keyspace.to_owned(),
        tier_profile,
        retention_class: RetentionClass::default(),
        key_levels,
        group_depth: spec.group_depth,
        max_group_bytes: spec.max_group_bytes,
        feed_images: feed_images_from_proto(spec.feed_images),
        default_ttl_s,
        indexes,
        initial_partition_id,
        owner_node_id,
        replica_node_ids,
        if_not_exists: req.if_not_exists,
    };
    let created = run_or_shutdown(
        shutdown_rx,
        create_keyspace_catalog(ctx.env.as_ref(), params),
    )
    .await?
    .map_err(|e| map_catalog_error(&e))?;
    ctx.index_schemas.upsert(created.schema.clone());
    sync_local_schema_limits(ctx, namespace, keyspace, &created.schema).await;
    if let Err(err) = ctx
        .partitions
        .mount_keyspace_partitions(ctx, &created.schema, &created.routing)
        .await
    {
        return Err(Status::internal(format!(
            "mount created keyspace {namespace}/{keyspace}: {err}"
        )));
    }
    super::placement::notify_routing_head_changed(ctx, &created.routing).await;
    Ok(v1::CreateKeyspaceResponse {
        spec: Some(schema_to_proto(&created.schema)),
        routing_version: created.routing.version.get(),
        created: created.created,
        schema_version: created.schema.schema_version.get(),
    })
}

async fn resolve_create_placement(
    ctx: &ServerContext,
    namespace: &str,
    keyspace: &str,
    tier_profile: TierProfile,
) -> Result<(String, String, Vec<String>), Status> {
    if namespace == ctx.namespace && keyspace == ctx.keyspace {
        return Ok((
            ctx.partition_id.clone(),
            ctx.node_id.clone(),
            vec![ctx.node_id.clone()],
        ));
    }
    let (owner, replicas) =
        super::placement::plan_dynamic_keyspace_placement(ctx, tier_profile, false).await?;
    Ok((String::new(), owner, replicas))
}

async fn sync_local_schema_limits(
    ctx: &ServerContext,
    namespace: &str,
    keyspace: &str,
    schema: &strata_node::catalog::KeyspaceSchema,
) {
    if namespace == ctx.namespace
        && keyspace == ctx.keyspace
        && let Some(store_handle) = ctx.owner_store().await
    {
        let mut guard = store_handle.lock().await;
        guard.update_schema_limits(schema.default_ttl_s, schema.max_group_bytes);
    }
}

pub(super) async fn describe_keyspace_op(
    ctx: &ServerContext,
    req: v1::DescribeKeyspaceRequest,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<v1::DescribeKeyspaceResponse, Status> {
    let (namespace, keyspace) =
        validate_keyspace_ref(req.keyspace.as_ref()).map_err(|e| map_proto_error(&e))?;
    let store = ctx.env.primary_store();
    let (schema, _) = run_or_shutdown(
        shutdown_rx,
        load_keyspace_schema(store, ctx.generation(), namespace, keyspace),
    )
    .await?
    .map_err(|e| map_catalog_error(&e))?;
    let (routing, _) = run_or_shutdown(
        shutdown_rx,
        load_latest_routing(store, ctx.generation(), namespace, keyspace),
    )
    .await?
    .map_err(|e| map_catalog_error(&e))?;
    Ok(v1::DescribeKeyspaceResponse {
        spec: Some(schema_to_proto(&schema)),
        routing_version: routing.version.get(),
        schema_version: schema.schema_version.get(),
    })
}

pub(super) async fn list_keyspaces_op(
    ctx: &ServerContext,
    req: v1::ListKeyspacesRequest,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<v1::ListKeyspacesResponse, Status> {
    let namespace = normalize_namespace(&req.namespace).map_err(|e| map_proto_error(&e))?;
    let schemas = run_or_shutdown(
        shutdown_rx,
        list_keyspaces(ctx.env.primary_store(), ctx.generation(), namespace),
    )
    .await?
    .map_err(|e| map_catalog_error(&e))?;
    Ok(v1::ListKeyspacesResponse {
        keyspaces: schemas.iter().map(schema_to_proto).collect(),
    })
}

pub(super) async fn get_routing_op(
    ctx: &ServerContext,
    namespace: &str,
    keyspace: &str,
    req: &v1::GetRoutingRequest,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<v1::GetRoutingResponse, Status> {
    if let Some(resp) = get_routing_from_catalog(ctx, namespace, keyspace, req, shutdown_rx).await?
    {
        return Ok(resp);
    }
    if namespace != ctx.namespace || keyspace != ctx.keyspace {
        return Err(Status::not_found(format!(
            "keyspace {namespace}/{keyspace} not found"
        )));
    }
    let (head, _token) = super::helpers::load_head_or_shutdown(
        ctx.env.primary_store(),
        &ctx.partition_id,
        shutdown_rx,
    )
    .await?;
    let routing_version = head.revision;
    if req.known_version == Some(routing_version)
        && req.min_version.is_none_or(|min_v| routing_version >= min_v)
    {
        return Ok(v1::GetRoutingResponse {
            routing_version,
            unchanged: true,
            partitions: Vec::new(),
        });
    }
    let route = single_head_route(ctx, &head);
    Ok(v1::GetRoutingResponse {
        routing_version,
        unchanged: false,
        partitions: vec![route],
    })
}

pub(super) async fn get_routing_from_catalog(
    ctx: &ServerContext,
    namespace: &str,
    keyspace: &str,
    req: &v1::GetRoutingRequest,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<Option<v1::GetRoutingResponse>, Status> {
    let store = ctx.env.primary_store();
    if let Some(exact_ver) = req.version {
        let ver = NonZeroU64::new(exact_ver)
            .ok_or_else(|| Status::invalid_argument("routing version must be >= 1"))?;
        let table = match run_or_shutdown(
            shutdown_rx,
            load_routing_version(store, ctx.generation(), namespace, keyspace, ver),
        )
        .await?
        {
            Ok(t) => t,
            Err(CatalogError::KeyspaceNotFound { .. } | CatalogError::RoutingNotFound { .. })
                if exact_ver == 1 && namespace == ctx.namespace && keyspace == ctx.keyspace =>
            {
                return Ok(None);
            }
            Err(e) => return Err(map_catalog_error(&e)),
        };
        let partitions = routing_table_to_proto_partitions(ctx, &table)?;
        return Ok(Some(v1::GetRoutingResponse {
            routing_version: table.version.get(),
            unchanged: false,
            partitions,
        }));
    }

    let Some(table) =
        poll_routing_min_version(ctx, namespace, keyspace, req.min_version, shutdown_rx).await?
    else {
        return Ok(None);
    };

    let routing_version = table.version.get();
    if req.known_version == Some(routing_version)
        && req.min_version.is_none_or(|min_v| routing_version >= min_v)
    {
        return Ok(Some(v1::GetRoutingResponse {
            routing_version,
            unchanged: true,
            partitions: Vec::new(),
        }));
    }
    let partitions = routing_table_to_proto_partitions(ctx, &table)?;
    Ok(Some(v1::GetRoutingResponse {
        routing_version,
        unchanged: false,
        partitions,
    }))
}

async fn poll_routing_min_version(
    ctx: &ServerContext,
    namespace: &str,
    keyspace: &str,
    min_version: Option<u64>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<Option<RoutingTable>, Status> {
    let store = ctx.env.primary_store();
    let deadline_ns = ctx
        .env
        .clock()
        .now()
        .0
        .saturating_add(u64::try_from(MIN_VERSION_WAIT_CAP.as_nanos()).unwrap_or(u64::MAX));
    loop {
        let loaded = run_or_shutdown(
            shutdown_rx,
            load_latest_routing(store, ctx.generation(), namespace, keyspace),
        )
        .await?;
        let table = match loaded {
            Ok((table, _)) => table,
            Err(CatalogError::RoutingNotFound { .. }) => return Ok(None),
            Err(err) => return Err(map_catalog_error(&err)),
        };
        if min_version.is_none_or(|min_v| table.version.get() >= min_v)
            || ctx.env.clock().now().0 >= deadline_ns
        {
            return Ok(Some(table));
        }
        run_or_shutdown(shutdown_rx, ctx.env.clock().sleep(MIN_VERSION_POLL_STEP)).await?;
    }
}
