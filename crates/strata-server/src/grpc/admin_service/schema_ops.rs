//! Declarative `ApplySchema`, soft `DropKeyspace`, and `UndropKeyspace` handlers for
//! `StrataAdminService`.

use std::collections::BTreeMap;

use strata_node::catalog::{
    ApplySchemaParams, DEFAULT_DROP_GRACE_MS, DesiredKeyspaceSpec, KeyLevelDef, apply_schema,
    soft_drop_keyspace, undrop_keyspace,
};
use strata_proto::v1;
use strata_proto::validate::{
    normalize_namespace, validate_apply_schema_request, validate_keyspace_ref,
};
use tokio::sync::watch;
use tonic::Status;

use crate::grpc::auth::VerifiedCaller;
use crate::grpc::{ServerContext, map_catalog_error, map_proto_error, wait_for_shutdown};

use super::access_ops::{apply_namespace_access, plan_namespace_access_change};
use super::catalog_ops::{
    feed_images_from_proto, index_def_from_proto, key_level_kind_from_proto,
    tier_profile_from_proto,
};

async fn run_or_shutdown<T>(
    shutdown_rx: &mut watch::Receiver<bool>,
    fut: impl std::future::Future<Output = T>,
) -> Result<T, Status> {
    if *shutdown_rx.borrow() {
        return Err(Status::unavailable("server shutting down"));
    }
    tokio::select! {
        biased;
        () = wait_for_shutdown(shutdown_rx) => Err(Status::unavailable("server shutting down")),
        res = fut => Ok(res),
    }
}

pub(super) async fn apply_schema_op(
    ctx: &ServerContext,
    req: v1::ApplySchemaRequest,
    caller: Option<&VerifiedCaller>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<v1::ApplySchemaResponse, Status> {
    validate_apply_schema_request(&req).map_err(|e| map_proto_error(&e))?;
    let namespace = normalize_namespace(&req.namespace)
        .map_err(|e| map_proto_error(&e))?
        .to_owned();

    let planned_access = match req.access.as_ref() {
        Some(spec) => Some(plan_namespace_access_change(ctx, &namespace, caller, spec).await?),
        None => None,
    };

    let (desired, params) = build_apply_schema_params(ctx, &namespace, req).await?;
    let is_dry_run = params.dry_run;

    // 1. Validate schema changes (expected_schema_versions, immutable fields, REJECT items)
    //    via dry-run BEFORE executing any irreversible tier-profile switch (`R1`).
    let dry_params = ApplySchemaParams {
        dry_run: true,
        ..params.clone()
    };
    let dry_report = run_or_shutdown(shutdown_rx, apply_schema(ctx.env.as_ref(), dry_params))
        .await?
        .map_err(|e| map_catalog_error(&e))?;
    if dry_report.rejected {
        return Ok(apply_report_to_proto(
            dry_report,
            planned_access.as_ref(),
            false,
        ));
    }

    // 2. Pre-validate all profile-switch prerequisites across every changing keyspace/partition.
    let switch_plans = super::profile_switch::plan_pending_profile_switches(
        ctx,
        &namespace,
        &desired,
        shutdown_rx,
    )
    .await?;
    if is_dry_run {
        return Ok(apply_report_to_proto(
            dry_report,
            planned_access.as_ref(),
            false,
        ));
    }

    commit_schema_and_access(
        ctx,
        &namespace,
        params,
        &switch_plans,
        planned_access.as_ref(),
        caller,
        shutdown_rx,
    )
    .await
}

async fn commit_schema_and_access(
    ctx: &ServerContext,
    namespace: &str,
    params: ApplySchemaParams,
    switch_plans: &[super::profile_switch::PlannedPartitionSwitch],
    planned_access: Option<&(strata_node::security::NamespaceAccess, v1::SchemaChange)>,
    caller: Option<&VerifiedCaller>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<v1::ApplySchemaResponse, Status> {
    super::profile_switch::execute_planned_profile_switches(ctx, switch_plans, shutdown_rx).await?;
    let report = run_or_shutdown(shutdown_rx, apply_schema(ctx.env.as_ref(), params))
        .await?
        .map_err(|e| map_catalog_error(&e))?;
    if report.rejected {
        return Ok(apply_report_to_proto(report, planned_access, false));
    }
    if report.applied {
        hot_reload_hosted_schema_limits(ctx, namespace).await;
    }
    let mut access_applied = false;
    if let Some((access, change)) = planned_access {
        run_or_shutdown(
            shutdown_rx,
            apply_namespace_access(ctx, namespace, access.clone()),
        )
        .await??;
        access_applied = change.action != "UNCHANGED";
        if access_applied {
            let mut details = BTreeMap::new();
            details.insert("read_roles".to_owned(), access.read.len().to_string());
            details.insert("write_roles".to_owned(), access.write.len().to_string());
            details.insert("admin_roles".to_owned(), access.admin.len().to_string());
            super::helpers::emit_admin_audit(
                ctx,
                caller,
                strata_node::ops::AuditAction::ApplySchema,
                format!("{namespace}.access"),
                "declarative RBAC update via ApplySchema.access".to_owned(),
                "applied".to_owned(),
                details,
            )
            .await;
        }
    }
    Ok(apply_report_to_proto(
        report,
        planned_access,
        access_applied,
    ))
}

async fn build_apply_schema_params(
    ctx: &ServerContext,
    namespace: &str,
    req: v1::ApplySchemaRequest,
) -> Result<(Vec<DesiredKeyspaceSpec>, ApplySchemaParams), Status> {
    let mut desired = Vec::with_capacity(req.keyspaces.len());
    for spec in req.keyspaces {
        desired.push(proto_spec_to_desired(spec)?);
    }
    let expected_schema_versions: BTreeMap<String, u64> =
        req.expected_schema_versions.into_iter().collect();
    let drop_grace_ms = req.drop_grace_seconds.map(|s| s.saturating_mul(1_000));
    let (owner_node_id, replica_node_ids, keyspace_placements) =
        plan_schema_placements(ctx, &desired).await?;
    let params = ApplySchemaParams {
        generation: ctx.generation(),
        namespace: namespace.to_owned(),
        keyspaces: desired.clone(),
        drop_keyspaces: req.drop_keyspaces,
        expected_schema_versions,
        drop_grace_ms,
        dry_run: req.dry_run,
        owner_node_id,
        replica_node_ids,
        keyspace_placements,
    };
    Ok((desired, params))
}

type SchemaPlacementPlan = (String, Vec<String>, BTreeMap<String, (String, Vec<String>)>);

async fn plan_schema_placements(
    ctx: &ServerContext,
    desired: &[DesiredKeyspaceSpec],
) -> Result<SchemaPlacementPlan, Status> {
    let mut keyspace_placements = BTreeMap::new();
    for spec in desired {
        let placement =
            super::placement::plan_dynamic_keyspace_placement(ctx, spec.tier_profile, false)
                .await?;
        keyspace_placements.insert(spec.keyspace.clone(), placement);
    }
    let (owner_node_id, replica_node_ids) = desired
        .first()
        .and_then(|d| keyspace_placements.get(&d.keyspace).cloned())
        .unwrap_or_else(|| (ctx.node_id.clone(), vec![ctx.node_id.clone()]));
    Ok((owner_node_id, replica_node_ids, keyspace_placements))
}

fn apply_report_to_proto(
    report: strata_node::catalog::ApplySchemaReport,
    planned_access: Option<&(strata_node::security::NamespaceAccess, v1::SchemaChange)>,
    access_applied: bool,
) -> v1::ApplySchemaResponse {
    let mut changes: Vec<v1::SchemaChange> = report
        .changes
        .into_iter()
        .map(|c| v1::SchemaChange {
            target: c.target,
            action: c.action.as_str().to_owned(),
            detail: c.detail,
        })
        .collect();
    if let Some((_, access_change)) = planned_access {
        changes.push(access_change.clone());
    }
    v1::ApplySchemaResponse {
        applied: report.applied || access_applied,
        changes,
    }
}

async fn hot_reload_hosted_schema_limits(ctx: &ServerContext, namespace: &str) {
    use strata_substrate::Env;
    let store = ctx.env.primary_store();
    let Ok(schemas) =
        strata_node::catalog::list_keyspaces(store, ctx.generation(), namespace).await
    else {
        return;
    };
    for schema in &schemas {
        ctx.index_schemas.upsert(schema.clone());
        if schema.namespace == ctx.namespace && schema.keyspace == ctx.keyspace {
            crate::grpc::data_service::routing_guard::update_cached_drop_state_from_schema(
                ctx, schema,
            );
            if let Some(store_handle) = ctx.owner_store().await {
                let mut guard = store_handle.lock().await;
                guard.update_schema_limits(schema.default_ttl_s, schema.max_group_bytes);
            }
        }
        ctx.partitions
            .update_keyspace_limits(
                &schema.namespace,
                &schema.keyspace,
                schema.default_ttl_s,
                schema.max_group_bytes,
            )
            .await;
        if let Ok((routing, _)) = strata_node::catalog::load_latest_routing(
            store,
            ctx.generation(),
            &schema.namespace,
            &schema.keyspace,
        )
        .await
        {
            let _ = ctx
                .partitions
                .mount_keyspace_partitions(ctx, schema, &routing)
                .await;
            super::placement::notify_routing_head_changed(ctx, &routing).await;
        }
    }
}

pub(super) async fn drop_keyspace_op(
    ctx: &ServerContext,
    req: v1::DropKeyspaceRequest,
    caller: Option<&VerifiedCaller>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<v1::DropKeyspaceResponse, Status> {
    let (namespace, keyspace) =
        validate_keyspace_ref(req.keyspace.as_ref()).map_err(|e| map_proto_error(&e))?;
    let grace_ms = req
        .grace_period_seconds
        .map_or(DEFAULT_DROP_GRACE_MS, |s| s.saturating_mul(1_000));
    let (schema, dropped) = run_or_shutdown(
        shutdown_rx,
        soft_drop_keyspace(
            ctx.env.as_ref(),
            ctx.generation(),
            namespace,
            keyspace,
            grace_ms,
        ),
    )
    .await?
    .map_err(|e| map_catalog_error(&e))?;
    if namespace == ctx.namespace && keyspace == ctx.keyspace {
        crate::grpc::data_service::routing_guard::update_cached_drop_state_from_schema(
            ctx, &schema,
        );
    }
    ctx.index_schemas.remove(namespace, keyspace);
    ctx.partitions
        .set_keyspace_dropped(
            namespace,
            keyspace,
            Some(schema.purge_after_ms.unwrap_or(0)),
        )
        .await;
    if dropped {
        let mut details = BTreeMap::new();
        details.insert(
            "purge_after_ms".to_owned(),
            schema.purge_after_ms.unwrap_or(0).to_string(),
        );
        super::helpers::emit_admin_audit(
            ctx,
            caller,
            strata_node::ops::AuditAction::DropKeyspace,
            format!("{namespace}/{keyspace}"),
            "soft-drop keyspace".to_owned(),
            "dropped".to_owned(),
            details,
        )
        .await;
    }
    Ok(v1::DropKeyspaceResponse {
        dropped,
        purge_after_ms: schema.purge_after_ms.unwrap_or(0),
    })
}

pub(super) async fn undrop_keyspace_op(
    ctx: &ServerContext,
    req: v1::UndropKeyspaceRequest,
    caller: Option<&VerifiedCaller>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<v1::UndropKeyspaceResponse, Status> {
    let (namespace, keyspace) =
        validate_keyspace_ref(req.keyspace.as_ref()).map_err(|e| map_proto_error(&e))?;
    let (schema, restored) = run_or_shutdown(
        shutdown_rx,
        undrop_keyspace(ctx.env.as_ref(), ctx.generation(), namespace, keyspace),
    )
    .await?
    .map_err(|e| map_catalog_error(&e))?;
    if namespace == ctx.namespace && keyspace == ctx.keyspace {
        crate::grpc::data_service::routing_guard::update_cached_drop_state_from_schema(
            ctx, &schema,
        );
    }
    ctx.index_schemas.upsert(schema);
    ctx.partitions
        .set_keyspace_dropped(namespace, keyspace, None)
        .await;
    if restored {
        super::helpers::emit_admin_audit(
            ctx,
            caller,
            strata_node::ops::AuditAction::UndropKeyspace,
            format!("{namespace}/{keyspace}"),
            "restore soft-dropped keyspace".to_owned(),
            "restored".to_owned(),
            BTreeMap::new(),
        )
        .await;
    }
    Ok(v1::UndropKeyspaceResponse { restored })
}

fn proto_spec_to_desired(spec: v1::KeyspaceSpec) -> Result<DesiredKeyspaceSpec, Status> {
    let (_, keyspace) =
        validate_keyspace_ref(spec.keyspace.as_ref()).map_err(|e| map_proto_error(&e))?;
    let keyspace = keyspace.to_owned();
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
    Ok(DesiredKeyspaceSpec {
        keyspace,
        tier_profile,
        key_levels,
        group_depth: spec.group_depth,
        max_group_bytes: spec.max_group_bytes,
        feed_images: feed_images_from_proto(spec.feed_images),
        default_ttl_s,
        indexes,
    })
}
