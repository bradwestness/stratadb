//! `StrataAdmin` consumer-group RPC handlers (`EnsureConsumer`, `ListConsumers`, `DropConsumer`).

use std::collections::BTreeMap;

use strata_node::catalog::{
    DEFAULT_CONSUMER_GROUP_TTL_MS, EnsureConsumerParams, drop_consumer, ensure_consumer,
    list_consumers,
};
use strata_proto::v1;
use strata_proto::validate::{
    validate_drop_consumer_request, validate_ensure_consumer_request, validate_keyspace_ref,
    validate_list_consumers_request,
};
use strata_substrate::{Clock, Env};
use tokio::sync::watch;
use tonic::Status;

use crate::grpc::auth::VerifiedCaller;
use crate::grpc::{ServerContext, map_catalog_error, map_proto_error, wait_for_shutdown};

async fn resolve_consumer_profile(
    ctx: &ServerContext,
    generation: std::num::NonZeroU64,
    namespace: &str,
    keyspace: &str,
) -> Result<strata_node::TierProfile, Status> {
    match strata_node::catalog::load_keyspace_schema(
        ctx.env.primary_store(),
        generation,
        namespace,
        keyspace,
    )
    .await
    {
        Ok((schema, _)) if schema.state == strata_node::catalog::KeyspaceState::Active => {
            Ok(schema.tier_profile)
        }
        Ok(_) => Err(Status::not_found(format!(
            "keyspace {namespace}/{keyspace} is not active"
        ))),
        Err(_) => Ok(strata_node::TierProfile::Full),
    }
}

pub(super) async fn ensure_consumer_op(
    ctx: &ServerContext,
    req: v1::EnsureConsumerRequest,
    caller: Option<&VerifiedCaller>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<v1::EnsureConsumerResponse, Status> {
    validate_ensure_consumer_request(&req).map_err(|e| map_proto_error(&e))?;
    let (namespace, keyspace) =
        validate_keyspace_ref(req.keyspace.as_ref()).map_err(|e| map_proto_error(&e))?;
    let generation = ctx.generation();
    let principal = if let Some(verified) = caller {
        verified.identity.sub.clone()
    } else if req.principal.is_empty() {
        "anonymous".to_owned()
    } else {
        req.principal
    };
    let consumer_profile = resolve_consumer_profile(ctx, generation, namespace, keyspace).await?;
    let (owner_node_id, replica_node_ids) =
        super::placement::plan_dynamic_keyspace_placement(ctx, consumer_profile, true).await?;
    let params = EnsureConsumerParams {
        generation,
        namespace: namespace.to_owned(),
        keyspace: keyspace.to_owned(),
        consumer: req.consumer_group,
        principal,
        owner_node_id,
        replica_node_ids,
    };
    let outcome = tokio::select! {
        biased;
        () = wait_for_shutdown(shutdown_rx) => {
            return Err(Status::unavailable("server shutting down"));
        }
        res = ensure_consumer(ctx.env.as_ref(), params) => {
            res.map_err(|e| map_catalog_error(&e))?
        }
    };
    for internal_ks in [&outcome.lease_keyspace, &outcome.deadletter_keyspace] {
        let store = ctx.env.primary_store();
        if let (Ok((schema, _)), Ok((routing, _))) = (
            strata_node::catalog::load_keyspace_schema(store, generation, namespace, internal_ks)
                .await,
            strata_node::catalog::load_latest_routing(store, generation, namespace, internal_ks)
                .await,
        ) {
            let _ = ctx
                .partitions
                .mount_keyspace_partitions(ctx, &schema, &routing)
                .await;
            super::placement::notify_routing_head_changed(ctx, &routing).await;
        }
    }
    Ok(v1::EnsureConsumerResponse {
        consumer_group: outcome.record.consumer,
        lease_keyspace: outcome.lease_keyspace,
        deadletter_keyspace: outcome.deadletter_keyspace,
        created: outcome.created,
        recreated: outcome.recreated,
    })
}

pub(super) async fn list_consumers_op(
    ctx: &ServerContext,
    req: v1::ListConsumersRequest,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<v1::ListConsumersResponse, Status> {
    validate_list_consumers_request(&req).map_err(|e| map_proto_error(&e))?;
    let (namespace, keyspace) =
        validate_keyspace_ref(req.keyspace.as_ref()).map_err(|e| map_proto_error(&e))?;
    let now_ms = (ctx.env.clock().wall().0 / 1_000).max(1);
    let summaries = tokio::select! {
        biased;
        () = wait_for_shutdown(shutdown_rx) => {
            return Err(Status::unavailable("server shutting down"));
        }
        res = list_consumers(
            ctx.env.primary_store(),
            ctx.generation(),
            namespace,
            keyspace,
            now_ms,
            DEFAULT_CONSUMER_GROUP_TTL_MS,
        ) => {
            res.map_err(|e| map_catalog_error(&e))?
        }
    };
    let consumers = summaries
        .into_iter()
        .map(|s| v1::ConsumerInfo {
            consumer_group: s.record.consumer,
            created_by: s.record.created_by,
            recent_principals: s.record.recent_principals,
            last_active_at_ms: s.record.last_active_at_ms,
            lag: s.record.lag,
            dead_letter_count: s.record.dead_letter_count,
            drop_after_ms: s.drop_after_ms,
            drop_pending: s.drop_pending,
            dropping: s.record.dropping,
        })
        .collect();
    Ok(v1::ListConsumersResponse { consumers })
}

pub(super) async fn drop_consumer_op(
    ctx: &ServerContext,
    req: v1::DropConsumerRequest,
    caller: Option<&VerifiedCaller>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<v1::DropConsumerResponse, Status> {
    validate_drop_consumer_request(&req).map_err(|e| map_proto_error(&e))?;
    let (namespace, keyspace) =
        validate_keyspace_ref(req.keyspace.as_ref()).map_err(|e| map_proto_error(&e))?;
    let report = tokio::select! {
        biased;
        () = wait_for_shutdown(shutdown_rx) => {
            return Err(Status::unavailable("server shutting down"));
        }
        res = drop_consumer(
            ctx.env.as_ref(),
            ctx.generation(),
            namespace,
            keyspace,
            &req.consumer_group,
            req.force,
        ) => {
            res.map_err(|e| map_catalog_error(&e))?
        }
    };
    ctx.dispatchers
        .evict_consumer(namespace, keyspace, &req.consumer_group)
        .await;
    ctx.unmount_internal_keyspace(namespace, &report.lease_keyspace)
        .await;
    ctx.unmount_internal_keyspace(namespace, &report.deadletter_keyspace)
        .await;
    if report.dropped {
        let mut details = BTreeMap::new();
        details.insert("force".to_owned(), req.force.to_string());
        super::helpers::emit_admin_audit(
            ctx,
            caller,
            strata_node::ops::AuditAction::DropConsumer,
            format!("{namespace}/{keyspace}/{}", req.consumer_group),
            "drop consumer group".to_owned(),
            "dropped".to_owned(),
            details,
        )
        .await;
    }
    Ok(v1::DropConsumerResponse {
        dropped: report.dropped,
    })
}
