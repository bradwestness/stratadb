//! Admin (`StrataAdmin`) Connect/HTTP-JSON RPC handlers with full `Authorization` header
//! forwarding, delegating `StrataFeed/*` routes to [`super::rpc_feed`].

use std::sync::Arc;

use serde_json::{Value, json};
use strata_proto::v1;
use strata_proto::v1::strata_admin_server::StrataAdmin;
use tonic::Status;

use crate::grpc::ServerContext;
use crate::grpc::admin_service::StrataAdminService;

use super::HttpAuth;
use super::codec::{parse_ks_ref, request_with_auth, route_to_json};
use super::rpc_consume::{
    handle_consume_ack, handle_consume_extend_lease, handle_consume_nack, handle_consume_pull,
    handle_consume_release,
};
use super::rpc_feed::{handle_checkpoint, handle_get_checkpoints, handle_subscribe};
use super::rpc_ops::dispatch_admin_ops;
use super::rpc_query_ext::handle_watch_batch;

pub(super) async fn dispatch_admin_or_feed(
    ctx: &Arc<ServerContext>,
    path: &str,
    auth: HttpAuth<'_>,
    body: &Value,
) -> Result<Value, Status> {
    if path.starts_with("/strata.v1.StrataFeed/") {
        return dispatch_feed(ctx, path, auth, body).await;
    }
    if let Some(res) = dispatch_admin_ops(ctx, path, auth, body).await {
        return res;
    }
    match path {
        "/strata.v1.StrataAdmin/Health" => Ok(json!({
            "node_id": ctx.node_id,
            "zone": ctx.zone,
            "ready": ctx.is_ready() && !ctx.is_draining(),
            "draining": ctx.is_draining(),
            "version": env!("CARGO_PKG_VERSION"),
        })),
        "/strata.v1.StrataAdmin/GetRouting" => handle_get_routing(ctx, auth, body).await,
        "/strata.v1.StrataAdmin/DescribeKeyspace" => {
            handle_describe_keyspace(ctx, auth, body).await
        }
        "/strata.v1.StrataAdmin/ListKeyspaces" => handle_list_keyspaces(ctx, auth, body).await,
        "/strata.v1.StrataAdmin/DropKeyspace" => handle_drop_keyspace(ctx, auth, body).await,
        "/strata.v1.StrataAdmin/UndropKeyspace" => handle_undrop_keyspace(ctx, auth, body).await,
        "/strata.v1.StrataAdmin/EnsureConsumer" => handle_ensure_consumer(ctx, auth, body).await,
        "/strata.v1.StrataAdmin/ListConsumers" => handle_list_consumers(ctx, auth, body).await,
        "/strata.v1.StrataAdmin/DropConsumer" => handle_drop_consumer(ctx, auth, body).await,
        "/strata.v1.StrataAdmin/GetIndexAdvice" => handle_get_index_advice(ctx, auth, body).await,
        _ => Err(Status::unimplemented(format!("unknown RPC path {path}"))),
    }
}

async fn dispatch_feed(
    ctx: &Arc<ServerContext>,
    path: &str,
    auth: HttpAuth<'_>,
    body: &Value,
) -> Result<Value, Status> {
    match path {
        "/strata.v1.StrataFeed/Subscribe" => handle_subscribe(ctx, auth, body).await,
        "/strata.v1.StrataFeed/Checkpoint" => handle_checkpoint(ctx, auth, body).await,
        "/strata.v1.StrataFeed/GetCheckpoints" => handle_get_checkpoints(ctx, auth, body).await,
        "/strata.v1.StrataFeed/Watch" => handle_watch_batch(ctx, auth, body).await,
        "/strata.v1.StrataFeed/ConsumePull" => handle_consume_pull(ctx, auth, body).await,
        "/strata.v1.StrataFeed/ConsumeAck" => handle_consume_ack(ctx, auth, body).await,
        "/strata.v1.StrataFeed/ConsumeNack" => handle_consume_nack(ctx, auth, body).await,
        "/strata.v1.StrataFeed/ConsumeExtendLease" => {
            handle_consume_extend_lease(ctx, auth, body).await
        }
        "/strata.v1.StrataFeed/ConsumeRelease" => handle_consume_release(ctx, auth, body).await,
        _ => Err(Status::unimplemented(format!("unknown RPC path {path}"))),
    }
}

async fn handle_get_routing(
    ctx: &Arc<ServerContext>,
    auth: HttpAuth<'_>,
    body: &Value,
) -> Result<Value, Status> {
    let svc = StrataAdminService::new(Arc::downgrade(ctx));
    let req = v1::GetRoutingRequest {
        keyspace: Some(parse_ks_ref(body)),
        known_version: body.get("known_version").and_then(Value::as_u64),
        min_version: body.get("min_version").and_then(Value::as_u64),
        version: body.get("version").and_then(Value::as_u64),
    };
    let resp = svc
        .get_routing(request_with_auth(req, auth)?)
        .await?
        .into_inner();
    let partitions: Vec<Value> = resp.partitions.iter().map(route_to_json).collect();
    Ok(json!({
        "routing_version": resp.routing_version,
        "unchanged": resp.unchanged,
        "partitions": partitions,
    }))
}

async fn handle_describe_keyspace(
    ctx: &Arc<ServerContext>,
    auth: HttpAuth<'_>,
    body: &Value,
) -> Result<Value, Status> {
    let svc = StrataAdminService::new(Arc::downgrade(ctx));
    let req = v1::DescribeKeyspaceRequest {
        keyspace: Some(parse_ks_ref(body)),
    };
    let resp = svc
        .describe_keyspace(request_with_auth(req, auth)?)
        .await?
        .into_inner();
    Ok(json!({
        "spec": resp.spec.as_ref().map(keyspace_spec_to_json),
        "routing_version": resp.routing_version,
        "schema_version": resp.schema_version,
    }))
}

async fn handle_list_keyspaces(
    ctx: &Arc<ServerContext>,
    auth: HttpAuth<'_>,
    body: &Value,
) -> Result<Value, Status> {
    let svc = StrataAdminService::new(Arc::downgrade(ctx));
    let ns = body
        .get("namespace")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .unwrap_or(strata_proto::validate::DEFAULT_NAMESPACE)
        .to_owned();
    let resp = svc
        .list_keyspaces(request_with_auth(
            v1::ListKeyspacesRequest { namespace: ns },
            auth,
        )?)
        .await?
        .into_inner();
    let list: Vec<Value> = resp.keyspaces.iter().map(keyspace_spec_to_json).collect();
    Ok(json!({ "keyspaces": list }))
}

async fn handle_drop_keyspace(
    ctx: &Arc<ServerContext>,
    auth: HttpAuth<'_>,
    body: &Value,
) -> Result<Value, Status> {
    let svc = StrataAdminService::new(Arc::downgrade(ctx));
    let req = v1::DropKeyspaceRequest {
        keyspace: Some(parse_ks_ref(body)),
        grace_period_seconds: body.get("grace_period_seconds").and_then(Value::as_u64),
    };
    let resp = svc
        .drop_keyspace(request_with_auth(req, auth)?)
        .await?
        .into_inner();
    Ok(json!({
        "dropped": resp.dropped,
        "purge_after_ms": resp.purge_after_ms,
    }))
}

async fn handle_undrop_keyspace(
    ctx: &Arc<ServerContext>,
    auth: HttpAuth<'_>,
    body: &Value,
) -> Result<Value, Status> {
    let svc = StrataAdminService::new(Arc::downgrade(ctx));
    let req = v1::UndropKeyspaceRequest {
        keyspace: Some(parse_ks_ref(body)),
    };
    let resp = svc
        .undrop_keyspace(request_with_auth(req, auth)?)
        .await?
        .into_inner();
    Ok(json!({ "restored": resp.restored }))
}

async fn handle_ensure_consumer(
    ctx: &Arc<ServerContext>,
    auth: HttpAuth<'_>,
    body: &Value,
) -> Result<Value, Status> {
    let svc = StrataAdminService::new(Arc::downgrade(ctx));
    let req = v1::EnsureConsumerRequest {
        keyspace: Some(parse_ks_ref(body)),
        consumer_group: body
            .get("consumer_group")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned(),
        principal: body
            .get("principal")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned(),
    };
    let resp = svc
        .ensure_consumer(request_with_auth(req, auth)?)
        .await?
        .into_inner();
    Ok(json!({
        "consumer_group": resp.consumer_group,
        "lease_keyspace": resp.lease_keyspace,
        "deadletter_keyspace": resp.deadletter_keyspace,
        "created": resp.created,
        "recreated": resp.recreated,
    }))
}

async fn handle_list_consumers(
    ctx: &Arc<ServerContext>,
    auth: HttpAuth<'_>,
    body: &Value,
) -> Result<Value, Status> {
    let svc = StrataAdminService::new(Arc::downgrade(ctx));
    let req = v1::ListConsumersRequest {
        keyspace: Some(parse_ks_ref(body)),
    };
    let resp = svc
        .list_consumers(request_with_auth(req, auth)?)
        .await?
        .into_inner();
    let consumers: Vec<Value> = resp
        .consumers
        .into_iter()
        .map(|c| {
            json!({
                "consumer_group": c.consumer_group,
                "created_by": c.created_by,
                "recent_principals": c.recent_principals,
                "last_active_at_ms": c.last_active_at_ms,
                "lag": c.lag,
                "dead_letter_count": c.dead_letter_count,
                "drop_after_ms": c.drop_after_ms,
                "drop_pending": c.drop_pending,
                "dropping": c.dropping,
            })
        })
        .collect();
    Ok(json!({ "consumers": consumers }))
}

async fn handle_drop_consumer(
    ctx: &Arc<ServerContext>,
    auth: HttpAuth<'_>,
    body: &Value,
) -> Result<Value, Status> {
    let svc = StrataAdminService::new(Arc::downgrade(ctx));
    let req = v1::DropConsumerRequest {
        keyspace: Some(parse_ks_ref(body)),
        consumer_group: body
            .get("consumer_group")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned(),
        force: body.get("force").and_then(Value::as_bool).unwrap_or(false),
    };
    let resp = svc
        .drop_consumer(request_with_auth(req, auth)?)
        .await?
        .into_inner();
    Ok(json!({ "dropped": resp.dropped }))
}

async fn handle_get_index_advice(
    ctx: &Arc<ServerContext>,
    auth: HttpAuth<'_>,
    body: &Value,
) -> Result<Value, Status> {
    let svc = StrataAdminService::new(Arc::downgrade(ctx));
    let req = v1::GetIndexAdviceRequest {
        keyspace: Some(parse_ks_ref(body)),
    };
    let resp = svc
        .get_index_advice(request_with_auth(req, auth)?)
        .await?
        .into_inner();
    let recs: Vec<Value> = resp
        .recommendations
        .into_iter()
        .map(|r| {
            let key_levels: Vec<Value> = r
                .key_levels
                .into_iter()
                .map(|kl| {
                    json!({
                        "name": kl.name,
                        "level_type": kl.level_type,
                        "source_expr": kl.source_expr,
                    })
                })
                .collect();
            json!({
                "suggested_name": r.suggested_name,
                "recommended_scope": r.recommended_scope,
                "key_levels": key_levels,
                "rationale": r.rationale,
                "observed_scans": r.observed_scans,
            })
        })
        .collect();
    Ok(json!({ "recommendations": recs }))
}

pub(super) fn keyspace_spec_to_json(ks: &v1::KeyspaceSpec) -> Value {
    let levels: Vec<Value> = ks
        .key_levels
        .iter()
        .map(|l| json!({ "name": l.name, "level_type": l.level_type }))
        .collect();
    let indexes: Vec<Value> = ks
        .indexes
        .iter()
        .map(|i| {
            json!({
                "name": i.name,
                "scope": i.scope,
                "state": i.state,
                "key_levels": i.key_levels.iter().map(|kl| json!({
                    "name": kl.name,
                    "level_type": kl.level_type,
                    "source_expr": kl.source_expr,
                })).collect::<Vec<_>>(),
            })
        })
        .collect();
    json!({
        "namespace": ks.keyspace.as_ref().map_or("default", |r| r.namespace.as_str()),
        "keyspace": ks.keyspace.as_ref().map_or("", |r| r.keyspace.as_str()),
        "tier_profile": ks.tier_profile,
        "group_depth": ks.group_depth,
        "feed_images": ks.feed_images,
        "default_ttl_seconds": ks.default_ttl_seconds,
        "max_group_bytes": ks.max_group_bytes,
        "key_levels": levels,
        "indexes": indexes,
    })
}
