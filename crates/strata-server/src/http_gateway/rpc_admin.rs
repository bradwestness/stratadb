//! Admin (`StrataAdmin`) Connect/HTTP-JSON RPC handlers with full `Authorization` header
//! forwarding, delegating `StrataFeed/*` routes to [`super::rpc_feed`].

use std::net::{IpAddr, SocketAddr};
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
    let partitions: Vec<Value> = resp
        .partitions
        .iter()
        .map(|p| route_to_http_json(p, &ctx.node_id, auth.gateway_url))
        .collect();
    Ok(json!({
        "routing_version": resp.routing_version,
        "unchanged": resp.unchanged,
        "partitions": partitions,
    }))
}

pub(super) fn build_gateway_url(
    scheme: &str,
    local_addr: SocketAddr,
    advertise_addr: &str,
) -> String {
    let port = local_addr.port();
    if let Some(host) = extract_advertised_host(advertise_addr) {
        return format!("{scheme}://{host}:{port}");
    }
    if !local_addr.ip().is_unspecified() {
        return format!("{scheme}://{local_addr}");
    }
    match local_addr.ip() {
        IpAddr::V4(_) => format!("{scheme}://127.0.0.1:{port}"),
        IpAddr::V6(_) => format!("{scheme}://[::1]:{port}"),
    }
}

fn extract_advertised_host(advertise_addr: &str) -> Option<String> {
    let trimmed = advertise_addr.trim();
    if trimmed.is_empty() {
        return None;
    }
    let without_scheme = trimmed
        .strip_prefix("https://")
        .or_else(|| trimmed.strip_prefix("http://"))
        .unwrap_or(trimmed);
    let authority = without_scheme.split(['/', '?', '#']).next().unwrap_or("");
    if authority.is_empty()
        || authority
            .bytes()
            .any(|b| b.is_ascii_control() || b.is_ascii_whitespace() || matches!(b, b'\\' | b'@'))
    {
        return None;
    }
    let host = if let Some(rest) = authority.strip_prefix('[') {
        let end = rest.find(']')?;
        &authority[..=end + 1]
    } else if authority.matches(':').count() == 1 {
        authority.split(':').next()?
    } else {
        authority
    };
    normalize_advertised_host(host)
}

fn normalize_advertised_host(host: &str) -> Option<String> {
    if host.is_empty() {
        return None;
    }
    let bare = host
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(host);
    if let Ok(ip) = bare.parse::<IpAddr>() {
        if ip.is_unspecified() {
            return None;
        }
        return Some(match ip {
            IpAddr::V4(v4) => v4.to_string(),
            IpAddr::V6(v6) => format!("[{v6}]"),
        });
    }
    if host.contains(':') || host.contains('[') || host.contains(']') {
        return None;
    }
    Some(host.to_owned())
}

fn route_to_http_json(
    p: &v1::PartitionRoute,
    local_node_id: &str,
    gateway_url: Option<&str>,
) -> Value {
    let Some(http_url) = gateway_url.filter(|_| p.owner_node_id == local_node_id) else {
        return route_to_json(p);
    };
    let mut rewritten = p.clone();
    let orig_owner = rewritten.owner_addr.clone();
    http_url.clone_into(&mut rewritten.owner_addr);
    for addr in &mut rewritten.replica_addrs {
        if *addr == orig_owner {
            http_url.clone_into(addr);
        }
    }
    route_to_json(&rewritten)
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn build_gateway_url_and_route_rewrite_are_server_controlled() {
        let v4: SocketAddr = "127.0.0.1:8080".parse().unwrap();
        let any4: SocketAddr = "0.0.0.0:8080".parse().unwrap();
        let any6: SocketAddr = "[::]:8443".parse().unwrap();
        assert_eq!(
            build_gateway_url("http", v4, "http://127.0.0.1:7000"),
            "http://127.0.0.1:8080"
        );
        assert_eq!(
            build_gateway_url("http", any4, "http://strata-node-1:7000"),
            "http://strata-node-1:8080"
        );
        assert_eq!(
            build_gateway_url("https", v4, "https://localhost:7000"),
            "https://localhost:8080"
        );
        assert_eq!(
            build_gateway_url("http", any4, "http://0.0.0.0:7000"),
            "http://127.0.0.1:8080"
        );
        assert_eq!(
            build_gateway_url("https", any6, "https://[::]:7000"),
            "https://[::1]:8443"
        );
        assert_eq!(
            build_gateway_url("http", v4, "http://evil@host:7000"),
            "http://127.0.0.1:8080"
        );

        let local = v1::PartitionRoute {
            partition_id: "p0".to_owned(),
            owner_node_id: "n1".to_owned(),
            owner_addr: "http://127.0.0.1:7000".to_owned(),
            replica_addrs: vec![
                "http://127.0.0.1:7000".to_owned(),
                "http://n2:7000".to_owned(),
            ],
            ..Default::default()
        };
        let rw = route_to_http_json(&local, "n1", Some("http://127.0.0.1:8080"));
        assert_eq!(rw["owner_addr"], "http://127.0.0.1:8080");
        assert_eq!(rw["replica_addrs"][0], "http://127.0.0.1:8080");
        assert_eq!(rw["replica_addrs"][1], "http://n2:7000");

        let remote = v1::PartitionRoute {
            owner_node_id: "n2".to_owned(),
            owner_addr: "http://n2:7000".to_owned(),
            ..local
        };
        assert_eq!(
            route_to_http_json(&remote, "n1", Some("http://127.0.0.1:8080"))["owner_addr"],
            "http://n2:7000"
        );
    }
}
