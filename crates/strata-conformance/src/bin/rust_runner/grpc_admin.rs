//! Admin RPC handlers for the native Rust conformance runner backed by [`StrataClient`].

use serde_json::{Value, json};
use strata_conformance::protocol::RunnerResponse;
use stratadb_client::{ClientTierProfile, KeyspaceRef, StrataClient};

use super::codec::{map_client_error, parse_keyspace_spec};

pub(crate) async fn try_handle(
    client: &StrataClient,
    ks: &KeyspaceRef,
    op: &str,
    args: &Value,
) -> Option<RunnerResponse> {
    let resp = match op {
        "health" => handle_health(client).await,
        "get_routing" => handle_get_routing(client, ks).await,
        "describe_keyspace" => handle_describe_keyspace(client, ks).await,
        "create_keyspace" => handle_create_keyspace(client, ks, args).await,
        "list_keyspaces" => handle_list_keyspaces(client, ks, args).await,
        "drop_keyspace" => handle_drop_keyspace(client, ks, args).await,
        "undrop_keyspace" => handle_undrop_keyspace(client, ks).await,
        "ensure_consumer" => handle_ensure_consumer(client, ks, args).await,
        "list_consumers" => handle_list_consumers(client, ks).await,
        "drop_consumer" => handle_drop_consumer(client, ks, args).await,
        "get_index_advice" => handle_get_index_advice(client, ks).await,
        _ => return None,
    };
    Some(resp)
}

async fn handle_health(client: &StrataClient) -> RunnerResponse {
    match client.health().await {
        Ok(h) => RunnerResponse::success(
            json!({"node_id": h.node_id, "zone": h.zone, "ready": h.ready}),
            1,
        ),
        Err(e) => map_client_error(&e, 1),
    }
}

async fn handle_get_routing(client: &StrataClient, ks: &KeyspaceRef) -> RunnerResponse {
    match client.refresh_routing(ks, None).await {
        Ok(table) => {
            let parts: Vec<Value> = table
                .partitions
                .iter()
                .map(|p| {
                    json!({
                        "partition_id": p.partition_id,
                        "owner_addr": p.owner_addr,
                        "owner_zone": p.owner_zone,
                        "replica_addrs": p.replica_addrs.iter().map(|(a, _)| a).collect::<Vec<_>>(),
                        "replica_zones": p.replica_addrs.iter().map(|(_, z)| z).collect::<Vec<_>>(),
                    })
                })
                .collect();
            RunnerResponse::success(
                json!({
                    "routing_version": table.routing_version,
                    "partitions": parts
                }),
                1,
            )
        }
        Err(e) => map_client_error(&e, 1),
    }
}

async fn handle_describe_keyspace(client: &StrataClient, ks: &KeyspaceRef) -> RunnerResponse {
    match client.describe_keyspace(ks).await {
        Ok(spec) => RunnerResponse::success(
            json!({
                "spec": {
                    "namespace": spec.keyspace.namespace,
                    "keyspace": spec.keyspace.keyspace,
                    "tier_profile": tier_profile_str(spec.tier_profile),
                    "group_depth": spec.group_depth
                }
            }),
            1,
        ),
        Err(e) => map_client_error(&e, 1),
    }
}

async fn handle_create_keyspace(
    client: &StrataClient,
    ks: &KeyspaceRef,
    args: &Value,
) -> RunnerResponse {
    let spec = match parse_keyspace_spec(args, ks) {
        Ok(spec) => spec,
        Err(err) => {
            return RunnerResponse::failure(
                "InvalidArgument",
                "BAD_SPEC",
                err.to_string(),
                false,
                1,
            );
        }
    };
    let if_not_exists = args
        .get("if_not_exists")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    match client.create_keyspace(&spec, if_not_exists).await {
        Ok(created) => RunnerResponse::success(json!({ "created": created }), 1),
        Err(e) => map_client_error(&e, 1),
    }
}

async fn handle_list_keyspaces(
    client: &StrataClient,
    ks: &KeyspaceRef,
    args: &Value,
) -> RunnerResponse {
    let ns = args
        .get("namespace")
        .and_then(Value::as_str)
        .unwrap_or(&ks.namespace);
    match client.list_keyspaces(ns).await {
        Ok(specs) => {
            let items: Vec<Value> = specs
                .iter()
                .map(|s| {
                    json!({
                        "namespace": s.keyspace.namespace,
                        "keyspace": s.keyspace.keyspace,
                        "tier_profile": tier_profile_str(s.tier_profile),
                    })
                })
                .collect();
            RunnerResponse::success(json!({ "keyspaces": items }), 1)
        }
        Err(e) => map_client_error(&e, 1),
    }
}

async fn handle_drop_keyspace(
    client: &StrataClient,
    ks: &KeyspaceRef,
    args: &Value,
) -> RunnerResponse {
    let grace = args.get("grace_period_seconds").and_then(Value::as_u64);
    match client.drop_keyspace(ks, grace).await {
        Ok(out) => RunnerResponse::success(
            json!({ "dropped": out.dropped, "purge_after_ms": out.purge_after_ms }),
            1,
        ),
        Err(e) => map_client_error(&e, 1),
    }
}

async fn handle_undrop_keyspace(client: &StrataClient, ks: &KeyspaceRef) -> RunnerResponse {
    match client.undrop_keyspace(ks).await {
        Ok(restored) => RunnerResponse::success(json!({ "restored": restored }), 1),
        Err(e) => map_client_error(&e, 1),
    }
}

async fn handle_ensure_consumer(
    client: &StrataClient,
    ks: &KeyspaceRef,
    args: &Value,
) -> RunnerResponse {
    let group = args
        .get("consumer_group")
        .and_then(Value::as_str)
        .unwrap_or("");
    let principal = args
        .get("principal")
        .and_then(Value::as_str)
        .unwrap_or("conformance");
    match client.ensure_consumer(ks, group, principal).await {
        Ok(reg) => RunnerResponse::success(
            json!({
                "consumer_group": reg.consumer_group,
                "lease_keyspace": reg.lease_keyspace,
                "deadletter_keyspace": reg.deadletter_keyspace,
                "created": reg.created,
                "recreated": reg.recreated
            }),
            1,
        ),
        Err(e) => map_client_error(&e, 1),
    }
}

async fn handle_list_consumers(client: &StrataClient, ks: &KeyspaceRef) -> RunnerResponse {
    match client.list_consumers(ks).await {
        Ok(list) => {
            let items: Vec<Value> = list
                .iter()
                .map(|c| {
                    json!({
                        "consumer_group": c.consumer_group,
                        "created_by": c.created_by,
                        "lag": c.lag,
                        "dead_letter_count": c.dead_letter_count,
                    })
                })
                .collect();
            RunnerResponse::success(json!({ "consumers": items }), 1)
        }
        Err(e) => map_client_error(&e, 1),
    }
}

async fn handle_drop_consumer(
    client: &StrataClient,
    ks: &KeyspaceRef,
    args: &Value,
) -> RunnerResponse {
    let group = args
        .get("consumer_group")
        .and_then(Value::as_str)
        .unwrap_or("");
    let force = args.get("force").and_then(Value::as_bool).unwrap_or(false);
    match client.drop_consumer(ks, group, force).await {
        Ok(dropped) => RunnerResponse::success(json!({ "dropped": dropped }), 1),
        Err(e) => map_client_error(&e, 1),
    }
}

async fn handle_get_index_advice(client: &StrataClient, ks: &KeyspaceRef) -> RunnerResponse {
    match client.get_index_advice(ks).await {
        Ok(recs) => {
            let items: Vec<Value> = recs
                .iter()
                .map(|r| {
                    json!({
                        "suggested_name": r.suggested_name,
                        "rationale": r.rationale,
                        "observed_scans": r.observed_scans,
                    })
                })
                .collect();
            RunnerResponse::success(json!({ "recommendations": items }), 1)
        }
        Err(e) => map_client_error(&e, 1),
    }
}

const fn tier_profile_str(profile: ClientTierProfile) -> &'static str {
    match profile {
        ClientTierProfile::Object => "object",
        ClientTierProfile::MemoryObject => "memory-object",
        ClientTierProfile::Full => "full",
        _ => "unknown",
    }
}
