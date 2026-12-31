//! Zone-aware `PartitionRoute` builders resolving peer addresses, availability zones, and
//! live `memory-object` warm followers for `GetRouting` and `Moved` redirect hints.

use std::collections::BTreeSet;

use bytes::Bytes;
use strata_node::catalog::{PartitionRoutingEntry, RoutingTable, decode_hex};
use strata_node::coord::{PartitionHead, PartitionState};
use strata_proto::v1;
use strata_substrate::Env;
use tonic::Status;

use crate::grpc::{ServerContext, map_catalog_error};

fn normalize_peer_endpoint(ctx: &ServerContext, raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.starts_with("http://")
        || trimmed.starts_with("https://")
        || !trimmed.contains(':')
    {
        return trimmed.to_owned();
    }
    let scheme = if ctx.advertise_addr.starts_with("https://") {
        "https://"
    } else {
        "http://"
    };
    format!("{scheme}{trimmed}")
}

pub(crate) fn resolve_node_addr(ctx: &ServerContext, node_id: &str) -> String {
    if node_id == ctx.node_id {
        return ctx.advertise_addr.clone();
    }
    ctx.env
        .transport()
        .peer_addr(node_id)
        .map_or_else(|| node_id.to_owned(), |a| normalize_peer_endpoint(ctx, &a))
}

pub(crate) fn resolve_node_zone(ctx: &ServerContext, node_id: &str) -> String {
    if node_id == ctx.node_id {
        return ctx.zone.clone();
    }
    ctx.peer_discovery.node_zone(node_id).unwrap_or_default()
}

fn collect_replica_endpoints_and_zones(
    ctx: &ServerContext,
    partition_id: &str,
    replica_ids: impl IntoIterator<Item = String>,
) -> (Vec<String>, Vec<String>) {
    let mut seen = BTreeSet::new();
    let mut addrs = Vec::new();
    let mut zones = Vec::new();
    for id in replica_ids {
        if seen.insert(id.clone()) {
            addrs.push(resolve_node_addr(ctx, &id));
            zones.push(resolve_node_zone(ctx, &id));
        }
    }
    for (wf_id, wf_addr, wf_zone) in ctx.peer_discovery.warm_followers_for(partition_id) {
        if !ctx.is_peer_cut(&wf_id) && seen.insert(wf_id) {
            addrs.push(normalize_peer_endpoint(ctx, &wf_addr));
            zones.push(wf_zone);
        }
    }
    (addrs, zones)
}

pub(crate) fn routing_entry_to_proto(
    ctx: &ServerContext,
    entry: &PartitionRoutingEntry,
) -> Result<v1::PartitionRoute, Status> {
    let start_key = decode_hex(&entry.min_key_hex).map_err(|e| map_catalog_error(&e))?;
    let end_key = decode_hex(&entry.max_key_hex).map_err(|e| map_catalog_error(&e))?;
    let owner_addr = resolve_node_addr(ctx, &entry.owner);
    let owner_zone = resolve_node_zone(ctx, &entry.owner);
    let (replica_addrs, replica_zones) = collect_replica_endpoints_and_zones(
        ctx,
        &entry.partition_id,
        entry.replicas.iter().cloned(),
    );
    Ok(v1::PartitionRoute {
        partition_id: entry.partition_id.clone(),
        start_key,
        end_key,
        epoch: entry.epoch.0,
        owner_node_id: entry.owner.clone(),
        owner_addr,
        owner_zone,
        replica_addrs,
        replica_zones,
        sealed: entry.sealed,
        child_partition_ids: entry.child_partition_ids.clone(),
    })
}

pub(crate) fn routing_table_to_proto_partitions(
    ctx: &ServerContext,
    table: &RoutingTable,
) -> Result<Vec<v1::PartitionRoute>, Status> {
    table
        .partitions
        .iter()
        .map(|entry| routing_entry_to_proto(ctx, entry))
        .collect()
}

pub(in crate::grpc::admin_service) fn single_head_route(
    ctx: &ServerContext,
    head: &PartitionHead,
) -> v1::PartitionRoute {
    let (start_key, end_key) = head.range.as_ref().map_or_else(
        || (Bytes::new(), Bytes::new()),
        |r| {
            (
                decode_hex(&r.min_key_hex).unwrap_or_default(),
                decode_hex(&r.max_key_hex).unwrap_or_default(),
            )
        },
    );
    let owner_addr = resolve_node_addr(ctx, &head.owner);
    let owner_zone = resolve_node_zone(ctx, &head.owner);
    let (replica_addrs, replica_zones) =
        collect_replica_endpoints_and_zones(ctx, &head.partition_id, head.replicas.iter().cloned());
    v1::PartitionRoute {
        partition_id: head.partition_id.clone(),
        start_key,
        end_key,
        epoch: head.epoch.0,
        owner_node_id: head.owner.clone(),
        owner_addr,
        owner_zone,
        replica_addrs,
        replica_zones,
        sealed: head.state == PartitionState::Split,
        child_partition_ids: Vec::new(),
    }
}
