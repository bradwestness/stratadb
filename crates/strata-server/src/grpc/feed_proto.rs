//! Protobuf conversions for `StrataFeed` change events, cursors, and delete reasons.

use std::num::NonZeroU64;

use strata_node::catalog::load_latest_routing;
use strata_node::coord::PartitionHead;
use strata_node::doc::DeleteReason;
use strata_node::feed::{FeedChange, FeedChangeKind, FeedCursor, FeedItem};
use strata_proto::v1;
use strata_substrate::Env;
use tokio::sync::mpsc;
use tonic::Status;

use super::ServerContext;
use super::convert::{encoded_bytes_to_tuple_key, version_to_proto};
use super::status::not_owner_status;

const DEFAULT_GENERATION: NonZeroU64 = NonZeroU64::MIN;

pub(super) fn feed_item_to_proto(item: FeedItem) -> v1::SubscribeItem {
    let inner = match item {
        FeedItem::Change(change) => v1::subscribe_item::Item::Change(change_to_proto(change)),
        FeedItem::Lineage(ev) => v1::subscribe_item::Item::Sealed(v1::PartitionSealed {
            partition_id: ev.partition_id,
            split_at_position: ev.seal_position.0,
            child_partition_ids: ev.child_partition_ids,
        }),
        FeedItem::Heartbeat(cur) => v1::subscribe_item::Item::Heartbeat(cursor_to_proto(cur)),
    };
    v1::SubscribeItem { item: Some(inner) }
}

pub(super) fn cursor_to_proto(cur: FeedCursor) -> v1::FeedCursor {
    v1::FeedCursor {
        partition_id: cur.partition_id,
        epoch: cur.epoch.0,
        position: cur.position.0,
    }
}

fn change_to_proto(change: FeedChange) -> v1::ChangeEvent {
    let tuple = encoded_bytes_to_tuple_key(&change.key).ok();
    let kind = match change.kind {
        FeedChangeKind::Upsert {
            old_json,
            new_json,
            version,
        } => v1::change_event::Kind::Upsert(v1::UpsertEvent {
            old_json,
            new_json,
            version: Some(version_to_proto(version)),
        }),
        FeedChangeKind::Delete {
            old_json,
            version,
            reason,
        } => v1::change_event::Kind::Delete(v1::DeleteEvent {
            old_json,
            version: Some(version_to_proto(version)),
            reason: delete_reason_to_proto(reason) as i32,
        }),
    };
    v1::ChangeEvent {
        cursor: Some(cursor_to_proto(change.cursor)),
        key: tuple,
        encoded_key: change.key,
        committed_at_micros: change.committed_at_micros,
        kind: Some(kind),
    }
}

/// Maps internal [`DeleteReason`] to a non-zero wire [`v1::DeleteReason`] (`specs/proto.md` §1.2).
pub(super) const fn delete_reason_to_proto(reason: DeleteReason) -> v1::DeleteReason {
    match reason {
        DeleteReason::Write => v1::DeleteReason::Explicit,
        DeleteReason::Expired => v1::DeleteReason::Expired,
        DeleteReason::Evicted => v1::DeleteReason::Evicted,
    }
}

pub(super) async fn ensure_partition_belongs_to_keyspace(
    ctx: &ServerContext,
    namespace: &str,
    keyspace: &str,
    partition_id: &str,
) -> Result<(), Status> {
    if partition_id == ctx.partition_id && namespace == ctx.namespace && keyspace == ctx.keyspace {
        return Ok(());
    }
    if let Some(part) = ctx.partitions.find_by_id(partition_id).await
        && part.namespace == namespace
        && part.keyspace == keyspace
    {
        return Ok(());
    }
    let store = ctx.env.primary_store();
    if let Ok((table, _)) =
        load_latest_routing(store, DEFAULT_GENERATION, namespace, keyspace).await
        && table
            .partitions
            .iter()
            .any(|p| p.partition_id == partition_id)
    {
        return Ok(());
    }
    Err(not_owner_status(
        String::new(),
        Vec::new(),
        format!("partition {partition_id:?} not in {namespace}/{keyspace}"),
    ))
}

pub(super) fn send_not_owner_hint(
    tx: &mpsc::Sender<Result<v1::SubscribeItem, Status>>,
    head: Option<&PartitionHead>,
) {
    let (owner, replicas) = match head {
        Some(h) => (h.owner.clone(), h.replicas.iter().cloned().collect()),
        None => (String::new(), Vec::new()),
    };
    let _ = tx.try_send(Err(not_owner_status(
        owner,
        replicas,
        "archived history exhausted; reconnect to partition owner/replica for live tailing",
    )));
}
