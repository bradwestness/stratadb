//! Protobuf conversions for `StrataFeed` change events, cursors, and delete reasons.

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

pub(super) fn change_to_proto(change: FeedChange) -> v1::ChangeEvent {
    let tuple = encoded_bytes_to_tuple_key(&change.key).ok();
    let kind = match change.kind {
        FeedChangeKind::Upsert {
            old_json,
            new_json,
            version,
            ..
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

/// Resolves a locally hosted stateless runtime matching `(namespace, keyspace, partition_id)`.
pub(crate) async fn resolve_stateless_for_stream(
    ctx: &ServerContext,
    namespace: &str,
    keyspace: &str,
    partition_id: &str,
) -> Option<crate::grpc::StatelessRuntime> {
    if let Some(part) = ctx.partitions.find_by_id(partition_id).await {
        return (part.namespace == namespace && part.keyspace == keyspace)
            .then(|| part.as_stateless().cloned())
            .flatten();
    }
    if partition_id == ctx.partition_id && namespace == ctx.namespace && keyspace == ctx.keyspace {
        return ctx.stateless.read().await.clone();
    }
    None
}

pub(crate) async fn ensure_partition_belongs_to_keyspace(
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
    if let Ok((table, _)) = load_latest_routing(store, ctx.generation(), namespace, keyspace).await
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

pub(super) async fn send_subscribe_or_shutdown(
    tx: &tokio::sync::mpsc::Sender<Result<v1::SubscribeItem, Status>>,
    item: Result<v1::SubscribeItem, Status>,
    shutdown_rx: &mut tokio::sync::watch::Receiver<bool>,
) -> bool {
    tokio::select! {
        biased;
        () = super::wait_for_shutdown(shutdown_rx) => false,
        res = tx.send(item) => res.is_ok(),
    }
}

pub(super) async fn send_subscribe_error(
    tx: &tokio::sync::mpsc::Sender<Result<v1::SubscribeItem, Status>>,
    status: Status,
    shutdown_rx: &mut tokio::sync::watch::Receiver<bool>,
) {
    let _ = send_subscribe_or_shutdown(tx, Err(status), shutdown_rx).await;
}

pub(super) async fn emit_boundary_heartbeat(
    tx: &tokio::sync::mpsc::Sender<Result<v1::SubscribeItem, Status>>,
    partition_id: &str,
    last_epoch: strata_substrate::Epoch,
    last_pos: strata_substrate::LogPosition,
    shutdown_rx: &mut tokio::sync::watch::Receiver<bool>,
) -> bool {
    let hb = v1::SubscribeItem {
        item: Some(v1::subscribe_item::Item::Heartbeat(v1::FeedCursor {
            partition_id: partition_id.to_owned(),
            epoch: last_epoch.0,
            position: last_pos.0,
        })),
    };
    send_subscribe_or_shutdown(tx, Ok(hb), shutdown_rx).await
}

pub(super) async fn send_not_owner_hint(
    tx: &mpsc::Sender<Result<v1::SubscribeItem, Status>>,
    head: Option<&PartitionHead>,
    shutdown_rx: &mut tokio::sync::watch::Receiver<bool>,
) {
    let (owner, replicas) = match head {
        Some(h) => (h.owner.clone(), h.replicas.iter().cloned().collect()),
        None => (String::new(), Vec::new()),
    };
    let _ = send_subscribe_or_shutdown(
        tx,
        Err(not_owner_status(
            owner,
            replicas,
            "archived history exhausted; reconnect to partition owner/replica for live tailing",
        )),
        shutdown_rx,
    )
    .await;
}

pub(super) fn apply_expire_before_hook(
    ctx: &ServerContext,
    partition_id: &str,
    start: strata_node::feed::FeedStart,
    pos: strata_substrate::LogPosition,
) -> Result<strata_substrate::LogPosition, Status> {
    if !matches!(start, strata_node::feed::FeedStart::Latest)
        && let Some(hooks) = ctx.test_hooks()
        && let Some(&min_pos) = hooks.snapshot().expire_before.get(partition_id)
        && pos.0.saturating_add(1) < min_pos
    {
        return Err(super::position_expired_status(
            min_pos,
            format!("position {} expired before watermark {min_pos}", pos.0),
        ));
    }
    Ok(pos)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn send_subscribe_error_delivers_terminal_status_when_channel_is_full() {
        let (tx, mut rx) = mpsc::channel(1);
        let (_shutdown_tx, mut shutdown_rx) = tokio::sync::watch::channel(false);

        // Fill the bounded channel to full capacity before sending a terminal error.
        let hb = v1::SubscribeItem {
            item: Some(v1::subscribe_item::Item::Heartbeat(v1::FeedCursor {
                partition_id: "p0".to_owned(),
                epoch: 1,
                position: 1,
            })),
        };
        tx.try_send(Ok(hb)).expect("fill channel");

        let sender_task = tokio::spawn(async move {
            send_subscribe_error(
                &tx,
                Status::out_of_range("position expired under backpressure"),
                &mut shutdown_rx,
            )
            .await;
        });

        let first = rx.recv().await.expect("buffered item");
        assert!(first.is_ok());

        let second = rx
            .recv()
            .await
            .expect("terminal error must not be dropped when channel was full");
        assert_eq!(
            second.expect_err("expected status").code(),
            tonic::Code::OutOfRange
        );
        sender_task.await.expect("sender finished");
    }
}
