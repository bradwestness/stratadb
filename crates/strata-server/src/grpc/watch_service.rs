//! Live-query (`StrataFeed::Watch`) streaming handler emitting `ENTERED` / `UPDATED` / `LEFT`
//! transitions with optional gap-free initial snapshot sync.

mod initial;

use std::pin::Pin;
use std::sync::Arc;

use futures::StreamExt;
use strata_keys::decode_tuple;
use strata_node::catalog::FeedImagePolicy;
use strata_node::cel::CelProgram;
use strata_node::doc::ScanPattern;
use strata_node::feed::FeedStart;
use strata_node::query::watch::{WatchTransition, classify_watch_transition};
use strata_proto::v1;
use strata_proto::validate::{MAX_CEL_EXPR_BYTES, validate_keyspace_ref};
use tokio::sync::{mpsc, watch};
use tokio_stream::Stream;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Response, Status};

use super::convert::ensure_hosted_keyspace;
use super::data_service::routing_guard::ensure_active_keyspace_for;
use super::data_service::scan::proto_pattern_to_domain;
use super::data_service::snapshot::{PinnedSnapshotCut, capture_cut, try_catalog_moved_status};
use super::feed_proto::ensure_partition_belongs_to_keyspace;
use super::feed_service::request_namespace;
use super::feed_stream::{StreamConfig, run_subscribe_loop};
use super::partitions::MountedPartition;
use super::{TrackedRpcContext, map_proto_error, not_owner_status, wait_for_shutdown};

pub(crate) type WatchStream =
    Pin<Box<dyn Stream<Item = Result<v1::WatchItem, Status>> + Send + 'static>>;

const WATCH_CHANNEL_CAPACITY: usize = 64;

pub(super) struct WatchConfig {
    pub(super) namespace: String,
    pub(super) keyspace: String,
    pub(super) partition_id: String,
    pub(super) principal: String,
    pub(super) pattern: ScanPattern,
    pub(super) filter: Option<CelProgram>,
    pub(super) include_initial: bool,
    pub(super) max_batch_size: usize,
    pub(super) token_expires_at_s: Option<u64>,
    pub(super) emit_batch_boundary_heartbeat: bool,
}

pub(super) async fn start_watch_stream(
    tracked: TrackedRpcContext,
    req: v1::WatchRequest,
    principal: String,
    token_expires_at_s: Option<u64>,
    emit_batch_boundary_heartbeat: bool,
) -> Result<Response<WatchStream>, Status> {
    let _ = validate_keyspace_ref(req.keyspace.as_ref()).map_err(|e| map_proto_error(&e))?;
    let ns = request_namespace(req.keyspace.as_ref()).to_owned();
    let ks = req
        .keyspace
        .as_ref()
        .map(|k| k.keyspace.as_str())
        .filter(|s| !s.is_empty())
        .unwrap_or(tracked.ctx.keyspace.as_str())
        .to_owned();
    if req.partition_id.trim().is_empty() {
        return Err(Status::invalid_argument("watch requires partition_id"));
    }
    if let Some(ref cel) = req.filter_cel
        && cel.len() > MAX_CEL_EXPR_BYTES
    {
        return Err(Status::invalid_argument(format!(
            "filter_cel exceeds {MAX_CEL_EXPR_BYTES} bytes"
        )));
    }
    let pattern = proto_pattern_to_domain(req.pattern.as_ref())?;
    let filter = req
        .filter_cel
        .as_deref()
        .map(CelProgram::compile)
        .transpose()
        .map_err(|e| Status::invalid_argument(format!("invalid filter_cel: {e}")))?;

    let dynamic_part =
        ensure_local_watch_partition(&tracked, req.keyspace.as_ref(), &ns, &ks, &req.partition_id)
            .await?;
    ensure_partition_belongs_to_keyspace(&tracked.ctx, &ns, &ks, &req.partition_id).await?;
    ensure_active_keyspace_for(&tracked.ctx, &ns, &ks).await?;

    let is_stateless = match &dynamic_part {
        Some(part) => part.is_stateless(),
        None => tracked.ctx.stateless.read().await.is_some(),
    };
    let initial_cut = if req.include_initial && !is_stateless {
        let mut shutdown_rx = tracked.ctx.subscribe_shutdown();
        Some(capture_cut(&tracked, dynamic_part.as_ref(), &mut shutdown_rx).await?)
    } else {
        None
    };

    let cfg = WatchConfig {
        namespace: ns,
        keyspace: ks,
        partition_id: req.partition_id,
        principal,
        pattern,
        filter,
        include_initial: req.include_initial,
        max_batch_size: req.max_batch_size as usize,
        token_expires_at_s,
        emit_batch_boundary_heartbeat,
    };

    let Ok(stream_permit) = Arc::clone(&tracked.ctx.feed_streams).try_acquire_owned() else {
        return Err(Status::resource_exhausted(
            "maximum concurrent feed stream limit reached",
        ));
    };
    let (tx, rx) = mpsc::channel(WATCH_CHANNEL_CAPACITY);
    tokio::spawn(async move {
        let _permit = stream_permit;
        run_watch_loop(tracked, cfg, dynamic_part, initial_cut, tx).await;
    });
    Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
}

async fn ensure_local_watch_partition(
    tracked: &TrackedRpcContext,
    req_ks: Option<&v1::KeyspaceRef>,
    ns: &str,
    ks: &str,
    partition_id: &str,
) -> Result<Option<Arc<MountedPartition>>, Status> {
    if let Some(part) = tracked.ctx.partitions.find_by_id(partition_id).await {
        if part.namespace != ns || part.keyspace != ks {
            return Err(not_owner_status(
                String::new(),
                Vec::new(),
                format!("partition {partition_id:?} does not belong to {ns}/{ks}"),
            ));
        }
        return Ok(Some(part));
    }
    if ns == tracked.ctx.namespace
        && ks == tracked.ctx.keyspace
        && partition_id == tracked.ctx.partition_id
    {
        return Ok(None);
    }
    if let Some(moved) = try_catalog_moved_status(tracked, ns, ks, partition_id).await? {
        return Err(moved);
    }
    ensure_hosted_keyspace(req_ks, &tracked.ctx.namespace, &tracked.ctx.keyspace)?;
    Err(not_owner_status(
        String::new(),
        Vec::new(),
        format!("partition {partition_id:?} is not hosted on this node"),
    ))
}

async fn run_watch_loop(
    tracked: TrackedRpcContext,
    cfg: WatchConfig,
    dynamic_part: Option<Arc<MountedPartition>>,
    initial_cut: Option<PinnedSnapshotCut>,
    tx: mpsc::Sender<Result<v1::WatchItem, Status>>,
) {
    let mut shutdown_rx = tracked.ctx.subscribe_shutdown();
    let start = if cfg.include_initial {
        match initial::emit_initial_snapshot(
            &tracked,
            &cfg,
            dynamic_part.as_ref(),
            initial_cut,
            &mut shutdown_rx,
            &tx,
        )
        .await
        {
            Some(pos) => FeedStart::AfterPosition(pos),
            None => return,
        }
    } else {
        FeedStart::Latest
    };

    let (sub_tx, sub_rx) = mpsc::channel(WATCH_CHANNEL_CAPACITY);
    let sub_cfg = StreamConfig {
        namespace: cfg.namespace.clone(),
        keyspace: cfg.keyspace.clone(),
        partition_id: cfg.partition_id.clone(),
        consumer_group: None,
        principal: cfg.principal.clone(),
        start,
        max_batch_size: cfg.max_batch_size,
        feed_images: FeedImagePolicy::NewAndOld,
        token_expires_at_s: cfg.token_expires_at_s,
        emit_batch_boundary_heartbeat: cfg.emit_batch_boundary_heartbeat,
    };
    let sub_task = tokio::spawn(async move {
        run_subscribe_loop(tracked, sub_cfg, sub_tx).await;
    });

    let mut stream = ReceiverStream::new(sub_rx);
    while let Some(item_res) = tokio::select! {
        biased;
        () = wait_for_shutdown(&mut shutdown_rx) => None,
        () = tx.closed() => None,
        item = stream.next() => item,
    } {
        let out = match item_res {
            Ok(sub_item) => convert_subscribe_item(sub_item, &cfg.pattern, cfg.filter.as_ref()),
            Err(status) => Some(Err(status)),
        };
        let Some(watch_item) = out else {
            if tx.is_closed() {
                break;
            }
            continue;
        };
        let is_err = watch_item.is_err();
        if !send_watch_item(&tx, watch_item, &mut shutdown_rx).await || is_err {
            break;
        }
    }
    sub_task.abort();
}

pub(super) async fn send_watch_item(
    tx: &mpsc::Sender<Result<v1::WatchItem, Status>>,
    item: Result<v1::WatchItem, Status>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> bool {
    tokio::select! {
        biased;
        () = wait_for_shutdown(shutdown_rx) => false,
        res = tx.send(item) => res.is_ok(),
    }
}

pub(super) async fn send_watch_error(
    tx: &mpsc::Sender<Result<v1::WatchItem, Status>>,
    status: Status,
    shutdown_rx: &mut watch::Receiver<bool>,
) {
    let _ = send_watch_item(tx, Err(status), shutdown_rx).await;
}

fn convert_subscribe_item(
    item: v1::SubscribeItem,
    pattern: &ScanPattern,
    filter: Option<&CelProgram>,
) -> Option<Result<v1::WatchItem, Status>> {
    match item.item? {
        v1::subscribe_item::Item::Change(ch) => {
            let tuple = decode_tuple(&ch.encoded_key).ok()?;
            let (is_delete, old_json, new_json, version) = match ch.kind? {
                v1::change_event::Kind::Upsert(u) => {
                    (false, u.old_json, Some(u.new_json), u.version)
                }
                v1::change_event::Kind::Delete(d) => (true, Some(d.old_json), None, d.version),
            };
            let transition = classify_watch_transition(
                pattern,
                filter,
                &tuple,
                is_delete,
                old_json.as_deref(),
                new_json.as_deref(),
            )?;
            let proto_transition = match transition {
                WatchTransition::Entered => v1::WatchTransition::Entered,
                WatchTransition::Updated => v1::WatchTransition::Updated,
                WatchTransition::Left => v1::WatchTransition::Left,
            };
            Some(Ok(v1::WatchItem {
                item: Some(v1::watch_item::Item::Event(v1::WatchEvent {
                    transition: proto_transition as i32,
                    cursor: ch.cursor,
                    key: ch.key,
                    encoded_key: ch.encoded_key,
                    committed_at_micros: ch.committed_at_micros,
                    old_json,
                    new_json,
                    version,
                })),
            }))
        }
        v1::subscribe_item::Item::Sealed(s) => Some(Ok(v1::WatchItem {
            item: Some(v1::watch_item::Item::Sealed(s)),
        })),
        v1::subscribe_item::Item::Heartbeat(hb) => Some(Ok(v1::WatchItem {
            item: Some(v1::watch_item::Item::Heartbeat(hb)),
        })),
    }
}
