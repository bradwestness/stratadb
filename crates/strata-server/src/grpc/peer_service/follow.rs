//! Server-side `PeerReplication::Follow` streaming for `memory-object` warm followers (`O2`).

use std::pin::Pin;

use futures::Stream;
use strata_node::oblog::CommittedOblogFrame;
use strata_proto::peer::v1;
use strata_proto::peer_codec::{validate_follow_frame, validate_follow_request};
use strata_substrate::LogPosition;
use tokio::sync::{broadcast, mpsc, watch};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Response, Status};

use super::{TrackedRpcContext, map_proto_error, send_or_shutdown};

const FOLLOW_STREAM_CHANNEL_CAPACITY: usize = 64;

pub(super) type FollowStream =
    Pin<Box<dyn Stream<Item = Result<v1::FollowFrame, Status>> + Send + 'static>>;

pub(super) async fn handle_follow(
    tracked: TrackedRpcContext,
    req: v1::FollowRequest,
) -> Result<Response<FollowStream>, Status> {
    validate_follow_request(&req).map_err(|e| map_proto_error(&e))?;
    let mut shutdown_rx = tracked.ctx.subscribe_shutdown();
    if *shutdown_rx.borrow() {
        return Err(Status::unavailable("server shutting down"));
    }
    let owner_lock = if let Some(part) = tracked.ctx.partitions.find_by_id(&req.partition_id).await
    {
        part.as_stateless()
            .map(|s| std::sync::Arc::clone(&s.owner))
            .ok_or_else(|| {
                Status::failed_precondition(format!(
                    "partition {:?} is not an active stateless oblog owner",
                    req.partition_id
                ))
            })?
    } else if req.partition_id == tracked.ctx.partition_id {
        tracked
            .ctx
            .stateless
            .read()
            .await
            .as_ref()
            .map(|s| std::sync::Arc::clone(&s.owner))
            .ok_or_else(|| Status::failed_precondition("node is not an active oblog owner"))?
    } else {
        return Err(Status::not_found(format!(
            "partition {:?} is not hosted on this node (hosted: {:?})",
            req.partition_id, tracked.ctx.partition_id
        )));
    };

    let (catchup, commit_index, live_rx) = {
        let owner = owner_lock.lock().await;
        if owner.is_stepped_down() {
            return Err(Status::unavailable("oblog owner stepped down"));
        }
        if owner.head().epoch.0 < req.min_epoch {
            return Err(Status::failed_precondition(format!(
                "owner epoch {} is below follower min_epoch {}",
                owner.head().epoch.0,
                req.min_epoch
            )));
        }
        let live_rx = owner.subscribe_committed();
        let catchup = owner.committed_frames_from(LogPosition(req.from_position));
        let base_pos = owner.base_applied_position().0;
        if req.from_position > 0
            && req.from_position <= base_pos
            && catchup
                .first()
                .is_none_or(|f| f.position.0 > req.from_position)
        {
            return Err(Status::out_of_range(format!(
                "requested from_position {} is already folded into SST base {base_pos}; rebase from manifest",
                req.from_position
            )));
        }
        (catchup, owner.commit_index(), live_rx)
    };

    let (tx, rx) = mpsc::channel(FOLLOW_STREAM_CHANNEL_CAPACITY);
    tokio::spawn(async move {
        stream_committed_frames(
            tracked,
            catchup,
            commit_index,
            live_rx,
            tx,
            &mut shutdown_rx,
        )
        .await;
    });
    Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
}

async fn stream_committed_frames(
    _tracked: TrackedRpcContext,
    catchup: Vec<CommittedOblogFrame>,
    mut commit_index: LogPosition,
    mut live_rx: broadcast::Receiver<CommittedOblogFrame>,
    tx: mpsc::Sender<Result<v1::FollowFrame, Status>>,
    shutdown_rx: &mut watch::Receiver<bool>,
) {
    let mut last_sent = LogPosition(0);
    for frame in catchup {
        let proto = match to_proto_frame(&frame, commit_index.max(frame.position)) {
            Ok(p) => p,
            Err(status) => {
                let _ = send_or_shutdown(&tx, shutdown_rx, Err(status)).await;
                return;
            }
        };
        last_sent = frame.position;
        if !send_or_shutdown(&tx, shutdown_rx, Ok(proto)).await {
            return;
        }
    }

    loop {
        if tx.is_closed() {
            return;
        }
        let next = tokio::select! {
            biased;
            changed = shutdown_rx.changed() => {
                if changed.is_err() || *shutdown_rx.borrow() {
                    let _ = tx.try_send(Err(Status::unavailable("server shutting down")));
                    return;
                }
                continue;
            }
            () = tx.closed() => return,
            received = live_rx.recv() => received,
        };
        match next {
            Ok(frame) => {
                if frame.position <= last_sent {
                    continue;
                }
                commit_index = commit_index.max(frame.position);
                let proto = match to_proto_frame(&frame, commit_index) {
                    Ok(p) => p,
                    Err(status) => {
                        let _ = send_or_shutdown(&tx, shutdown_rx, Err(status)).await;
                        return;
                    }
                };
                last_sent = frame.position;
                if !send_or_shutdown(&tx, shutdown_rx, Ok(proto)).await {
                    return;
                }
            }
            Err(broadcast::error::RecvError::Lagged(_)) => {
                let _ = send_or_shutdown(
                    &tx,
                    shutdown_rx,
                    Err(Status::resource_exhausted(
                        "warm follower lagged behind live Follow buffer; reconnect from applied_position + 1",
                    )),
                )
                .await;
                return;
            }
            Err(broadcast::error::RecvError::Closed) => return,
        }
    }
}

fn to_proto_frame(
    frame: &CommittedOblogFrame,
    commit_index: LogPosition,
) -> Result<v1::FollowFrame, Status> {
    let proto = v1::FollowFrame {
        epoch: frame.epoch.0,
        position: frame.position.0,
        commit_index: commit_index.0,
        stle_frame: frame.raw_stle.clone(),
    };
    validate_follow_frame(&proto)
        .map_err(|e| Status::internal(format!("encode follow frame: {e}")))?;
    Ok(proto)
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;
    use std::sync::Arc;
    use std::time::Duration;

    use bytes::Bytes;
    use strata_host::{TonicPeerTransport, TonicTransportConfig};
    use strata_node::TierProfile;
    use strata_node::coord::{PartitionHead, RetentionClass, create_head};
    use strata_node::oblog::{CoalescedNodeEpochChecker, OblogConfig, OblogFollower, OblogOwner};
    use strata_proto::peer::v1::peer_replication_server::PeerReplication;
    use strata_substrate::{Env, Redundancy, memory::MemoryObjectStore};
    use tokio::sync::Mutex;
    use tokio_stream::StreamExt;
    use tonic::Request;

    use crate::env::{ConfiguredObjectStore, ServerEnv};
    use crate::grpc::peer_service::PeerReplicationService;
    use crate::grpc::{ServerContext, StatelessRuntime};

    use super::*;

    #[tokio::test]
    async fn follow_streams_catchup_and_live_committed_stle_frames_to_warm_follower() {
        let env = Arc::new(ServerEnv::new(
            ConfiguredObjectStore::Memory(MemoryObjectStore::new(Redundancy::MultiZone)),
            None,
            TonicPeerTransport::new(TonicTransportConfig::default()),
        ));
        let pid = "0000000000000001";
        let ctx = Arc::new(ServerContext::new(
            "n1".into(),
            "az-a".into(),
            "127.0.0.1:0".into(),
            pid.into(),
            "default".into(),
            "default".into(),
            Arc::clone(&env),
            None,
        ));

        let cfg = OblogConfig {
            flush_tick: Duration::from_millis(25),
            max_in_flight: 4,
            retention_class: RetentionClass::Standard,
        };
        let (handle, uploader) = cfg
            .spawn_uploader(
                Arc::clone(&env),
                NonZeroU64::MIN,
                "n1",
                NonZeroU64::MIN,
                Some(pid),
            )
            .unwrap();
        let uploader_task = tokio::spawn(uploader.run());

        let head = PartitionHead::initial_stateless(
            pid,
            "n1",
            NonZeroU64::MIN,
            TierProfile::MemoryObject,
            RetentionClass::Standard,
            vec!["n2".into()],
            1,
        )
        .unwrap();
        let token = create_head(env.primary_store(), &head).await.unwrap();
        let mut owner =
            OblogOwner::new("n1", NonZeroU64::MIN, head, token, handle, Vec::new()).unwrap();
        owner.activate(env.as_ref()).await.unwrap();
        owner
            .commit_batch(env.as_ref(), vec![Bytes::from_static(b"catchup-1")])
            .await
            .unwrap();

        let owner_arc = Arc::new(Mutex::new(owner));
        *ctx.stateless.write().await = Some(StatelessRuntime {
            owner: Arc::clone(&owner_arc),
            follower: None,
            epoch_checker: Arc::new(CoalescedNodeEpochChecker::new("n1", NonZeroU64::MIN)),
            idempotency: Arc::new(Mutex::new(crate::grpc::OblogIdempotencyCache::new())),
        });

        let svc = PeerReplicationService::new(Arc::downgrade(&ctx));
        let mut stream = svc
            .follow(Request::new(v1::FollowRequest {
                partition_id: pid.into(),
                min_epoch: 1,
                from_position: 1,
                follower_node_id: "n2".into(),
            }))
            .await
            .unwrap()
            .into_inner();

        let mut follower = OblogFollower::new(pid).unwrap();
        // Receive catch-up barrier (pos 1) and data (pos 2).
        for _ in 0..2 {
            let msg = stream.next().await.unwrap().unwrap();
            assert!(
                follower
                    .apply_committed_stle(msg.stle_frame, LogPosition(msg.commit_index))
                    .unwrap()
            );
        }
        assert_eq!(follower.applied_position(), LogPosition(2));

        // Commit a live frame while the Follow stream is open; follower receives pos 3 live!
        owner_arc
            .lock()
            .await
            .commit_batch(env.as_ref(), vec![Bytes::from_static(b"live-2")])
            .await
            .unwrap();
        let live_msg = tokio::time::timeout(Duration::from_secs(2), stream.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(live_msg.position, 3);
        assert!(
            follower
                .apply_committed_stle(live_msg.stle_frame, LogPosition(live_msg.commit_index))
                .unwrap()
        );
        assert_eq!(follower.applied_position(), LogPosition(3));

        ctx.trigger_shutdown();
        drop(stream);
        *ctx.stateless.write().await = None;
        drop(owner_arc);
        uploader_task.await.unwrap().unwrap();
    }
}
