//! Background `PeerReplication::Follow` stream loop and SST base refresh for warm followers.

use std::num::NonZeroU64;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use strata_node::oblog::OblogFollower;
use strata_node::sst::manifest::{ManifestScope, ManifestStore};
use strata_proto::peer::v1::FollowRequest;
use strata_substrate::{Env, Epoch, LogPosition};
use tokio::sync::{Mutex, watch};
use tokio_stream::StreamExt;

use crate::grpc::{ServerContext, wait_for_shutdown};

const MIN_FOLLOW_BACKOFF: Duration = Duration::from_millis(100);
const MAX_FOLLOW_BACKOFF: Duration = Duration::from_secs(2);
const BASE_PRUNE_INTERVAL: Duration = Duration::from_secs(10);
const OVERLAY_PRUNE_THRESHOLD: usize = 512;

#[allow(clippy::too_many_arguments)]
pub(super) async fn follow_remote_partition_loop(
    ctx: Arc<ServerContext>,
    generation: NonZeroU64,
    partition_id: String,
    owner_node_id: String,
    min_epoch: u64,
    follower: Arc<Mutex<OblogFollower>>,
    ready: Arc<AtomicBool>,
    mut stop_rx: watch::Receiver<bool>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let mut backoff = MIN_FOLLOW_BACKOFF;
    loop {
        if *stop_rx.borrow() || *shutdown_rx.borrow() {
            ready.store(false, Ordering::Release);
            return;
        }
        let progressed = stream_follow_once(
            &ctx,
            generation,
            &partition_id,
            &owner_node_id,
            min_epoch,
            &follower,
            &ready,
            &mut stop_rx,
            &mut shutdown_rx,
        )
        .await;
        if progressed {
            backoff = MIN_FOLLOW_BACKOFF;
        } else if ready.swap(false, Ordering::AcqRel) {
            super::sync_warm_following_liveness_now(&ctx).await;
        }
        tokio::select! {
            biased;
            () = wait_for_shutdown(&mut stop_rx) => {
                if ready.swap(false, Ordering::AcqRel) {
                    super::sync_warm_following_liveness_now(&ctx).await;
                }
                return;
            }
            () = wait_for_shutdown(&mut shutdown_rx) => {
                if ready.swap(false, Ordering::AcqRel) {
                    super::sync_warm_following_liveness_now(&ctx).await;
                }
                return;
            }
            () = tokio::time::sleep(backoff) => {}
        }
        backoff = (backoff.saturating_mul(2)).min(MAX_FOLLOW_BACKOFF);
    }
}

#[allow(clippy::too_many_arguments)]
async fn stream_follow_once(
    ctx: &ServerContext,
    generation: NonZeroU64,
    partition_id: &str,
    owner_node_id: &str,
    min_epoch: u64,
    follower: &Arc<Mutex<OblogFollower>>,
    ready: &Arc<AtomicBool>,
    stop_rx: &mut watch::Receiver<bool>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> bool {
    if ctx.is_peer_cut(owner_node_id) {
        ready.store(false, Ordering::Release);
        return false;
    }
    let mut client = match ctx.env.transport().streaming_peer_client(owner_node_id) {
        Ok(c) => c,
        Err(err) => {
            tracing::debug!(partition_id, owner_node_id, error = %err, "warm follower peer client unavailable");
            return false;
        }
    };
    let from_position = follower.lock().await.next_follow_position().0;
    let req = FollowRequest {
        partition_id: partition_id.to_owned(),
        follower_node_id: ctx.node_id.clone(),
        from_position,
        min_epoch,
    };
    let mut stream = match tokio::select! {
        biased;
        () = wait_for_shutdown(stop_rx) => return false,
        () = wait_for_shutdown(shutdown_rx) => return false,
        res = client.follow(req) => res,
    } {
        Ok(resp) => resp.into_inner(),
        Err(status) => {
            tracing::debug!(partition_id, owner_node_id, code = ?status.code(), "warm follower Follow RPC failed");
            refresh_follower_base(&ctx.env, generation, partition_id, follower).await;
            return false;
        }
    };
    ready.store(true, Ordering::Release);
    super::sync_warm_following_liveness_now(ctx).await;
    drain_follow_stream(
        ctx,
        generation,
        partition_id,
        owner_node_id,
        follower,
        ready,
        &mut stream,
        stop_rx,
        shutdown_rx,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn drain_follow_stream(
    ctx: &ServerContext,
    generation: NonZeroU64,
    partition_id: &str,
    owner_node_id: &str,
    follower: &Arc<Mutex<OblogFollower>>,
    ready: &Arc<AtomicBool>,
    stream: &mut tonic::Streaming<strata_proto::peer::v1::FollowFrame>,
    stop_rx: &mut watch::Receiver<bool>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> bool {
    let mut progressed = false;
    let mut prune_tick = tokio::time::interval(BASE_PRUNE_INTERVAL);
    prune_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    prune_tick.tick().await;
    loop {
        if ctx.is_peer_cut(owner_node_id) {
            ready.store(false, Ordering::Release);
            return progressed;
        }
        let next = tokio::select! {
            biased;
            () = wait_for_shutdown(stop_rx) => return progressed,
            () = wait_for_shutdown(shutdown_rx) => return progressed,
            _ = prune_tick.tick() => {
                refresh_follower_base(&ctx.env, generation, partition_id, follower).await;
                continue;
            }
            item = stream.next() => item,
        };
        match next {
            Some(Ok(frame)) => {
                let (apply_res, should_prune) = {
                    let mut guard = follower.lock().await;
                    let res = guard
                        .apply_committed_stle(frame.stle_frame, LogPosition(frame.commit_index));
                    let prune = guard.overlay_len() >= OVERLAY_PRUNE_THRESHOLD;
                    (res, prune)
                };
                match apply_res {
                    Ok(_) => {
                        progressed = true;
                        if should_prune {
                            refresh_follower_base(&ctx.env, generation, partition_id, follower)
                                .await;
                        }
                    }
                    Err(err) => {
                        tracing::debug!(partition_id, error = %err, "warm follower frame apply failed; refreshing SST base");
                        ready.store(false, Ordering::Release);
                        refresh_follower_base(&ctx.env, generation, partition_id, follower).await;
                        return progressed;
                    }
                }
            }
            Some(Err(status)) => {
                tracing::debug!(partition_id, code = ?status.code(), "warm follower stream interrupted");
                ready.store(false, Ordering::Release);
                refresh_follower_base(&ctx.env, generation, partition_id, follower).await;
                return progressed;
            }
            None => {
                ready.store(false, Ordering::Release);
                return progressed;
            }
        }
    }
}

async fn refresh_follower_base(
    env: &Arc<crate::env::ServerEnv>,
    generation: NonZeroU64,
    partition_id: &str,
    follower: &Arc<Mutex<OblogFollower>>,
) {
    let (base_epoch, base_pos) =
        load_manifest_base_info_env(env.as_ref(), generation, partition_id).await;
    let mut guard = follower.lock().await;
    if base_pos > guard.applied_position() {
        if let Ok(rebased) = OblogFollower::new_at_base(partition_id, base_epoch, base_pos) {
            *guard = rebased;
        }
    } else {
        guard.advance_base(base_pos);
    }
}

pub(super) async fn load_manifest_base_info_env(
    env: &crate::env::ServerEnv,
    generation: NonZeroU64,
    partition_id: &str,
) -> (Epoch, LogPosition) {
    let Ok(scope) = ManifestScope::new(generation, partition_id) else {
        return (Epoch(0), LogPosition(0));
    };
    let Ok(store) = ManifestStore::new(env, scope) else {
        return (Epoch(0), LogPosition(0));
    };
    match store.load().await {
        Ok(Some(snap)) => {
            let pos = snap
                .manifest
                .as_ref()
                .map_or(LogPosition(0), |m| m.applied_position);
            (snap.current.writer_epoch, pos)
        }
        _ => (Epoch(0), LogPosition(0)),
    }
}
