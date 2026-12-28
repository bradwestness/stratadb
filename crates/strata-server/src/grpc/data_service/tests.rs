use std::sync::Arc;
use std::time::Duration;

use strata_host::{TonicPeerTransport, TonicTransportConfig};
use strata_node::doc::DocError;
use strata_substrate::memory::MemoryObjectStore;
use tokio::sync::Notify;
use tonic::Code;

use crate::env::{ConfiguredObjectStore, ServerEnv};

use super::*;

fn make_test_ctx() -> Arc<ServerContext> {
    let env = Arc::new(ServerEnv::new(
        ConfiguredObjectStore::Memory(MemoryObjectStore::default()),
        None,
        TonicPeerTransport::new(TonicTransportConfig::default()),
    ));
    Arc::new(ServerContext::new(
        "node-1".to_owned(),
        "zone-a".to_owned(),
        "http://127.0.0.1:9000".to_owned(),
        "p0".to_owned(),
        "default".to_owned(),
        "default".to_owned(),
        env,
        None,
    ))
}

#[tokio::test]
async fn fresh_archived_write_admission_observes_graceful_shutdown() {
    let ctx = make_test_ctx();
    let pending_admission = MutationArchive::new(&ctx, v1::Durability::Archived)
        .await
        .unwrap();
    assert!(pending_admission.allows_write());
    ctx.trigger_shutdown();
    assert!(ctx.archive_durability.accepts_new_writes());
    assert!(!pending_admission.allows_write());
    assert!(
        MutationArchive::new(&ctx, v1::Durability::Replicated)
            .await
            .unwrap()
            .allows_write()
    );
}

#[tokio::test]
async fn implicit_archive_admission_bounds_the_owner_lock_queue() {
    use futures::poll;

    let dir = tempfile::tempdir().unwrap();
    let mut config = crate::dev_config("node-a".into(), "zone-a".into(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut config.network.listen_addr);
    config.network.require_degraded_archive = true;
    let node = crate::RunningNode::start(config).await.unwrap();
    let ctx = node.context();
    let handle = ctx.owner_store().await.unwrap();
    let owner = handle.lock().await;
    assert!(owner.owner().head().degraded);

    let mut queued = Vec::new();
    for _ in 0..8 {
        let mut request = Box::pin(lock_mutation_store(ctx, v1::Durability::Replicated, false));
        assert!(poll!(&mut request).is_pending());
        queued.push(request);
    }
    let mut excess = Box::pin(lock_mutation_store(ctx, v1::Durability::Replicated, false));
    let std::task::Poll::Ready(Err(status)) = poll!(&mut excess) else {
        panic!("excess requests must receive backpressure before the owner lock");
    };
    assert_eq!(status.code(), Code::ResourceExhausted);
    queued.pop();
    let mut replacement = Box::pin(lock_mutation_store(ctx, v1::Durability::Replicated, false));
    assert!(poll!(&mut replacement).is_pending());
    drop((excess, replacement, queued, owner));
    drop(handle);
    node.shutdown().await.unwrap();
}

#[tokio::test]
async fn run_store_op_cancels_stalled_read_on_shutdown_and_unblocks_drain() {
    let ctx = make_test_ctx();
    let tracked = upgrade_active_ctx(&Arc::downgrade(&ctx)).expect("track rpc");
    let op_entered = Arc::new(Notify::new());
    let release_op = Arc::new(Notify::new());

    let entered = op_entered.notified();
    tokio::pin!(entered);
    entered.as_mut().enable();

    let entered_flag = Arc::clone(&op_entered);
    let release_flag = Arc::clone(&release_op);
    let rpc_task = tokio::spawn(async move {
        let tracked = tracked;
        let mut shutdown_rx = tracked.ctx.subscribe_shutdown();
        run_store_op_or_cancel(&mut shutdown_rx, async move {
            entered_flag.notify_waiters();
            release_flag.notified().await;
            Ok::<(), DocError>(())
        })
        .await
    });

    tokio::time::timeout(Duration::from_secs(2), entered)
        .await
        .expect("read op must start");
    assert_eq!(ctx.in_flight_rpcs(), 1);

    ctx.trigger_shutdown();
    tokio::time::timeout(Duration::from_secs(2), ctx.drain_rpcs())
        .await
        .expect("drain_rpcs must not hang on stalled read");

    let status = tokio::time::timeout(Duration::from_secs(2), rpc_task)
        .await
        .expect("rpc task completes")
        .expect("rpc task joined")
        .expect_err("stalled read must fail closed on shutdown");
    assert_eq!(status.code(), Code::Unavailable);
    assert_eq!(ctx.in_flight_rpcs(), 0);
}

#[tokio::test]
async fn run_store_op_mutation_completes_during_graceful_shutdown_window() {
    let ctx = make_test_ctx();
    let tracked = upgrade_active_ctx(&Arc::downgrade(&ctx)).expect("track rpc");
    let op_entered = Arc::new(Notify::new());
    let release_op = Arc::new(Notify::new());

    let entered = op_entered.notified();
    tokio::pin!(entered);
    entered.as_mut().enable();

    let entered_flag = Arc::clone(&op_entered);
    let release_flag = Arc::clone(&release_op);
    let healthy_task = tokio::spawn(async move {
        let tracked = tracked;
        let mut force_cancel_rx = tracked.ctx.subscribe_force_cancel();
        run_store_op_or_cancel(&mut force_cancel_rx, async move {
            entered_flag.notify_waiters();
            release_flag.notified().await;
            Ok::<u64, DocError>(42)
        })
        .await
    });

    tokio::time::timeout(Duration::from_secs(2), entered)
        .await
        .expect("healthy mutation must start");
    ctx.trigger_shutdown();
    tokio::task::yield_now().await;
    assert_eq!(
        ctx.in_flight_rpcs(),
        1,
        "graceful shutdown must allow in-flight mutation to finish during drain window"
    );

    release_op.notify_waiters();
    let res = tokio::time::timeout(Duration::from_secs(2), healthy_task)
        .await
        .expect("healthy mutation completes")
        .expect("healthy task joined")
        .expect("healthy mutation is allowed during grace period")
        .expect("healthy mutation succeeds during grace period");
    assert_eq!(res, 42);
    tokio::time::timeout(Duration::from_secs(2), ctx.drain_rpcs())
        .await
        .expect("drain completes");
}

#[tokio::test]
async fn run_store_op_cancels_stalled_mutation_on_force_cancel_and_unblocks_drain() {
    let ctx = make_test_ctx();
    let tracked = upgrade_active_ctx(&Arc::downgrade(&ctx)).expect("track rpc");
    let op_entered = Arc::new(Notify::new());
    let release_op = Arc::new(Notify::new());

    let entered = op_entered.notified();
    tokio::pin!(entered);
    entered.as_mut().enable();

    let entered_flag = Arc::clone(&op_entered);
    let release_flag = Arc::clone(&release_op);
    let stalled_task = tokio::spawn(async move {
        let tracked = tracked;
        let mut force_cancel_rx = tracked.ctx.subscribe_force_cancel();
        run_store_op_or_cancel(&mut force_cancel_rx, async move {
            entered_flag.notify_waiters();
            release_flag.notified().await;
            Ok::<(), DocError>(())
        })
        .await
    });

    tokio::time::timeout(Duration::from_secs(2), entered)
        .await
        .expect("stalled mutation must start");
    ctx.trigger_force_cancel();
    assert!(ctx.is_shutting_down());
    tokio::time::timeout(Duration::from_secs(2), ctx.drain_rpcs())
        .await
        .expect("drain_rpcs must not hang after force_cancel");

    let status = tokio::time::timeout(Duration::from_secs(2), stalled_task)
        .await
        .expect("stalled mutation task completes")
        .expect("stalled task joined")
        .expect_err("stalled mutation must fail closed on force_cancel");
    assert_eq!(status.code(), Code::Unavailable);
    assert_eq!(ctx.in_flight_rpcs(), 0);
}

#[tokio::test]
async fn put_returns_resource_exhausted_with_graduated_retry_after_under_backpressure() {
    use strata_node::backpressure::BackpressureConfig;
    use strata_proto::decode_error_detail;
    use strata_proto::v1::strata_data_server::StrataData;
    use tonic::Request;

    let dir = tempfile::tempdir().unwrap();
    let mut config = crate::config::dev_config("node-a".into(), "zone-a".into(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut config.network.listen_addr);
    let node = crate::runtime::RunningNode::start(config).await.unwrap();
    let ctx = node.context();
    ctx.set_backpressure_config(BackpressureConfig {
        local_disk_budget_bytes: 1000,
        ..BackpressureConfig::default()
    })
    .unwrap();

    let svc = StrataDataService::new(Arc::downgrade(ctx));
    let make_req = |key_name: &str| {
        Request::new(v1::PutRequest {
            keyspace: Some(v1::KeyspaceRef {
                namespace: ctx.namespace.clone(),
                keyspace: ctx.keyspace.clone(),
            }),
            key: Some(v1::TupleKey {
                components: vec![v1::KeyValue {
                    value: Some(v1::key_value::Value::StringValue(key_name.to_owned())),
                }],
            }),
            json: bytes::Bytes::from_static(br#"{"ok":true}"#),
            ..Default::default()
        })
    };

    // Below soft threshold: write succeeds.
    svc.put(make_req("k0")).await.unwrap();

    // Soft local disk pressure (65% of 1000 bytes): returns RESOURCE_EXHAUSTED + RetryAfter.
    ctx.record_retained_journal_bytes(650);
    let soft_err = svc.put(make_req("k1")).await.unwrap_err();
    assert_eq!(soft_err.code(), Code::ResourceExhausted);
    let soft_detail = decode_error_detail(soft_err.details()).unwrap();
    assert_eq!(soft_detail.info.unwrap().reason, "BACKPRESSURE");
    assert!(matches!(
        soft_detail.detail,
        Some(v1::error_detail::Detail::RetryAfter(hint))
            if hint.signal == v1::BackpressureSignal::LocalDisk as i32
                && hint.delay_ms > 10
                && hint.delay_ms < 1000
    ));

    // Hard upload lag (>= 10 s): preempts soft local disk with hard 1000 ms RetryAfter.
    ctx.record_upload_lag(Duration::from_secs(12));
    let hard_err = svc.put(make_req("k2")).await.unwrap_err();
    assert_eq!(hard_err.code(), Code::ResourceExhausted);
    let hard_detail = decode_error_detail(hard_err.details()).unwrap();
    assert!(matches!(
        hard_detail.detail,
        Some(v1::error_detail::Detail::RetryAfter(hint))
            if hint.signal == v1::BackpressureSignal::UploadLag as i32 && hint.delay_ms == 1000
    ));

    // Once pressure clears, mutations succeed again.
    ctx.record_upload_lag(Duration::ZERO);
    ctx.record_retained_journal_bytes(0);
    svc.put(make_req("k3")).await.unwrap();
    node.shutdown().await.unwrap();
}
