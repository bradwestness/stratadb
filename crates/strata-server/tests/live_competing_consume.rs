//! Live gRPC `StrataFeed::Consume` integration tests (PR 2.2):
//! - `KEY_STICKY` default parallel dispatch across multiple worker streams on 1 physical partition
//! - Instant disconnect release vs graceful `Drain` attempt refund
//! - `UNORDERED` hot-key parallelism and durable DLQ isolation
//! - Duplicate `worker_id` session isolation (C4) and conflicting `ConsumeMode` rejection (H5)

use std::time::Duration;

use bytes::Bytes;
use strata_proto::v1;
use strata_proto::v1::strata_data_client::StrataDataClient;
use strata_proto::v1::strata_feed_client::StrataFeedClient;
use strata_server::RunningNode;
use strata_server::config::dev_config;
use tempfile::TempDir;
use tokio::sync::mpsc;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::ReceiverStream;
use tonic::Code;

fn default_ks() -> v1::KeyspaceRef {
    v1::KeyspaceRef {
        namespace: "default".to_owned(),
        keyspace: "default".to_owned(),
    }
}

fn str_key(parts: &[&str]) -> v1::TupleKey {
    v1::TupleKey {
        components: parts
            .iter()
            .map(|p| v1::KeyValue {
                value: Some(v1::key_value::Value::StringValue((*p).to_owned())),
            })
            .collect(),
    }
}

fn init_msg(
    pid: &str,
    group: &str,
    worker: &str,
    mode: v1::ConsumeMode,
    credits: u32,
) -> v1::ConsumeClientMsg {
    v1::ConsumeClientMsg {
        msg: Some(v1::consume_client_msg::Msg::Init(v1::ConsumeInit {
            keyspace: Some(default_ks()),
            consumer_group: group.to_owned(),
            partition_id: pid.to_owned(),
            worker_id: worker.to_owned(),
            mode: mode as i32,
            initial_credits: credits,
            visibility_timeout_ms: 30_000,
            max_delivery_attempts: 3,
        })),
    }
}

fn ack_msg(ids: Vec<u64>) -> v1::ConsumeClientMsg {
    v1::ConsumeClientMsg {
        msg: Some(v1::consume_client_msg::Msg::Ack(v1::ConsumeAck {
            delivery_ids: ids,
        })),
    }
}

fn nack_msg(id: u64, reason: &str, terminal: bool) -> v1::ConsumeClientMsg {
    v1::ConsumeClientMsg {
        msg: Some(v1::consume_client_msg::Msg::Nack(v1::ConsumeNack {
            delivery_id: id,
            reason: reason.to_owned(),
            terminal,
        })),
    }
}

fn credits_msg(n: u32) -> v1::ConsumeClientMsg {
    v1::ConsumeClientMsg {
        msg: Some(v1::consume_client_msg::Msg::PullCredits(
            v1::ConsumePullCredits { max_records: n },
        )),
    }
}

async fn next_batch(
    stream: &mut tonic::Streaming<v1::ConsumeServerMsg>,
) -> Vec<v1::LeasedChangeEvent> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        let msg = tokio::time::timeout(remaining, stream.next())
            .await
            .expect("timed out waiting for ConsumeBatch")
            .expect("stream ended unexpectedly")
            .expect("consume stream error");
        if let Some(v1::consume_server_msg::Msg::Batch(batch)) = msg.msg {
            return batch.records;
        }
    }
}

fn first_key_parts(ev: &v1::LeasedChangeEvent) -> Vec<String> {
    ev.change
        .as_ref()
        .and_then(|c| c.key.as_ref())
        .map_or_default(|k| {
            k.components
                .iter()
                .filter_map(|v| match v.value.as_ref() {
                    Some(v1::key_value::Value::StringValue(s)) => Some(s.clone()),
                    _ => None,
                })
                .collect()
        })
}

async fn open_consume_stream(
    uri: &str,
    pid: &str,
    group: &str,
    worker: &str,
    mode: v1::ConsumeMode,
    credits: u32,
) -> (
    mpsc::Sender<v1::ConsumeClientMsg>,
    tonic::Streaming<v1::ConsumeServerMsg>,
) {
    let mut feed = StrataFeedClient::connect(uri.to_owned())
        .await
        .expect("connect feed");
    let (tx, rx) = mpsc::channel(16);
    tx.send(init_msg(pid, group, worker, mode, credits))
        .await
        .expect("send init");
    let stream = feed
        .consume(ReceiverStream::new(rx))
        .await
        .expect("open consume")
        .into_inner();
    (tx, stream)
}

#[tokio::test]
async fn grpc_consume_key_sticky_parallel_workers_and_disconnect_release() {
    let dir = TempDir::new().expect("tempdir");
    let mut cfg = dev_config("cc-sticky".to_owned(), "az-a".to_owned(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    cfg.network.group_depth = Some(1);
    let node = RunningNode::start(cfg).await.expect("start node");

    let mut data = StrataDataClient::connect(node.endpoint_uri())
        .await
        .expect("connect data");
    for (tenant, id) in [("t1", "a"), ("t1", "b"), ("t2", "a")] {
        data.put(v1::PutRequest {
            keyspace: Some(default_ks()),
            key: Some(str_key(&[tenant, id])),
            json: Bytes::from(format!(r#"{{"tenant":"{tenant}","id":"{id}"}}"#)),
            ..v1::PutRequest::default()
        })
        .await
        .expect("put");
    }

    let pid = node.context().partition_id.clone();

    // Worker 1 pulls 1 record -> gets ("t1", "a") (locks group "t1").
    let (tx1, mut s1) = open_consume_stream(
        &node.endpoint_uri(),
        &pid,
        "billing",
        "pod-1",
        v1::ConsumeMode::KeySticky,
        1,
    )
    .await;
    let b1 = next_batch(&mut s1).await;
    assert_eq!(b1.len(), 1);
    assert_eq!(first_key_parts(&b1[0]), vec!["t1", "a"]);

    // Worker 2 pulls on the SAME single partition -> skips blocked ("t1", "b"), gets ("t2", "a").
    let (tx2, mut s2) = open_consume_stream(
        &node.endpoint_uri(),
        &pid,
        "billing",
        "pod-2",
        v1::ConsumeMode::KeySticky,
        2,
    )
    .await;
    let b2 = next_batch(&mut s2).await;
    assert_eq!(b2.len(), 1);
    assert_eq!(first_key_parts(&b2[0]), vec!["t2", "a"]);
    tx2.send(ack_msg(vec![b2[0].delivery_id]))
        .await
        .expect("ack t2/a");

    // Abruptly disconnect Worker 1 without acking ("t1", "a") -> instant release to Worker 2!
    drop(tx1);
    drop(s1);
    tx2.send(credits_msg(2)).await.expect("more credits");
    let b2_reclaimed = next_batch(&mut s2).await;
    assert_eq!(b2_reclaimed.len(), 1);
    assert_eq!(first_key_parts(&b2_reclaimed[0]), vec!["t1", "a"]);
    assert_eq!(b2_reclaimed[0].attempt, 2);

    // Ack ("t1", "a") -> unblocks ("t1", "b") strictly in order.
    tx2.send(ack_msg(vec![b2_reclaimed[0].delivery_id]))
        .await
        .expect("ack t1/a");
    let b2_next = next_batch(&mut s2).await;
    assert_eq!(b2_next.len(), 1);
    assert_eq!(first_key_parts(&b2_next[0]), vec!["t1", "b"]);

    // Graceful Drain refunds attempt when pod-2 scales in before acking ("t1", "b").
    tx2.send(v1::ConsumeClientMsg {
        msg: Some(v1::consume_client_msg::Msg::Drain(v1::ConsumeDrain {})),
    })
    .await
    .expect("send drain");
    assert!(
        tokio::time::timeout(Duration::from_secs(3), s2.next())
            .await
            .expect("drain closes stream")
            .is_none()
    );

    let (tx3, mut s3) = open_consume_stream(
        &node.endpoint_uri(),
        &pid,
        "billing",
        "pod-3",
        v1::ConsumeMode::KeySticky,
        1,
    )
    .await;
    let b3 = next_batch(&mut s3).await;
    assert_eq!(first_key_parts(&b3[0]), vec!["t1", "b"]);
    assert_eq!(b3[0].attempt, 1, "graceful Drain must refund attempt");
    tx3.send(ack_msg(vec![b3[0].delivery_id]))
        .await
        .expect("ack t1/b");

    drop(tx3);
    drop(s3);
    node.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn grpc_consume_unordered_hot_key_parallelism_and_dlq_isolation() {
    let dir = TempDir::new().expect("tempdir");
    let mut cfg = dev_config("cc-unord".to_owned(), "az-a".to_owned(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    cfg.network.group_depth = Some(1);
    let node = RunningNode::start(cfg).await.expect("start node");

    let mut data = StrataDataClient::connect(node.endpoint_uri())
        .await
        .expect("connect data");
    for id in ["e1", "e2", "e3"] {
        data.put(v1::PutRequest {
            keyspace: Some(default_ks()),
            key: Some(str_key(&["hot-tenant", id])),
            json: Bytes::from(format!(r#"{{"id":"{id}"}}"#)),
            ..v1::PutRequest::default()
        })
        .await
        .expect("put");
    }

    let pid = node.context().partition_id.clone();

    // Both workers pull from the SAME hot tenant concurrently in UNORDERED mode.
    let (tx1, mut s1) = open_consume_stream(
        &node.endpoint_uri(),
        &pid,
        "analytics",
        "pod-1",
        v1::ConsumeMode::Unordered,
        1,
    )
    .await;
    let (tx2, mut s2) = open_consume_stream(
        &node.endpoint_uri(),
        &pid,
        "analytics",
        "pod-2",
        v1::ConsumeMode::Unordered,
        1,
    )
    .await;
    let r1 = next_batch(&mut s1).await;
    let r2 = next_batch(&mut s2).await;
    assert_eq!(first_key_parts(&r1[0]), vec!["hot-tenant", "e1"]);
    assert_eq!(first_key_parts(&r2[0]), vec!["hot-tenant", "e2"]);

    // Worker 1 terminally Nacks e1 with an oversized reason -> cleanly truncated & DLQ'd.
    let huge_reason = "x".repeat(8192);
    tx1.send(nack_msg(r1[0].delivery_id, &huge_reason, true))
        .await
        .expect("nack");
    tx2.send(ack_msg(vec![r2[0].delivery_id]))
        .await
        .expect("ack");
    tx2.send(credits_msg(1)).await.expect("credits");
    let r3 = next_batch(&mut s2).await;
    assert_eq!(first_key_parts(&r3[0]), vec!["hot-tenant", "e3"]);
    tx2.send(ack_msg(vec![r3[0].delivery_id]))
        .await
        .expect("ack e3");

    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    let expected_dlq = format!(
        "strata_consumer_dlq_total{{namespace=\"default\",keyspace=\"default\",consumer_group=\"analytics\",partition_id=\"{pid}\"}} 1"
    );
    let expected_lag = format!(
        "strata_consumer_lag_entries{{namespace=\"default\",keyspace=\"default\",consumer_group=\"analytics\",partition_id=\"{pid}\"}} 0"
    );
    loop {
        let prom = strata_server::observability::render_prometheus(node.context());
        if prom.contains(&expected_dlq) && prom.contains(&expected_lag) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "metrics did not converge: {prom}"
        );
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    drop(tx1);
    drop(tx2);
    drop(s1);
    drop(s2);
    node.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn grpc_consume_duplicate_worker_id_isolation_and_config_conflict() {
    let dir = TempDir::new().expect("tempdir");
    let mut cfg = dev_config("cc-iso".to_owned(), "az-a".to_owned(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    let node = RunningNode::start(cfg).await.expect("start node");

    let mut data = StrataDataClient::connect(node.endpoint_uri())
        .await
        .expect("connect data");
    for k in ["r1", "r2"] {
        data.put(v1::PutRequest {
            keyspace: Some(default_ks()),
            key: Some(str_key(&[k])),
            json: Bytes::from(format!(r#"{{"k":"{k}"}}"#)),
            ..v1::PutRequest::default()
        })
        .await
        .expect("put");
    }

    let pid = node.context().partition_id.clone();

    // Two concurrent streams with the SAME worker_id (reconnecting pod scenario, C4).
    let (tx1, mut s1) = open_consume_stream(
        &node.endpoint_uri(),
        &pid,
        "orders",
        "pod-0",
        v1::ConsumeMode::KeySticky,
        1,
    )
    .await;
    let b1 = next_batch(&mut s1).await;
    assert_eq!(first_key_parts(&b1[0]), vec!["r1"]);

    let (tx2, mut s2) = open_consume_stream(
        &node.endpoint_uri(),
        &pid,
        "orders",
        "pod-0",
        v1::ConsumeMode::KeySticky,
        1,
    )
    .await;
    let b2 = next_batch(&mut s2).await;
    assert_eq!(first_key_parts(&b2[0]), vec!["r2"]);

    // Conflicting ConsumeMode on the same group must be rejected with FailedPrecondition (H5).
    let mut feed_bad = StrataFeedClient::connect(node.endpoint_uri())
        .await
        .expect("connect feed");
    let (tx_bad, rx_bad) = mpsc::channel(4);
    tx_bad
        .send(init_msg(
            &pid,
            "orders",
            "pod-bad",
            v1::ConsumeMode::Unordered,
            1,
        ))
        .await
        .expect("send bad init");
    let err = feed_bad
        .consume(ReceiverStream::new(rx_bad))
        .await
        .expect_err("conflicting mode must fail");
    assert_eq!(err.code(), Code::FailedPrecondition);

    // Dropping stale Stream 1 must NOT revoke Stream 2's lease on r2!
    drop(tx1);
    drop(s1);
    tx2.send(ack_msg(vec![b2[0].delivery_id]))
        .await
        .expect("stream 2 ack r2");
    tx2.send(credits_msg(2)).await.expect("more credits");
    let b2_reclaimed = next_batch(&mut s2).await;
    assert_eq!(first_key_parts(&b2_reclaimed[0]), vec!["r1"]);
    tx2.send(ack_msg(vec![b2_reclaimed[0].delivery_id]))
        .await
        .expect("ack r1");

    drop(tx2);
    drop(s2);
    node.shutdown().await.expect("shutdown");
}
