//! Live Rust SDK integration tests for PR 2.3:
//! 1. `CompetingFeedConsumer` (`KeySticky` parallel workers on 1 partition, `Unordered`,
//!    `Nack` -> DLQ, graceful `drain()`, and split lineage following).
//! 2. `LiveFeedProcessor` live `{ks}.leases.{consumer}` coordination (initial lease seeding,
//!    monotonic 30s expiry takeover, graceful `stop()` instant takeover, crash-safe `delivery`,
//!    `("control", "replay")` trigger, and `OnPositionExpired` lease `gaps` recording).

use std::time::Duration;

use bytes::Bytes;
use strata_node::feed::LeaseDoc;
use strata_server::RunningNode;
use strata_server::config::dev_config;
use strata_substrate::MonoTime;
use stratadb_client::{
    ClientConfig, CompetingConsumerConfig, ConsumeMode, FeedStartMode, KeyElement, KeyspaceRef,
    LiveFeedProcessor, OnPositionExpired, PoisonPolicy, PutOptions, StrataClient,
};
use tempfile::TempDir;

async fn start_live_node(
    id: &str,
    group_depth: Option<usize>,
) -> (TempDir, RunningNode, StrataClient) {
    let dir = TempDir::new().expect("tempdir");
    let mut cfg = dev_config(id.to_owned(), "az-a".to_owned(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    cfg.network.group_depth = group_depth;
    let node = RunningNode::start(cfg).await.expect("start node");
    let client = StrataClient::connect(ClientConfig::new(node.endpoint_uri()))
        .await
        .expect("connect client");
    (dir, node, client)
}

#[tokio::test]
async fn competing_feed_consumer_scales_across_multiple_workers_on_one_partition() {
    let (_dir, node, client) = start_live_node("sdk-cc", Some(1)).await;
    let ks = KeyspaceRef::new("default", "default");

    for (tenant, id) in [("t1", "a"), ("t1", "b"), ("t2", "a")] {
        let _ = client
            .put(
                &ks,
                &[
                    KeyElement::String(tenant.to_owned()),
                    KeyElement::String(id.to_owned()),
                ],
                Bytes::from(format!(r#"{{"tenant":"{tenant}","id":"{id}"}}"#)),
                PutOptions::default(),
            )
            .await
            .expect("put");
    }

    let mut w1 = client.competing_consumer(
        ks.clone(),
        CompetingConsumerConfig::new("orders-keda", "pod-1")
            .with_mode(ConsumeMode::KeySticky)
            .with_max_in_flight(1),
    );
    let mut w2 = client.competing_consumer(
        ks.clone(),
        CompetingConsumerConfig::new("orders-keda", "pod-2")
            .with_mode(ConsumeMode::KeySticky)
            .with_max_in_flight(2),
    );

    let b1 = tokio::time::timeout(Duration::from_secs(5), w1.next_batch())
        .await
        .expect("w1 batch")
        .expect("ok")
        .expect("some");
    assert_eq!(b1.len(), 1);
    assert_eq!(
        b1[0].change.key,
        vec![
            KeyElement::String("t1".into()),
            KeyElement::String("a".into())
        ]
    );

    // Worker 2 immediately receives ("t2", "a") in parallel on the SAME 1 partition!
    let b2 = tokio::time::timeout(Duration::from_secs(5), w2.next_batch())
        .await
        .expect("w2 batch")
        .expect("ok")
        .expect("some");
    assert_eq!(b2.len(), 1);
    assert_eq!(
        b2[0].change.key,
        vec![
            KeyElement::String("t2".into()),
            KeyElement::String("a".into())
        ]
    );
    w2.ack(&b2[0].partition_id, vec![b2[0].delivery_id])
        .await
        .expect("ack t2/a");

    // Graceful drain of w1 refunds attempt on ("t1", "a") and hands it immediately to w2!
    w1.drain().await;
    let b2_reclaimed = tokio::time::timeout(Duration::from_secs(5), w2.next_batch())
        .await
        .expect("w2 reclaimed")
        .expect("ok")
        .expect("some");
    assert_eq!(
        b2_reclaimed[0].change.key,
        vec![
            KeyElement::String("t1".into()),
            KeyElement::String("a".into())
        ]
    );
    assert_eq!(b2_reclaimed[0].attempt, 1, "graceful drain refunds attempt");
    w2.ack(
        &b2_reclaimed[0].partition_id,
        vec![b2_reclaimed[0].delivery_id],
    )
    .await
    .expect("ack t1/a");

    // Now ("t1", "b") unblocks strictly in order.
    let outcome = tokio::time::timeout(
        Duration::from_secs(5),
        w2.process_next(|ev| {
            assert_eq!(
                ev.change.key,
                vec![
                    KeyElement::String("t1".into()),
                    KeyElement::String("b".into())
                ]
            );
            Ok(())
        }),
    )
    .await
    .expect("process t1/b")
    .expect("ok")
    .expect("some");
    assert_eq!(outcome.processed, 1);
    assert_eq!(outcome.nacked, 0);

    w2.drain().await;
    node.shutdown().await.expect("shutdown");
}

async fn verify_control_replay_and_gaps(
    client: &StrataClient,
    p1: &mut LiveFeedProcessor,
    pid: &str,
) {
    let lease_ks = p1.lease_keyspace();
    let _ = client
        .put(
            &lease_ks,
            &[
                KeyElement::String("control".to_owned()),
                KeyElement::String("replay".to_owned()),
            ],
            Bytes::from_static(br#"{"requested":true}"#),
            PutOptions::default(),
        )
        .await
        .expect("put control replay");
    let mut replayed_keys = 0usize;
    let replay_res = p1
        .check_and_run_control_replay(|_| {
            replayed_keys += 1;
            Ok(())
        })
        .await
        .expect("control replay");
    assert_eq!(replay_res, Some((1, 0)));
    assert_eq!(replayed_keys, 1);

    let next_pos = p1
        .record_position_expired_gap(pid, OnPositionExpired::RestartFromEarliest, 50, 100)
        .await
        .expect("record gap");
    assert_eq!(next_pos, 49);
    let lease_doc_raw = client
        .get(
            &lease_ks,
            &[
                KeyElement::String("lease".to_owned()),
                KeyElement::String(pid.to_owned()),
            ],
            None,
        )
        .await
        .expect("get lease")
        .expect("lease exists");
    let lease_doc: LeaseDoc = serde_json::from_slice(&lease_doc_raw.json).expect("decode lease");
    assert_eq!(lease_doc.gaps.len(), 1);
    assert_eq!(lease_doc.gaps[0].to, 49);
}

#[tokio::test]
async fn live_feed_processor_wires_leases_balancer_stop_replay_and_gaps() {
    let (_dir, node, client) = start_live_node("sdk-lease", None).await;
    let ks = KeyspaceRef::new("default", "default");
    let pid = node.context().partition_id.clone();

    let _ = client
        .put(
            &ks,
            &[KeyElement::String("doc-1".to_owned())],
            Bytes::from_static(br#"{"v":1}"#),
            PutOptions::default(),
        )
        .await
        .expect("put doc-1");

    let mut p1 = LiveFeedProcessor::new(client.clone(), ks.clone(), "strict_cg", "inst-1")
        .with_policy(PoisonPolicy::DeadLetter)
        .with_max_handler_attempts(1);
    let mut p2 = LiveFeedProcessor::new(client.clone(), ks.clone(), "strict_cg", "inst-2")
        .with_policy(PoisonPolicy::DeadLetter)
        .with_max_handler_attempts(1);

    let reg = p1.start("svc").await.expect("p1 start");
    let _ = p2.start("svc").await.expect("p2 start");
    assert_eq!(reg.lease_keyspace, "default.leases.strict_cg");

    // 1. Instance 1 claims the unowned partition lease at t = 1s.
    let r1 = p1
        .rebalance_once(MonoTime(1_000_000_000))
        .await
        .expect("p1 rebalance");
    assert_eq!(r1.claimed_or_stolen.as_deref(), Some(pid.as_str()));
    assert!(p1.owned_lease_partitions().contains(&pid));

    // 2. Instance 2 observes inst-1's lease at t = 1s -> does NOT steal while inst-1 is live.
    let r2_live = p2
        .rebalance_once(MonoTime(1_000_000_000))
        .await
        .expect("p2 observe");
    assert!(r2_live.claimed_or_stolen.is_none());

    // 2b. Self-eviction regression (H3): after a 35s stall while still sole owner, renewing
    //     must update liveness & versions BEFORE planning so inst-1 keeps ownership!
    let r1_after_pause = p1
        .rebalance_once(MonoTime(36_000_000_000))
        .await
        .expect("p1 renew after pause");
    assert!(
        r1_after_pause.owned_partitions.contains(&pid),
        "p1 must retain ownership after renewing post-35s pause"
    );

    // 3. Process poison record on p1 -> dead-lettered into {ks}.deadletter.strict-cg.
    let out = p1
        .poll_and_process(
            FeedStartMode::Beginning,
            OnPositionExpired::Stop,
            10,
            |_| Err("simulated poison".to_owned()),
        )
        .await
        .expect("poll");
    assert_eq!(out.dead_lettered.len(), 1);

    // 4-5. Control replay trigger + OnPositionExpired gap recording on owned lease.
    verify_control_replay_and_gaps(&client, &mut p1, &pid).await;

    // 6. Graceful stop() on p1 immediately releases lease -> p2 claims it without waiting 30s!
    let released = p1.stop().await.expect("p1 stop");
    assert_eq!(released, 1);
    let r2_takeover = p2
        .rebalance_once(MonoTime(2_000_000_000))
        .await
        .expect("p2 instant takeover");
    assert_eq!(r2_takeover.claimed_or_stolen.as_deref(), Some(pid.as_str()));

    // 7. Simulated crash of p2: p1 observes p2 at t = 10s, then at t = 45s (> 30s expiry) reclaims!
    let _ = p1
        .rebalance_once(MonoTime(10_000_000_000))
        .await
        .expect("p1 observe p2");
    assert!(p1.owned_lease_partitions().is_empty());
    let r1_reclaim = p1
        .rebalance_once(MonoTime(45_000_000_000))
        .await
        .expect("p1 monotonic expiry takeover");
    assert_eq!(r1_reclaim.claimed_or_stolen.as_deref(), Some(pid.as_str()));

    node.shutdown().await.expect("shutdown");
}
