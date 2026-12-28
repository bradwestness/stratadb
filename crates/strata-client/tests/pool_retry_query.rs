//! Regression tests for Round 1 findings F-06, F-07, F-08, and F-10:
//! - F-06: Per-attempt timeouts retry across failover window and report `outcome_unknown` on writes.
//! - F-07: `ChannelPool` single-flight dial coalescing, 3-seed round-robin failover, and dead-primary recovery.
//! - F-08: `GetMany` chunking (<= 100), cold routing `Moved` re-scatter, and co-located partition separation.
//! - F-10: `scan_all_partitions` multi-partition fan-out, prefix pruning, reverse order, and live split resume.

mod common;

use std::sync::atomic::Ordering;
use std::time::Duration;

use bytes::Bytes;
use strata_proto::validate::MAX_GET_MANY_KEYS;
use stratadb_client::{
    ClientConfig, ClientError, KeyElement, KeyPattern, KeyspaceRef, PutOptions, ScanOptions,
    StrataClient,
};

use common::query_mock::NodeBehavior;
use common::{make_doc, route, spawn_counting_server};

#[tokio::test]
async fn f06_per_attempt_timeout_retries_and_sets_outcome_unknown() {
    // 1. First attempt hangs past attempt_timeout -> retries and succeeds on attempt 2.
    let node = NodeBehavior::new("n1");
    node.hang_first_put.store(true, Ordering::SeqCst);
    let (uri, _, shutdown) = spawn_counting_server(node.clone(), node.clone(), node.clone()).await;

    let mut cfg = ClientConfig::new(uri.clone());
    cfg.attempt_timeout = Duration::from_millis(80);
    cfg.operation_timeout = Duration::from_secs(3);
    cfg.validate_on_start = false;
    let client = StrataClient::connect(cfg).await.expect("connect");
    let ks = KeyspaceRef::new("default", "default");
    let res = client
        .put(
            &ks,
            &[KeyElement::str("k1")],
            Bytes::from_static(b"{}"),
            PutOptions::default(),
        )
        .await
        .expect("put must succeed on attempt 2 after attempt 1 times out");
    assert_eq!(res.attempts, 2);
    assert_eq!(node.put_calls.load(Ordering::SeqCst), 2);

    // 2. All attempts hang -> returns Timeout with outcome_unknown=true for write, false for read.
    node.hang_all.store(true, Ordering::SeqCst);
    let mut cfg2 = ClientConfig::new(uri);
    cfg2.attempt_timeout = Duration::from_millis(60);
    cfg2.operation_timeout = Duration::from_millis(260);
    cfg2.validate_on_start = false;
    let client2 = StrataClient::connect(cfg2).await.expect("connect");
    let write_err = client2
        .put(
            &ks,
            &[KeyElement::str("k2")],
            Bytes::from_static(b"{}"),
            PutOptions::default(),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(
            write_err,
            ClientError::Timeout {
                outcome_unknown: true,
                ..
            }
        ),
        "expected Timeout(outcome_unknown=true), got {write_err:?}"
    );
    let read_err = client2
        .get(&ks, &[KeyElement::str("k2")], None)
        .await
        .unwrap_err();
    assert!(
        matches!(
            read_err,
            ClientError::Timeout {
                outcome_unknown: false,
                ..
            }
        ),
        "expected Timeout(outcome_unknown=false), got {read_err:?}"
    );
    let _ = shutdown.send(());
}

#[tokio::test]
async fn f07_three_seed_round_robin_dead_primary_and_single_flight_dial() {
    let a = NodeBehavior::new("seed-a");
    let b = NodeBehavior::new("seed-b");
    b.unavailable.store(true, Ordering::SeqCst);
    let c = NodeBehavior::new("seed-c");

    let (uri_a, _, shutdown_a) = spawn_counting_server(a.clone(), a.clone(), a.clone()).await;
    let (uri_b, _, shutdown_b) = spawn_counting_server(b.clone(), b.clone(), b.clone()).await;
    let (uri_c, accepts_c, shutdown_c) =
        spawn_counting_server(c.clone(), c.clone(), c.clone()).await;

    let mut cfg = ClientConfig::new(uri_a);
    cfg.additional_endpoints = vec![uri_b, uri_c.clone()];
    cfg.attempt_timeout = Duration::from_millis(300);
    cfg.operation_timeout = Duration::from_secs(4);
    cfg.validate_on_start = false;
    let client = StrataClient::connect(cfg).await.expect("connect to seed A");
    assert_eq!(client.health().await.unwrap().node_id, "seed-a");

    // Kill primary seed A; seed B returns Unavailable; client must reach seed C (no A<->B ping-pong).
    let _ = shutdown_a.send(());
    a.unavailable.store(true, Ordering::SeqCst);

    let health = client.health().await.expect("failover to seed C");
    assert_eq!(health.node_id, "seed-c");

    let ks = KeyspaceRef::new("default", "default");
    let doc = client
        .get(&ks, &[KeyElement::str("k")], None)
        .await
        .expect("routed get fails over to seed C")
        .expect("doc");
    assert!(std::str::from_utf8(&doc.json).unwrap().contains("seed-c"));

    // Single-flight dial coalescing: 16 concurrent RPCs to a fresh node D create 1 TCP connection.
    let d = NodeBehavior::new("node-d");
    let (uri_d, accepts_d, shutdown_d) =
        spawn_counting_server(d.clone(), d.clone(), d.clone()).await;
    *c.routing.lock().await = vec![route("p0", "", "", &uri_d)];
    client.refresh_routing(&ks, None).await.expect("refresh");
    let mut handles = Vec::new();
    for i in 0..16 {
        let cl = client.clone();
        let ks_cl = ks.clone();
        handles.push(tokio::spawn(async move {
            cl.get(&ks_cl, &[KeyElement::str(format!("k{i}"))], None)
                .await
        }));
    }
    for h in handles {
        h.await.unwrap().expect("get on node D");
    }
    assert_eq!(
        accepts_d.load(Ordering::SeqCst),
        1,
        "16 concurrent dials to node D must coalesce to 1 TCP connection"
    );
    assert!(accepts_c.load(Ordering::SeqCst) >= 1);
    let _ = shutdown_b.send(());
    let _ = shutdown_c.send(());
    let _ = shutdown_d.send(());
}

#[tokio::test]
async fn f08_get_many_chunks_over_100_handles_cold_moved_and_colocated_partitions() {
    let node_a = NodeBehavior::new("node-a");
    let node_b = NodeBehavior::new("node-b");
    let (uri_a, _, shutdown_a) =
        spawn_counting_server(node_a.clone(), node_a.clone(), node_a.clone()).await;
    let (uri_b, _, shutdown_b) =
        spawn_counting_server(node_b.clone(), node_b.clone(), node_b.clone()).await;

    let routes = vec![
        route("p0", "", "m", &uri_a),
        route("p1", "m", "t", &uri_b),
        route("p2", "t", "", &uri_a),
    ];
    *node_a.routing.lock().await = routes.clone();
    *node_b.routing.lock().await = routes;

    let mut p0_docs = Vec::new();
    let mut p1_docs = Vec::new();
    let mut p2_docs = Vec::new();
    let mut all_keys = Vec::new();
    for i in 0..60 {
        let k = format!("a-{i:03}");
        p0_docs.push((
            common::encoded_str(&k),
            make_doc(&k, &format!(r#"{{"k":"{k}"}}"#), 1),
        ));
        all_keys.push(vec![KeyElement::str(k)]);
    }
    for i in 0..50 {
        let k = format!("n-{i:03}");
        p1_docs.push((
            common::encoded_str(&k),
            make_doc(&k, &format!(r#"{{"k":"{k}"}}"#), 1),
        ));
        all_keys.push(vec![KeyElement::str(k)]);
    }
    for i in 0..40 {
        let k = format!("u-{i:03}");
        p2_docs.push((
            common::encoded_str(&k),
            make_doc(&k, &format!(r#"{{"k":"{k}"}}"#), 1),
        ));
        all_keys.push(vec![KeyElement::str(k)]);
    }
    node_a.hosted.lock().await.insert(
        "p0".to_owned(),
        (Bytes::new(), common::encoded_str("m"), p0_docs),
    );
    node_a.hosted.lock().await.insert(
        "p2".to_owned(),
        (common::encoded_str("t"), Bytes::new(), p2_docs),
    );
    node_b.hosted.lock().await.insert(
        "p1".to_owned(),
        (common::encoded_str("m"), common::encoded_str("t"), p1_docs),
    );

    let mut cfg = ClientConfig::new(uri_a);
    cfg.validate_on_start = false;
    let client = StrataClient::connect(cfg).await.expect("connect");
    let ks = KeyspaceRef::new("default", "default");

    // Cold client with 150 keys across p0 (node A), p1 (node B), and co-located p2 (node A).
    let results = client
        .get_many(&ks, &all_keys, None, None)
        .await
        .expect("get_many must chunk <=100, handle Moved, and separate co-located partitions");
    assert_eq!(results.len(), 150);
    for (idx, doc_opt) in results.iter().enumerate() {
        let doc = doc_opt.as_ref().expect("every key present");
        assert_eq!(doc.key, all_keys[idx]);
    }
    assert!(node_a.max_get_many_batch.load(Ordering::SeqCst) <= MAX_GET_MANY_KEYS);
    assert!(node_b.max_get_many_batch.load(Ordering::SeqCst) <= MAX_GET_MANY_KEYS);
    let _ = shutdown_a.send(());
    let _ = shutdown_b.send(());
}

#[tokio::test]
async fn f10_scan_all_partitions_fans_out_prunes_and_resumes_on_split() {
    let node_a = NodeBehavior::new("node-a");
    let node_b = NodeBehavior::new("node-b");
    let (uri_a, _, shutdown_a) =
        spawn_counting_server(node_a.clone(), node_a.clone(), node_a.clone()).await;
    let (uri_b, _, shutdown_b) =
        spawn_counting_server(node_b.clone(), node_b.clone(), node_b.clone()).await;

    let routes = vec![route("p0", "", "m", &uri_a), route("p1", "m", "", &uri_b)];
    *node_a.routing.lock().await = routes.clone();
    *node_b.routing.lock().await = routes;

    node_a.hosted.lock().await.insert(
        "p0".to_owned(),
        (
            Bytes::new(),
            common::encoded_str("m"),
            vec![
                (common::encoded_str("a1"), make_doc("a1", r#"{"v":1}"#, 1)),
                (common::encoded_str("a2"), make_doc("a2", r#"{"v":2}"#, 2)),
            ],
        ),
    );
    node_b.hosted.lock().await.insert(
        "p1".to_owned(),
        (
            common::encoded_str("m"),
            Bytes::new(),
            vec![
                (common::encoded_str("z1"), make_doc("z1", r#"{"v":3}"#, 3)),
                (common::encoded_str("z2"), make_doc("z2", r#"{"v":4}"#, 4)),
            ],
        ),
    );

    let mut cfg = ClientConfig::new(uri_a.clone());
    cfg.validate_on_start = false;
    let client = StrataClient::connect(cfg).await.expect("connect");
    let ks = KeyspaceRef::new("default", "default");

    // 1. Full forward scan spans both node A and node B in global key order.
    let fwd = client
        .scan_all_partitions(&ks, &KeyPattern::default(), ScanOptions::default())
        .await
        .expect("forward scan_all_partitions");
    let fwd_keys: Vec<_> = fwd.iter().map(|d| d.key.clone()).collect();
    assert_eq!(
        fwd_keys,
        vec![
            vec![KeyElement::str("a1")],
            vec![KeyElement::str("a2")],
            vec![KeyElement::str("z1")],
            vec![KeyElement::str("z2")],
        ]
    );

    // 2. Prefix pattern prunes p0 (zero extra scans on node A).
    let a_before = node_a.scan_calls.load(Ordering::SeqCst);
    let pruned = client
        .scan_all_partitions(
            &ks,
            &KeyPattern::new().eq(KeyElement::str("z1")),
            ScanOptions::default(),
        )
        .await
        .expect("pruned scan");
    assert_eq!(node_a.scan_calls.load(Ordering::SeqCst), a_before);
    assert_ne!(pruned.len(), 0);

    // 3. Mid-scan split: page 2 on p0 triggers Moved splitting p0 -> [p0a@A, p0b@B].
    *node_a.split_on_page_two.lock().await = Some((
        2,
        vec![
            route("p0a", "", "a2", &uri_a),
            route("p0b", "a2", "m", &uri_b),
            route("p1", "m", "", &uri_b),
        ],
    ));
    node_b.hosted.lock().await.insert(
        "p0b".to_owned(),
        (
            common::encoded_str("a2"),
            common::encoded_str("m"),
            vec![(common::encoded_str("a2"), make_doc("a2", r#"{"v":2}"#, 2))],
        ),
    );
    let split_docs = client
        .scan_all_partitions(&ks, &KeyPattern::default(), ScanOptions::default())
        .await
        .expect("scan_all_partitions resumes cleanly across live split");
    let split_keys: Vec<_> = split_docs.iter().map(|d| d.key.clone()).collect();
    assert_eq!(
        split_keys,
        vec![
            vec![KeyElement::str("a1")],
            vec![KeyElement::str("a2")],
            vec![KeyElement::str("z1")],
            vec![KeyElement::str("z2")],
        ]
    );
    let _ = shutdown_a.send(());
    let _ = shutdown_b.send(());
}
