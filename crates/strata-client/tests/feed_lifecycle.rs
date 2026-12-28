//! Regression tests for Round 1 findings F-01, F-02, F-03, and F-04:
//! - F-01: Concurrent multi-partition Subscribe streams + split children + multi-node routing.
//! - F-02: Bounded reopen loops on repeated mid-stream `UNAUTHENTICATED` and `PositionExpired`.
//! - F-03: Multi-op atomic batch handoff dedup (Path A) and mid-batch JWT reopen without loss (Path B).
//! - F-04: Partition-scoped `OnPositionExpired` restarts and stale handoff cleanup.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use strata_node::feed::SnapshotHandoffBuilder;
use strata_proto::v1;
use strata_substrate::LogPosition;
use stratadb_client::{
    AccessToken, ClientConfig, ClientError, FeedItemEvent, FeedStartMode, FnTokenProvider,
    KeyElement, KeyspaceRef, OnPositionExpired, StrataClient,
};
use tonic::Status;

use common::feed_mock::FeedMockNode;
use common::{
    encoded_str, make_change, make_sealed, not_owner_status, position_expired_status, route,
    spawn_counting_server,
};

#[tokio::test]
async fn f01_feed_streams_concurrent_partitions_and_split_children_across_nodes() {
    let node_a = FeedMockNode::new(Arc::new(|req, _| match req.partition_id.as_str() {
        "p0" => Ok(vec![
            Ok(make_change("p0", 1, 1, "a-ev")),
            Ok(make_sealed("p0", 2, &["p0_l", "p0_r"])),
        ]),
        "p0_l" => Ok(vec![Ok(make_change("p0_l", 1, 1, "left-ev"))]),
        _ => Err(not_owner_status("")),
    }));
    let node_b = FeedMockNode::new(Arc::new(|req, _| match req.partition_id.as_str() {
        "p1" => Ok(vec![Ok(make_change("p1", 1, 1, "b-ev"))]),
        "p0_r" => Ok(vec![Ok(make_change("p0_r", 1, 1, "right-ev"))]),
        _ => Err(not_owner_status("")),
    }));

    // Keep p0_l and p1 open indefinitely so a single-stream reader would deadlock/starve p0_r!
    node_a
        .keep_open
        .lock()
        .await
        .insert("p0_l".to_owned(), true);
    node_b.keep_open.lock().await.insert("p1".to_owned(), true);
    node_b
        .keep_open
        .lock()
        .await
        .insert("p0_r".to_owned(), true);

    let (uri_a, _, shut_a) =
        spawn_counting_server(node_a.clone(), node_a.clone(), node_a.clone()).await;
    let (uri_b, _, shut_b) =
        spawn_counting_server(node_b.clone(), node_b.clone(), node_b.clone()).await;

    let initial_routes = vec![route("p0", "", "m", &uri_a), route("p1", "m", "", &uri_b)];
    *node_a.routing.lock().await = vec![
        route("p0", "", "m", &uri_a),
        route("p1", "m", "", &uri_b),
        route("p0_l", "", "f", &uri_a),
        route("p0_r", "f", "m", &uri_b),
    ];
    *node_b.routing.lock().await = initial_routes;

    let mut cfg = ClientConfig::new(uri_a);
    cfg.validate_on_start = false;
    let client = StrataClient::connect(cfg).await.expect("connect");
    let ks = KeyspaceRef::new("default", "default");
    let mut sub = client
        .subscribe(
            &ks,
            "cg_multi",
            FeedStartMode::Beginning,
            OnPositionExpired::Stop,
            16,
        )
        .await
        .expect("subscribe");

    let mut seen_keys = std::collections::BTreeSet::new();
    tokio::time::timeout(Duration::from_secs(3), async {
        while seen_keys.len() < 4 {
            if let Some(FeedItemEvent::Change(ch)) = sub.next_event().await.expect("next")
                && let Some(KeyElement::String(s)) = ch.key.first()
            {
                seen_keys.insert(s.clone());
            }
        }
    })
    .await
    .expect("must receive events from p0, remote p1, and both split children p0_l & p0_r");

    assert!(seen_keys.contains("a-ev"));
    assert!(seen_keys.contains("b-ev"));
    assert!(seen_keys.contains("left-ev"));
    assert!(seen_keys.contains("right-ev"));
    let _ = shut_a.send(());
    let _ = shut_b.send(());
}

#[tokio::test]
async fn f02_feed_bounds_mid_stream_unauthenticated_and_position_expired_loops() {
    // 1. Handshake succeeds, stream immediately fails UNAUTHENTICATED with 0 items -> bounded!
    let unauth_node = FeedMockNode::new(Arc::new(|_, _| {
        Ok(vec![Err(Status::unauthenticated("expired immediately"))])
    }));
    let (uri_u, _, shut_u) = spawn_counting_server(
        unauth_node.clone(),
        unauth_node.clone(),
        unauth_node.clone(),
    )
    .await;
    *unauth_node.routing.lock().await = vec![route("p0", "", "", &uri_u)];

    let refreshes = Arc::new(AtomicU32::new(0));
    let refreshes_cl = Arc::clone(&refreshes);
    let mut cfg = ClientConfig::new(uri_u);
    cfg.validate_on_start = false;
    cfg.token_provider = Some(FnTokenProvider::new(move |force| {
        let cnt = Arc::clone(&refreshes_cl);
        async move {
            if force {
                cnt.fetch_add(1, Ordering::SeqCst);
            }
            Ok(AccessToken::permanent("bad-tok"))
        }
    }));
    let client = StrataClient::connect(cfg).await.expect("connect");
    let ks = KeyspaceRef::new("default", "default");
    let mut sub = client
        .subscribe(&ks, "cg_u", FeedStartMode::Now, OnPositionExpired::Stop, 16)
        .await
        .expect("subscribe");
    let err = tokio::time::timeout(Duration::from_secs(3), sub.next_event())
        .await
        .expect("must not spin forever on repeated UNAUTHENTICATED")
        .unwrap_err();
    assert!(matches!(err, ClientError::Unauthenticated { .. }));
    assert_eq!(refreshes.load(Ordering::SeqCst), 1);
    let _ = shut_u.send(());

    // 2. Stream repeatedly returns POSITION_EXPIRED under RestartFromEarliest -> capped!
    let exp_calls = Arc::new(AtomicU32::new(0));
    let exp_cl = Arc::clone(&exp_calls);
    let exp_node = FeedMockNode::new(Arc::new(move |_, _| {
        exp_cl.fetch_add(1, Ordering::SeqCst);
        Ok(vec![Err(position_expired_status(99))])
    }));
    let (uri_e, _, shut_e) =
        spawn_counting_server(exp_node.clone(), exp_node.clone(), exp_node.clone()).await;
    *exp_node.routing.lock().await = vec![route("p0", "", "", &uri_e)];

    let mut cfg_e = ClientConfig::new(uri_e);
    cfg_e.validate_on_start = false;
    let client_e = StrataClient::connect(cfg_e).await.expect("connect");
    let mut sub_e = client_e
        .subscribe(
            &ks,
            "cg_exp",
            FeedStartMode::Beginning,
            OnPositionExpired::RestartFromEarliest,
            16,
        )
        .await
        .expect("subscribe");
    let err_e = tokio::time::timeout(Duration::from_secs(4), sub_e.next_event())
        .await
        .expect("must not spin forever on repeated PositionExpired")
        .unwrap_err();
    assert!(matches!(
        err_e,
        ClientError::PositionExpired {
            earliest_available: 99
        }
    ));
    assert!(exp_calls.load(Ordering::SeqCst) <= 4);
    let _ = shut_e.send(());
}

#[tokio::test]
async fn f03_multi_op_batch_handoff_dedup_and_mid_batch_reopen_no_loss() {
    // Path A: multi-segment snapshot handoff at pos 10 & 12; 2-op batch at pos 12 suppressed!
    let mut builder = SnapshotHandoffBuilder::new();
    let k50 = encoded_str("k50");
    let k90 = encoded_str("k90");
    builder.record_batch("p0", None, Some(&k50), LogPosition(10), false);
    builder.record_batch("p0", Some(&k50), Some(&k90), LogPosition(12), true);
    let cursor_tok = builder.finish().encode_token().expect("token");

    let node_a = FeedMockNode::new(Arc::new(|_, _| {
        Ok(vec![
            Ok(make_change("p0", 1, 12, "k60")),
            Ok(make_change("p0", 1, 12, "k70")),
            Ok(make_change("p0", 1, 13, "k80")),
        ])
    }));
    let (uri_a, _, shut_a) =
        spawn_counting_server(node_a.clone(), node_a.clone(), node_a.clone()).await;
    *node_a.routing.lock().await = vec![route("p0", "", "", &uri_a)];

    let mut cfg_a = ClientConfig::new(uri_a);
    cfg_a.validate_on_start = false;
    let client_a = StrataClient::connect(cfg_a).await.expect("connect");
    let ks = KeyspaceRef::new("default", "default");
    let mut sub_a = client_a
        .subscribe(
            &ks,
            "cg_ha",
            FeedStartMode::FromCursor(cursor_tok),
            OnPositionExpired::Stop,
            16,
        )
        .await
        .expect("subscribe");
    let ev = sub_a.next_event().await.expect("next").expect("some");
    let FeedItemEvent::Change(ch) = ev else {
        panic!("expected Change(k80), got {ev:?}");
    };
    assert_eq!(
        ch.key,
        vec![KeyElement::str("k80")],
        "both ops of batch at pos 12 must be suppressed by handoff"
    );
    let _ = shut_a.send(());

    // Path B: 3-op batch at pos 50 interrupted by UNAUTHENTICATED after op 0 -> zero loss/dups!
    let calls_b = Arc::new(AtomicU32::new(0));
    let calls_cl = Arc::clone(&calls_b);
    let resume_positions = Arc::new(std::sync::Mutex::new(Vec::<u64>::new()));
    let resume_cl = Arc::clone(&resume_positions);
    let node_b = FeedMockNode::new(Arc::new(move |req, _| {
        let n = calls_cl.fetch_add(1, Ordering::SeqCst);
        if let Some(v1::subscribe_request::StartFrom::Cursor(c)) = req.start_from {
            resume_cl.lock().expect("lock").push(c.position);
        }
        if n == 0 {
            Ok(vec![
                Ok(make_change("p0", 1, 50, "b0")),
                Err(Status::unauthenticated("mid-batch expiry")),
            ])
        } else {
            Ok(vec![
                Ok(make_change("p0", 1, 50, "b0")),
                Ok(make_change("p0", 1, 50, "b1")),
                Ok(make_change("p0", 1, 50, "b2")),
            ])
        }
    }));
    let (uri_b, _, shut_b) =
        spawn_counting_server(node_b.clone(), node_b.clone(), node_b.clone()).await;
    *node_b.routing.lock().await = vec![route("p0", "", "", &uri_b)];

    let mut cfg_b = ClientConfig::new(uri_b);
    cfg_b.validate_on_start = false;
    cfg_b.token_provider = Some(FnTokenProvider::new(|force| async move {
        Ok(AccessToken::permanent(if force { "t2" } else { "t1" }))
    }));
    let client_b = StrataClient::connect(cfg_b).await.expect("connect");
    let mut sub_b = client_b
        .subscribe(
            &ks,
            "cg_hb",
            FeedStartMode::Now,
            OnPositionExpired::Stop,
            16,
        )
        .await
        .expect("subscribe");
    let mut got = Vec::new();
    while let Some(FeedItemEvent::Change(ch)) = sub_b.next_event().await.expect("next") {
        got.push((ch.key, ch.op_index));
    }
    assert_eq!(
        got,
        vec![
            (vec![KeyElement::str("b0")], 0),
            (vec![KeyElement::str("b1")], 1),
            (vec![KeyElement::str("b2")], 2),
        ]
    );
    assert_eq!(*resume_positions.lock().expect("lock"), vec![49]);
    let _ = shut_b.send(());
}

#[tokio::test]
async fn f04_position_expired_restart_is_partition_scoped_and_clears_handoff() {
    let p0_calls = Arc::new(AtomicU32::new(0));
    let p0_cl = Arc::clone(&p0_calls);
    let node = FeedMockNode::new(Arc::new(move |req, _| {
        if req.partition_id == "p0" {
            if p0_cl.fetch_add(1, Ordering::SeqCst) == 0 {
                return Ok(vec![Err(position_expired_status(15))]);
            }
            return Ok(vec![Ok(make_change("p0", 1, 15, "p0-fresh"))]);
        }
        Ok(vec![Ok(make_change("p1", 1, 5, "p1-ckpt"))])
    }));
    let (uri, _, shut) = spawn_counting_server(node.clone(), node.clone(), node.clone()).await;
    *node.routing.lock().await = vec![route("p0", "", "m", &uri), route("p1", "m", "", &uri)];

    let mut cfg = ClientConfig::new(uri);
    cfg.validate_on_start = false;
    let client = StrataClient::connect(cfg).await.expect("connect");
    let ks = KeyspaceRef::new("default", "default");
    let mut sub = client
        .subscribe(
            &ks,
            "cg_f04",
            FeedStartMode::FromCheckpoint,
            OnPositionExpired::RestartFromNow,
            16,
        )
        .await
        .expect("subscribe");
    let mut keys = Vec::new();
    while let Some(FeedItemEvent::Change(ch)) = sub.next_event().await.expect("next") {
        keys.push(ch.key);
    }
    assert_eq!(keys.len(), 2);

    // Verify p1 STILL used FromCheckpoint(true) while p0 restarted with FromLatest(true).
    let reqs = node.seen_requests.lock().await;
    let p1_req = reqs
        .iter()
        .find(|r| r.partition_id == "p1")
        .expect("p1 req");
    assert_eq!(
        p1_req.start_from,
        Some(v1::subscribe_request::StartFrom::FromCheckpoint(true))
    );
    let p0_reopen = reqs
        .iter()
        .filter(|r| r.partition_id == "p0")
        .nth(1)
        .expect("p0 reopen");
    assert_eq!(
        p0_reopen.start_from,
        Some(v1::subscribe_request::StartFrom::FromLatest(true))
    );
    let _ = shut.send(());

    // Also verify RestartFromEarliest clears stale handoff segments on the expired partition.
    let mut builder = SnapshotHandoffBuilder::new();
    builder.record_batch("p0", None, Some(b"k1"), LogPosition(10), false);
    builder.record_batch("p0", Some(b"k1"), Some(b"k9"), LogPosition(50), true);
    let stale_tok = builder.finish().encode_token().expect("token");
    let exp_once = Arc::new(AtomicU32::new(0));
    let exp_once_cl = Arc::clone(&exp_once);
    let node2 = FeedMockNode::new(Arc::new(move |_, _| {
        if exp_once_cl.fetch_add(1, Ordering::SeqCst) == 0 {
            return Ok(vec![Err(position_expired_status(20))]);
        }
        Ok(vec![Ok(make_change("p0", 1, 20, "k5"))])
    }));
    let (uri2, _, shut2) = spawn_counting_server(node2.clone(), node2.clone(), node2.clone()).await;
    *node2.routing.lock().await = vec![route("p0", "", "", &uri2)];
    let mut cfg2 = ClientConfig::new(uri2);
    cfg2.validate_on_start = false;
    let client2 = StrataClient::connect(cfg2).await.expect("connect");
    let mut sub2 = client2
        .subscribe(
            &ks,
            "cg_f04b",
            FeedStartMode::FromCursor(stale_tok),
            OnPositionExpired::RestartFromEarliest,
            16,
        )
        .await
        .expect("subscribe");
    let ev = sub2
        .next_event()
        .await
        .expect("next")
        .expect("must deliver k5");
    let FeedItemEvent::Change(ch) = ev else {
        panic!("expected Change(k5)");
    };
    assert_eq!(ch.key, vec![KeyElement::str("k5")]);
    assert!(
        !sub2.cursor_set().handoff.contains_key("p0"),
        "stale handoff segments must be cleared on PositionExpired restart"
    );
    let _ = shut2.send(());
}
