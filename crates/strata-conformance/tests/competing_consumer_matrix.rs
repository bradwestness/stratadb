//! Brokerless competing-consumer (`CC`) KEDA scale-out conformance matrix (`specs/conformance.md`):
//! - 3 concurrent `CompetingFeedConsumer` workers exceeding 1 physical partition (`KEY_STICKY`)
//! - Crash visibility-timeout redelivery (`attempt >= 2`)
//! - Graceful `drain()` lease release with delivery-attempt refund (`attempt == 1`)
//! - Poison DLQ isolation after `max_delivery_attempts`
//! - Live Prometheus `/metrics` KEDA gauges (`strata_consumer_lag_entries`, `strata_consumer_in_flight`).

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use strata_node::NodeConfig;
use strata_server::config::{
    FilesystemConfig, FilesystemTag, LogAdapterKind, LogDeviceConfig, NetworkConfig,
    PrimaryStoreConfig, ServerConfig, SubstrateSection,
};
use strata_server::runtime::RunningNode;
use stratadb_client::{
    ClientConfig, ClientFeedImageMode, ClientKeyLevelKind, ClientTierProfile,
    CompetingConsumerConfig, ConsumeMode, KeyElement, KeyLevelSpec, KeyPattern, KeyspaceRef,
    KeyspaceSpec, PatternElem, PutOptions, ScanOptions, StrataClient,
};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

fn cc_node_cfg(dir: &Path) -> ServerConfig {
    ServerConfig {
        node: NodeConfig {
            node_id: "cc-n1".to_owned(),
            zone: "az-a".to_owned(),
            multi_zone: false,
            allow_volatile_log: false,
            default_profile: strata_node::TierProfile::Full,
        },
        substrate: SubstrateSection {
            primary: PrimaryStoreConfig::Filesystem(FilesystemConfig {
                adapter: FilesystemTag::Filesystem,
                path: dir.join("store"),
            }),
            secondary: None,
            log: Some(LogDeviceConfig {
                adapter: LogAdapterKind::LocalFile,
                path: dir.join("wal-cc-n1"),
            }),
        },
        network: NetworkConfig {
            listen_addr: "127.0.0.1:0".to_owned(),
            http_listen_addr: Some("127.0.0.1:0".to_owned()),
            partition_id: "p0".to_owned(),
            ..NetworkConfig::default()
        },
        dr: strata_server::config::DrConfig::default(),
    }
}

fn cc_spec(ks: &KeyspaceRef) -> KeyspaceSpec {
    KeyspaceSpec {
        keyspace: ks.clone(),
        tier_profile: ClientTierProfile::Full,
        key_levels: vec![
            KeyLevelSpec {
                name: "tenant".to_owned(),
                level_type: ClientKeyLevelKind::String,
            },
            KeyLevelSpec {
                name: "id".to_owned(),
                level_type: ClientKeyLevelKind::String,
            },
        ],
        group_depth: 1,
        feed_images: ClientFeedImageMode::NewAndOld,
        default_ttl_seconds: None,
        indexes: Vec::new(),
        max_group_bytes: None,
    }
}

fn str_key(a: &str, b: &str) -> Vec<KeyElement> {
    vec![
        KeyElement::String(a.to_owned()),
        KeyElement::String(b.to_owned()),
    ]
}

async fn scrape_metrics(addr: std::net::SocketAddr) -> String {
    let mut stream = TcpStream::connect(addr).await.expect("connect metrics");
    let req = format!("GET /metrics HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
    stream.write_all(req.as_bytes()).await.expect("write");
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).await.expect("read");
    String::from_utf8_lossy(&buf).into_owned()
}

async fn pull_one(
    worker: &mut stratadb_client::CompetingFeedConsumer,
    label: &str,
) -> stratadb_client::LeasedFeedEvent {
    let batch = tokio::time::timeout(Duration::from_secs(3), worker.next_batch())
        .await
        .expect(label)
        .expect("ok")
        .expect("some");
    assert_eq!(batch.len(), 1, "{label} expected 1 leased event");
    batch.into_iter().next().expect("single item")
}

async fn drain_remaining_and_assert(
    w1_big: &mut stratadb_client::CompetingFeedConsumer,
    w2_key: &[KeyElement],
    w3_key: &[KeyElement],
) {
    let mut seen_t1_b = false;
    let mut saw_w2_refunded = false;
    let mut saw_w3_redelivered = false;
    let poison_hits = Arc::new(AtomicU32::new(0));
    let deadline = Instant::now() + Duration::from_secs(6);
    while Instant::now() < deadline {
        let Ok(Ok(Some(batch))) =
            tokio::time::timeout(Duration::from_millis(250), w1_big.next_batch()).await
        else {
            if saw_w2_refunded
                && saw_w3_redelivered
                && seen_t1_b
                && poison_hits.load(Ordering::Relaxed) >= 2
            {
                break;
            }
            continue;
        };
        for ev in batch {
            if ev.change.key == w2_key && ev.attempt == 1 {
                saw_w2_refunded = true;
            }
            if ev.change.key == w3_key && ev.attempt >= 2 {
                saw_w3_redelivered = true;
            }
            if ev.change.key == str_key("t1", "b") {
                seen_t1_b = true;
            }
            let id = match ev.change.key.last() {
                Some(KeyElement::String(s)) => s.clone(),
                _ => String::new(),
            };
            if id == "poison" {
                poison_hits.fetch_add(1, Ordering::Relaxed);
                w1_big
                    .nack(&ev.partition_id, ev.delivery_id, "bad payload", false)
                    .await
                    .expect("nack poison");
                continue;
            }
            w1_big
                .ack(&ev.partition_id, vec![ev.delivery_id])
                .await
                .expect("ack");
        }
    }
    assert!(seen_t1_b, "expected t1/b delivered after t1/a acked");
    assert!(
        saw_w2_refunded,
        "expected graceful drain attempt refund for {w2_key:?}"
    );
    assert!(
        saw_w3_redelivered,
        "expected visibility-timeout redelivery for {w3_key:?}"
    );
    assert!(
        poison_hits.load(Ordering::Relaxed) >= 2,
        "expected poison record retried before DLQ"
    );
}

async fn assert_dlq_has_entry(client: &StrataClient, dlq_ks: &KeyspaceRef) {
    let dlq_deadline = Instant::now() + Duration::from_secs(5);
    let dlq_docs = loop {
        let docs = client
            .scan_all_partitions(
                dlq_ks,
                &KeyPattern(vec![PatternElem::Any, PatternElem::Any]),
                ScanOptions {
                    limit: 20,
                    ..ScanOptions::default()
                },
            )
            .await
            .expect("scan cc dlq");
        if !docs.is_empty() || Instant::now() >= dlq_deadline {
            break docs;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    };
    assert!(
        !dlq_docs.is_empty(),
        "expected poison record in competing-consumer DLQ"
    );
}

#[tokio::test]
async fn cc_competing_consumers_exceed_partition_count_with_failover_drain_poison_and_metrics() {
    let dir = TempDir::new().expect("tempdir");
    let n1 = RunningNode::start(cc_node_cfg(dir.path()))
        .await
        .expect("start cc-n1");
    let http_addr = n1.http_addr().expect("http addr");
    let client = StrataClient::connect(ClientConfig::new(n1.endpoint_uri()))
        .await
        .expect("connect");

    let ks = KeyspaceRef::new("default", "orders_cc");
    client
        .create_keyspace(&cc_spec(&ks), true)
        .await
        .expect("create orders_cc");
    assert_eq!(
        client
            .refresh_routing(&ks, None)
            .await
            .expect("routing")
            .partitions
            .len(),
        1
    );
    let reg = client
        .ensure_consumer(&ks, "keda_workers", "conformance")
        .await
        .expect("ensure consumer");

    for (tenant, id) in [
        ("t1", "a"),
        ("t1", "b"),
        ("t2", "a"),
        ("t3", "a"),
        ("t4", "poison"),
    ] {
        client
            .put(
                &ks,
                &str_key(tenant, id),
                Bytes::from(format!(r#"{{"tenant":"{tenant}","id":"{id}"}}"#)),
                PutOptions::default(),
            )
            .await
            .expect("seed cc record");
    }

    let make_worker = |pod: &str, max_in_flight: u32| {
        client.competing_consumer(
            ks.clone(),
            CompetingConsumerConfig::new("keda_workers", pod)
                .with_mode(ConsumeMode::KeySticky)
                .with_visibility_timeout_ms(1_000)
                .with_max_delivery_attempts(2)
                .with_max_in_flight(max_in_flight),
        )
    };
    let mut w1 = make_worker("pod-1", 1);
    let mut w2 = make_worker("pod-2", 1);
    let mut w3 = make_worker("pod-3", 1);

    let e1 = pull_one(&mut w1, "w1").await;
    let e2 = pull_one(&mut w2, "w2").await;
    let e3 = pull_one(&mut w3, "w3").await;
    let distinct_tenants: BTreeSet<_> = [&e1, &e2, &e3]
        .iter()
        .map(|ev| ev.change.key[0].clone())
        .collect();
    assert_eq!(
        distinct_tenants.len(),
        3,
        "3 concurrent KEY_STICKY workers should hold 3 distinct tenant prefixes on 1 partition"
    );

    let metrics = scrape_metrics(http_addr).await;
    assert!(metrics.contains("strata_consumer_lag_entries"));
    assert!(metrics.contains("strata_consumer_in_flight"));

    let w2_key = e2.change.key.clone();
    w2.drain().await;
    let w3_key = e3.change.key.clone();
    drop(w3);

    w1.ack(&e1.partition_id, vec![e1.delivery_id])
        .await
        .expect("ack e1");
    w1.drain().await;
    let mut w1_big = make_worker("pod-1-drainer", 8);
    drain_remaining_and_assert(&mut w1_big, &w2_key, &w3_key).await;

    let dlq_ks = KeyspaceRef::new("default", &reg.deadletter_keyspace);
    assert_dlq_has_entry(&client, &dlq_ks).await;

    w1_big.drain().await;
    n1.shutdown().await.expect("shutdown cc-n1");
}
