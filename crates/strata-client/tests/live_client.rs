//! Live integration tests for `strata-client`: gRPC `StrataClient`, embedded `EmbeddedClient`,
//! client-side `FieldEncryptor`, `ChangeFeedProcessor` poison/dead-letter replay,
//! `KeyPattern::parse`, `FieldNamingPolicy`, and RFC 9562 `UUIDv7` generation.

use bytes::Bytes;
use strata_node::security::LocalStaticKms;
use strata_server::RunningNode;
use strata_server::config::dev_config;
use stratadb_client::{
    BatchMutation, ChangeFeedProcessor, ClientConfig, ClientError, DeleteOptions, EmbeddedClient,
    FeedBatchRecord, FieldEncryptor, FieldNamingPolicy, KeyElement, KeyPattern, KeyspaceRef,
    MAX_CLIENT_DOC_BYTES, PatchOp, PatchOptions, PatternElem, PoisonPolicy, PutOptions, ReadMode,
    ScanOptions, StrataClient, build_uuidv7, parse_key_pattern_string, translate_field_name,
};
use tempfile::TempDir;

#[tokio::test]
async fn live_strata_client_crud_patch_batch_scan_get_many_and_limits() {
    let dir = TempDir::new().expect("tempdir");
    let mut cfg = dev_config("sdk-1".to_owned(), "local".to_owned(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    let node = RunningNode::start(cfg).await.expect("start node");

    let client = StrataClient::connect(ClientConfig::new(node.endpoint_uri()))
        .await
        .expect("connect");
    let health = client.health().await.expect("health");
    assert!(health.ready);
    assert_eq!(health.node_id, "sdk-1");

    let ks = KeyspaceRef::new("default", "default");
    let k1 = vec![KeyElement::str("acme"), KeyElement::str("ord-1")];
    let k2 = vec![KeyElement::str("acme"), KeyElement::str("ord-2")];

    // Put + Get + client-side 2 MiB limit pre-check.
    let put1 = client
        .put(
            &ks,
            &k1,
            Bytes::from_static(br#"{"status":"open","total":100}"#),
            PutOptions::default(),
        )
        .await
        .expect("put1");
    assert_eq!(put1.attempts, 1);

    let oversize = Bytes::from(vec![b'x'; MAX_CLIENT_DOC_BYTES + 1]);
    let err = client
        .put(&ks, &k1, oversize, PutOptions::default())
        .await
        .unwrap_err();
    assert!(matches!(err, ClientError::LimitExceeded { .. }));

    // Patch + GetMany preserving input order, duplicates, and missing keys.
    let patched = client
        .patch(
            &ks,
            &k1,
            &[PatchOp::IncrementInt {
                path: "/total".to_owned(),
                delta: 25,
            }],
            PatchOptions {
                return_document: true,
                ..PatchOptions::default()
            },
        )
        .await
        .expect("patch");
    assert!(
        std::str::from_utf8(&patched.document.expect("doc").json)
            .unwrap()
            .contains("125")
    );

    let batch = client
        .batch(
            &ks,
            &[BatchMutation::Put {
                key: k2.clone(),
                json: Bytes::from_static(br#"{"status":"shipped","total":40}"#),
                options: PutOptions::default(),
            }],
            None,
            None,
        )
        .await
        .expect("batch");
    assert_eq!(batch.result_count, 1);

    let missing = vec![KeyElement::str("acme"), KeyElement::str("missing")];
    let many = client
        .get_many(
            &ks,
            &[k2.clone(), missing, k1.clone(), k2.clone()],
            None,
            Some(ReadMode::Linearizable),
        )
        .await
        .expect("get_many");
    assert_eq!(many.len(), 4);
    assert!(many[0].is_some());
    assert!(many[1].is_none());
    assert!(many[2].is_some());
    assert!(many[3].is_some());

    verify_scan_explain_and_delete(&client, &ks, &k2).await;
    node.shutdown().await.expect("shutdown");
}

async fn verify_scan_explain_and_delete(
    client: &StrataClient,
    ks: &KeyspaceRef,
    k2: &[KeyElement],
) {
    // Scan with CEL pushdown + Explain + Delete.
    let scan = client
        .scan(
            ks,
            &KeyPattern::new().eq(KeyElement::str("acme")),
            ScanOptions {
                filter_cel: Some("doc.total >= 100".to_owned()),
                limit: 10,
                populate_metrics: true,
                ..ScanOptions::default()
            },
        )
        .await
        .expect("scan");
    assert_eq!(scan.documents.len(), 1);
    assert!(scan.metrics.is_some());

    let plan = client
        .explain(
            ks,
            &KeyPattern::new().eq(KeyElement::str("acme")),
            None,
            false,
        )
        .await
        .expect("explain");
    assert_ne!(plan.pruned_partition_ids.len(), 0);

    let del = client
        .delete(ks, k2, DeleteOptions::default())
        .await
        .expect("delete");
    assert!(del.deleted);
    assert!(del.previous.is_some());
}

#[tokio::test]
async fn embedded_object_profile_client_and_field_encryption_round_trip() {
    let dir = TempDir::new().expect("tempdir");
    let mut embedded = EmbeddedClient::open_local_dir(dir.path(), "emb-p0")
        .await
        .expect("open embedded");

    let mut kms = LocalStaticKms::new();
    kms.insert_key("client-kek-1", [0x55; 32]);
    let encryptor = FieldEncryptor::new(kms, "client-kek-1", ["ssn".to_owned()]);

    let key = vec![KeyElement::str("customers"), KeyElement::str("c-1")];
    let plain = br#"{"name":"Alice","ssn":"123-45-6789"}"#;
    let encrypted = encryptor.encrypt_document(b"customers/c-1", plain).unwrap();
    assert!(
        !std::str::from_utf8(&encrypted)
            .unwrap()
            .contains("123-45-6789")
    );

    embedded.put(&key, encrypted).await.expect("embedded put");
    let stored = embedded
        .get(&key)
        .await
        .expect("embedded get")
        .expect("doc");
    let decrypted = encryptor
        .decrypt_document(b"customers/c-1", &stored.json)
        .unwrap();
    let v: serde_json::Value = serde_json::from_slice(&decrypted).unwrap();
    assert_eq!(v["ssn"], "123-45-6789");
    assert_eq!(v["name"], "Alice");

    let scanned = embedded
        .scan(KeyPattern::new().eq(KeyElement::str("customers")), None, 10)
        .await
        .expect("embedded scan");
    assert_eq!(scanned.len(), 1);
    assert!(embedded.delete(&key).await.expect("embedded delete"));
}

#[test]
fn processor_poison_isolation_replay_key_pattern_naming_and_uuidv7() {
    // Key pattern parsing with escaped colons, wildcards, and hex bytes.
    let pat = parse_key_pattern_string(r"electronics:*:0x0a0b:foo\:bar").unwrap();
    assert_eq!(pat.0.len(), 4);
    assert_eq!(pat.0[1], PatternElem::Any);
    assert_eq!(pat.0[3], PatternElem::Eq(KeyElement::str("foo:bar")));

    // Field naming policies.
    assert_eq!(
        translate_field_name("customer_order_id", FieldNamingPolicy::CamelCase),
        "customerOrderId"
    );
    assert_eq!(
        translate_field_name("CustomerOrderId", FieldNamingPolicy::SnakeCase),
        "customer_order_id"
    );
    assert_eq!(
        translate_field_name("customer_order_id", FieldNamingPolicy::PascalCase),
        "CustomerOrderId"
    );

    // Chronological UUIDv7 ordering.
    let u1 = build_uuidv7(1_700_000_000_000, [1; 10]);
    let u2 = build_uuidv7(1_700_000_000_001, [1; 10]);
    assert!(u1.as_bytes() < u2.as_bytes());
    assert_eq!(u1.get_version_num(), 7);

    // Processor single-record poison isolation + DeadLetter + Replay.
    let mut proc = ChangeFeedProcessor::new("analytics").with_max_handler_attempts(3);
    let batch = vec![
        FeedBatchRecord {
            partition_id: "p0".to_owned(),
            position: 1,
            op_index: 0,
            source_key: Bytes::from_static(b"k1"),
            old_json: None,
            new_json: Some(Bytes::from_static(br#"{"ok":true}"#)),
            deserialization_error: None,
        },
        FeedBatchRecord {
            partition_id: "p0".to_owned(),
            position: 2,
            op_index: 0,
            source_key: Bytes::from_static(b"k2"),
            old_json: None,
            new_json: Some(Bytes::from_static(b"bad-json")),
            deserialization_error: Some("invalid JSON".to_owned()),
        },
        FeedBatchRecord {
            partition_id: "p0".to_owned(),
            position: 3,
            op_index: 0,
            source_key: Bytes::from_static(b"k3"),
            old_json: None,
            new_json: Some(Bytes::from_static(br#"{"poison":true}"#)),
            deserialization_error: None,
        },
    ];
    let mut handler_calls_on_k3 = 0u32;
    let out = proc
        .process_batch(&batch, |rec| {
            if rec.position == 3 {
                handler_calls_on_k3 += 1;
                return Err("downstream 500".to_owned());
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(out.processed, 1);
    assert_eq!(handler_calls_on_k3, 3);
    assert_eq!(out.dead_lettered.len(), 2);
    assert_eq!(out.dead_lettered[0].attempts, 1);
    assert_eq!(out.dead_lettered[1].attempts, 3);

    // Replay recovers handler-failed record while leaving invalid JSON record in DLQ.
    let (ok, still_bad) = proc.replay_dead_letters(|item| {
        if item.reason == "handler" {
            Ok(())
        } else {
            Err("still invalid".to_owned())
        }
    });
    assert_eq!((ok, still_bad), (1, 1));
    assert_eq!(proc.dead_letters().len(), 1);

    // Stop policy halts with ClientError::PoisonStop.
    let mut stop_proc = ChangeFeedProcessor::new("strict").with_policy(PoisonPolicy::Stop);
    let err = stop_proc
        .process_batch(&batch[1..2], |_| Ok(()))
        .unwrap_err();
    assert!(matches!(err, ClientError::PoisonStop { .. }));
}

#[tokio::test]
async fn typed_keyspace_and_token_cache_proactive_and_forced_refresh() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::time::{Duration, SystemTime};
    use stratadb_client::{AccessToken, FnTokenProvider, TokenCache};

    #[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
    struct Product {
        title: String,
        price: u64,
    }

    // 1. TokenCache caches valid tokens, refreshes proactively near expiry, and honors force_refresh.
    let calls = Arc::new(AtomicU32::new(0));
    let calls_cl = Arc::clone(&calls);
    let provider = FnTokenProvider::new(move |force_refresh: bool| {
        let count = calls_cl.fetch_add(1, Ordering::SeqCst) + 1;
        async move {
            let tok = if force_refresh {
                format!("forced-{count}")
            } else {
                format!("tok-{count}")
            };
            Ok(AccessToken::with_expiry(
                tok,
                SystemTime::now() + Duration::from_secs(3600),
            ))
        }
    });
    let cache = TokenCache::new(None, Some(provider), Duration::from_secs(60));
    assert!(cache.can_refresh());
    assert_eq!(
        cache.get_token(false).await.unwrap().as_deref(),
        Some("tok-1")
    );
    assert_eq!(
        cache.get_token(false).await.unwrap().as_deref(),
        Some("tok-1")
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        cache.get_token(true).await.unwrap().as_deref(),
        Some("forced-2")
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2);

    // 2. TypedKeyspace<Product> live gRPC CRUD + scan round-trip.
    let dir = TempDir::new().expect("tempdir");
    let mut cfg = dev_config("typed-1".to_owned(), "zone-a".to_owned(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    let node = RunningNode::start(cfg).await.expect("start node");

    let mut client_cfg = ClientConfig::new(format!("http://{}", node.local_addr()));
    client_cfg.validate_on_start = false;
    let client = StrataClient::connect(client_cfg).await.expect("connect");
    let products = client.keyspace::<Product>("default");

    let key = [KeyElement::str("audio"), KeyElement::str("sku-typed")];
    let prod = Product {
        title: "Studio Monitor".to_owned(),
        price: 499,
    };
    products
        .put(
            &key,
            &prod,
            PutOptions {
                if_not_exists: true,
                ..PutOptions::default()
            },
        )
        .await
        .expect("typed put");

    let fetched = products
        .get(&key, None)
        .await
        .expect("typed get")
        .expect("doc present");
    assert_eq!(fetched.value, prod);

    let scanned = products
        .scan_pattern("audio:*", ScanOptions::default())
        .await
        .expect("typed scan");
    assert_eq!(scanned.documents.len(), 1);
    assert_eq!(scanned.documents[0].value, prod);

    products
        .delete(&key, DeleteOptions::default())
        .await
        .expect("typed delete");
    assert!(
        products
            .get(&key, None)
            .await
            .expect("get after del")
            .is_none()
    );

    node.shutdown().await.expect("shutdown");
}
