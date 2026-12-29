use std::future::Future;
use std::pin::{Pin, pin};
use std::task::{Context, Poll, Waker};

use strata_sim::LogFaults;

use super::*;

fn poll_once<F: Future>(future: Pin<&mut F>) -> Poll<F::Output> {
    future.poll(&mut Context::from_waker(Waker::noop()))
}

#[tokio::test]
async fn canceled_quorum_commit_is_archive_readable_after_same_key_retry() {
    let (cluster, owner, follower, mut store) =
        boot_rf2_doc_store(9112, DocStoreConfig::default()).await;
    let env = owner.env();
    let replica = Arc::clone(store.owner().local_replica());
    let prior = store.owner().commit_index();
    let position = LogPosition(prior.0 + 1);
    let epoch = store.owner().head().epoch;
    let request = put_req(
        Bytes::from_static(b"canceled"),
        br#"{"v":1}"#,
        None,
        true,
        Some("canceled"),
    );
    let follower_log = follower.env().sim_log().expect("follower journal");
    let delay = Duration::from_millis(10);
    follower_log.set_faults(LogFaults {
        sync_delay_ms: 10,
        ..LogFaults::default()
    });
    let log = env.log_device().expect("owner journal");
    let read_for_archive = || replica.read_committed_slice(log, "p0", epoch, position, 1, 4096);
    {
        let mut mutation = pin!(store.put(env, request.clone()));
        assert!(poll_once(mutation.as_mut()).is_pending());
        assert_eq!(replica.last_point().await.position, position);

        // Park an archive read holding the replica mutex while the follower fsync completes.
        env.clock().pause_for(delay);
        let mut archive_read = pin!(read_for_archive());
        assert!(poll_once(archive_read.as_mut()).is_pending());
        cluster.world_clock().advance(delay);
        assert!(poll_once(mutation.as_mut()).is_pending());
        assert_eq!(follower_log.read(position, 1).await.unwrap().len(), 1);
        assert_eq!(archive_read.await.unwrap().commit_index, prior);
        // Leaving this scope drops the mutation before it can publish to the replica.
    }
    assert_eq!(store.owner().commit_index(), position);
    assert_eq!(store.applied_position(), prior);
    assert_eq!(read_for_archive().await.unwrap().entries, []);

    let replay = store
        .put(env, request)
        .await
        .expect("retry original commit");
    assert!(replay.deduplicated);
    assert_eq!(replay.version, DocumentVersion { epoch, position });
    assert_eq!(store.applied_position(), position);
    let slice = read_for_archive().await.expect("archive source");
    assert_eq!(slice.commit_index, position);
    assert_eq!(slice.entries, log.read(position, 1).await.unwrap());
    assert_eq!(store.owner().commit_index(), position);
}

#[tokio::test]
async fn fresh_idempotency_key_skips_unrelated_history_after_eviction_and_replay() {
    let config = DocStoreConfig {
        max_idempotency_entries: 1,
        ..DocStoreConfig::default()
    };
    let (_cluster, owner, _follower, mut store) = boot_rf2_doc_store(9113, config.clone()).await;
    let env = owner.env();
    let key = Bytes::from_static(b"indexed");
    let baseline = put_req(key.clone(), br#"{"v":0}"#, None, false, None);
    for _ in 0..300 {
        store.put(env, baseline.clone()).await.expect("unkeyed put");
    }
    let original = put_req(key.clone(), br#"{"v":1}"#, None, false, Some("original"));
    let initial = store.put(env, original.clone()).await.expect("first put");
    let evict = put_req(key.clone(), br#"{"v":2}"#, None, false, Some("evictor"));
    let evicted_at = store.put(env, evict).await.expect("evict original").version;
    assert_eq!(store.idempotency_count(), 1);

    let replica = Arc::clone(store.owner().local_replica());
    drop(store);
    let (head, token) = load_head(env.primary_store(), "p0").await.unwrap();
    let reopened = PartitionOwner::new("n1", head, token, replica).unwrap();
    let mut store = PartitionDocumentStore::open_and_activate(reopened, env, config)
        .await
        .expect("replay committed journal");
    let replay = store.put(env, original).await.expect("read evicted result");
    assert!(replay.deduplicated);
    assert_eq!(replay.version, initial.version);
    assert_eq!(replay.previous, initial.previous);

    // Reset Tokio's cooperative budget. With no simulated I/O delay, the only
    // suspension used to come from paging through the unrelated journal entries.
    tokio::task::yield_now().await;
    let fresh = put_req(key, br#"{"v":3}"#, None, false, Some("fresh"));
    let mut mutation = pin!(store.put(env, fresh));
    let Poll::Ready(Ok(result)) = poll_once(mutation.as_mut()) else {
        panic!("fresh key should commit without paging through the journal");
    };
    assert!(!result.deduplicated);
    assert_eq!(result.version.position.0, evicted_at.position.0 + 1);
}

#[tokio::test]
async fn idempotency_expires_on_applied_unkeyed_commit_with_and_without_a_cache() {
    for max_idempotency_entries in [0, 1] {
        let config = DocStoreConfig {
            max_idempotency_entries,
            ..DocStoreConfig::default()
        };
        let (cluster, owner, _follower, mut store) = boot_rf2_doc_store(9114, config).await;
        let env = owner.env();
        let key = Bytes::from_static(b"window");
        let request = put_req(key.clone(), br#"{"v":1}"#, None, false, Some("window"));
        let original = store.put(env, request.clone()).await.unwrap();
        assert_eq!(store.idempotency_count(), max_idempotency_entries);

        cluster.world_clock().advance(Duration::from_secs(301));
        let retry = store.put(env, request.clone()).await.unwrap();
        assert!(retry.deduplicated);
        assert_eq!(retry.version, original.version);

        store
            .put(env, put_req(key, br#"{"v":2}"#, None, false, None))
            .await
            .unwrap();
        let reused = store.put(env, request).await.unwrap();
        assert!(!reused.deduplicated);
        assert!(reused.version > original.version);
    }
}

#[tokio::test]
async fn idempotency_index_overflow_preserves_the_exact_commit_after_replay() {
    let config = DocStoreConfig {
        max_idempotency_entries: 0,
        ..DocStoreConfig::default()
    };
    let (_cluster, owner, _follower, mut store) = boot_rf2_doc_store(9115, config.clone()).await;
    let env = owner.env();
    let doc_key = Bytes::from_static(b"overflow");
    let original = put_req(doc_key, br#"{"v":1}"#, None, false, Some("original"));
    let first = store.put(env, original.clone()).await.unwrap();
    env.clock().set_wall_offset_us(-300_000_000);

    let mut later = original.clone();
    later.json = Bytes::from_static(br#"{"v":2}"#);
    for i in 0..16_384 {
        later.idempotency_key = Some(format!("{i:0128}"));
        store.put(env, later.clone()).await.unwrap();
    }
    let last = store.applied_position();
    let (head, token) = load_head(env.primary_store(), "p0").await.unwrap();
    let replica = Arc::new(
        ReplicaState::open("p0", env.log_device().unwrap())
            .await
            .unwrap(),
    );
    let reopened = PartitionOwner::new("n1", head, token, replica).unwrap();
    drop(store);
    let mut store = PartitionDocumentStore::open_and_activate(reopened, env, config)
        .await
        .unwrap();
    let replay = store.put(env, original.clone()).await.unwrap();
    assert!(replay.deduplicated);
    assert_eq!(replay.version, first.version);
    assert_eq!(replay.previous, first.previous);

    later.idempotency_key = original.idempotency_key;
    assert!(matches!(
        store.put(env, later.clone()).await,
        Err(DocError::IdempotencyConflict { .. })
    ));
    assert_eq!(store.applied_position(), last);

    later.idempotency_key = Some("fresh".into());
    let new = store.put(env, later).await.unwrap();
    assert!(!new.deduplicated);
    assert_eq!(new.version.position.0, last.0 + 1);
}

#[tokio::test]
async fn idempotency_table_enforces_byte_budget_and_drops_unused_payloads() {
    let config = DocStoreConfig {
        max_idempotency_entries: 16_384,
        max_idempotency_bytes: 8 * 1024,
        ..DocStoreConfig::default()
    };
    let (_cluster, n1, _n2, mut store) = boot_rf2_doc_store(9110, config).await;

    // 1. Initial Put of a 32 KiB doc with previous=None must NOT retain the 32 KiB new_json.
    let big_pad = "x".repeat(32 * 1024);
    let big_json = Bytes::from(format!(r#"{{"pad":"{big_pad}"}}"#));
    let k_big = Bytes::from_static(b"k-big");
    let big_req = PutRequest {
        key: k_big,
        json: big_json,
        if_version: None,
        if_not_exists: true,
        idempotency_key: Some("idem-big-insert".to_owned()),
        expiry: None,
    };
    let r1 = store
        .put(n1.env(), big_req.clone())
        .await
        .expect("big insert");
    assert!(store.idempotency_bytes() < 1024);
    let r2 = store
        .put(n1.env(), big_req)
        .await
        .expect("dedup big insert");
    assert!(r2.deduplicated && r2.version == r1.version && r2.previous.is_none());

    // 2. Many ~1 KiB patches must evict FIFO to stay strictly within the 8 KiB byte budget.
    let k_seq = Bytes::from_static(b"k-seq");
    let pad_1k = "z".repeat(1024);
    let _ = store
        .put(
            n1.env(),
            PutRequest {
                key: k_seq.clone(),
                json: Bytes::from(format!(r#"{{"i":0,"p":"{pad_1k}"}}"#)),
                if_version: None,
                if_not_exists: true,
                idempotency_key: None,
                expiry: None,
            },
        )
        .await
        .expect("seed k_seq");
    let patch = |i| PatchRequest {
        precondition_cel: None,
        key: k_seq.clone(),
        ops: vec![PatchOp::Increment {
            path: "/i".to_owned(),
            delta: IncrementDelta::Int(1),
        }],
        if_version: None,
        idempotency_key: Some(format!("patch-{i}")),
        return_document: true,
        expiry: None,
    };
    let first = store.patch(n1.env(), patch(1)).await.expect("first patch");
    for i in 2..=20 {
        store.patch(n1.env(), patch(i)).await.expect("patch");
        assert!(store.idempotency_bytes() <= 8 * 1024);
    }
    assert!(store.idempotency_count() < 20);
    let before = store.applied_position();
    let replay = store
        .patch(n1.env(), patch(1))
        .await
        .expect("replay evicted patch");
    assert!(replay.deduplicated);
    assert_eq!(replay.version, first.version);
    assert_eq!(replay.document, first.document);
    let mut conflicting = patch(1);
    conflicting.ops.clear();
    conflicting.ops.push(PatchOp::Increment {
        path: "/i".to_owned(),
        delta: IncrementDelta::Int(2),
    });
    assert!(matches!(
        store.patch(n1.env(), conflicting).await,
        Err(DocError::IdempotencyConflict { .. })
    ));
    assert_eq!(store.applied_position(), before);
}

async fn setup_rf2_cel_fence_store(
    seed: u64,
    key: &Bytes,
) -> (
    SimCluster,
    strata_node::StrataNode<strata_sim::SimEnv>,
    strata_node::StrataNode<strata_sim::SimEnv>,
    Arc<ReplicaState>,
    PartitionDocumentStore,
) {
    let mut cluster = SimCluster::new(seed, Redundancy::MultiZone);
    let (n1, r1) = wire_node_replica(&mut cluster, "n1", "az-a").await;
    let (n2, r2) = wire_node_replica(&mut cluster, "n2", "az-b").await;
    let head = PartitionHead::initial(
        "p0",
        "n1",
        BTreeSet::from(["n1".to_owned(), "n2".to_owned()]),
        seed,
    )
    .expect("head");
    let token = create_head(n1.env().primary_store(), &head)
        .await
        .expect("create head");
    let mut owner = PartitionOwner::new("n1", head, token, r1).expect("owner");
    owner
        .recover_and_activate(n1.env())
        .await
        .expect("activate");
    let mut store = PartitionDocumentStore::open_recovered(owner, DocStoreConfig::default())
        .await
        .expect("open store");
    store
        .put(
            n1.env(),
            PutRequest {
                key: key.clone(),
                json: Bytes::from_static(br#"{"status":"pending"}"#),
                if_version: None,
                if_not_exists: true,
                idempotency_key: None,
                expiry: None,
            },
        )
        .await
        .expect("seed put");
    (cluster, n1, n2, r2, store)
}

#[tokio::test]
async fn patch_and_batch_precondition_cel_failure_confirms_read_authority_on_stale_owner() {
    let key = encode_tuple(&[
        KeyElement::String("doc".into()),
        KeyElement::String("k1".into()),
    ])
    .expect("encode key");
    let make_patch = || PatchRequest {
        key: key.clone(),
        ops: vec![PatchOp::Set {
            path: "/status".to_owned(),
            value: Bytes::from_static(br#""done""#),
        }],
        if_version: None,
        idempotency_key: None,
        return_document: false,
        expiry: None,
        precondition_cel: Some("doc.status == 'ready'".to_owned()),
    };

    // 1. Standalone Patch with failing precondition_cel MUST discover fence via confirm_read_authority.
    let (_c1, n1, n2, r2, mut store1) = setup_rf2_cel_fence_store(99, &key).await;
    r2.fence_epoch(n2.env().log_device().expect("log2"), Epoch(2))
        .await
        .expect("fence r2");
    let patch_err = store1
        .patch(n1.env(), make_patch())
        .await
        .expect_err("stale owner patch must fail");
    assert!(
        matches!(patch_err, DocError::Repl(ReplError::Fenced { .. })),
        "expected Fenced instead of ConditionFailed on stale owner Patch, got {patch_err:?}"
    );

    // 2. Batch with failing precondition_cel MUST also discover fence via confirm_read_authority.
    let (_c2, a1, a2, ra2, mut store2) = setup_rf2_cel_fence_store(100, &key).await;
    ra2.fence_epoch(a2.env().log_device().expect("log2"), Epoch(2))
        .await
        .expect("fence ra2");
    let batch_err = store2
        .batch(
            a1.env(),
            BatchRequest {
                ops: vec![BatchMutation::Patch(make_patch())],
                idempotency_key: None,
            },
        )
        .await
        .expect_err("stale owner batch must fail");
    assert!(
        matches!(batch_err, DocError::Repl(ReplError::Fenced { .. })),
        "expected Fenced instead of ConditionFailed on stale owner Batch, got {batch_err:?}"
    );
}
