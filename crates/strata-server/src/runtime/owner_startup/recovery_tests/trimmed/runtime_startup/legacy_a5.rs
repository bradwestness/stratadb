use std::num::NonZeroUsize;
use strata_node::doc::ReclaimedJournalStartup;
use strata_node::repl::{DegradedSegment, decode_rpc, degraded_segment_path, encode_rpc};

use strata_substrate::{ByteRange, ChildObjectPage, Clock, Object, ObjectMeta, Redundancy, Stored};

use super::protected::protected_config;
use super::*;

#[path = "legacy_a5/quorum_reclaim.rs"]
mod quorum_reclaim;
#[path = "legacy_a5/reclaimed_shrink.rs"]
mod reclaimed_shrink;

#[tokio::test]
async fn legacy_a5_owner_restarts_with_an_acknowledged_expiration_after_the_fold() {
    assert_legacy_restart_after_reclaim(false).await;
}

#[tokio::test]
async fn protected_legacy_a5_owner_restarts_with_a_reclaimed_activation_barrier() {
    assert_legacy_restart_after_reclaim(true).await;
}

async fn assert_legacy_restart_after_reclaim(protected: bool) {
    let fixture = Fixture::legacy_a5().await;
    let dir = tempfile::tempdir().unwrap();
    let store = copy_store(&fixture, dir.path()).await;
    let (before, _) = load_head(&store, PARTITION).await.unwrap();
    let activation = &before.owner_history[&before.epoch.0];
    assert!(activation.first_position.unwrap() < fixture.cut.position);
    assert_eq!(before.epoch, fixture.expiration.epoch);
    assert_eq!(activation.last_position, Some(fixture.expiration.position));
    fixture
        .reclaim_bound_journal(&journal_path(dir.path(), OWNER))
        .await;

    let mut settings = config(dir.path(), OWNER);
    if protected {
        settings.network.protected_archive = Some(protected_config(&before));
    }
    let owner = RunningNode::start(settings).await.unwrap();
    let (after, _) = load_head(&store, PARTITION).await.unwrap();
    assert!(after.activated && after.degraded);
    assert_eq!(after.epoch, Epoch(before.epoch.0 + 1));
    assert_eq!(
        after.owner_history[&after.epoch.0].first_position,
        Some(LogPosition(fixture.expiration.position.0 + 1))
    );
    let mut reader = StrataDataClient::connect(owner.endpoint_uri())
        .await
        .unwrap();
    assert_reads_both_documents(&mut reader, &fixture).await;
    owner.shutdown().await.unwrap();
}

#[tokio::test]
async fn legacy_a5_expiration_requires_both_acknowledgment_and_matching_archive_bytes() {
    let fixture = Fixture::legacy_a5().await;
    for acknowledge in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let store = copy_store(&fixture, dir.path()).await;
        if acknowledge {
            replace_archived_expiration(&store, &fixture).await;
        } else {
            let (mut head, _) = load_head(&store, PARTITION).await.unwrap();
            head.owner_history
                .get_mut(&head.epoch.0)
                .unwrap()
                .last_position = Some(fixture.cut.position);
            store.delete(&head_path(PARTITION).unwrap()).await.unwrap();
            create_head(&store, &head).await.unwrap();
        }
        let before = load_head(&store, PARTITION).await.unwrap();
        fixture
            .reclaim_bound_journal(&journal_path(dir.path(), OWNER))
            .await;

        let Err(error) = RunningNode::start(config(dir.path(), OWNER)).await else {
            panic!("legacy A5 boot accepted invalid expiration evidence");
        };
        let expected = if acknowledge {
            "legacy A5 archive disagrees with retained expiration entry"
        } else {
            "legacy A5 owner history does not acknowledge expiration entry"
        };
        assert!(format!("{error:#}").contains(expected), "{error:#}");
        assert_eq!(load_head(&store, PARTITION).await.unwrap(), before);
        assert_not_admitted(&store, OWNER).await;
    }
}

async fn replace_archived_expiration(store: &impl ObjectStore, fixture: &Fixture) {
    let expiration = fixture.expiration;
    let path = degraded_segment_path(
        PARTITION,
        expiration.epoch,
        expiration.position,
        expiration.position,
    )
    .unwrap();
    let object = store.get(&path, None).await.unwrap();
    let mut segment: DegradedSegment = decode_rpc(&object.bytes).unwrap();
    let cut = fixture
        .env
        .log
        .read(fixture.cut.position, 1)
        .await
        .unwrap()
        .remove(0);
    segment.entries[0].payload = cut.payload;
    store
        .put(
            &path,
            encode_rpc(&segment).unwrap(),
            PutMode::Update(object.token),
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn legacy_a5_archive_preflight_allows_progress_past_the_total_io_deadline() {
    let fixture = degraded_fixture().await;
    let dir = tempfile::tempdir().unwrap();
    let env = fixture
        .reopen_without_activation(dir.path(), &fixture.context.encode())
        .await;
    let (head, _) = load_head(env.primary_store(), PARTITION).await.unwrap();
    let acknowledged = head.owner_history[&head.epoch.0].last_position.unwrap();
    let suffix = degraded_segment_path(
        PARTITION,
        head.epoch,
        LogPosition(acknowledged.0 + 1),
        LogPosition(acknowledged.0 + 1),
    )
    .unwrap();
    for offset in 1..=128 {
        let next = LogPosition(acknowledged.0 + offset);
        let path = degraded_segment_path(PARTITION, head.epoch, next, next).unwrap();
        env.store
            .put(&path, Bytes::new(), PutMode::Create)
            .await
            .unwrap();
    }
    let env = TestEnv {
        store: Arc::new(DelayedArchiveReads {
            inner: env.store,
            clock: Arc::clone(&env.clock),
            page_delay: Duration::from_secs(6),
            suffix,
        }),
        clock: env.clock,
        rng: env.rng,
        log: env.log,
        node: env.node,
        boot: env.boot,
        peer: env.peer,
    };
    let replica = ReplicaState::open(PARTITION, &env.log).await.unwrap();
    let proof = ReclaimedJournalStartup::prepare(&env, &replica)
        .await
        .unwrap()
        .unwrap();
    let start = env.clock.now();
    proof.install_for_owner(&env, &replica).await.unwrap();
    assert!(env.clock.now().0 - start.0 > 10_000_000_000);

    let future_epoch = Epoch(head.epoch.0 + 1);
    let next = LogPosition(acknowledged.0 + 129);
    let path = degraded_segment_path(PARTITION, future_epoch, next, next).unwrap();
    env.store
        .put(&path, Bytes::new(), PutMode::Create)
        .await
        .unwrap();
    let proof = ReclaimedJournalStartup::prepare(&env, &replica)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        proof.install_for_owner(&env, &replica).await,
        Err(DocError::Repl(ReplError::Fenced { promised_epoch })) if promised_epoch == future_epoch
    ));
}

struct DelayedArchiveReads {
    inner: Arc<MemoryObjectStore>,
    clock: Arc<ManualClock>,
    page_delay: Duration,
    suffix: ObjectPath,
}

impl ObjectStore for DelayedArchiveReads {
    fn redundancy(&self) -> Redundancy {
        self.inner.redundancy()
    }

    async fn get(&self, path: &ObjectPath, range: Option<ByteRange>) -> Result<Object, StoreError> {
        if path.as_str().starts_with("partitions/p0/degraded/") {
            assert!(
                path < &self.suffix,
                "preflight fetched an object beyond the cut"
            );
        }
        self.inner.get(path, range).await
    }

    async fn list(
        &self,
        prefix: Option<&ObjectPath>,
        start_after: Option<&ObjectPath>,
    ) -> Result<Vec<ObjectMeta>, StoreError> {
        if prefix.is_some_and(|path| path.as_str() == "partitions/p0/degraded") {
            // Simulate a recursive cloud LIST that waits for every provider page.
            self.clock.advance(self.page_delay * 3);
            tokio::task::yield_now().await;
        }
        self.inner.list(prefix, start_after).await
    }

    async fn list_child_objects_page(
        &self,
        prefix: &ObjectPath,
        continuation: Option<&str>,
        limit: NonZeroUsize,
    ) -> Result<ChildObjectPage, StoreError> {
        if prefix.as_str() == "partitions/p0/degraded" {
            self.clock.advance(self.page_delay);
            tokio::task::yield_now().await;
        }
        self.inner
            .list_child_objects_page(prefix, continuation, limit)
            .await
    }

    async fn head(&self, path: &ObjectPath) -> Result<ObjectMeta, StoreError> {
        self.inner.head(path).await
    }

    async fn put(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
    ) -> Result<Stored, StoreError> {
        self.inner.put(path, body, mode).await
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        self.inner.delete(path).await
    }
}

#[tokio::test]
async fn legacy_a5_owner_restarts_from_a_cut_covered_by_published_legacy_uploads() {
    let fixture = degraded_fixture().await;
    let dir = tempfile::tempdir().unwrap();
    let store = copy_store(&fixture, dir.path()).await;
    let (before, _) = load_head(&store, PARTITION).await.unwrap();
    fixture
        .reclaim_bound_journal(&journal_path(dir.path(), OWNER))
        .await;

    let owner = RunningNode::start(config(dir.path(), OWNER)).await.unwrap();
    let (head, _) = load_head(&store, PARTITION).await.unwrap();
    assert!(head.activated && head.degraded);
    assert_eq!(head.epoch, Epoch(before.epoch.0 + 1));
    let barrier = head.owner_history[&head.epoch.0].first_position.unwrap();
    let acknowledged = before.owner_history[&before.epoch.0].last_position.unwrap();
    assert_eq!(barrier, LogPosition(acknowledged.0 + 1));
    let legacy_barrier = degraded_segment_path(PARTITION, head.epoch, barrier, barrier).unwrap();
    assert!(store.head(&legacy_barrier).await.is_ok());

    let mut reader = StrataDataClient::connect(owner.endpoint_uri())
        .await
        .unwrap();
    assert_reads_both_documents(&mut reader, &fixture).await;
    let key = v1::TupleKey {
        components: vec![v1::KeyValue {
            value: Some(v1::key_value::Value::StringValue("after-restart".into())),
        }],
    };
    let keyspace = v1::KeyspaceRef {
        namespace: "default".into(),
        keyspace: "default".into(),
    };
    let written = reader
        .put(v1::PutRequest {
            keyspace: Some(keyspace.clone()),
            key: Some(key.clone()),
            json: Bytes::from_static(br#"{"value":2}"#),
            ..v1::PutRequest::default()
        })
        .await
        .unwrap()
        .into_inner()
        .version
        .unwrap();
    let (current, _) = load_head(&store, PARTITION).await.unwrap();
    assert_eq!(
        current.owner_history[&current.epoch.0].last_position,
        Some(LogPosition(written.position))
    );
    owner.shutdown().await.unwrap();

    let next = RunningNode::start(config(dir.path(), OWNER)).await.unwrap();
    let (restarted, _) = load_head(&store, PARTITION).await.unwrap();
    assert_eq!(restarted.epoch, Epoch(current.epoch.0 + 1));
    let barrier = restarted.owner_history[&restarted.epoch.0]
        .first_position
        .unwrap();
    assert_eq!(barrier, LogPosition(written.position + 1));
    let mut reader = StrataDataClient::connect(next.endpoint_uri())
        .await
        .unwrap();
    assert_reads_both_documents(&mut reader, &fixture).await;
    let document = reader
        .get(v1::GetRequest {
            keyspace: Some(keyspace),
            key: Some(key),
            consistency: v1::ReadConsistency::Eventual as i32,
            as_of_micros: None,
        })
        .await
        .unwrap()
        .into_inner()
        .document
        .unwrap();
    assert_eq!(document.version, Some(written));
    next.shutdown().await.unwrap();
}

#[tokio::test]
async fn legacy_a5_owner_requires_its_published_archive_prefix_before_boot_admission() {
    let fixture = degraded_fixture().await;
    let dir = tempfile::tempdir().unwrap();
    let store = copy_store(&fixture, dir.path()).await;
    let before = load_head(&store, PARTITION).await.unwrap();
    let prefix = ObjectPath::parse("partitions/p0/degraded").unwrap();
    let uploads = store.list(Some(&prefix), None).await.unwrap();
    assert_ne!(uploads, []);
    for upload in uploads {
        store.delete(&upload.path).await.unwrap();
    }
    fixture
        .reclaim_bound_journal(&journal_path(dir.path(), OWNER))
        .await;

    let Err(error) = RunningNode::start(config(dir.path(), OWNER)).await else {
        panic!("legacy A5 boot accepted a missing archive prefix");
    };
    assert!(format!("{error:#}").contains("legacy A5 archive has no published coverage"));
    assert_eq!(load_head(&store, PARTITION).await.unwrap(), before);
    assert_not_admitted(&store, OWNER).await;
}

#[tokio::test]
async fn legacy_a5_pending_shrink_can_reuse_identical_published_coverage() {
    let fixture = degraded_fixture().await;
    let source = fixture.env.primary_store();
    let prefix = ObjectPath::parse("partitions/p0/degraded").unwrap();
    let published = source.list(Some(&prefix), None).await.unwrap();
    assert_ne!(published, []);
    regrow_fixture(&fixture).await;
    let pending = stage_interrupted_shrink(&fixture).await;

    let dir = tempfile::tempdir().unwrap();
    let store = copy_store(&fixture, dir.path()).await;
    fixture
        .reclaim_bound_journal(&journal_path(dir.path(), OWNER))
        .await;
    let owner = RunningNode::start(config(dir.path(), OWNER)).await.unwrap();
    let (head, _) = load_head(&store, PARTITION).await.unwrap();
    assert!(head.activated && head.degraded && head.epoch > pending.epoch);
    let mut reader = StrataDataClient::connect(owner.endpoint_uri())
        .await
        .unwrap();
    assert_reads_both_documents(&mut reader, &fixture).await;
    for upload in &published {
        assert_eq!(
            store.get(&upload.path, None).await.unwrap().bytes,
            source.get(&upload.path, None).await.unwrap().bytes
        );
    }
    owner.shutdown().await.unwrap();

    let dir = tempfile::tempdir().unwrap();
    let store = copy_store(&fixture, dir.path()).await;
    let before = load_head(&store, PARTITION).await.unwrap();
    for upload in published {
        store.delete(&upload.path).await.unwrap();
    }
    fixture
        .reclaim_bound_journal(&journal_path(dir.path(), OWNER))
        .await;
    let Err(error) = RunningNode::start(config(dir.path(), OWNER)).await else {
        panic!("legacy A5 boot accepted an unpublished copy of the reclaimed prefix");
    };
    assert!(format!("{error:#}").contains("legacy A5 archive has no published coverage"));
    assert_eq!(load_head(&store, PARTITION).await.unwrap(), before);
    assert_not_admitted(&store, OWNER).await;
}

async fn stage_interrupted_shrink(fixture: &Fixture) -> PartitionHead {
    let env = &fixture.env;
    let store = env.primary_store();
    let (head, token) = load_head(store, PARTITION).await.unwrap();
    assert!(head.activated && !head.degraded);
    let pending = head
        .next_shrink_degraded(OWNER, head.write_nonce + 1)
        .unwrap();
    assert!(pending.prev_quorum.is_some());
    assert!(matches!(
        cas_update_head(store, &token, &pending).await.unwrap(),
        HeadCasOutcome::Committed { .. }
    ));
    let replica = ReplicaState::open(PARTITION, &env.log).await.unwrap();
    let prev = replica.last_point().await;
    let barrier = LogEntry {
        position: LogPosition(prev.position.0 + 1),
        epoch: pending.epoch,
        payload: LogRecord::Barrier {
            epoch: pending.epoch,
        }
        .encode()
        .unwrap(),
    };
    replica.fence_epoch(&env.log, pending.epoch).await.unwrap();
    replica
        .append_as_owner(
            &env.log,
            PARTITION,
            pending.epoch,
            prev,
            std::slice::from_ref(&barrier),
        )
        .await
        .unwrap();
    let entries = env.log.read(LogPosition(1), 10).await.unwrap();
    assert_eq!(entries.last(), Some(&barrier));
    let path =
        degraded_segment_path(PARTITION, pending.epoch, LogPosition(1), barrier.position).unwrap();
    let body = encode_rpc(&DegradedSegment {
        partition_id: PARTITION.to_owned(),
        epoch: pending.epoch,
        entries,
    })
    .unwrap();
    store.put(&path, body, PutMode::Create).await.unwrap();
    pending
}

async fn regrow_fixture(fixture: &Fixture) {
    let source = fixture.env.primary_store();
    let (head, token) = load_head(source, PARTITION).await.unwrap();
    let with_learner = head.next_add_learner(PEER, head.write_nonce + 1).unwrap();
    assert!(matches!(
        cas_update_head(source, &token, &with_learner)
            .await
            .unwrap(),
        HeadCasOutcome::Committed { .. }
    ));
    let (head, token) = load_head(source, PARTITION).await.unwrap();
    let regrowing = head
        .next_promote_regrow(PEER, head.write_nonce + 1)
        .unwrap();
    assert!(matches!(
        cas_update_head(source, &token, &regrowing).await.unwrap(),
        HeadCasOutcome::Committed { .. }
    ));
    let _ = activate(&fixture.env).await;
}

async fn degraded_fixture() -> Fixture {
    let fixture = Fixture::new(Duration::from_secs(301), false).await;
    shrink_fixture(&fixture).await;
    fixture
}

async fn shrink_fixture(fixture: &Fixture) {
    let store = fixture.env.primary_store();
    let (head, token) = load_head(store, PARTITION).await.unwrap();
    let shrunk = head
        .next_shrink_degraded(OWNER, head.write_nonce.wrapping_add(1))
        .unwrap();
    assert!(matches!(
        cas_update_head(store, &token, &shrunk).await.unwrap(),
        HeadCasOutcome::Committed { .. }
    ));
    let _owner = activate(&fixture.env).await;
}
