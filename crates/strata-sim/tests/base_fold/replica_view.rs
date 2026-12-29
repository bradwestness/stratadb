//! I9 for eventual reads from a follower's committed journal and published base.

use std::{future::pending, sync::Mutex, time::Duration};

use strata_node::doc::{DocError, MAX_DOCUMENT_BYTES, ReplicaDocumentView};
use strata_node::repl::{AppendRequest, AppendResponse, HeartbeatOutcome};
use strata_node::sst::SstStoreError;
use strata_substrate::{DurabilityClass, LogEntry, LogError, LogPoint, ReplicaMeta};
use tokio::sync::Notify;

use super::*;

const ORIGINAL: &[u8] = br#"{"value":42}"#;
const UPDATED: &[u8] = br#"{"value":43}"#;

#[tokio::test]
async fn replica_refresh_reads_only_replacement_ssts_after_same_prefix_compaction() {
    let (env, mut owner, scope, _) = compaction::overlapping_base().await;
    let write = owner
        .put(&env, put(&key("unrelated"), ORIGINAL))
        .await
        .unwrap();
    let capture = owner.capture_fold().unwrap();
    let folded = capture.publish(&env).await.unwrap().unwrap();
    let (replica, follower) = copy_to_follower(owner.owner()).await;
    let log = follower.log_device().unwrap();
    confirm_commit(&replica, log, write.version.epoch, write.version.position).await;

    let view = ReplicaDocumentView::new(scope.generation(), replica).unwrap();
    let before = env.store.sst_reads();
    assert!(view.refresh_base(log, &env).await.unwrap());
    assert_eq!(env.store.sst_reads() - before, 3);

    let manifests = ManifestStore::new(&env, scope.clone()).unwrap();
    let mut compaction = manifests
        .reserve_compaction(owner.owner().head())
        .await
        .unwrap()
        .unwrap();
    let replacement = compaction.publish().await.unwrap();
    assert_eq!(
        replacement.current.applied_position,
        folded.current.applied_position
    );

    // A matching path with different reference metadata must be verified again.
    let mut changed = manifests.load().await.unwrap().unwrap();
    let unchanged = &mut changed.manifest.as_mut().unwrap().levels[0][0];
    let path = unchanged.path.clone();
    unchanged.content_sha256 = Some("0".repeat(64));
    replace_manifest(&env, &scope, changed).await;
    assert!(matches!(
        view.refresh_base(log, &env).await,
        Err(DocError::BaseStore(SstStoreError::ContentMismatch(actual))) if actual == path
    ));

    replace_manifest(&env, &scope, replacement).await;
    let before = env.store.sst_reads();
    assert!(view.refresh_base(log, &env).await.unwrap());
    assert_eq!(env.store.sst_reads() - before, 1);

    let removed = view.capture(log, &key("overlap")).await.unwrap().unwrap();
    assert_eq!(removed.position(), write.version.position);
    assert!(removed.resolve().await.unwrap().is_none());
    let kept = view.capture(log, &key("unrelated")).await.unwrap().unwrap();
    assert_eq!(
        kept.resolve().await.unwrap().unwrap().json.as_ref(),
        ORIGINAL
    );
}

#[tokio::test]
async fn replica_base_and_committed_suffix_match_full_journal_replay() {
    let (env, mut owner, scope) = open().await;
    let live_key = key("live");
    let removed_key = key("removed");
    let updated_key = key("updated");
    for key in [&live_key, &removed_key, &updated_key] {
        owner.put(&env, put(key, br#"{"value":42}"#)).await.unwrap();
    }
    let folded = owner
        .capture_fold()
        .unwrap()
        .publish(&env)
        .await
        .unwrap()
        .unwrap();
    let folded_at = folded.current.applied_position;
    owner
        .delete(
            &env,
            DeleteRequest {
                key: removed_key.clone(),
                if_version: None,
                idempotency_key: None,
            },
        )
        .await
        .unwrap();
    let updated = owner
        .put(&env, put(&updated_key, br#"{"value":43}"#))
        .await
        .unwrap();

    // Copy the entire durable journal before delivering its commit watermark.
    let (replica, follower) = copy_to_follower(owner.owner()).await;
    let log = follower.log_device().unwrap();
    let view = ReplicaDocumentView::new(scope.generation(), Arc::clone(&replica)).unwrap();
    let epoch = owner.owner().head().epoch;
    assert!(!view.refresh_base(log, &env).await.unwrap());
    assert!(!view.apply_page(log).await.unwrap());
    assert!(view.capture(log, &updated_key).await.unwrap().is_none());

    confirm_commit(&replica, log, epoch, folded_at).await;
    assert!(view.refresh_base(log, &env).await.unwrap());
    let before = view.capture(log, &updated_key).await.unwrap().unwrap();
    assert_eq!(before.position(), folded_at);
    assert_eq!(
        before.resolve().await.unwrap().unwrap().json.as_ref(),
        br#"{"value":42}"#
    );
    assert!(!view.apply_page(log).await.unwrap());

    confirm_commit(&replica, log, epoch, updated.version.position).await;
    assert!(view.apply_page(log).await.unwrap());
    let replay =
        PartitionDocumentStore::open_recovered(owner.into_owner(), DocStoreConfig::default())
            .await
            .unwrap();
    for key in [live_key, removed_key, updated_key, key("missing")] {
        let local = view.capture(log, &key).await.unwrap().unwrap();
        let journal = replay.capture_eventual(&key).unwrap();
        assert_eq!(local.position(), journal.position());
        assert_eq!(
            local.resolve().await.unwrap(),
            journal.resolve().await.unwrap()
        );
    }
}

#[tokio::test]
async fn owner_recovery_retries_while_a_follower_verifies_the_same_table() {
    let (env, mut owner, scope) = open().await;
    let key = key("table");
    let write = owner.put(&env, put(&key, ORIGINAL)).await.unwrap();
    owner
        .capture_fold()
        .unwrap()
        .publish(&env)
        .await
        .unwrap()
        .unwrap();
    let (replica, follower) = copy_to_follower(owner.owner()).await;
    let log = follower.log_device().unwrap();
    confirm_commit(&replica, log, write.version.epoch, write.version.position).await;

    let view = ReplicaDocumentView::new(scope.generation(), replica).unwrap();
    env.store.pause(Pause::HoldTableReadback);
    let refresh = view.refresh_base(log, &env);
    tokio::pin!(refresh);
    tokio::select! {
        biased;
        result = &mut refresh => panic!("refresh returned before the table read was held: {result:?}"),
        () = env.store.reached.notified() => {}
    }
    let restart = PartitionDocumentStore::open_recovered_with_overlay(
        owner.into_owner(),
        &env,
        DocStoreConfig::default(),
    );
    tokio::pin!(restart);
    tokio::select! {
        biased;
        result = &mut restart => panic!("owner recovery returned while readback was busy: {:?}", result.err()),
        () = env.store.readback_busy.notified() => {}
    }

    env.store.release.notify_one();
    assert!(refresh.await.unwrap());
    env.clock().world().advance(Duration::from_millis(100));
    let recovered = tokio::time::timeout(Duration::from_secs(2), restart)
        .await
        .unwrap()
        .unwrap();
    let read = recovered.capture_eventual(&key).unwrap();
    assert_eq!(read.position(), write.version.position);
    assert_eq!(
        read.resolve().await.unwrap().unwrap().json.as_ref(),
        ORIGINAL
    );
}

#[tokio::test]
async fn full_replica_overlay_reads_through_fixed_manifest_to_confirmed_suffix() {
    let (env, mut owner, scope) = open().await;
    let kept = key("kept");
    let updated = key("updated");
    let removed = key("removed");
    for key in [&kept, &updated, &removed] {
        owner.put(&env, put(key, ORIGINAL)).await.unwrap();
    }
    let fold = owner
        .capture_fold()
        .unwrap()
        .publish(&env)
        .await
        .unwrap()
        .unwrap();

    owner
        .put(&env, put(&key("intermediate"), ORIGINAL))
        .await
        .unwrap();
    let partial_fold = owner.capture_fold().unwrap();
    fill_overlay(&env, &mut owner).await;
    owner
        .delete(
            &env,
            DeleteRequest {
                key: removed.clone(),
                if_version: None,
                idempotency_key: None,
            },
        )
        .await
        .unwrap();
    let write = owner.put(&env, put(&updated, UPDATED)).await.unwrap();
    // Present in the local journal only. Get must stop at the confirmed write.
    owner.put(&env, put(&updated, ORIGINAL)).await.unwrap();

    let (replica, follower) = copy_to_follower(owner.owner()).await;
    let log = follower.log_device().unwrap();
    let view = ReplicaDocumentView::new(scope.generation(), Arc::clone(&replica)).unwrap();
    assert_replica_eventual_blocked(&view, &env, log, &kept, false).await;
    let version = write.version;
    confirm_commit(&replica, log, version.epoch, version.position).await;
    assert!(view.refresh_base(log, &env).await.unwrap());
    assert!(!view.refresh_base(log, &env).await.unwrap());
    while view.apply_page(log).await.unwrap() {}
    assert!(version.position > fold.current.applied_position);
    for (key, expected) in [
        (kept, Some(ORIGINAL)),
        (updated.clone(), Some(UPDATED)),
        (removed, None),
        (key("missing"), None),
    ] {
        let read = view.capture(log, &key).await.unwrap().unwrap();
        assert_eq!(read.position(), version.position);
        let row = read.resolve().await.unwrap();
        assert_eq!(row.as_ref().map(|doc| doc.json.as_ref()), expected);
        if expected == Some(UPDATED) {
            assert_eq!(row.unwrap().version, version);
        }
    }
    owner.put(&env, put(&updated, ORIGINAL)).await.unwrap();
    let interrupted = owner.owner().local_replica().last_entry().await.unwrap();
    let prefix = replica.snapshot_entries().await;
    let gate = InterruptAfterAppend {
        log,
        durable: Notify::new(),
        reads: Mutex::default(),
    };
    cancel_after_durable_append(&replica, &gate, interrupted.clone()).await;
    assert!(matches!(
        view.capture(log, &updated).await,
        Err(DocError::ReplicaSuffixUnavailable)
    ));
    assert_replica_eventual_blocked(&view, &env, log, &updated, true).await;
    // The worker must reconcile even when the overlay cannot admit another record.
    assert!(!view.apply_page(&gate).await.unwrap());
    assert_eq!(replica.commit_index().await, version.position);
    let mut recovered = replica.snapshot_entries().await;
    assert_eq!(
        recovered.remove(&interrupted.position),
        Some((interrupted.epoch, interrupted.payload))
    );
    assert_eq!(recovered, prefix);
    assert_eq!(
        *gate.reads.lock().unwrap(),
        [
            interrupted.position,
            LogPosition(interrupted.position.0 + 1)
        ]
    );
    let read = view.capture(log, &updated).await.unwrap().unwrap();
    assert_eq!(read.position(), version.position);
    assert_eq!(
        read.resolve().await.unwrap().unwrap().json.as_ref(),
        UPDATED
    );

    partial_fold.publish(&env).await.unwrap().unwrap();
    assert!(view.refresh_base(log, &env).await.unwrap());
    let read = view.capture(log, &updated).await.unwrap().unwrap();
    assert_eq!(read.position(), version.position);
    assert_eq!(
        read.resolve().await.unwrap().unwrap().json.as_ref(),
        UPDATED
    );
}

async fn assert_replica_eventual_blocked(
    view: &ReplicaDocumentView,
    env: &impl strata_substrate::Env,
    log: &impl LogDevice,
    key: &Bytes,
    expect_overflow: bool,
) {
    let scan = view
        .scan_eventual(env, log, &strata_node::doc::ScanRequest::default(), 0)
        .await;
    let gm = view
        .get_many_eventual(
            log,
            &strata_node::doc::GetManyRequest {
                keys: vec![key.clone()],
                filter_cel: None,
            },
            0,
        )
        .await;
    if expect_overflow {
        assert!(matches!(scan, Err(DocError::ReplicaSuffixUnavailable)));
        assert!(matches!(gm, Err(DocError::ReplicaSuffixUnavailable)));
    } else {
        assert!(scan.unwrap().is_none());
        assert!(gm.unwrap().is_none());
    }
}

async fn cancel_after_durable_append(
    replica: &ReplicaState,
    gate: &InterruptAfterAppend<'_, impl LogDevice>,
    entry: LogEntry,
) {
    let request = AppendRequest {
        partition_id: PARTITION.into(),
        epoch: entry.epoch,
        prev: replica.last_point().await,
        entries: vec![entry],
        leader_commit: replica.commit_index().await,
        catchup_target: None,
    };
    tokio::select! {
        biased;
        result = replica.handle_append(gate, &request) => panic!("append unexpectedly finished: {result:?}"),
        () = gate.durable.notified() => {}
    }
    assert_eq!(
        gate.log.read(request.entries[0].position, 1).await.unwrap(),
        request.entries
    );
}

struct InterruptAfterAppend<'a, L> {
    log: &'a L,
    durable: Notify,
    reads: Mutex<Vec<LogPosition>>,
}

impl<L: LogDevice> LogDevice for InterruptAfterAppend<'_, L> {
    fn durability(&self) -> DurabilityClass {
        self.log.durability()
    }

    async fn append(
        &self,
        truncate_after: Option<LogPosition>,
        entries: &[LogEntry],
    ) -> Result<(), LogError> {
        self.log.append(truncate_after, entries).await?;
        if entries.is_empty() {
            return Ok(());
        }
        self.durable.notify_one();
        pending().await
    }

    async fn reset(&self, base: LogPoint) -> Result<(), LogError> {
        self.log.reset(base).await
    }

    async fn read(&self, from: LogPosition, max: usize) -> Result<Vec<LogEntry>, LogError> {
        self.reads.lock().unwrap().push(from);
        self.log.read(from, max).await
    }

    async fn trim_before(&self, position: LogPosition) -> Result<(), LogError> {
        self.log.trim_before(position).await
    }

    async fn save_meta(&self, meta: &ReplicaMeta) -> Result<(), LogError> {
        self.log.save_meta(meta).await
    }

    async fn load_meta(&self) -> Result<Option<ReplicaMeta>, LogError> {
        self.log.load_meta().await
    }
}

async fn fill_overlay(env: &PausedEnv, owner: &mut PartitionDocumentStore) {
    let json = Bytes::from(format!(
        "{{\"value\":\"{}\"}}",
        "a".repeat(MAX_DOCUMENT_BYTES - 12)
    ));
    // Thirty-three maximum-size rows exceed the 64 MiB overlay cap.
    for n in 0..33 {
        owner
            .put(
                env,
                PutRequest {
                    json: json.clone(),
                    ..put(&key(&format!("large-{n}")), b"{}")
                },
            )
            .await
            .unwrap();
    }
}

async fn copy_to_follower(owner: &PartitionOwner) -> (Arc<ReplicaState>, SimEnv) {
    let follower_env = SimEnv::for_node(
        "follower",
        "b",
        97,
        &Arc::new(SimObjectStore::new(53, Redundancy::MultiZone)),
        true,
    );
    let log = follower_env.log_device().unwrap();
    let replica = Arc::new(ReplicaState::open(PARTITION, log).await.unwrap());
    let epoch = owner.head().epoch;
    let mut prev = LogPoint::default();
    loop {
        let entries = owner
            .local_replica()
            .entries_from(LogPosition(prev.position.0 + 1), 2)
            .await;
        let Some(last) = entries.last() else {
            return (replica, follower_env);
        };
        let next = LogPoint {
            position: last.position,
            epoch: last.epoch,
        };
        assert!(matches!(
            replica
                .handle_append(
                    log,
                    &AppendRequest {
                        partition_id: PARTITION.into(),
                        epoch,
                        prev,
                        entries,
                        leader_commit: LogPosition(0),
                        catchup_target: None,
                    }
                )
                .await
                .unwrap(),
            AppendResponse::Accepted { .. }
        ));
        prev = next;
    }
}

async fn confirm_commit(
    replica: &ReplicaState,
    log: &impl LogDevice,
    epoch: Epoch,
    position: LogPosition,
) {
    assert!(matches!(
        replica
            .handle_heartbeat(log, PARTITION, epoch, LogPoint { position, epoch })
            .await
            .unwrap(),
        HeartbeatOutcome::Ack { .. }
    ));
    assert_eq!(replica.commit_index().await, position);
}
