//! End-to-end deterministic simulation tests for `strata-node::repl`:
//! epoch recovery with activation barriers (`A4`), replica append/log-matching/truncation (`A1`, `A2`),
//! owner group commit (`A3`), degraded RF-1 upload-before-ack (`A5`), linearizable read-index reads (`I5`),
//! duplicate RPC idempotency, and stale-owner fencing (`I3`, `I4`).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use bytes::Bytes;
use strata_node::coord::{
    ArchiveFenceRef, CoordError, LivenessTracker, OwnerHistoryEntry, PartitionHead, PrevQuorumRef,
    StormGuard, TakeoverOutcome, attempt_takeover, cas_update_head, create_head,
    fence_local_promised_epoch, place_archive_fence,
};
use strata_node::repl::{
    AppendRequest, AppendResponse, DegradedSegment, LogRecord, MAX_ENTRIES_PER_RPC,
    MAX_LOG_RECORD_BYTES, METHOD_APPEND, METHOD_PROBE, METHOD_READ_INDEX, PartitionOwner,
    ProbeRequest, ProbeResponse, ReadIndexResponse, ReplError, ReplicaState, decode_rpc,
    degraded_segment_path, encode_rpc,
};
use strata_sim::{
    CommittedRecord, EpochConfig, FaultEvent, HistoryOracle, LogFaults, NetworkFaults,
    ObjectStoreFaults, PeerHandler, PeerResponseFuture, ProtocolOracle, ReadObservation,
    SimCluster, SimLogDevice,
};
use strata_substrate::{
    DurabilityClass, Env, Epoch, LogDevice, LogEntry, LogError, LogPoint, LogPosition, ObjectPath,
    ObjectStore, PutMode, Redundancy, ReplicaMeta, TransportError,
};
use tokio::sync::Notify;

struct ReplicaRpcHandler {
    replica: Arc<ReplicaState>,
    log: Arc<SimLogDevice>,
}

impl PeerHandler for ReplicaRpcHandler {
    fn handle(&self, _from_node: &str, method: &str, payload: Bytes) -> PeerResponseFuture<'_> {
        let method = method.to_owned();
        Box::pin(async move {
            self.replica
                .dispatch_rpc(self.log.as_ref(), &method, &payload)
                .await
        })
    }
}

async fn setup_rf2_cluster(
    seed: u64,
) -> (
    SimCluster,
    strata_node::StrataNode<strata_sim::SimEnv>,
    strata_node::StrataNode<strata_sim::SimEnv>,
    Arc<ReplicaState>,
    Arc<ReplicaState>,
    PartitionHead,
    strata_substrate::VersionToken,
) {
    let mut cluster = SimCluster::new(seed, Redundancy::MultiZone);
    let n1 = cluster
        .add_node("n1", "az-a", DurabilityClass::Node, None)
        .expect("n1");
    let n2 = cluster
        .add_node("n2", "az-b", DurabilityClass::Node, None)
        .expect("n2");

    let r1 = Arc::new(
        ReplicaState::open("p0", n1.env().log_device().expect("log1"))
            .await
            .expect("open r1"),
    );
    let r2 = Arc::new(
        ReplicaState::open("p0", n2.env().log_device().expect("log2"))
            .await
            .expect("open r2"),
    );

    let log1 = Arc::clone(n1.env().sim_log().expect("sim_log1"));
    let log2 = Arc::clone(n2.env().sim_log().expect("sim_log2"));
    cluster.network().set_handler(
        "n1",
        Arc::new(ReplicaRpcHandler {
            replica: Arc::clone(&r1),
            log: log1,
        }),
    );
    cluster.network().set_handler(
        "n2",
        Arc::new(ReplicaRpcHandler {
            replica: Arc::clone(&r2),
            log: log2,
        }),
    );

    let head = PartitionHead::initial(
        "p0",
        "n1",
        BTreeSet::from(["n1".to_owned(), "n2".to_owned()]),
        1,
    )
    .expect("initial head");
    let token = create_head(n1.env().primary_store(), &head)
        .await
        .expect("create head");
    (cluster, n1, n2, r1, r2, head, token)
}

#[tokio::test]
async fn rf2_activation_barrier_group_commit_and_read_index_satisfy_a1_to_a4_and_i1_to_i5() {
    let (_cluster, n1, _n2, r1, r2, head, token) = setup_rf2_cluster(701).await;
    let mut owner = PartitionOwner::new("n1", head.clone(), token, Arc::clone(&r1)).expect("owner");

    // A4: writes and read_index are refused before epoch barrier activation.
    assert!(matches!(
        owner
            .commit_batch(n1.env(), vec![Bytes::from_static(b"early")])
            .await,
        Err(ReplError::EpochNotActivated { epoch: Epoch(1) })
    ));
    assert!(matches!(
        owner.read_index(n1.env()).await,
        Err(ReplError::EpochNotActivated { epoch: Epoch(1) })
    ));

    // Recover and activate Epoch 1 -> commits Barrier at position 1.
    let barrier_pos = owner
        .recover_and_activate(n1.env())
        .await
        .expect("activate");
    assert_eq!(barrier_pos, LogPosition(1));
    assert!(owner.head().activated);
    assert_eq!(owner.commit_index(), LogPosition(1));

    // Owner group commit writes 3 entries in one batch -> positions 2, 3, 4.
    let batch = vec![
        Bytes::from_static(b"k1=v1"),
        Bytes::from_static(b"k2=v2"),
        Bytes::from_static(b"k3=v3"),
    ];
    let positions = owner
        .commit_batch(n1.env(), batch.clone())
        .await
        .expect("commit_batch");
    assert_eq!(
        positions,
        vec![LogPosition(2), LogPosition(3), LogPosition(4)]
    );
    assert_eq!(owner.commit_index(), LogPosition(4));

    // Linearizable read-index confirms position 4 via peer quorum (I5).
    let read_pos = owner.read_index(n1.env()).await.expect("read_index");
    assert_eq!(read_pos, LogPosition(4));

    // Both replicas have identical logs through position 4 (I3).
    let snap1 = r1.snapshot_entries().await;
    let snap2 = r2.snapshot_entries().await;
    assert_eq!(snap1, snap2);
    assert_eq!(snap1.len(), 4);
    assert_eq!(
        LogRecord::decode(&snap1[&LogPosition(1)].1).expect("decode barrier"),
        LogRecord::Barrier { epoch: Epoch(1) }
    );
    assert_eq!(
        LogRecord::decode(&snap1[&LogPosition(4)].1).expect("decode data"),
        LogRecord::Data {
            payload: Bytes::from_static(b"k3=v3")
        }
    );

    // Check against ProtocolOracle (A1-A4) & HistoryOracle (I1, I3, I4, I5).
    let mut proto = ProtocolOracle::default();
    proto.observe_promise("n1", Epoch(1)).expect("A1 n1");
    proto.observe_promise("n2", Epoch(1)).expect("A1 n2");
    proto
        .register_epoch(EpochConfig {
            epoch: Epoch(1),
            owner: "n1".to_owned(),
            replicas: BTreeSet::from(["n1".to_owned(), "n2".to_owned()]),
            degraded: false,
            archive_takeover_fence: None,
        })
        .expect("register");
    let mut prev = LogPoint::default();
    for pos in 1..=4_u64 {
        let pt = LogPoint {
            position: LogPosition(pos),
            epoch: Epoch(1),
        };
        proto.observe_replica_append("n1", prev, pt).expect("A2 n1");
        proto.observe_replica_append("n2", prev, pt).expect("A2 n2");
        prev = pt;
    }
    proto.observe_epoch_activated(Epoch(1)).expect("A4");
    proto.check_commit(Epoch(1), LogPosition(4)).expect("A3");

    let mut history = HistoryOracle::default();
    for (&pos, (epoch, payload)) in &snap1 {
        history
            .record_commit(CommittedRecord {
                position: pos,
                epoch: *epoch,
                owner: "n1".to_owned(),
                payload: payload.clone(),
                idempotency_key: None,
            })
            .expect("I3/I4");
        history.record_ack(pos, payload.clone());
    }
    history
        .check_read(ReadObservation {
            min_required_position: LogPosition(4),
            max_allowed_position: LogPosition(4),
            observed_position: read_pos,
        })
        .expect("I5");
    HistoryOracle::verify_replica_prefix_agreement(
        &BTreeMap::from([("n1".to_owned(), snap1), ("n2".to_owned(), snap2)]),
        LogPosition(4),
    )
    .expect("I3 replica agreement");
}

#[tokio::test]
async fn epoch_recovery_truncates_divergent_follower_tail_and_is_idempotent_under_duplicates() {
    let (mut cluster, n1, n2, _r1, r2, head, token) = setup_rf2_cluster(702).await;

    // Seed an uncommitted divergent Epoch-1 tail on follower n2 (pos 1, 2, 3) while n1 has pos 1.
    let shared_entry = LogEntry {
        position: LogPosition(1),
        epoch: Epoch(1),
        payload: LogRecord::Data {
            payload: Bytes::from_static(b"common-1"),
        }
        .encode()
        .expect("encode"),
    };
    let n1_log = n1.env().log_device().expect("log1");
    let n2_log = n2.env().log_device().expect("log2");
    n1_log
        .append(None, std::slice::from_ref(&shared_entry))
        .await
        .expect("n1 seed");
    n2_log
        .append(
            None,
            &[
                shared_entry.clone(),
                LogEntry {
                    position: LogPosition(2),
                    epoch: Epoch(1),
                    payload: LogRecord::Data {
                        payload: Bytes::from_static(b"stale-divergent-2"),
                    }
                    .encode()
                    .expect("encode"),
                },
            ],
        )
        .await
        .expect("n2 seed divergent");

    // Reopen ReplicaState instances so they recover seeded durable logs.
    let r1 = Arc::new(ReplicaState::open("p0", n1_log).await.expect("reopen r1"));
    let r2_reopened = Arc::new(ReplicaState::open("p0", n2_log).await.expect("reopen r2"));
    cluster.network().set_handler(
        "n2",
        Arc::new(ReplicaRpcHandler {
            replica: Arc::clone(&r2_reopened),
            log: Arc::clone(n2.env().sim_log().expect("sim_log2")),
        }),
    );

    // Move head to Epoch 2 owned by n1, and inject 100% duplicate RPC delivery on SimNetwork!
    let epoch2_head = PartitionHead {
        epoch: Epoch(2),
        revision: 2,
        owner_history: BTreeMap::from([
            (1, OwnerHistoryEntry::new(Epoch(1), "n1")),
            (2, OwnerHistoryEntry::new(Epoch(2), "n1")),
        ]),
        ..head
    };
    let token2 =
        match strata_node::coord::cas_update_head(n1.env().primary_store(), &token, &epoch2_head)
            .await
            .expect("cas e2")
        {
            strata_node::coord::HeadCasOutcome::Committed { token, .. } => token,
            strata_node::coord::HeadCasOutcome::Conflict { .. } => panic!("unexpected conflict"),
        };

    cluster.apply_fault(&FaultEvent::SetNetworkFaults {
        faults: NetworkFaults {
            duplicate_prob: 1.0,
            ..NetworkFaults::default()
        },
    });

    let mut owner = PartitionOwner::new("n1", epoch2_head, token2, Arc::clone(&r1)).expect("owner");
    // Recovery probes n2, sees n2 has (epoch 1, pos 2) > (epoch 1, pos 1), adopts pos 2,
    // appends Epoch-2 Barrier at pos 3, and replicates idempotently under duplicate RPCs!
    let barrier_pos = owner
        .recover_and_activate(n1.env())
        .await
        .expect("activate");
    assert_eq!(barrier_pos, LogPosition(3));

    let positions = owner
        .commit_batch(n1.env(), vec![Bytes::from_static(b"after-recovery")])
        .await
        .expect("commit");
    assert_eq!(positions, vec![LogPosition(4)]);

    let snap1 = r1.snapshot_entries().await;
    let snap2 = r2_reopened.snapshot_entries().await;
    assert_eq!(snap1, snap2);
    assert_eq!(snap1.len(), 4);
    let _ = r2;
}

#[tokio::test]
async fn stale_owner_is_fenced_on_write_and_read_index_after_epoch_2_takeover() {
    let (_cluster, n1, n2, r1, r2, head, token) = setup_rf2_cluster(703).await;
    let mut owner1 = PartitionOwner::new("n1", head, token, Arc::clone(&r1)).expect("owner1");
    owner1
        .recover_and_activate(n1.env())
        .await
        .expect("activate e1");
    owner1
        .commit_batch(n1.env(), vec![Bytes::from_static(b"e1-write")])
        .await
        .expect("e1 write");

    // Simulate n2 promising Epoch 2 (e.g., during failover takeover).
    r2.fence_epoch(n2.env().log_device().expect("log2"), Epoch(2))
        .await
        .expect("n2 promises epoch 2");

    // Stale owner1 read_index MUST be fenced and step down (I5).
    assert!(matches!(
        owner1.read_index(n1.env()).await,
        Err(ReplError::Fenced {
            promised_epoch: Epoch(2)
        })
    ));
    assert!(owner1.is_stepped_down());

    // Any subsequent write from stepped-down owner1 is immediately rejected (I4).
    assert!(matches!(
        owner1
            .commit_batch(n1.env(), vec![Bytes::from_static(b"stale-write")])
            .await,
        Err(ReplError::SteppedDown)
    ));
}

#[tokio::test]
async fn degraded_rf1_requires_matching_epoch_object_store_upload_before_ack() {
    let mut cluster = SimCluster::new(704, Redundancy::MultiZone);
    let n1 = cluster
        .add_node("n1", "az-a", DurabilityClass::Node, None)
        .expect("n1");
    let r1 = Arc::new(
        ReplicaState::open("p0", n1.env().log_device().expect("log1"))
            .await
            .expect("open r1"),
    );

    let head = PartitionHead::initial("p0", "n1", BTreeSet::from(["n1".to_owned()]), 1)
        .expect("degraded head");
    assert!(head.degraded);
    let token = create_head(n1.env().primary_store(), &head)
        .await
        .expect("create");

    let mut owner = PartitionOwner::new("n1", head, token, Arc::clone(&r1)).expect("owner");
    let barrier_pos = owner
        .recover_and_activate(n1.env())
        .await
        .expect("degraded activate");
    assert_eq!(barrier_pos, LogPosition(1));

    // Verify barrier segment was uploaded to object storage (A5).
    let barrier_seg =
        degraded_segment_path("p0", Epoch(1), LogPosition(1), LogPosition(1)).expect("path");
    cluster
        .store()
        .head(&barrier_seg)
        .await
        .expect("barrier segment exists in object store");

    // Outage blocks degraded commit BEFORE advancing commit_index (RPO 0 / A5).
    cluster.apply_fault(&FaultEvent::SetObjectStoreFaults {
        faults: ObjectStoreFaults {
            outage: true,
            ..ObjectStoreFaults::default()
        },
    });
    assert!(matches!(
        owner
            .commit_batch(n1.env(), vec![Bytes::from_static(b"blocked-by-outage")])
            .await,
        Err(ReplError::QuorumFailed { .. })
    ));
    assert_eq!(owner.commit_index(), LogPosition(1));

    // Heal outage -> next degraded write uploads and commits cleanly without skipping pos 2.
    cluster.apply_fault(&FaultEvent::HealAll);
    let positions = owner
        .commit_batch(n1.env(), vec![Bytes::from_static(b"after-heal")])
        .await
        .expect("degraded write after heal");
    let pos = positions[0];
    assert_eq!(pos, LogPosition(2));
    assert_eq!(owner.commit_index(), pos);
    let seg_path = degraded_segment_path("p0", Epoch(1), pos, pos).expect("path");
    let seg_obj = cluster
        .store()
        .get(&seg_path, None)
        .await
        .expect("degraded data segment uploaded to object store");
    let seg: DegradedSegment = decode_rpc(&seg_obj.bytes).expect("decode degraded segment");
    assert_eq!(seg.entries.len(), 1);
    assert_eq!(seg.entries[0].position, LogPosition(2));

    // Degraded read_index verifies head ownership in object store (I5).
    assert_eq!(owner.read_index(n1.env()).await.expect("read_index"), pos);
}

fn make_entries(range: std::ops::RangeInclusive<u64>, epoch: Epoch, prefix: &str) -> Vec<LogEntry> {
    range
        .map(|pos| LogEntry {
            position: LogPosition(pos),
            epoch,
            payload: LogRecord::Data {
                payload: Bytes::from(format!("{prefix}-{pos}")),
            }
            .encode()
            .expect("encode"),
        })
        .collect()
}

#[tokio::test]
async fn append_response_reports_max_verified_and_truncates_divergent_tail_across_chunks() {
    let (cluster, n1, n2, _r1, _r2, head, token) = setup_rf2_cluster(705).await;
    let n1_log = n1.env().log_device().expect("log1");
    let n2_log = n2.env().log_device().expect("log2");

    // Seed common prefix 1..=4096 in Epoch 1 on both nodes, plus a divergent Epoch-1 tail
    // at 4097..=4100 on n2 and Epoch-2 entries at 4097..=4100 on n1.
    let prefix = make_entries(1..=(MAX_ENTRIES_PER_RPC as u64), Epoch(1), "shared");
    n1_log.append(None, &prefix).await.expect("n1 prefix");
    n2_log.append(None, &prefix).await.expect("n2 prefix");

    let n2_divergent = make_entries(4097..=4100, Epoch(1), "stale-e1");
    let mut n1_e2 = vec![LogEntry {
        position: LogPosition(4097),
        epoch: Epoch(2),
        payload: LogRecord::Barrier { epoch: Epoch(2) }
            .encode()
            .expect("encode"),
    }];
    n1_e2.extend(make_entries(4098..=4100, Epoch(2), "new-e2"));
    n2_log.append(None, &n2_divergent).await.expect("n2 tail");
    n1_log.append(None, &n1_e2).await.expect("n1 e2 tail");

    let r1 = Arc::new(ReplicaState::open("p0", n1_log).await.expect("open r1"));
    let r2 = Arc::new(ReplicaState::open("p0", n2_log).await.expect("open r2"));

    // Direct check: empty heartbeat and prefix append MUST return max_verified, NOT 4100.
    let heartbeat_resp = r2
        .handle_append(
            n2_log,
            &AppendRequest {
                partition_id: "p0".to_owned(),
                epoch: Epoch(2),
                prev: LogPoint::default(),
                entries: Vec::new(),
                leader_commit: LogPosition(0),
                catchup_target: None,
            },
        )
        .await
        .expect("heartbeat");
    assert_eq!(
        heartbeat_resp,
        AppendResponse::Accepted {
            promised_epoch: Epoch(2),
            durable_position: LogPosition(0),
        }
    );

    let prefix_resp = r2
        .handle_append(
            n2_log,
            &AppendRequest {
                partition_id: "p0".to_owned(),
                epoch: Epoch(2),
                prev: LogPoint::default(),
                entries: prefix,
                leader_commit: LogPosition(0),
                catchup_target: None,
            },
        )
        .await
        .expect("prefix");
    assert_eq!(
        prefix_resp,
        AppendResponse::Accepted {
            promised_epoch: Epoch(2),
            durable_position: LogPosition(MAX_ENTRIES_PER_RPC as u64),
        }
    );

    cluster.network().set_handler(
        "n2",
        Arc::new(ReplicaRpcHandler {
            replica: Arc::clone(&r2),
            log: Arc::clone(n2.env().sim_log().expect("sim_log2")),
        }),
    );

    let epoch2_head = PartitionHead {
        epoch: Epoch(2),
        revision: 2,
        activated: true,
        owner_history: BTreeMap::from([
            (1, OwnerHistoryEntry::new(Epoch(1), "n1")),
            (2, OwnerHistoryEntry::new(Epoch(2), "n1")),
        ]),
        ..head
    };
    let token2 = match cas_update_head(n1.env().primary_store(), &token, &epoch2_head)
        .await
        .expect("cas e2")
    {
        strata_node::coord::HeadCasOutcome::Committed { token, .. } => token,
        strata_node::coord::HeadCasOutcome::Conflict { .. } => panic!("unexpected conflict"),
    };

    let mut owner = PartitionOwner::new("n1", epoch2_head, token2, Arc::clone(&r1)).expect("owner");
    assert_eq!(
        owner
            .recover_and_activate(n1.env())
            .await
            .expect("rehydrate e2"),
        LogPosition(4100)
    );
    assert_eq!(r1.snapshot_entries().await, r2.snapshot_entries().await);
}

#[tokio::test]
async fn probe_peer_paginates_logs_exceeding_max_entries_per_rpc_during_recovery() {
    let (cluster, n1, n2, _r1, _r2, head, token) = setup_rf2_cluster(706).await;
    let n1_log = n1.env().log_device().expect("log1");
    let n2_log = n2.env().log_device().expect("log2");

    let mut all_entries = Vec::with_capacity(4105);
    for pos in 1..=4105_u64 {
        all_entries.push(LogEntry {
            position: LogPosition(pos),
            epoch: Epoch(1),
            payload: LogRecord::Data {
                payload: Bytes::from(format!("v-{pos}")),
            }
            .encode()
            .expect("encode"),
        });
    }
    n1_log
        .append(None, &all_entries[..4100])
        .await
        .expect("n1 seed");
    n2_log.append(None, &all_entries).await.expect("n2 seed");

    let r1 = Arc::new(ReplicaState::open("p0", n1_log).await.expect("open r1"));
    let r2 = Arc::new(ReplicaState::open("p0", n2_log).await.expect("open r2"));
    cluster.network().set_handler(
        "n2",
        Arc::new(ReplicaRpcHandler {
            replica: Arc::clone(&r2),
            log: Arc::clone(n2.env().sim_log().expect("sim_log2")),
        }),
    );

    let epoch2_head = PartitionHead {
        epoch: Epoch(2),
        revision: 2,
        owner_history: BTreeMap::from([
            (1, OwnerHistoryEntry::new(Epoch(1), "n1")),
            (2, OwnerHistoryEntry::new(Epoch(2), "n1")),
        ]),
        ..head
    };
    let token2 = match cas_update_head(n1.env().primary_store(), &token, &epoch2_head)
        .await
        .expect("cas e2")
    {
        strata_node::coord::HeadCasOutcome::Committed { token, .. } => token,
        strata_node::coord::HeadCasOutcome::Conflict { .. } => panic!("unexpected conflict"),
    };

    let mut owner = PartitionOwner::new("n1", epoch2_head, token2, Arc::clone(&r1)).expect("owner");
    let barrier_pos = owner
        .recover_and_activate(n1.env())
        .await
        .expect("activate e2");
    assert_eq!(barrier_pos, LogPosition(4106));

    let snap1 = r1.snapshot_entries().await;
    let snap2 = r2.snapshot_entries().await;
    assert_eq!(snap1, snap2);
    assert_eq!(snap1.len(), 4106);
    assert_eq!(
        LogRecord::decode(&snap1[&LogPosition(4105)].1).expect("decode 4105"),
        LogRecord::Data {
            payload: Bytes::from_static(b"v-4105")
        }
    );
}

#[tokio::test]
async fn degraded_rf1_uploads_previously_unuploaded_local_entries_without_gaps() {
    let mut cluster = SimCluster::new(707, Redundancy::MultiZone);
    let n1 = cluster
        .add_node("n1", "az-a", DurabilityClass::Node, None)
        .expect("n1");
    let r1 = Arc::new(
        ReplicaState::open("p0", n1.env().log_device().expect("log1"))
            .await
            .expect("open r1"),
    );

    let head = PartitionHead::initial("p0", "n1", BTreeSet::from(["n1".to_owned()]), 1)
        .expect("degraded head");
    let token = create_head(n1.env().primary_store(), &head)
        .await
        .expect("create");

    let mut owner = PartitionOwner::new("n1", head, token, Arc::clone(&r1)).expect("owner");
    assert_eq!(
        owner
            .recover_and_activate(n1.env())
            .await
            .expect("activate"),
        LogPosition(1)
    );

    // Simulate a previous local append at pos 2 whose object-store PUT failed before upload
    // watermark advanced (e.g., transient store failure mid-commit).
    let unuploaded = LogEntry {
        position: LogPosition(2),
        epoch: Epoch(1),
        payload: LogRecord::Data {
            payload: Bytes::from_static(b"unuploaded-pos-2"),
        }
        .encode()
        .expect("encode"),
    };
    r1.append_as_owner(
        n1.env().log_device().expect("log1"),
        "p0",
        Epoch(1),
        LogPoint {
            position: LogPosition(1),
            epoch: Epoch(1),
        },
        std::slice::from_ref(&unuploaded),
    )
    .await
    .expect("local append pos 2");

    // Next commit_batch appends pos 3 and MUST upload BOTH pos 2 and pos 3 before advancing commit_index.
    let positions = owner
        .commit_batch(n1.env(), vec![Bytes::from_static(b"pos-3")])
        .await
        .expect("commit pos 3");
    assert_eq!(positions, vec![LogPosition(3)]);
    assert_eq!(owner.commit_index(), LogPosition(3));

    let seg_path =
        degraded_segment_path("p0", Epoch(1), LogPosition(2), LogPosition(3)).expect("path");
    let obj = cluster
        .store()
        .get(&seg_path, None)
        .await
        .expect("contiguous segment covering 2..=3 must exist");
    let seg: DegradedSegment = decode_rpc(&obj.bytes).expect("decode segment");
    assert_eq!(seg.entries.len(), 2);
    assert_eq!(seg.entries[0].position, LogPosition(2));
    assert_eq!(seg.entries[1].position, LogPosition(3));
}

#[tokio::test]
async fn degraded_rf1_fenced_by_a6_archive_takeover_and_rejects_mismatched_existing_segment() {
    let mut cluster = SimCluster::new(708, Redundancy::MultiZone);
    let n1 = cluster
        .add_node("n1", "az-a", DurabilityClass::Node, None)
        .expect("n1");
    let n2 = cluster
        .add_node("n2", "az-b", DurabilityClass::Node, None)
        .expect("n2");
    let r1 = Arc::new(
        ReplicaState::open("p0", n1.env().log_device().expect("log1"))
            .await
            .expect("open r1"),
    );

    let head = PartitionHead::initial("p0", "n1", BTreeSet::from(["n1".to_owned()]), 1)
        .expect("degraded head");
    let token = create_head(n1.env().primary_store(), &head)
        .await
        .expect("create");

    let mut owner1 = PartitionOwner::new("n1", head, token, Arc::clone(&r1)).expect("owner1");
    owner1
        .recover_and_activate(n1.env())
        .await
        .expect("activate");

    // Case 1: Pre-populated mismatched object at degraded segment path MUST fence owner1.
    let conflict_path =
        degraded_segment_path("p0", Epoch(1), LogPosition(2), LogPosition(2)).expect("path");
    cluster
        .store()
        .put(
            &conflict_path,
            Bytes::from_static(b"foreign-conflicting-bytes"),
            PutMode::Create,
        )
        .await
        .expect("seed conflicting object");
    assert!(matches!(
        owner1
            .commit_batch(n1.env(), vec![Bytes::from_static(b"w2")])
            .await,
        Err(ReplError::Fenced { .. })
    ));
    assert!(owner1.is_stepped_down());
    assert_eq!(owner1.commit_index(), LogPosition(1));
    cluster.store().delete(&conflict_path).await.expect("clean");

    // Case 2: Placing an A6 archive fence alone fences stale owner1 BEFORE head CAS completes.
    let mut owner1_b = PartitionOwner::new(
        "n1",
        owner1.head().clone(),
        owner1.head_token().clone(),
        Arc::clone(&r1),
    )
    .expect("owner1_b");
    owner1_b
        .recover_and_activate(n1.env())
        .await
        .expect("rehydrate");
    let fence = ArchiveFenceRef {
        survivor_node: "n1".to_owned(),
        next_seq: 3,
    };
    place_archive_fence(n2.env().primary_store(), "p0", &fence, "n2", Epoch(2))
        .await
        .expect("place fence");
    assert!(matches!(
        owner1_b
            .commit_batch(n1.env(), vec![Bytes::from_static(b"after-fence")])
            .await,
        Err(ReplError::Fenced {
            promised_epoch: Epoch(2)
        })
    ));
    assert!(owner1_b.is_stepped_down());

    // Case 3: Full A6 takeover via coord::attempt_takeover fences degraded read_index as well.
    let mut tracker = LivenessTracker::new(Duration::from_secs(15));
    let mut guard = StormGuard::default();
    attempt_takeover(
        n2.env(),
        "n2",
        "p0",
        &mut tracker,
        &mut guard,
        Duration::ZERO,
        Some(fence),
    )
    .await
    .expect("takeover");

    let mut owner1_c = PartitionOwner::new(
        "n1",
        owner1.head().clone(),
        owner1.head_token().clone(),
        Arc::clone(&r1),
    )
    .expect("owner1_c");
    assert!(matches!(
        owner1_c.recover_and_activate(n1.env()).await,
        Err(ReplError::Fenced {
            promised_epoch: Epoch(2)
        })
    ));
    assert!(owner1_c.is_stepped_down());
}

#[tokio::test]
async fn replica_syncs_durable_promised_epoch_updated_externally_via_log_device() {
    let (_cluster, _n1, n2, _r1, r2, _head, _token) = setup_rf2_cluster(709).await;
    let log2 = n2.env().log_device().expect("log2");

    assert_eq!(r2.fence_epoch(log2, Epoch(1)).await.expect("e1"), Epoch(1));
    // External durable fence via coord::fence_local_promised_epoch (bypassing ReplicaState).
    fence_local_promised_epoch(n2.env(), Epoch(3))
        .await
        .expect("external fence e3");

    // ReplicaState MUST observe Epoch 3 from LogDevice::load_meta and never regress to Epoch 2.
    assert_eq!(r2.fence_epoch(log2, Epoch(2)).await.expect("e2"), Epoch(3));
    assert_eq!(
        r2.handle_append(
            log2,
            &AppendRequest {
                partition_id: "p0".to_owned(),
                epoch: Epoch(2),
                prev: LogPoint::default(),
                entries: Vec::new(),
                leader_commit: LogPosition(0),
                catchup_target: None,
            },
        )
        .await
        .expect("append"),
        AppendResponse::Fenced {
            promised_epoch: Epoch(3)
        }
    );
    assert_eq!(
        r2.handle_probe(
            log2,
            &strata_node::repl::ProbeRequest {
                partition_id: "p0".to_owned(),
                epoch: Epoch(2),
                entries_after: LogPosition(0),
                max_entries: 16,
            },
        )
        .await
        .expect("probe"),
        ProbeResponse::Fenced {
            promised_epoch: Epoch(3)
        }
    );
    assert_eq!(
        r2.handle_read_index(
            log2,
            &strata_node::repl::ReadIndexRequest {
                partition_id: "p0".to_owned(),
                epoch: Epoch(2),
                read_index: LogPosition(0),
            },
        )
        .await
        .expect("read_index"),
        ReadIndexResponse::Fenced {
            promised_epoch: Epoch(3)
        }
    );
}

#[tokio::test]
async fn restarted_owner_rehydrates_commit_index_and_refuses_wiped_activated_epoch() {
    let (_cluster, n1, _n2, r1, _r2, head, token) = setup_rf2_cluster(710).await;
    let mut owner1 = PartitionOwner::new("n1", head, token, Arc::clone(&r1)).expect("owner1");
    owner1
        .recover_and_activate(n1.env())
        .await
        .expect("activate");
    owner1
        .commit_batch(
            n1.env(),
            vec![
                Bytes::from_static(b"a"),
                Bytes::from_static(b"b"),
                Bytes::from_static(b"c"),
            ],
        )
        .await
        .expect("commit");
    assert_eq!(owner1.commit_index(), LogPosition(4));

    // Simulate process restart on already-activated head (volatile commit_index resets to 0).
    let r1_reopened = Arc::new(
        ReplicaState::open("p0", n1.env().log_device().expect("log1"))
            .await
            .expect("reopen r1"),
    );
    let mut restarted = PartitionOwner::new(
        "n1",
        owner1.head().clone(),
        owner1.head_token().clone(),
        Arc::clone(&r1_reopened),
    )
    .expect("restarted");

    // Must refuse read_index and commit_batch before rehydration (no stale read_index = 0).
    assert!(matches!(
        restarted.read_index(n1.env()).await,
        Err(ReplError::EpochNotActivated { epoch: Epoch(1) })
    ));
    assert!(matches!(
        restarted
            .commit_batch(n1.env(), vec![Bytes::from_static(b"early")])
            .await,
        Err(ReplError::EpochNotActivated { epoch: Epoch(1) })
    ));

    // Rehydration recovers commit_index = 4 and restores linearizable reads (I5).
    assert_eq!(
        restarted
            .recover_and_activate(n1.env())
            .await
            .expect("rehydrate"),
        LogPosition(4)
    );
    assert_eq!(
        restarted.read_index(n1.env()).await.expect("read_index"),
        LogPosition(4)
    );

    // Degraded RF-1 restart with wiped local disk MUST fail rather than overwrite same-epoch pos 1.
    let mut wiped_cluster = SimCluster::new(711, Redundancy::MultiZone);
    let solo = wiped_cluster
        .add_node("n1", "az-a", DurabilityClass::Node, None)
        .expect("solo");
    let empty_r = Arc::new(
        ReplicaState::open("p0", solo.env().log_device().expect("log"))
            .await
            .expect("open"),
    );
    let mut degraded_head =
        PartitionHead::initial("p0", "n1", BTreeSet::from(["n1".to_owned()]), 1).expect("head");
    degraded_head.activated = true;
    let tok = create_head(solo.env().primary_store(), &degraded_head)
        .await
        .expect("create");
    let mut wiped_owner = PartitionOwner::new("n1", degraded_head, tok, empty_r).expect("owner");
    assert!(matches!(
        wiped_owner.recover_and_activate(solo.env()).await,
        Err(ReplError::InvalidRequest(_))
    ));
}

#[tokio::test]
async fn owner_steps_down_on_local_fence_and_read_index_checks_local_promised_epoch() {
    let (_cluster, n1, _n2, r1, _r2, head, token) = setup_rf2_cluster(712).await;
    let mut owner1 = PartitionOwner::new("n1", head, token, Arc::clone(&r1)).expect("owner1");
    owner1
        .recover_and_activate(n1.env())
        .await
        .expect("activate");
    owner1
        .commit_batch(n1.env(), vec![Bytes::from_static(b"ok")])
        .await
        .expect("write");

    // Fence ONLY n1's local log (n2 stays at Epoch 1).
    fence_local_promised_epoch(n1.env(), Epoch(2))
        .await
        .expect("local fence");

    // read_index MUST detect local promised_epoch = 2 and step down immediately (A1/I5).
    assert!(matches!(
        owner1.read_index(n1.env()).await,
        Err(ReplError::Fenced {
            promised_epoch: Epoch(2)
        })
    ));
    assert!(owner1.is_stepped_down());
}

#[tokio::test]
async fn large_documents_replicate_and_probe_within_rpc_budget_and_oversized_rejected_pre_append() {
    let (cluster, n1, _n2, r1, r2, head, token) = setup_rf2_cluster(713).await;
    let mut owner = PartitionOwner::new("n1", head.clone(), token, Arc::clone(&r1)).expect("owner");
    owner
        .recover_and_activate(n1.env())
        .await
        .expect("activate");

    // Oversized payload (> MAX_LOG_RECORD_BYTES) MUST be rejected BEFORE appending locally.
    let before_tip = r1.last_point().await;
    let huge = Bytes::from(vec![0xFF; MAX_LOG_RECORD_BYTES + 1]);
    assert!(matches!(
        owner.commit_batch(n1.env(), vec![huge]).await,
        Err(ReplError::Codec(_))
    ));
    assert_eq!(r1.last_point().await, before_tip);

    // Commit eight 2 MiB documents (16 MiB raw > MAX_REPL_RPC_BYTES combined in base64).
    let two_mib = Bytes::from(vec![0xAB; 2 * 1024 * 1024]);
    for _ in 0..8 {
        owner
            .commit_batch(n1.env(), vec![two_mib.clone()])
            .await
            .expect("2 MiB write succeeds");
    }
    assert_eq!(owner.commit_index(), LogPosition(9));
    assert_eq!(r1.snapshot_entries().await, r2.snapshot_entries().await);

    // Wipe n1's log and recover Epoch 2 from n2 via byte-budgeted paginated Probe RPCs!
    let n1_log = n1.env().log_device().expect("log1");
    n1_log.reset(LogPoint::default()).await.expect("reset n1");
    let r1_fresh = Arc::new(ReplicaState::open("p0", n1_log).await.expect("open fresh"));
    cluster.network().set_handler(
        "n1",
        Arc::new(ReplicaRpcHandler {
            replica: Arc::clone(&r1_fresh),
            log: Arc::clone(n1.env().sim_log().expect("sim_log1")),
        }),
    );

    let e2_head = PartitionHead {
        epoch: Epoch(2),
        revision: owner.head().revision + 1,
        activated: false,
        owner_history: BTreeMap::from([
            (1, OwnerHistoryEntry::new(Epoch(1), "n1")),
            (2, OwnerHistoryEntry::new(Epoch(2), "n1")),
        ]),
        ..owner.head().clone()
    };
    let e2_tok = match cas_update_head(n1.env().primary_store(), owner.head_token(), &e2_head)
        .await
        .expect("cas e2")
    {
        strata_node::coord::HeadCasOutcome::Committed { token, .. } => token,
        strata_node::coord::HeadCasOutcome::Conflict { .. } => panic!("unexpected conflict"),
    };

    let mut owner2 =
        PartitionOwner::new("n1", e2_head, e2_tok, Arc::clone(&r1_fresh)).expect("owner2");
    assert_eq!(
        owner2
            .recover_and_activate(n1.env())
            .await
            .expect("byte-paginated recovery succeeds"),
        LogPosition(10)
    );
    assert_eq!(
        r1_fresh.snapshot_entries().await,
        r2.snapshot_entries().await
    );
}

#[tokio::test]
async fn recover_and_activate_retry_after_indeterminate_cas_does_not_step_down_or_duplicate_barrier()
 {
    let (_cluster, n1, _n2, r1, _r2, head, token) = setup_rf2_cluster(714).await;

    // Simulate a prior activation CAS that succeeded in the object store while returning
    // Indeterminate to owner (so owner still holds the pre-activation `head` and stale `token`).
    let already_activated = head.next_activate(999).expect("next_activate");
    match cas_update_head(n1.env().primary_store(), &token, &already_activated)
        .await
        .expect("cas")
    {
        strata_node::coord::HeadCasOutcome::Committed { .. } => {}
        strata_node::coord::HeadCasOutcome::Conflict { .. } => panic!("unexpected conflict"),
    }

    // Seed the barrier that the first attempt had already appended before the ambiguous CAS.
    let barrier = LogEntry {
        position: LogPosition(1),
        epoch: Epoch(1),
        payload: LogRecord::Barrier { epoch: Epoch(1) }
            .encode()
            .expect("encode"),
    };
    r1.append_as_owner(
        n1.env().log_device().expect("log1"),
        "p0",
        Epoch(1),
        LogPoint::default(),
        std::slice::from_ref(&barrier),
    )
    .await
    .expect("seed barrier");

    let mut owner = PartitionOwner::new("n1", head, token, Arc::clone(&r1)).expect("owner");
    let pos = owner
        .recover_and_activate(n1.env())
        .await
        .expect("retry adopts own activation");
    assert_eq!(pos, LogPosition(1));
    assert!(!owner.is_stepped_down());
    assert!(owner.head().activated);
    // No duplicate barrier at pos 2.
    assert_eq!(r1.last_point().await.position, LogPosition(1));
}

#[tokio::test]
async fn handle_append_rejects_same_epoch_conflicting_payload_even_with_zero_commit_index() {
    let (_cluster, _n1, n2, _r1, _r2, _head, _token) = setup_rf2_cluster(715).await;
    let log2 = n2.env().log_device().expect("log2");
    let orig = LogEntry {
        position: LogPosition(1),
        epoch: Epoch(1),
        payload: LogRecord::Data {
            payload: Bytes::from_static(b"original"),
        }
        .encode()
        .expect("encode"),
    };
    log2.append(None, std::slice::from_ref(&orig))
        .await
        .expect("seed");
    let r2 = ReplicaState::open("p0", log2).await.expect("reopen");
    assert_eq!(r2.commit_index().await, LogPosition(0));

    let conflicting = LogEntry {
        position: LogPosition(1),
        epoch: Epoch(1),
        payload: LogRecord::Data {
            payload: Bytes::from_static(b"conflicting"),
        }
        .encode()
        .expect("encode"),
    };
    assert!(matches!(
        r2.handle_append(
            log2,
            &AppendRequest {
                partition_id: "p0".to_owned(),
                epoch: Epoch(1),
                prev: LogPoint::default(),
                entries: vec![conflicting],
                leader_commit: LogPosition(0),
                catchup_target: None,
            },
        )
        .await,
        Err(ReplError::InvalidRequest(_))
    ));
    assert_eq!(r2.snapshot_entries().await[&LogPosition(1)].1, orig.payload);
}

struct BogusPeerHandler {
    mode: &'static str,
    calls: Arc<AtomicUsize>,
}

impl PeerHandler for BogusPeerHandler {
    fn handle(&self, _from_node: &str, method: &str, _payload: Bytes) -> PeerResponseFuture<'_> {
        let mode = self.mode;
        let calls = Arc::clone(&self.calls);
        let method = method.to_owned();
        Box::pin(async move {
            calls.fetch_add(1, Ordering::SeqCst);
            let encoded = match (mode, method.as_str()) {
                ("bad_probe_commit", METHOD_PROBE) => encode_rpc(&ProbeResponse::Ok {
                    promised_epoch: Epoch(1),
                    last_point: LogPoint {
                        position: LogPosition(1),
                        epoch: Epoch(1),
                    },
                    commit_index: LogPosition(u64::MAX),
                    min_witness_point: LogPoint::default(),
                    entries: Vec::new(),
                }),
                ("mismatch_at_base" | "non_advancing_accept", METHOD_PROBE) => {
                    encode_rpc(&ProbeResponse::Ok {
                        promised_epoch: Epoch(1),
                        last_point: LogPoint::default(),
                        commit_index: LogPosition(0),
                        min_witness_point: LogPoint::default(),
                        entries: Vec::new(),
                    })
                }
                ("mismatch_at_base", METHOD_APPEND) => encode_rpc(&AppendResponse::LogMismatch {
                    promised_epoch: Epoch(1),
                    last_point: LogPoint::default(),
                    conflict_position: LogPosition(0),
                }),
                ("non_advancing_accept", METHOD_APPEND) => encode_rpc(&AppendResponse::Accepted {
                    promised_epoch: Epoch(1),
                    durable_position: LogPosition(0),
                }),
                ("stale_read_index_epoch", METHOD_READ_INDEX) => {
                    encode_rpc(&ReadIndexResponse::Confirmed {
                        promised_epoch: Epoch(0),
                    })
                }
                ("higher_read_index_epoch", METHOD_READ_INDEX) => {
                    encode_rpc(&ReadIndexResponse::Confirmed {
                        promised_epoch: Epoch(5),
                    })
                }
                _ => unreachable!("unexpected method {method} for mode {mode}"),
            }
            .expect("encode mock");
            Ok(encoded)
        })
    }
}

#[tokio::test]
async fn owner_rejects_malformed_peer_rpc_responses_and_avoids_backtrack_storm() {
    // 1. Bogus probe commit_index = u64::MAX > last_point is rejected.
    let (cluster, n1, _n2, r1, _r2, head, token) = setup_rf2_cluster(716).await;
    let calls = Arc::new(AtomicUsize::new(0));
    cluster.network().set_handler(
        "n2",
        Arc::new(BogusPeerHandler {
            mode: "bad_probe_commit",
            calls: Arc::clone(&calls),
        }),
    );
    let mut owner =
        PartitionOwner::new("n1", head.clone(), token.clone(), Arc::clone(&r1)).expect("owner");
    assert!(matches!(
        owner.recover_and_activate(n1.env()).await,
        Err(ReplError::Codec(_))
    ));
    assert_eq!(owner.commit_index(), LogPosition(0));

    // 2. LogMismatch at next_pos == 1 fails fast in 1 Append RPC (no backtrack loop).
    calls.store(0, Ordering::SeqCst);
    cluster.network().set_handler(
        "n2",
        Arc::new(BogusPeerHandler {
            mode: "mismatch_at_base",
            calls: Arc::clone(&calls),
        }),
    );
    assert!(matches!(
        owner.recover_and_activate(n1.env()).await,
        Err(ReplError::QuorumFailed { .. })
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 2); // 1 Probe + 1 Append

    // 3. Non-advancing Accepted fails fast in 1 Append RPC.
    calls.store(0, Ordering::SeqCst);
    cluster.network().set_handler(
        "n2",
        Arc::new(BogusPeerHandler {
            mode: "non_advancing_accept",
            calls: Arc::clone(&calls),
        }),
    );
    assert!(matches!(
        owner.recover_and_activate(n1.env()).await,
        Err(ReplError::Codec(_))
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 2); // 1 Probe + 1 Append

    // 4. ReadIndexResponse::Confirmed with wrong promised_epoch is rejected / steps down.
    let (cluster2, n1_b, _n2_b, r1_b, _r2_b, head_b, tok_b) = setup_rf2_cluster(717).await;
    let mut owner_b = PartitionOwner::new("n1", head_b, tok_b, Arc::clone(&r1_b)).expect("owner_b");
    owner_b
        .recover_and_activate(n1_b.env())
        .await
        .expect("activate");

    cluster2.network().set_handler(
        "n2",
        Arc::new(BogusPeerHandler {
            mode: "stale_read_index_epoch",
            calls: Arc::new(AtomicUsize::new(0)),
        }),
    );
    assert!(matches!(
        owner_b.read_index(n1_b.env()).await,
        Err(ReplError::Codec(_))
    ));

    cluster2.network().set_handler(
        "n2",
        Arc::new(BogusPeerHandler {
            mode: "higher_read_index_epoch",
            calls: Arc::new(AtomicUsize::new(0)),
        }),
    );
    assert!(matches!(
        owner_b.read_index(n1_b.env()).await,
        Err(ReplError::Fenced {
            promised_epoch: Epoch(5)
        })
    ));
    assert!(owner_b.is_stepped_down());
}

#[tokio::test]
async fn conflict_hint_does_not_panic_when_prev_position_at_or_below_commit_index() {
    let (_cluster, n1, n2, r1, r2, head, token) = setup_rf2_cluster(718).await;
    let mut owner = PartitionOwner::new("n1", head, token, Arc::clone(&r1)).expect("owner");
    owner
        .recover_and_activate(n1.env())
        .await
        .expect("activate");
    owner
        .commit_batch(
            n1.env(),
            vec![Bytes::from_static(b"a"), Bytes::from_static(b"b")],
        )
        .await
        .expect("commit 2..=3");
    // Advance r2's commit_index to 3 via a heartbeat with leader_commit = 3.
    let log2 = n2.env().log_device().expect("log2");
    r2.handle_append(
        log2,
        &AppendRequest {
            partition_id: "p0".to_owned(),
            epoch: Epoch(1),
            prev: LogPoint {
                position: LogPosition(3),
                epoch: Epoch(1),
            },
            entries: Vec::new(),
            leader_commit: LogPosition(3),
            catchup_target: None,
        },
    )
    .await
    .expect("commit advance");
    assert_eq!(r2.commit_index().await, LogPosition(3));

    // Both prev.position == commit_index and prev.position < commit_index with mismatched epoch
    // MUST return LogMismatch cleanly instead of panicking in BTreeMap::range.
    for pos in [LogPosition(3), LogPosition(2), LogPosition(1)] {
        let req = AppendRequest {
            partition_id: "p0".to_owned(),
            epoch: Epoch(2),
            prev: LogPoint {
                position: pos,
                epoch: Epoch(2),
            },
            entries: Vec::new(),
            leader_commit: LogPosition(0),
            catchup_target: None,
        };
        let raw = encode_rpc(&req).expect("encode");
        let resp_raw = r2
            .dispatch_rpc(log2, METHOD_APPEND, &raw)
            .await
            .expect("dispatch must not panic");
        let resp: AppendResponse = decode_rpc(&resp_raw).expect("decode");
        assert!(
            matches!(
                resp,
                AppendResponse::LogMismatch {
                    promised_epoch: Epoch(2),
                    conflict_position,
                    ..
                } if conflict_position == LogPosition(pos.0.saturating_sub(1))
            ),
            "unexpected response for pos {}: {resp:?}",
            pos.0
        );
    }

    // Malformed prev points must be rejected BEFORE mutating promised_epoch.
    let bad_prevs = [
        (
            Epoch(9),
            LogPoint {
                position: LogPosition(0),
                epoch: Epoch(1),
            },
        ),
        (
            Epoch(9),
            LogPoint {
                position: LogPosition(1),
                epoch: Epoch(0),
            },
        ),
        (
            Epoch(3),
            LogPoint {
                position: LogPosition(1),
                epoch: Epoch(4),
            },
        ),
    ];
    for (req_epoch, prev) in bad_prevs {
        let req = AppendRequest {
            partition_id: "p0".to_owned(),
            epoch: req_epoch,
            prev,
            entries: Vec::new(),
            leader_commit: LogPosition(0),
            catchup_target: None,
        };
        assert!(matches!(
            r2.handle_append(log2, &req).await,
            Err(ReplError::InvalidRequest(_))
        ));
    }
    assert_eq!(r2.promised_epoch().await, Epoch(2));
}

async fn run_a6_takeover(
    env: &strata_sim::SimEnv,
    node_id: &str,
    survivor_node: &str,
    next_seq: u64,
) -> (PartitionHead, strata_substrate::VersionToken) {
    let mut tracker = LivenessTracker::new(Duration::from_secs(15));
    let mut guard = StormGuard::default();
    match attempt_takeover(
        env,
        node_id,
        "p0",
        &mut tracker,
        &mut guard,
        Duration::ZERO,
        Some(ArchiveFenceRef {
            survivor_node: survivor_node.to_owned(),
            next_seq,
        }),
    )
    .await
    .expect("takeover")
    {
        TakeoverOutcome::Won { head, token } => (head, token),
        other => panic!("expected Won takeover, got {other:?}"),
    }
}

#[tokio::test]
async fn degraded_rf1_a6_archive_takeover_recovers_prior_segments_and_rejects_gaps() {
    let mut cluster = SimCluster::new(719, Redundancy::MultiZone);
    let n1 = cluster
        .add_node("n1", "az-a", DurabilityClass::Node, None)
        .expect("n1");
    let n2 = cluster
        .add_node("n2", "az-b", DurabilityClass::Node, None)
        .expect("n2");
    let n3 = cluster
        .add_node("n3", "az-c", DurabilityClass::Node, None)
        .expect("n3");

    let r1 = Arc::new(
        ReplicaState::open("p0", n1.env().log_device().expect("log1"))
            .await
            .expect("open r1"),
    );
    let head = PartitionHead::initial("p0", "n1", BTreeSet::from(["n1".to_owned()]), 1)
        .expect("degraded head");
    let token = create_head(n1.env().primary_store(), &head)
        .await
        .expect("create head");
    let mut owner1 = PartitionOwner::new("n1", head, token, Arc::clone(&r1)).expect("owner1");
    assert_eq!(
        owner1
            .recover_and_activate(n1.env())
            .await
            .expect("activate e1"),
        LogPosition(1)
    );
    assert_eq!(
        owner1
            .commit_batch(
                n1.env(),
                vec![Bytes::from_static(b"k1=v1"), Bytes::from_static(b"k2=v2")],
            )
            .await
            .expect("e1 commits"),
        vec![LogPosition(2), LogPosition(3)]
    );
    let e1_snap = r1.snapshot_entries().await;

    // Simulate total loss of degraded survivor n1; fresh node n2 runs A6 archive takeover.
    n1.env().sim_log().expect("sim_log1").crash_offline(true);
    let (head2, tok2) = run_a6_takeover(n2.env(), "n2", "n1", 4).await;
    assert_eq!(head2.epoch, Epoch(2));
    assert!(head2.degraded && !head2.activated);

    // n2 has an empty local log and MUST recover pos 1..=3 from object-store degraded segments
    // before appending Barrier(2) at pos 4 and activating Epoch 2.
    let r2 = Arc::new(
        ReplicaState::open("p0", n2.env().log_device().expect("log2"))
            .await
            .expect("open r2"),
    );
    assert_eq!(r2.last_point().await, LogPoint::default());
    let mut owner2 = PartitionOwner::new("n2", head2, tok2, Arc::clone(&r2)).expect("owner2");
    assert_eq!(
        owner2
            .recover_and_activate(n2.env())
            .await
            .expect("activate e2 after degraded recovery"),
        LogPosition(4)
    );
    let r2_snap = r2.snapshot_entries().await;
    for pos in 1..=3_u64 {
        assert_eq!(r2_snap[&LogPosition(pos)], e1_snap[&LogPosition(pos)]);
    }
    assert_eq!(
        LogRecord::decode(&r2_snap[&LogPosition(4)].1).expect("decode barrier 2"),
        LogRecord::Barrier { epoch: Epoch(2) }
    );
    assert_eq!(
        owner2
            .commit_batch(n2.env(), vec![Bytes::from_static(b"k3=v3")])
            .await
            .expect("e2 write"),
        vec![LogPosition(5)]
    );

    // Gap detection: remove Epoch-2 full segment and Epoch-1 pos 2..=3 segment, leaving a gap
    // (pos 1 from e1 and pos 5 from e2) -> Epoch 3 recovery MUST fail with Codec instead of activating.
    let e1_data =
        degraded_segment_path("p0", Epoch(1), LogPosition(2), LogPosition(3)).expect("e1 data");
    let e2_full =
        degraded_segment_path("p0", Epoch(2), LogPosition(1), LogPosition(4)).expect("e2 full");
    cluster.store().delete(&e1_data).await.expect("del e1 data");
    cluster.store().delete(&e2_full).await.expect("del e2 full");

    let (head3, tok3) = run_a6_takeover(n3.env(), "n3", "n2", 6).await;
    let r3 = Arc::new(
        ReplicaState::open("p0", n3.env().log_device().expect("log3"))
            .await
            .expect("open r3"),
    );
    let mut owner3 = PartitionOwner::new("n3", head3, tok3, Arc::clone(&r3)).expect("owner3");
    assert!(matches!(
        owner3.recover_and_activate(n3.env()).await,
        Err(ReplError::Codec(_))
    ));
    assert!(!owner3.head().activated);
}

#[tokio::test]
async fn handle_append_rechecks_promised_epoch_after_log_append_under_concurrent_takeover_fence() {
    let (mut cluster, _n1, n2, _r1, r2, _head, _token) = setup_rf2_cluster(720).await;
    let log2 = n2.env().log_device().expect("log2");
    assert_eq!(r2.fence_epoch(log2, Epoch(1)).await.expect("e1"), Epoch(1));

    cluster.apply_fault(&FaultEvent::SetLogFaults {
        node_id: "n2".to_owned(),
        faults: LogFaults {
            sync_delay_ms: 20,
            ..LogFaults::default()
        },
    });

    // Start takeover fencing to Epoch(2) first so it holds SimLogDevice's write_gate during
    // its 20ms fdatasync while durable load_meta() still reports Epoch(1).
    let fence_fut = fence_local_promised_epoch(n2.env(), Epoch(2));
    tokio::pin!(fence_fut);
    let world = cluster.world_clock().clone();

    // Advance 5ms so fence_fut enters save_meta's 20ms sleep while durable meta is still Epoch(1).
    let mut fence_done = false;
    for _ in 0..4 {
        tokio::select! {
            biased;
            res = &mut fence_fut => {
                res.expect("fence completed early");
                fence_done = true;
                break;
            }
            () = tokio::task::yield_now() => {}
        }
    }
    assert!(!fence_done, "fence_fut must still be awaiting sync delay");
    world.advance(Duration::from_millis(5));
    assert_eq!(
        log2.load_meta()
            .await
            .expect("meta")
            .map(|m| m.promised_epoch),
        Some(Epoch(1))
    );

    // Start Epoch-1 handle_append now: ensure_promised_epoch sees Epoch(1), then log.append waits
    // behind fence_fut's write_gate; after log.append finishes, handle_append MUST re-check
    // load_meta(), observe Epoch(2), and return Fenced without advancing commit_index!
    let entry = make_entries(1..=1, Epoch(1), "stale-e1");
    let append_req = AppendRequest {
        partition_id: "p0".to_owned(),
        epoch: Epoch(1),
        prev: LogPoint::default(),
        entries: entry,
        leader_commit: LogPosition(1),
        catchup_target: None,
    };
    let append_fut = r2.handle_append(log2, &append_req);
    tokio::pin!(append_fut);

    let done = Arc::new(AtomicBool::new(false));
    let done_driver = Arc::clone(&done);
    let driver = tokio::spawn(async move {
        while !done_driver.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
            world.advance(Duration::from_millis(5));
        }
    });
    let (fence_outcome, append_outcome) = tokio::join!(fence_fut, append_fut);
    done.store(true, Ordering::SeqCst);
    driver.await.expect("clock driver");

    fence_outcome.expect("takeover fence succeeds");
    assert_eq!(
        append_outcome.expect("handle_append returns Fenced"),
        AppendResponse::Fenced {
            promised_epoch: Epoch(2)
        }
    );
    assert_eq!(r2.commit_index().await, LogPosition(0));
    assert_eq!(r2.promised_epoch().await, Epoch(2));
}

#[tokio::test]
async fn rehydrate_activated_refuses_wiped_rf2_owner_even_when_peer_holds_barrier() {
    let (_cluster, n1, _n2, r1, r2, head, token) = setup_rf2_cluster(721).await;
    let mut owner1 = PartitionOwner::new("n1", head, token, Arc::clone(&r1)).expect("owner1");
    owner1
        .recover_and_activate(n1.env())
        .await
        .expect("activate e1");
    owner1
        .commit_batch(
            n1.env(),
            vec![Bytes::from_static(b"a"), Bytes::from_static(b"b")],
        )
        .await
        .expect("commit");
    assert!(r2.contains_barrier_for_epoch(Epoch(1)).await);

    // Wipe n1's local disk while n2 still has the full Epoch-1 log including Barrier(1).
    let log1 = n1.env().log_device().expect("log1");
    log1.reset(LogPoint::default()).await.expect("wipe log1");
    let r1_wiped = Arc::new(ReplicaState::open("p0", log1).await.expect("open wiped"));

    let mut wiped_owner = PartitionOwner::new(
        "n1",
        owner1.head().clone(),
        owner1.head_token().clone(),
        Arc::clone(&r1_wiped),
    )
    .expect("wiped_owner");
    assert!(matches!(
        wiped_owner.recover_and_activate(n1.env()).await,
        Err(ReplError::InvalidRequest(_))
    ));
    // Wiped owner must NOT have copied Barrier(1) from peer n2.
    assert_eq!(r1_wiped.last_point().await, LogPoint::default());
}

#[tokio::test]
async fn handle_append_allows_higher_epoch_figure8_truncation_and_rejects_i4_suffix_conflicts() {
    let (_cluster, n1, n2, _r1, _r2, _head, _token) = setup_rf2_cluster(722).await;
    let log1 = n1.env().log_device().expect("log1");
    let log2 = n2.env().log_device().expect("log2");

    // Scenario A: [1: (E1, a), 2: (E2, b)] after restart (commit_index = 0).
    let mut seed_a = make_entries(1..=1, Epoch(1), "a");
    seed_a.extend(make_entries(2..=2, Epoch(2), "b"));
    log1.append(None, &seed_a).await.expect("seed a");
    let r1_a = ReplicaState::open("p0", log1).await.expect("reopen a");
    assert_eq!(r1_a.commit_index().await, LogPosition(0));

    let prev_1 = LogPoint {
        position: LogPosition(1),
        epoch: Epoch(1),
    };

    // A1: Same-epoch I4 conflict at pos 2 (E2 vs different E2) MUST be rejected even during Epoch 3.
    assert!(matches!(
        r1_a.handle_append(
            log1,
            &AppendRequest {
                partition_id: "p0".to_owned(),
                epoch: Epoch(3),
                prev: prev_1,
                entries: make_entries(2..=2, Epoch(2), "conflicting-e2"),
                leader_commit: LogPosition(0),
                catchup_target: None,
            },
        )
        .await,
        Err(ReplError::InvalidRequest(_))
    ));
    assert_eq!(
        r1_a.snapshot_entries().await[&LogPosition(2)].1,
        seed_a[1].payload
    );

    // A2: Higher-epoch owner (Epoch 3) CAN legitimately truncate uncommitted (pos 2, E2) with
    // committed older-epoch (pos 2, E1) (Raft Figure 8 / multi-chunk replacement).
    let figure8_replace = make_entries(2..=2, Epoch(1), "committed-e1");
    assert_eq!(
        r1_a.handle_append(
            log1,
            &AppendRequest {
                partition_id: "p0".to_owned(),
                epoch: Epoch(3),
                prev: prev_1,
                entries: figure8_replace.clone(),
                leader_commit: LogPosition(0),
                catchup_target: None,
            },
        )
        .await
        .expect("epoch 3 replaces uncommitted E2 with E1"),
        AppendResponse::Accepted {
            promised_epoch: Epoch(3),
            durable_position: LogPosition(2),
        }
    );
    assert_eq!(r1_a.snapshot_entries().await[&LogPosition(2)].0, Epoch(1));
    assert_eq!(
        r1_a.snapshot_entries().await[&LogPosition(2)].1,
        figure8_replace[0].payload
    );

    // Scenario B & C on fresh log2: [1: (E1, a), 2: (E1, b), 3: (E2, c)] after restart (commit_index = 0).
    let mut seed_b = make_entries(1..=2, Epoch(1), "e1");
    seed_b.extend(make_entries(3..=3, Epoch(2), "orig-e2"));
    log2.append(None, &seed_b).await.expect("seed b");
    let r2_b = ReplicaState::open("p0", log2).await.expect("reopen b");

    // B: Same-epoch I4 conflict at pos 3 (> diff_pos = 2) MUST be rejected.
    assert!(matches!(
        r2_b.handle_append(
            log2,
            &AppendRequest {
                partition_id: "p0".to_owned(),
                epoch: Epoch(2),
                prev: prev_1,
                entries: make_entries(2..=3, Epoch(2), "conflict-e2"),
                leader_commit: LogPosition(0),
                catchup_target: None,
            },
        )
        .await,
        Err(ReplError::InvalidRequest(_))
    ));
    assert_eq!(
        r2_b.snapshot_entries().await[&LogPosition(3)].1,
        seed_b[2].payload
    );

    // C: Short batch [2: E2] in Epoch 3 trying to truncate existing [3: E2] MUST be rejected (I4).
    assert!(matches!(
        r2_b.handle_append(
            log2,
            &AppendRequest {
                partition_id: "p0".to_owned(),
                epoch: Epoch(3),
                prev: prev_1,
                entries: make_entries(2..=2, Epoch(2), "alt-e2"),
                leader_commit: LogPosition(0),
                catchup_target: None,
            },
        )
        .await,
        Err(ReplError::InvalidRequest(_))
    ));
    assert_eq!(
        r2_b.snapshot_entries().await[&LogPosition(3)].1,
        seed_b[2].payload
    );
}

#[tokio::test]
async fn handle_append_allows_multi_chunk_truncation_of_higher_uncommitted_tail() {
    let (_cluster, _n1, n2, _r1, _r2, _head, _token) = setup_rf2_cluster(734).await;
    let log2 = n2.env().log_device().expect("log2");
    let mut seed = make_entries(1..=2, Epoch(1), "e1");
    seed.extend(make_entries(3..=3, Epoch(3), "uncommitted-e3"));
    log2.append(None, &seed).await.expect("seed");
    let r2 = ReplicaState::open("p0", log2).await.expect("reopen");
    let ok = r2
        .handle_append(
            log2,
            &AppendRequest {
                partition_id: "p0".to_owned(),
                epoch: Epoch(4),
                prev: LogPoint {
                    position: LogPosition(1),
                    epoch: Epoch(1),
                },
                entries: make_entries(2..=2, Epoch(2), "chunk1-e2"),
                leader_commit: LogPosition(0),
                catchup_target: None,
            },
        )
        .await
        .expect("epoch 4 chunk 1 truncates uncommitted E1 and E3");
    assert_eq!(
        ok,
        AppendResponse::Accepted {
            promised_epoch: Epoch(4),
            durable_position: LogPosition(2),
        }
    );
    assert_eq!(r2.last_point().await.position, LogPosition(2));
}

struct PoisonProbePeerHandler {
    entry: LogEntry,
}

impl PeerHandler for PoisonProbePeerHandler {
    fn handle(&self, _from_node: &str, method: &str, payload: Bytes) -> PeerResponseFuture<'_> {
        let entry = self.entry.clone();
        let method = method.to_owned();
        Box::pin(async move {
            assert_eq!(method, METHOD_PROBE);
            let req: ProbeRequest = decode_rpc(&payload).expect("decode probe req");
            let entries = if req.max_entries == 0 {
                Vec::new()
            } else {
                vec![entry.clone()]
            };
            let resp = ProbeResponse::Ok {
                promised_epoch: req.epoch,
                last_point: LogPoint {
                    position: entry.position,
                    epoch: entry.epoch,
                },
                commit_index: LogPosition(0),
                min_witness_point: LogPoint::default(),
                entries,
            };
            Ok(encode_rpc(&resp).expect("encode probe resp"))
        })
    }
}

#[tokio::test]
async fn incoming_append_and_probe_reject_oversized_and_malformed_log_records() {
    let (cluster, n1, n2, r1, r2, head, token) = setup_rf2_cluster(723).await;
    let log2 = n2.env().log_device().expect("log2");

    // 1. Wire-level poison pill: 12.58 MiB raw payload (~16.77 MiB base64 <= MAX_REPL_RPC_BYTES)
    // MUST be rejected at decode_rpc time before ever reaching handle_append.
    let oversized_entry = LogEntry {
        position: LogPosition(1),
        epoch: Epoch(1),
        payload: Bytes::from(vec![0x02; 12_580_000]),
    };
    let wire_req = AppendRequest {
        partition_id: "p0".to_owned(),
        epoch: Epoch(1),
        prev: LogPoint::default(),
        entries: vec![oversized_entry.clone()],
        leader_commit: LogPosition(0),
        catchup_target: None,
    };
    let raw_json = encode_rpc(&wire_req).expect("wire json fits 16 MiB envelope");
    assert!(matches!(
        decode_rpc::<AppendRequest>(&raw_json),
        Err(ReplError::Codec(_))
    ));

    // 2. Direct handle_append rejects oversized payload, invalid tag, and mismatched barrier epoch.
    let bad_entries = [
        oversized_entry,
        LogEntry {
            position: LogPosition(1),
            epoch: Epoch(1),
            payload: Bytes::from_static(&[0xFF, 0x01, 0x02]),
        },
        LogEntry {
            position: LogPosition(1),
            epoch: Epoch(2),
            payload: LogRecord::Barrier { epoch: Epoch(1) }
                .encode()
                .expect("encode barrier"),
        },
    ];
    for entry in bad_entries {
        assert!(matches!(
            r2.handle_append(
                log2,
                &AppendRequest {
                    partition_id: "p0".to_owned(),
                    epoch: Epoch(2),
                    prev: LogPoint::default(),
                    entries: vec![entry],
                    leader_commit: LogPosition(0),
                    catchup_target: None,
                },
            )
            .await,
            Err(ReplError::Codec(_))
        ));
    }
    assert_eq!(r2.last_point().await, LogPoint::default());

    // 3. ProbeResponse carrying a malformed LogRecord tag or mismatched Barrier epoch MUST fail
    // recovery without persisting the poisoned entry into local_replica.
    for bad_probe_entry in [
        LogEntry {
            position: LogPosition(1),
            epoch: Epoch(1),
            payload: Bytes::from_static(&[0xEE]),
        },
        LogEntry {
            position: LogPosition(1),
            epoch: Epoch(1),
            payload: LogRecord::Barrier { epoch: Epoch(2) }
                .encode()
                .expect("encode barrier"),
        },
    ] {
        cluster.network().set_handler(
            "n2",
            Arc::new(PoisonProbePeerHandler {
                entry: bad_probe_entry,
            }),
        );
        let mut owner =
            PartitionOwner::new("n1", head.clone(), token.clone(), Arc::clone(&r1)).expect("owner");
        assert!(matches!(
            owner.recover_and_activate(n1.env()).await,
            Err(ReplError::Codec(_))
        ));
        assert_eq!(r1.last_point().await, LogPoint::default());
    }
}

struct QueuedCancelLogInner {
    entries: BTreeMap<LogPosition, LogEntry>,
    meta: Option<ReplicaMeta>,
    hold_next_append: bool,
    pending_apply: Option<(Option<LogPosition>, Vec<LogEntry>)>,
}

/// Deterministic `LogDevice` modeling `FormattedJournal`'s queued background writer:
/// dropping an `append` future while waiting leaves the queued op to commit on disk.
struct QueuedCancelLogDevice {
    state: StdMutex<QueuedCancelLogInner>,
    entered: Notify,
    release: Notify,
}

impl QueuedCancelLogDevice {
    fn new() -> Self {
        Self {
            state: StdMutex::new(QueuedCancelLogInner {
                entries: BTreeMap::new(),
                meta: None,
                hold_next_append: false,
                pending_apply: None,
            }),
            entered: Notify::new(),
            release: Notify::new(),
        }
    }

    fn hold_next_append(&self) {
        self.state.lock().expect("lock").hold_next_append = true;
    }

    fn flush_pending(&self) {
        let mut guard = self.state.lock().expect("lock");
        if let Some((truncate_after, entries)) = guard.pending_apply.take() {
            apply_queued_append(&mut guard.entries, truncate_after, &entries).expect("apply");
        }
        self.release.notify_waiters();
    }
}

fn apply_queued_append(
    map: &mut BTreeMap<LogPosition, LogEntry>,
    truncate_after: Option<LogPosition>,
    entries: &[LogEntry],
) -> Result<(), LogError> {
    let last_pos = map.keys().next_back().copied().unwrap_or(LogPosition(0));
    let effective_last = match truncate_after {
        Some(after) => last_pos.min(after),
        None => last_pos,
    };
    let mut expected = effective_last.0.saturating_add(1);
    for e in entries {
        if e.position.0 != expected {
            return Err(LogError::OutOfOrder {
                expected,
                actual: e.position.0,
            });
        }
        expected = expected.saturating_add(1);
    }
    if let Some(after) = truncate_after {
        map.retain(|pos, _| *pos <= after);
    }
    for e in entries {
        map.insert(e.position, e.clone());
    }
    Ok(())
}

#[allow(clippy::unused_async_trait_impl)]
impl LogDevice for QueuedCancelLogDevice {
    fn durability(&self) -> DurabilityClass {
        DurabilityClass::Node
    }

    async fn append(
        &self,
        truncate_after: Option<LogPosition>,
        entries: &[LogEntry],
    ) -> Result<(), LogError> {
        let should_hold = {
            let mut guard = self.state.lock().expect("lock");
            if let Some((prev_trunc, prev_entries)) = guard.pending_apply.take() {
                apply_queued_append(&mut guard.entries, prev_trunc, &prev_entries)?;
            }
            if guard.hold_next_append && (!entries.is_empty() || truncate_after.is_some()) {
                guard.hold_next_append = false;
                guard.pending_apply = Some((truncate_after, entries.to_vec()));
                true
            } else {
                apply_queued_append(&mut guard.entries, truncate_after, entries)?;
                false
            }
        };
        if should_hold {
            let released = self.release.notified();
            tokio::pin!(released);
            released.as_mut().enable();
            self.entered.notify_one();
            released.await;
            let mut guard = self.state.lock().expect("lock");
            if let Some((prev_trunc, prev_entries)) = guard.pending_apply.take() {
                apply_queued_append(&mut guard.entries, prev_trunc, &prev_entries)?;
            }
        }
        Ok(())
    }

    async fn reset(&self, _base: LogPoint) -> Result<(), LogError> {
        let mut guard = self.state.lock().expect("lock");
        guard.pending_apply = None;
        guard.entries.clear();
        Ok(())
    }

    async fn read(&self, from: LogPosition, max: usize) -> Result<Vec<LogEntry>, LogError> {
        let guard = self.state.lock().expect("lock");
        Ok(guard
            .entries
            .range(from..)
            .take(max)
            .map(|(_, e)| e.clone())
            .collect())
    }

    async fn trim_before(&self, position: LogPosition) -> Result<(), LogError> {
        let mut guard = self.state.lock().expect("lock");
        guard.entries.retain(|pos, _| *pos >= position);
        Ok(())
    }

    async fn save_meta(&self, meta: &ReplicaMeta) -> Result<(), LogError> {
        let mut guard = self.state.lock().expect("lock");
        if let Some(merged) = ReplicaMeta::merge_monotonic(guard.meta.as_ref(), meta) {
            guard.meta = Some(merged);
        }
        Ok(())
    }

    async fn load_meta(&self) -> Result<Option<ReplicaMeta>, LogError> {
        Ok(self.state.lock().expect("lock").meta.clone())
    }
}

async fn cancel_inflight_append(
    replica: &ReplicaState,
    log: &QueuedCancelLogDevice,
    req: &AppendRequest,
) {
    log.hold_next_append();
    let entered = log.entered.notified();
    tokio::pin!(entered);
    entered.as_mut().enable();
    let fut = replica.handle_append(log, req);
    tokio::pin!(fut);
    tokio::select! {
        biased;
        () = &mut entered => {}
        _ = &mut fut => panic!("append should have been held"),
    }
    // Dropping `fut` simulates RPC timeout / task cancellation while write is queued.
}

#[tokio::test]
async fn handle_append_is_cancel_safe_when_background_log_write_completes_after_drop() {
    let log = Arc::new(QueuedCancelLogDevice::new());
    let replica = Arc::new(ReplicaState::open("p0", log.as_ref()).await.expect("open"));

    // 1. Cancel a normal append mid-log.append; background writer completes it on disk.
    let e1 = make_entries(1..=2, Epoch(1), "e1");
    let req1 = AppendRequest {
        partition_id: "p0".to_owned(),
        epoch: Epoch(1),
        prev: LogPoint::default(),
        entries: e1,
        leader_commit: LogPosition(0),
        catchup_target: None,
    };
    cancel_inflight_append(&replica, log.as_ref(), &req1).await;
    log.flush_pending();

    // Retrying the same append MUST resync from LogDevice instead of failing with OutOfOrder.
    let retry_resp = replica
        .handle_append(log.as_ref(), &req1)
        .await
        .expect("retry succeeds after cancel");
    assert_eq!(
        retry_resp,
        AppendResponse::Accepted {
            promised_epoch: Epoch(1),
            durable_position: LogPosition(2),
        }
    );
    assert_eq!(replica.last_point().await.position, LogPosition(2));

    // 2. Cancel a conflict truncation mid-log.append (truncating pos 2..=3, writing pos 2 in E2).
    replica
        .handle_append(
            log.as_ref(),
            &AppendRequest {
                partition_id: "p0".to_owned(),
                epoch: Epoch(1),
                prev: LogPoint {
                    position: LogPosition(2),
                    epoch: Epoch(1),
                },
                entries: make_entries(3..=3, Epoch(1), "stale-3"),
                leader_commit: LogPosition(1),
                catchup_target: None,
            },
        )
        .await
        .expect("seed pos 3");
    assert_eq!(replica.last_point().await.position, LogPosition(3));

    let trunc_req = AppendRequest {
        partition_id: "p0".to_owned(),
        epoch: Epoch(2),
        prev: LogPoint {
            position: LogPosition(1),
            epoch: Epoch(1),
        },
        entries: make_entries(2..=2, Epoch(2), "new-e2"),
        leader_commit: LogPosition(1),
        catchup_target: None,
    };
    cancel_inflight_append(&replica, log.as_ref(), &trunc_req).await;
    log.flush_pending();

    // handle_probe MUST resync from disk and report (pos 2, E2) with zero phantom pos 3!
    let probe = replica
        .handle_probe(
            log.as_ref(),
            &ProbeRequest {
                partition_id: "p0".to_owned(),
                epoch: Epoch(2),
                entries_after: LogPosition(0),
                max_entries: 16,
            },
        )
        .await
        .expect("probe after cancelled truncation");
    match probe {
        ProbeResponse::Ok {
            last_point,
            entries,
            ..
        } => {
            assert_eq!(
                last_point,
                LogPoint {
                    position: LogPosition(2),
                    epoch: Epoch(2),
                }
            );
            assert_eq!(entries.len(), 2);
            assert_eq!(entries[1].epoch, Epoch(2));
        }
        other @ ProbeResponse::Fenced { .. } => {
            panic!("expected ProbeResponse::Ok, got {other:?}")
        }
    }
}

#[tokio::test]
async fn partition_owner_new_validates_head_and_partition_id_and_append_as_owner_checks_partition()
{
    let (_cluster, n1, _n2, r1, _r2, head, token) = setup_rf2_cluster(724).await;
    let log1 = n1.env().log_device().expect("log1");

    // 1. Cross-partition mismatch between head ("p1") and local replica ("p0") is rejected.
    let head_p1 = PartitionHead::initial(
        "p1",
        "n1",
        BTreeSet::from(["n1".to_owned(), "n2".to_owned()]),
        1,
    )
    .expect("head p1");
    assert!(matches!(
        PartitionOwner::new("n1", head_p1, token.clone(), Arc::clone(&r1)),
        Err(ReplError::InvalidRequest(_))
    ));

    // 2. Structurally invalid PartitionHead (RF-1 with degraded=false) is rejected.
    let mut bad_head = PartitionHead::initial("p0", "n1", BTreeSet::from(["n1".to_owned()]), 1)
        .expect("degraded head");
    bad_head.degraded = false;
    assert!(matches!(
        PartitionOwner::new("n1", bad_head, token.clone(), Arc::clone(&r1)),
        Err(ReplError::Coord(_))
    ));

    // 3. Direct ReplicaState::append_as_owner with wrong partition_id is rejected without writing.
    assert!(matches!(
        r1.append_as_owner(
            log1,
            "p1",
            Epoch(1),
            LogPoint::default(),
            &make_entries(1..=1, Epoch(1), "wrong-part"),
        )
        .await,
        Err(ReplError::InvalidRequest(_))
    ));
    assert_eq!(r1.last_point().await, LogPoint::default());

    // Valid head still constructs cleanly.
    assert!(PartitionOwner::new("n1", head, token, r1).is_ok());
}

fn barrier_entry(pos: u64, epoch: u64) -> LogEntry {
    LogEntry {
        position: LogPosition(pos),
        epoch: Epoch(epoch),
        payload: LogRecord::Barrier {
            epoch: Epoch(epoch),
        }
        .encode()
        .expect("encode barrier"),
    }
}

fn data_entry(pos: u64, epoch: u64, data: &'static [u8]) -> LogEntry {
    LogEntry {
        position: LogPosition(pos),
        epoch: Epoch(epoch),
        payload: LogRecord::Data {
            payload: Bytes::from_static(data),
        }
        .encode()
        .expect("encode data"),
    }
}

async fn put_degraded_segment(
    store: &strata_sim::SimObjectStore,
    partition_id: &str,
    epoch: Epoch,
    entries: Vec<LogEntry>,
) {
    let start = entries.first().expect("non-empty").position;
    let end = entries.last().expect("non-empty").position;
    let path = degraded_segment_path(partition_id, epoch, start, end).expect("path");
    let body = encode_rpc(&DegradedSegment {
        partition_id: partition_id.to_owned(),
        epoch,
        entries,
    })
    .expect("encode segment");
    store
        .put(&path, body, PutMode::Create)
        .await
        .expect("put degraded segment");
}

async fn must_cas_head(
    store: &strata_sim::SimObjectStore,
    tok: &strata_substrate::VersionToken,
    head: &PartitionHead,
) -> strata_substrate::VersionToken {
    match cas_update_head(store, tok, head).await.expect("cas head") {
        strata_node::coord::HeadCasOutcome::Committed { token, .. } => token,
        strata_node::coord::HeadCasOutcome::Conflict { .. } => panic!("unexpected head conflict"),
    }
}

#[tokio::test]
async fn rf2_regrow_truncates_uncommitted_intermediate_epoch_on_follower() {
    // 4-epoch RF-2 regrow sequence (DUR-R3-01 / INV-R3-01 / CONC-R3-01).
    let (mut cluster, n1, n2, r1, r2, head1, token1) = setup_rf2_cluster(725).await;
    let store = Arc::clone(cluster.store());
    let mut owner1 = PartitionOwner::new("n1", head1, token1, Arc::clone(&r1)).expect("owner1");
    assert_eq!(
        owner1.recover_and_activate(n1.env()).await.expect("act e1"),
        LogPosition(1)
    );

    // Partition n1 from n2; n1 writes uncommitted (pos 2, E1, "d2") locally, then fails quorum.
    cluster.apply_fault(&FaultEvent::PartitionPair {
        a: "n1".to_owned(),
        b: "n2".to_owned(),
    });
    assert!(matches!(
        owner1
            .commit_batch(n1.env(), vec![Bytes::from_static(b"d2")])
            .await,
        Err(ReplError::QuorumFailed { .. })
    ));

    // n2 shrinks to Epoch 2 (degraded), writes local (pos 2, E2, Barrier(2)), crashes before upload.
    let e2_head = owner1.head().next_shrink_degraded("n2", 20).expect("e2");
    let e2_tok = must_cas_head(store.as_ref(), owner1.head_token(), &e2_head).await;
    r2.append_as_owner(
        n2.env().log_device().expect("log2"),
        "p0",
        Epoch(2),
        LogPoint {
            position: LogPosition(1),
            epoch: Epoch(1),
        },
        &[barrier_entry(2, 2)],
    )
    .await
    .expect("n2 appends uncommitted E2 barrier");

    // n1 wins A6 takeover for Epoch 3, uploads [1: E1, 2: E1("d2"), 3: E3], activates Epoch 3.
    let fence = ArchiveFenceRef {
        survivor_node: "n2".to_owned(),
        next_seq: 1,
    };
    place_archive_fence(store.as_ref(), "p0", &fence, "n1", Epoch(3))
        .await
        .expect("place fence");
    let e3_head = e2_head.next_takeover("n1", 30, Some(fence)).expect("e3");
    let e3_tok = must_cas_head(store.as_ref(), &e2_tok, &e3_head).await;
    let mut owner3 = PartitionOwner::new("n1", e3_head, e3_tok, Arc::clone(&r1)).expect("owner3");
    assert_eq!(
        owner3.recover_and_activate(n1.env()).await.expect("act e3"),
        LogPosition(3)
    );

    // Heal and regrow RF-2 {n1, n2} in Epoch 4: n2 must truncate uncommitted (2, E2).
    cluster.apply_fault(&FaultEvent::HealAll);
    let e3_l = owner3.head().next_add_learner("n2", 31).expect("learner");
    let e3_l_tok = must_cas_head(store.as_ref(), owner3.head_token(), &e3_l).await;
    let e4_head = e3_l.next_promote_regrow("n2", 40).expect("regrow e4");
    let e4_tok = must_cas_head(store.as_ref(), &e3_l_tok, &e4_head).await;
    let mut owner4 = PartitionOwner::new("n1", e4_head, e4_tok, Arc::clone(&r1)).expect("owner4");
    assert_eq!(
        owner4
            .recover_and_activate(n1.env())
            .await
            .expect("regrow e4 must truncate uncommitted E2 on n2 and activate"),
        LogPosition(4)
    );
    assert_eq!(r1.snapshot_entries().await, r2.snapshot_entries().await);
    assert_eq!(
        LogRecord::decode(&r2.snapshot_entries().await[&LogPosition(2)].1).expect("decode pos 2"),
        LogRecord::Data {
            payload: Bytes::from_static(b"d2")
        }
    );
}

#[tokio::test]
async fn rf3_recovery_adopts_higher_epoch_peer_over_uncommitted_intermediate_epoch() {
    // RF-3 recovery wedge: n1 probes n2=[1:E1, 2:E3] before n3=[1:E1, 2:E2, 3:E4] in Epoch 5.
    let mut cluster3 = SimCluster::new(726, Redundancy::MultiZone);
    let a1 = cluster3
        .add_node("n1", "az-a", DurabilityClass::Node, None)
        .expect("a1");
    let a2 = cluster3
        .add_node("n2", "az-b", DurabilityClass::Node, None)
        .expect("a2");
    let a3 = cluster3
        .add_node("n3", "az-c", DurabilityClass::Node, None)
        .expect("a3");
    let l1 = a1.env().log_device().expect("l1");
    let l2 = a2.env().log_device().expect("l2");
    let l3 = a3.env().log_device().expect("l3");
    l1.append(None, &[barrier_entry(1, 1)]).await.expect("l1");
    l2.append(None, &[barrier_entry(1, 1), barrier_entry(2, 3)])
        .await
        .expect("l2");
    l3.append(
        None,
        &[
            barrier_entry(1, 1),
            data_entry(2, 2, b"e2-committed"),
            barrier_entry(3, 4),
        ],
    )
    .await
    .expect("l3");
    let ra1 = Arc::new(ReplicaState::open("p0", l1).await.expect("ra1"));
    let ra2 = Arc::new(ReplicaState::open("p0", l2).await.expect("ra2"));
    let ra3 = Arc::new(ReplicaState::open("p0", l3).await.expect("ra3"));
    cluster3.network().set_handler(
        "n2",
        Arc::new(ReplicaRpcHandler {
            replica: Arc::clone(&ra2),
            log: Arc::clone(a2.env().sim_log().expect("sl2")),
        }),
    );
    cluster3.network().set_handler(
        "n3",
        Arc::new(ReplicaRpcHandler {
            replica: Arc::clone(&ra3),
            log: Arc::clone(a3.env().sim_log().expect("sl3")),
        }),
    );
    let rf3_head = PartitionHead {
        epoch: Epoch(5),
        revision: 5,
        owner_history: BTreeMap::from([(5, OwnerHistoryEntry::new(Epoch(5), "n1"))]),
        ..PartitionHead::initial(
            "p0",
            "n1",
            BTreeSet::from(["n1".to_owned(), "n2".to_owned(), "n3".to_owned()]),
            50,
        )
        .expect("rf3")
    };
    let rf3_tok = create_head(a1.env().primary_store(), &rf3_head)
        .await
        .expect("create rf3");
    let mut owner5 =
        PartitionOwner::new("n1", rf3_head, rf3_tok, Arc::clone(&ra1)).expect("owner5");
    assert_eq!(
        owner5
            .recover_and_activate(a1.env())
            .await
            .expect("RF-3 recovery must adopt n3 over n2 without wedging"),
        LogPosition(4)
    );
    assert_eq!(ra1.snapshot_entries().await, ra2.snapshot_entries().await);
    assert_eq!(ra1.snapshot_entries().await, ra3.snapshot_entries().await);
    assert_eq!(ra1.snapshot_entries().await[&LogPosition(2)].0, Epoch(2));
}

#[tokio::test]
async fn a6_degraded_recovery_handles_delayed_lower_epoch_segment_racing_higher_epoch() {
    let mut cluster = SimCluster::new(727, Redundancy::MultiZone);
    let n3 = cluster
        .add_node("n3", "az-c", DurabilityClass::Node, None)
        .expect("n3");
    let store = cluster.store();

    // Delayed unactivated e2-s1-e2 ([1: E1, 2: E2]) AND committed e3-s1-e3 ([1: E1, 2: E1, 3: E3])
    // both exist in object storage.
    put_degraded_segment(
        store.as_ref(),
        "p0",
        Epoch(2),
        vec![barrier_entry(1, 1), barrier_entry(2, 2)],
    )
    .await;
    put_degraded_segment(
        store.as_ref(),
        "p0",
        Epoch(3),
        vec![
            barrier_entry(1, 1),
            data_entry(2, 1, b"committed-e1"),
            barrier_entry(3, 3),
        ],
    )
    .await;

    let head3 = PartitionHead {
        epoch: Epoch(3),
        revision: 3,
        activated: true,
        owner_history: BTreeMap::from([(3, OwnerHistoryEntry::new(Epoch(3), "n1"))]),
        ..PartitionHead::initial("p0", "n1", BTreeSet::from(["n1".to_owned()]), 1).expect("h3")
    };
    create_head(store.as_ref(), &head3).await.expect("create");
    let (head4, tok4) = run_a6_takeover(n3.env(), "n3", "n1", 4).await;
    assert_eq!(head4.epoch, Epoch(4));

    let r3 = Arc::new(
        ReplicaState::open("p0", n3.env().log_device().expect("log3"))
            .await
            .expect("open r3"),
    );
    let mut owner4 = PartitionOwner::new("n3", head4, tok4, Arc::clone(&r3)).expect("owner4");
    assert_eq!(
        owner4
            .recover_and_activate(n3.env())
            .await
            .expect("Epoch 4 A6 recovery must supersede delayed e2 segment with e3 segment"),
        LogPosition(4)
    );
    let snap = r3.snapshot_entries().await;
    assert_eq!(snap[&LogPosition(2)].0, Epoch(1));
    assert_eq!(
        LogRecord::decode(&snap[&LogPosition(2)].1).expect("decode pos 2"),
        LogRecord::Data {
            payload: Bytes::from_static(b"committed-e1")
        }
    );
    assert_eq!(snap[&LogPosition(3)].0, Epoch(3));

    // Negative control: two conflicting segments in the SAME epoch (I4 dual-write) MUST fail Codec.
    let mut bad_cluster = SimCluster::new(728, Redundancy::MultiZone);
    let b3 = bad_cluster
        .add_node("n3", "az-c", DurabilityClass::Node, None)
        .expect("b3");
    let bad_store = bad_cluster.store();
    put_degraded_segment(
        bad_store.as_ref(),
        "p0",
        Epoch(2),
        vec![barrier_entry(1, 1), barrier_entry(2, 2)],
    )
    .await;
    put_degraded_segment(
        bad_store.as_ref(),
        "p0",
        Epoch(2),
        vec![
            barrier_entry(1, 1),
            data_entry(2, 1, b"dual-write"),
            barrier_entry(3, 2),
        ],
    )
    .await;
    let bad_head = PartitionHead {
        epoch: Epoch(3),
        revision: 3,
        owner_history: BTreeMap::from([(3, OwnerHistoryEntry::new(Epoch(3), "n3"))]),
        ..PartitionHead::initial("p0", "n3", BTreeSet::from(["n3".to_owned()]), 1).expect("bh")
    };
    let bad_tok = create_head(bad_store.as_ref(), &bad_head)
        .await
        .expect("create bad");
    let rb3 = Arc::new(
        ReplicaState::open("p0", b3.env().log_device().expect("log"))
            .await
            .expect("rb3"),
    );
    let mut bad_owner = PartitionOwner::new("n3", bad_head, bad_tok, rb3).expect("bad_owner");
    assert!(matches!(
        bad_owner.recover_and_activate(b3.env()).await,
        Err(ReplError::Codec(_))
    ));
}

#[tokio::test]
async fn degraded_recovery_reuses_same_epoch_segment_after_wiped_retry_before_activation() {
    // DUR-R3-02: RF-2 commits 1..=4, n1 dies, n2 shrinks to degraded E2, uploads e2-s1-e5,
    // crashes & wipes local disk BEFORE activate_head_cas, then restarts and recovers 1..=5.
    let (mut cluster, n1, n2, r1, r2, head1, token1) = setup_rf2_cluster(729).await;
    let store = Arc::clone(cluster.store());
    let mut owner1 = PartitionOwner::new("n1", head1, token1, Arc::clone(&r1)).expect("owner1");
    owner1.recover_and_activate(n1.env()).await.expect("act e1");
    owner1
        .commit_batch(
            n1.env(),
            vec![
                Bytes::from_static(b"k1"),
                Bytes::from_static(b"k2"),
                Bytes::from_static(b"k3"),
            ],
        )
        .await
        .expect("commit 2..=4");
    assert_eq!(r2.last_point().await.position, LogPosition(4));

    cluster.apply_fault(&FaultEvent::PartitionPair {
        a: "n1".to_owned(),
        b: "n2".to_owned(),
    });
    let e2_head = owner1.head().next_shrink_degraded("n2", 20).expect("e2");
    let e2_tok = must_cas_head(store.as_ref(), owner1.head_token(), &e2_head).await;

    // Attempt 1 uploaded e2-s1-e5 ([1..=4: E1, 5: Barrier(2)]), then crashed & wiped local disk.
    let mut e2_entries = r2.entries_from(LogPosition(1), 16).await;
    e2_entries.push(barrier_entry(5, 2));
    put_degraded_segment(store.as_ref(), "p0", Epoch(2), e2_entries).await;
    let log2 = n2.env().log_device().expect("log2");
    log2.reset(LogPoint::default()).await.expect("wipe log2");
    let r2_wiped = Arc::new(ReplicaState::open("p0", log2).await.expect("open wiped"));

    let mut owner2 =
        PartitionOwner::new("n2", e2_head, e2_tok, Arc::clone(&r2_wiped)).expect("owner2");
    assert_eq!(
        owner2
            .recover_and_activate(n2.env())
            .await
            .expect("must recover e2-s1-e5 after wiped retry"),
        LogPosition(5)
    );
    assert_eq!(r2_wiped.last_point().await.position, LogPosition(5));
    assert_eq!(
        LogRecord::decode(&r2_wiped.snapshot_entries().await[&LogPosition(4)].1).expect("pos 4"),
        LogRecord::Data {
            payload: Bytes::from_static(b"k3")
        }
    );
    let listed = store
        .list(
            Some(&ObjectPath::parse("partitions/p0/degraded").expect("p")),
            None,
        )
        .await
        .expect("list");
    assert_eq!(
        listed.len(),
        1,
        "must not upload conflicting e2-s1-e1 alongside e2-s1-e5"
    );
}

#[tokio::test]
async fn degraded_recovery_handles_delayed_prior_segment_and_fresh_disk_retry() {
    // REPL-R3-SEC-01: delayed e1-s4-e4 lands after e2-s1-e4 was uploaded before activation.
    let mut c_b = SimCluster::new(730, Redundancy::MultiZone);
    let nb2 = c_b
        .add_node("n2", "az-b", DurabilityClass::Node, None)
        .expect("nb2");
    let nb3 = c_b
        .add_node("n3", "az-c", DurabilityClass::Node, None)
        .expect("nb3");
    let sb = c_b.store();
    put_degraded_segment(sb.as_ref(), "p0", Epoch(1), vec![barrier_entry(1, 1)]).await;
    put_degraded_segment(
        sb.as_ref(),
        "p0",
        Epoch(1),
        vec![data_entry(2, 1, b"a"), data_entry(3, 1, b"b")],
    )
    .await;
    put_degraded_segment(sb.as_ref(), "p0", Epoch(1), vec![data_entry(4, 1, b"late")]).await;
    put_degraded_segment(
        sb.as_ref(),
        "p0",
        Epoch(2),
        vec![
            barrier_entry(1, 1),
            data_entry(2, 1, b"a"),
            data_entry(3, 1, b"b"),
            barrier_entry(4, 2),
        ],
    )
    .await;
    let head_b = PartitionHead {
        epoch: Epoch(2),
        revision: 2,
        owner_history: BTreeMap::from([
            (1, OwnerHistoryEntry::new(Epoch(1), "n1")),
            (2, OwnerHistoryEntry::new(Epoch(2), "n2")),
        ]),
        ..PartitionHead::initial("p0", "n2", BTreeSet::from(["n2".to_owned()]), 1).expect("hb")
    };
    let tok_b = create_head(sb.as_ref(), &head_b).await.expect("create hb");
    let rb2 = Arc::new(
        ReplicaState::open("p0", nb2.env().log_device().expect("log"))
            .await
            .expect("rb2"),
    );
    let mut owner_b = PartitionOwner::new("n2", head_b, tok_b, rb2).expect("owner_b");
    assert_eq!(
        owner_b
            .recover_and_activate(nb2.env())
            .await
            .expect("fresh-disk retry reuses e2-s1-e4 superseding late e1-s4-e4"),
        LogPosition(4)
    );
    let (head_b3, tok_b3) = run_a6_takeover(nb3.env(), "n3", "n2", 5).await;
    let rb3 = Arc::new(
        ReplicaState::open("p0", nb3.env().log_device().expect("log3"))
            .await
            .expect("rb3"),
    );
    let mut owner_b3 = PartitionOwner::new("n3", head_b3, tok_b3, rb3).expect("owner_b3");
    assert_eq!(
        owner_b3
            .recover_and_activate(nb3.env())
            .await
            .expect("Epoch 3 A6 takeover recovers cleanly"),
        LogPosition(5)
    );
}

#[tokio::test]
async fn degraded_recovery_rejects_partial_target_upload_on_wiped_disk_and_fences_epoch1() {
    // Part 1: partial target_epoch upload (no Barrier(2)) on wiped disk MUST be rejected.
    let mut c_c = SimCluster::new(731, Redundancy::MultiZone);
    let nc2 = c_c
        .add_node("n2", "az-b", DurabilityClass::Node, None)
        .expect("nc2");
    put_degraded_segment(
        c_c.store().as_ref(),
        "p0",
        Epoch(2),
        vec![barrier_entry(1, 1), data_entry(2, 1, b"partial-only")],
    )
    .await;
    let head_c = PartitionHead {
        epoch: Epoch(2),
        revision: 2,
        owner_history: BTreeMap::from([(2, OwnerHistoryEntry::new(Epoch(2), "n2"))]),
        ..PartitionHead::initial("p0", "n2", BTreeSet::from(["n2".to_owned()]), 1).expect("hc")
    };
    let tok_c = create_head(c_c.store().as_ref(), &head_c)
        .await
        .expect("hc");
    let rc2 = Arc::new(
        ReplicaState::open("p0", nc2.env().log_device().expect("log"))
            .await
            .expect("rc2"),
    );
    let mut owner_c = PartitionOwner::new("n2", head_c, tok_c, rc2).expect("owner_c");
    assert!(matches!(
        owner_c.recover_and_activate(nc2.env()).await,
        Err(ReplError::InvalidRequest(_))
    ));

    // Part 2: Epoch 1 degraded owner MUST still scan degraded/ and be fenced by e2-* segments.
    let mut c_d = SimCluster::new(732, Redundancy::MultiZone);
    let nd1 = c_d
        .add_node("n1", "az-a", DurabilityClass::Node, None)
        .expect("nd1");
    put_degraded_segment(
        c_d.store().as_ref(),
        "p0",
        Epoch(2),
        vec![barrier_entry(1, 2)],
    )
    .await;
    let head_d =
        PartitionHead::initial("p0", "n1", BTreeSet::from(["n1".to_owned()]), 1).expect("hd");
    let tok_d = create_head(c_d.store().as_ref(), &head_d)
        .await
        .expect("hd");
    let rd1 = Arc::new(
        ReplicaState::open("p0", nd1.env().log_device().expect("log"))
            .await
            .expect("rd1"),
    );
    let mut owner_d = PartitionOwner::new("n1", head_d, tok_d, rd1).expect("owner_d");
    assert!(matches!(
        owner_d.recover_and_activate(nd1.env()).await,
        Err(ReplError::Fenced {
            promised_epoch: Epoch(2)
        })
    ));
    assert!(owner_d.is_stepped_down());
}

#[tokio::test]
async fn non_replica_takeover_of_rf2_must_fence_and_recover_prior_quorum() {
    let (mut cluster, n1, _n2, r1, r2, head1, token1) = setup_rf2_cluster(733).await;
    let n3 = cluster
        .add_node("n3", "az-c", DurabilityClass::Node, None)
        .expect("n3");
    let n4 = cluster
        .add_node("n4", "az-c", DurabilityClass::Node, None)
        .expect("n4");
    let r3 = Arc::new(
        ReplicaState::open("p0", n3.env().log_device().expect("log3"))
            .await
            .expect("r3"),
    );
    let r4 = Arc::new(
        ReplicaState::open("p0", n4.env().log_device().expect("log4"))
            .await
            .expect("r4"),
    );

    let mut owner1 = PartitionOwner::new("n1", head1, token1, Arc::clone(&r1)).expect("owner1");
    owner1.recover_and_activate(n1.env()).await.expect("act e1");
    owner1
        .commit_batch(n1.env(), vec![Bytes::from_static(b"important")])
        .await
        .expect("commit important");
    assert_eq!(r2.last_point().await.position, LogPosition(2));

    for a in ["n1", "n2"] {
        for b in ["n3", "n4"] {
            cluster.apply_fault(&FaultEvent::PartitionPair {
                a: a.to_owned(),
                b: b.to_owned(),
            });
        }
    }

    let mut tracker3 = LivenessTracker::new(Duration::from_secs(15));
    let mut guard3 = StormGuard::default();
    let (head2, tok2) = match attempt_takeover(
        n3.env(),
        "n3",
        "p0",
        &mut tracker3,
        &mut guard3,
        Duration::ZERO,
        None,
    )
    .await
    .expect("takeover e2")
    {
        TakeoverOutcome::Won { head, token } => (head, token),
        other => panic!("expected Won, got {other:?}"),
    };
    let expected_prev = Some(PrevQuorumRef {
        epoch: Epoch(1),
        replicas: BTreeSet::from(["n1".to_owned(), "n2".to_owned()]),
    });
    assert_eq!(head2.prev_quorum, expected_prev);

    let mut owner3 = PartitionOwner::new("n3", head2, tok2, Arc::clone(&r3)).expect("owner3");
    assert!(matches!(
        owner3.recover_and_activate(n3.env()).await,
        Err(ReplError::QuorumFailed { .. })
    ));
    assert!(!owner3.head().activated);

    let (head3, tok3) = run_a6_takeover(n4.env(), "n4", "n3", 1).await;
    assert_eq!(head3.prev_quorum, expected_prev);
    let mut owner4 = PartitionOwner::new("n4", head3, tok3, Arc::clone(&r4)).expect("owner4");
    assert!(matches!(
        owner4.recover_and_activate(n4.env()).await,
        Err(ReplError::QuorumFailed { .. })
    ));

    cluster.apply_fault(&FaultEvent::HealAll);
    cluster.apply_fault(&FaultEvent::PartitionPair {
        a: "n1".to_owned(),
        b: "n4".to_owned(),
    });
    assert_eq!(
        owner4.recover_and_activate(n4.env()).await.expect("act e3"),
        LogPosition(3)
    );
    assert_eq!(owner4.head().prev_quorum, None);
    assert_eq!(
        LogRecord::decode(&r4.snapshot_entries().await[&LogPosition(2)].1).expect("pos 2"),
        LogRecord::Data {
            payload: Bytes::from_static(b"important")
        }
    );
    assert!(matches!(
        owner1.read_index(n1.env()).await,
        Err(ReplError::Fenced {
            promised_epoch: Epoch(3)
        })
    ));
    assert!(owner1.is_stepped_down());
}

#[tokio::test]
async fn non_degraded_regrow_recovers_degraded_segments_after_owner_disk_wipe() {
    // DUR-R4-01 / CONC-R4-01 / INV-R4-01 / REPL-R4-SEC-01 Scenario A:
    // Degraded RF-1 E1 commits 1..=3 to degraded/, regrows to RF-2 E2 with lagging n2,
    // n1 wipes its local disk before activating E2 -> E2 MUST recover 1..=3 from degraded/.
    let mut cluster = SimCluster::new(734, Redundancy::MultiZone);
    let n1 = cluster
        .add_node("n1", "az-a", DurabilityClass::Node, None)
        .expect("n1");
    let n2 = cluster
        .add_node("n2", "az-b", DurabilityClass::Node, None)
        .expect("n2");
    let store = Arc::clone(cluster.store());
    let log1 = n1.env().log_device().expect("log1");
    let log2 = n2.env().log_device().expect("log2");
    let r1 = Arc::new(ReplicaState::open("p0", log1).await.expect("r1"));

    let head1 =
        PartitionHead::initial("p0", "n1", BTreeSet::from(["n1".to_owned()]), 1).expect("h1");
    let tok1 = create_head(store.as_ref(), &head1).await.expect("create");
    let mut owner1 = PartitionOwner::new("n1", head1, tok1, Arc::clone(&r1)).expect("owner1");
    assert_eq!(
        owner1.recover_and_activate(n1.env()).await.expect("act e1"),
        LogPosition(1)
    );
    owner1
        .commit_batch(
            n1.env(),
            vec![Bytes::from_static(b"k1"), Bytes::from_static(b"k2")],
        )
        .await
        .expect("commit k1, k2");

    // Seed n2 with only a lagging prefix [1: B1, 2: k1] (missing committed 3: k2).
    let lagging = r1.entries_from(LogPosition(1), 2).await;
    log2.append(None, &lagging).await.expect("seed lagging n2");
    let r2 = Arc::new(ReplicaState::open("p0", log2).await.expect("r2"));
    cluster.network().set_handler(
        "n2",
        Arc::new(ReplicaRpcHandler {
            replica: Arc::clone(&r2),
            log: Arc::clone(n2.env().sim_log().expect("sim_log2")),
        }),
    );

    let head1_learner = owner1.head().next_add_learner("n2", 2).expect("learner");
    let tok1_learner = must_cas_head(store.as_ref(), owner1.head_token(), &head1_learner).await;
    let head2 = head1_learner.next_promote_regrow("n2", 3).expect("regrow");
    assert!(!head2.degraded && !head2.activated && head2.prev_quorum.is_none());
    let tok2 = must_cas_head(store.as_ref(), &tok1_learner, &head2).await;

    // n1 loses its local disk before activating E2.
    log1.reset(LogPoint::default()).await.expect("wipe log1");
    let r1_wiped = Arc::new(ReplicaState::open("p0", log1).await.expect("r1 wiped"));
    let mut owner2 = PartitionOwner::new("n1", head2, tok2, Arc::clone(&r1_wiped)).expect("owner2");
    assert_eq!(
        owner2
            .recover_and_activate(n1.env())
            .await
            .expect("regrow E2 must recover 1..=3 from degraded/"),
        LogPosition(4)
    );
    let snap1 = r1_wiped.snapshot_entries().await;
    let snap2 = r2.snapshot_entries().await;
    assert_eq!(snap1, snap2);
    assert_eq!(
        LogRecord::decode(&snap1[&LogPosition(3)].1).expect("pos 3"),
        LogRecord::Data {
            payload: Bytes::from_static(b"k2")
        }
    );
    assert_eq!(
        LogRecord::decode(&snap1[&LogPosition(4)].1).expect("pos 4"),
        LogRecord::Barrier { epoch: Epoch(2) }
    );
}

#[tokio::test]
async fn unactivated_a6_takeover_then_regrow_recovers_degraded_and_enforces_epoch_guards() {
    // DUR-R4-01 / CONC-R4-01 Scenario B (zero disk loss):
    // Degraded RF-1 E1 commits 1..=3 -> n2 wins A6 takeover E2 (unactivated) -> promotes n3
    // to RF-2 E3 -> E3 recovers 1..=3 from degraded/ with both n2 and n3 starting empty.
    let mut cluster = SimCluster::new(735, Redundancy::MultiZone);
    let n1 = cluster
        .add_node("n1", "az-a", DurabilityClass::Node, None)
        .expect("n1");
    let n2 = cluster
        .add_node("n2", "az-b", DurabilityClass::Node, None)
        .expect("n2");
    let n3 = cluster
        .add_node("n3", "az-c", DurabilityClass::Node, None)
        .expect("n3");
    let store = Arc::clone(cluster.store());

    let r1 = Arc::new(
        ReplicaState::open("p0", n1.env().log_device().expect("log1"))
            .await
            .expect("r1"),
    );
    let head1 =
        PartitionHead::initial("p0", "n1", BTreeSet::from(["n1".to_owned()]), 1).expect("h1");
    let tok1 = create_head(store.as_ref(), &head1).await.expect("create");
    let mut owner1 = PartitionOwner::new("n1", head1, tok1, Arc::clone(&r1)).expect("owner1");
    owner1.recover_and_activate(n1.env()).await.expect("act e1");
    owner1
        .commit_batch(
            n1.env(),
            vec![Bytes::from_static(b"a"), Bytes::from_static(b"b")],
        )
        .await
        .expect("commit a, b");

    let (head2, tok2) = run_a6_takeover(n2.env(), "n2", "n1", 4).await;
    let head2_l = head2.next_add_learner("n3", 5).expect("add n3");
    let tok2_l = must_cas_head(store.as_ref(), &tok2, &head2_l).await;
    let head3 = head2_l.next_promote_regrow("n3", 6).expect("regrow e3");
    let tok3 = must_cas_head(store.as_ref(), &tok2_l, &head3).await;

    let r2 = Arc::new(
        ReplicaState::open("p0", n2.env().log_device().expect("log2"))
            .await
            .expect("r2"),
    );
    let r3 = Arc::new(
        ReplicaState::open("p0", n3.env().log_device().expect("log3"))
            .await
            .expect("r3"),
    );
    cluster.network().set_handler(
        "n3",
        Arc::new(ReplicaRpcHandler {
            replica: Arc::clone(&r3),
            log: Arc::clone(n3.env().sim_log().expect("sim_log3")),
        }),
    );

    // Unexpected same-epoch degraded segment on non-degraded E3 MUST fail Codec.
    let bad_e3_path =
        degraded_segment_path("p0", Epoch(3), LogPosition(1), LogPosition(1)).expect("path");
    put_degraded_segment(store.as_ref(), "p0", Epoch(3), vec![barrier_entry(1, 3)]).await;
    let mut bad_owner =
        PartitionOwner::new("n2", head3.clone(), tok3.clone(), Arc::clone(&r2)).expect("bad");
    assert!(matches!(
        bad_owner.recover_and_activate(n2.env()).await,
        Err(ReplError::Codec(_))
    ));

    // Higher-epoch degraded segment (E4) MUST fence non-degraded E3 even if E3 segment exists.
    let e4_path =
        degraded_segment_path("p0", Epoch(4), LogPosition(1), LogPosition(1)).expect("path");
    put_degraded_segment(store.as_ref(), "p0", Epoch(4), vec![barrier_entry(1, 4)]).await;
    let mut fenced_owner =
        PartitionOwner::new("n2", head3.clone(), tok3.clone(), Arc::clone(&r2)).expect("fenced");
    assert!(matches!(
        fenced_owner.recover_and_activate(n2.env()).await,
        Err(ReplError::Fenced {
            promised_epoch: Epoch(4)
        })
    ));
    assert!(fenced_owner.is_stepped_down());

    // Remove injected E3/E4 segments -> clean regrow recovers 1..=3 and activates at pos 4.
    store.delete(&bad_e3_path).await.expect("del e3");
    store.delete(&e4_path).await.expect("del e4");
    let mut owner3 = PartitionOwner::new("n2", head3, tok3, Arc::clone(&r2)).expect("owner3");
    assert_eq!(
        owner3.recover_and_activate(n2.env()).await.expect("act e3"),
        LogPosition(4)
    );
    assert_eq!(r2.snapshot_entries().await, r3.snapshot_entries().await);
    assert_eq!(
        LogRecord::decode(&r2.snapshot_entries().await[&LogPosition(3)].1).expect("pos 3"),
        LogRecord::Data {
            payload: Bytes::from_static(b"b")
        }
    );
}

#[tokio::test]
async fn prev_quorum_fallback_skips_stale_member_despite_lagging_learner_barrier() {
    // DUR-R4-02 Path 1: E2 RF-2 {n1, n2} commits [1: B1, 2: B2, 3: k1, 4: k2].
    // Lagging learner n3 holds [1: B1, 2: B2]; stale n1 holds [1: B1] (E1 < E2); intact n2 holds 1..=4.
    // n3 takes over E3 (prev_quorum = {E2, {n1, n2}}) -> MUST NOT accept stale n1; MUST recover 3..=4 from n2.
    let mut cluster = SimCluster::new(736, Redundancy::MultiZone);
    let n1 = cluster
        .add_node("n1", "az-a", DurabilityClass::Node, None)
        .expect("n1");
    let n2 = cluster
        .add_node("n2", "az-b", DurabilityClass::Node, None)
        .expect("n2");
    let n3 = cluster
        .add_node("n3", "az-c", DurabilityClass::Node, None)
        .expect("n3");
    let store = Arc::clone(cluster.store());

    let log1 = n1.env().log_device().expect("log1");
    let log2 = n2.env().log_device().expect("log2");
    let log3 = n3.env().log_device().expect("log3");
    let full_e2 = vec![
        barrier_entry(1, 1),
        barrier_entry(2, 2),
        data_entry(3, 2, b"k1"),
        data_entry(4, 2, b"k2"),
    ];
    log1.append(None, &full_e2[..1]).await.expect("stale n1");
    log2.append(None, &full_e2).await.expect("intact n2");
    log3.append(None, &full_e2[..2]).await.expect("lagging n3");

    let r1 = Arc::new(ReplicaState::open("p0", log1).await.expect("r1"));
    let r2 = Arc::new(ReplicaState::open("p0", log2).await.expect("r2"));
    let r3 = Arc::new(ReplicaState::open("p0", log3).await.expect("r3"));
    cluster.network().set_handler(
        "n1",
        Arc::new(ReplicaRpcHandler {
            replica: Arc::clone(&r1),
            log: Arc::clone(n1.env().sim_log().expect("sim_log1")),
        }),
    );
    cluster.network().set_handler(
        "n2",
        Arc::new(ReplicaRpcHandler {
            replica: Arc::clone(&r2),
            log: Arc::clone(n2.env().sim_log().expect("sim_log2")),
        }),
    );

    let head3 = PartitionHead {
        epoch: Epoch(3),
        revision: 3,
        owner: "n3".to_owned(),
        replicas: BTreeSet::from(["n3".to_owned()]),
        degraded: true,
        activated: false,
        owner_history: BTreeMap::from([
            (2, OwnerHistoryEntry::new(Epoch(2), "n1")),
            (3, OwnerHistoryEntry::new(Epoch(3), "n3")),
        ]),
        prev_quorum: Some(PrevQuorumRef {
            epoch: Epoch(2),
            replicas: BTreeSet::from(["n1".to_owned(), "n2".to_owned()]),
        }),
        ..PartitionHead::initial("p0", "n3", BTreeSet::from(["n3".to_owned()]), 1).expect("h3")
    };
    let tok3 = create_head(store.as_ref(), &head3).await.expect("create");
    let mut owner3 = PartitionOwner::new("n3", head3, tok3, Arc::clone(&r3)).expect("owner3");
    assert_eq!(
        owner3
            .recover_and_activate(n3.env())
            .await
            .expect("must skip stale n1 and recover 3..=4 from n2"),
        LogPosition(5)
    );
    let snap = r3.snapshot_entries().await;
    assert_eq!(
        LogRecord::decode(&snap[&LogPosition(3)].1).expect("pos 3"),
        LogRecord::Data {
            payload: Bytes::from_static(b"k1")
        }
    );
    assert_eq!(
        LogRecord::decode(&snap[&LogPosition(4)].1).expect("pos 4"),
        LogRecord::Data {
            payload: Bytes::from_static(b"k2")
        }
    );
}

#[tokio::test]
async fn prev_quorum_fast_path_rejects_wiped_owner_poisoning_from_lagging_learner() {
    // DUR-R4-02 Path 2 / REPL-R4-SEC-02 Scenario 1 + multi-attempt retry check:
    // E1 RF-2 {n1, n2} commits [1: B1, 2: k1]. n3 is a lagging learner with [1: B1].
    // E3 has owner=n1 (wiped), replicas={n1, n3}, prev_quorum={E1, {n1, n2}}.
    // While n2 is partitioned, repeated retries MUST fail without poisoning n1's disk with n3's B1;
    // once n2 heals, n1 MUST recover 2: k1 from n2 and replicate it to n3.
    let (mut cluster, n1, n2, r1, r2, head1, tok1) = setup_rf2_cluster(737).await;
    let n3 = cluster
        .add_node("n3", "az-c", DurabilityClass::Node, None)
        .expect("n3");
    let store = Arc::clone(cluster.store());

    let mut owner1 = PartitionOwner::new("n1", head1, tok1, Arc::clone(&r1)).expect("owner1");
    owner1.recover_and_activate(n1.env()).await.expect("act e1");
    owner1
        .commit_batch(n1.env(), vec![Bytes::from_static(b"k1=v1")])
        .await
        .expect("commit k1");
    assert_eq!(r2.last_point().await.position, LogPosition(2));

    let log3 = n3.env().log_device().expect("log3");
    log3.append(None, &[barrier_entry(1, 1)])
        .await
        .expect("seed lagging n3");
    let r3 = Arc::new(ReplicaState::open("p0", log3).await.expect("r3"));
    cluster.network().set_handler(
        "n3",
        Arc::new(ReplicaRpcHandler {
            replica: Arc::clone(&r3),
            log: Arc::clone(n3.env().sim_log().expect("sim_log3")),
        }),
    );

    // Shrink E1 -> E2 (unactivated, carries prev_quorum={E1, {n1, n2}}), add n3, promote to E3.
    let head2 = owner1.head().next_shrink_degraded("n1", 2).expect("e2");
    let tok2 = must_cas_head(store.as_ref(), owner1.head_token(), &head2).await;
    let head2_l = head2.next_add_learner("n3", 3).expect("add n3");
    let tok2_l = must_cas_head(store.as_ref(), &tok2, &head2_l).await;
    let head3 = head2_l.next_promote_regrow("n3", 4).expect("e3");
    let tok3 = must_cas_head(store.as_ref(), &tok2_l, &head3).await;
    assert_eq!(
        head3.prev_quorum,
        Some(PrevQuorumRef {
            epoch: Epoch(1),
            replicas: BTreeSet::from(["n1".to_owned(), "n2".to_owned()]),
        })
    );

    // Wipe n1's local disk and partition n2 from n1.
    let log1 = n1.env().log_device().expect("log1");
    log1.reset(LogPoint::default()).await.expect("wipe log1");
    cluster.apply_fault(&FaultEvent::PartitionPair {
        a: "n1".to_owned(),
        b: "n2".to_owned(),
    });

    // Attempt 1 & Attempt 2 (reopened) MUST BOTH fail QuorumFailed and keep n1's disk clean.
    for _ in 0..2 {
        let r1_wiped = Arc::new(ReplicaState::open("p0", log1).await.expect("reopen n1"));
        let mut owner3 =
            PartitionOwner::new("n1", head3.clone(), tok3.clone(), r1_wiped).expect("owner3 retry");
        assert!(matches!(
            owner3.recover_and_activate(n1.env()).await,
            Err(ReplError::QuorumFailed { .. })
        ));
    }

    // Heal n2 -> Attempt 3 recovers [1: B1, 2: k1] from n2, activates at pos 3, replicates to n3.
    cluster.apply_fault(&FaultEvent::HealAll);
    let r1_healed = Arc::new(ReplicaState::open("p0", log1).await.expect("reopen healed"));
    let mut owner3 =
        PartitionOwner::new("n1", head3, tok3, Arc::clone(&r1_healed)).expect("owner3");
    assert_eq!(
        owner3.recover_and_activate(n1.env()).await.expect("act e3"),
        LogPosition(3)
    );
    assert_eq!(
        r1_healed.snapshot_entries().await,
        r3.snapshot_entries().await
    );
    assert_eq!(
        LogRecord::decode(&r1_healed.snapshot_entries().await[&LogPosition(2)].1).expect("pos 2"),
        LogRecord::Data {
            payload: Bytes::from_static(b"k1=v1")
        }
    );
    let _ = n2;
}

#[tokio::test]
async fn prev_quorum_fast_path_rejects_stale_prev_member_in_head_replicas() {
    // DUR-R4-02 symmetric fast-path case:
    // E2 RF-2 {n1, n2} committed [1: B1, 2: B2, 3: k1, 4: k2].
    // E3 has owner=n3 (lagging [1: B1, 2: B2]), replicas={n3, n2} where stale n2 only holds [1: B1] (E1 < E2).
    // Fast path MUST reject stale n2 in head.replicas and fall back to intact n1!
    let mut cluster = SimCluster::new(738, Redundancy::MultiZone);
    let n1 = cluster
        .add_node("n1", "az-a", DurabilityClass::Node, None)
        .expect("n1");
    let n2 = cluster
        .add_node("n2", "az-b", DurabilityClass::Node, None)
        .expect("n2");
    let n3 = cluster
        .add_node("n3", "az-c", DurabilityClass::Node, None)
        .expect("n3");
    let store = Arc::clone(cluster.store());

    let log1 = n1.env().log_device().expect("log1");
    let log2 = n2.env().log_device().expect("log2");
    let log3 = n3.env().log_device().expect("log3");
    let full_e2 = vec![
        barrier_entry(1, 1),
        barrier_entry(2, 2),
        data_entry(3, 2, b"k1"),
        data_entry(4, 2, b"k2"),
    ];
    log1.append(None, &full_e2).await.expect("intact n1");
    log2.append(None, &full_e2[..1]).await.expect("stale n2");
    log3.append(None, &full_e2[..2]).await.expect("lagging n3");

    let r1 = Arc::new(ReplicaState::open("p0", log1).await.expect("r1"));
    let r2 = Arc::new(ReplicaState::open("p0", log2).await.expect("r2"));
    let r3 = Arc::new(ReplicaState::open("p0", log3).await.expect("r3"));
    cluster.network().set_handler(
        "n1",
        Arc::new(ReplicaRpcHandler {
            replica: Arc::clone(&r1),
            log: Arc::clone(n1.env().sim_log().expect("sim_log1")),
        }),
    );
    cluster.network().set_handler(
        "n2",
        Arc::new(ReplicaRpcHandler {
            replica: Arc::clone(&r2),
            log: Arc::clone(n2.env().sim_log().expect("sim_log2")),
        }),
    );

    let head3 = PartitionHead {
        epoch: Epoch(3),
        revision: 3,
        owner: "n3".to_owned(),
        replicas: BTreeSet::from(["n3".to_owned(), "n2".to_owned()]),
        degraded: false,
        activated: false,
        owner_history: BTreeMap::from([
            (2, OwnerHistoryEntry::new(Epoch(2), "n1")),
            (3, OwnerHistoryEntry::new(Epoch(3), "n3")),
        ]),
        prev_quorum: Some(PrevQuorumRef {
            epoch: Epoch(2),
            replicas: BTreeSet::from(["n1".to_owned(), "n2".to_owned()]),
        }),
        ..PartitionHead::initial(
            "p0",
            "n3",
            BTreeSet::from(["n3".to_owned(), "n2".to_owned()]),
            1,
        )
        .expect("h3")
    };
    let tok3 = create_head(store.as_ref(), &head3).await.expect("create");
    let mut owner3 = PartitionOwner::new("n3", head3, tok3, Arc::clone(&r3)).expect("owner3");
    assert_eq!(
        owner3
            .recover_and_activate(n3.env())
            .await
            .expect("must reject stale n2 in fast path and recover 3..=4 from n1"),
        LogPosition(5)
    );
    assert_eq!(r3.snapshot_entries().await, r2.snapshot_entries().await);
    assert_eq!(
        LogRecord::decode(&r3.snapshot_entries().await[&LogPosition(4)].1).expect("pos 4"),
        LogRecord::Data {
            payload: Bytes::from_static(b"k2")
        }
    );
}

/// Wrapper handler that forwards the first `allow_calls` matching `target_method` (or all methods
/// if `target_method` is `None`) to `inner`, then returns `TransportError::Unreachable`.
struct FailAfterNCallsHandler {
    inner: Arc<ReplicaRpcHandler>,
    target_method: Option<&'static str>,
    allow_calls: usize,
    seen: AtomicUsize,
}

impl PeerHandler for FailAfterNCallsHandler {
    fn handle(&self, from_node: &str, method: &str, payload: Bytes) -> PeerResponseFuture<'_> {
        let should_count = self.target_method.is_none_or(|m| m == method);
        if should_count {
            let idx = self.seen.fetch_add(1, Ordering::SeqCst);
            if idx >= self.allow_calls {
                return Box::pin(async {
                    Err(TransportError::Unreachable(
                        "injected mid-catchup failure".to_owned(),
                    ))
                });
            }
        }
        self.inner.handle(from_node, method, payload)
    }
}

async fn seed_committed_rf2_entries(
    env: &strata_sim::SimEnv,
    owner: &mut PartitionOwner,
    total_entries: u64,
) {
    let mut next = 2_u64;
    while next <= total_entries {
        let end = (next + 1023).min(total_entries);
        let batch: Vec<Bytes> = (next..=end)
            .map(|p| Bytes::from(format!("val-{p}")))
            .collect();
        owner.commit_batch(env, batch).await.expect("commit batch");
        next = end + 1;
    }
}

#[tokio::test]
async fn interrupted_multipage_probe_cannot_poison_wiped_prev_quorum_witness() {
    // DUR-R1-01 Path A / CONC-CONV-01:
    // E1 RF-2 {n1, n2} commits 4100 entries (> MAX_ENTRIES_PER_RPC = 4096).
    // E2 shrinks to owner=n1 (wiped, prev_quorum={E1, {n1, n2}}).
    // Attempt 1 fetches Page 1 (1..=4096, containing Barrier(1)) and fails Page 2.
    // Attempt 2 while n2 is partitioned MUST NOT take the local fast path.
    // E3 takeover by n3 MUST NOT accept poisoned n1; once n2 heals, n3 recovers all 1..=4100.
    let (mut cluster, n1, n2, r1, r2, head1, tok1) = setup_rf2_cluster(739).await;
    let n3 = cluster
        .add_node("n3", "az-c", DurabilityClass::Node, None)
        .expect("n3");
    let store = Arc::clone(cluster.store());

    let mut owner1 = PartitionOwner::new("n1", head1, tok1, Arc::clone(&r1)).expect("owner1");
    owner1.recover_and_activate(n1.env()).await.expect("act e1");
    seed_committed_rf2_entries(n1.env(), &mut owner1, 4100).await;
    assert_eq!(r2.last_point().await.position, LogPosition(4100));

    let head2 = owner1.head().next_shrink_degraded("n1", 20).expect("e2");
    let tok2 = must_cas_head(store.as_ref(), owner1.head_token(), &head2).await;

    // Wipe n1's disk and configure n2 to allow initial probe (max_entries=0) + Page 1, fail Page 2.
    let log1 = n1.env().log_device().expect("log1");
    log1.reset(LogPoint::default()).await.expect("wipe log1");
    let n2_inner = Arc::new(ReplicaRpcHandler {
        replica: Arc::clone(&r2),
        log: Arc::clone(n2.env().sim_log().expect("sim_log2")),
    });
    cluster.network().set_handler(
        "n2",
        Arc::new(FailAfterNCallsHandler {
            inner: Arc::clone(&n2_inner),
            target_method: Some(METHOD_PROBE),
            allow_calls: 2, // 0: max_entries=0 header probe, 1: Page 1 (1..=4096), 2+: fail
            seen: AtomicUsize::new(0),
        }),
    );

    // Attempt 1: Page 1 writes 1..=4096 (including Barrier(1)), Page 2 fails with QuorumFailed.
    let r1_attempt1 = Arc::new(ReplicaState::open("p0", log1).await.expect("reopen n1"));
    let mut owner2 =
        PartitionOwner::new("n1", head2.clone(), tok2.clone(), Arc::clone(&r1_attempt1))
            .expect("owner2");
    assert!(matches!(
        owner2.recover_and_activate(n1.env()).await,
        Err(ReplError::QuorumFailed { .. })
    ));
    assert_eq!(r1_attempt1.last_point().await.position, LogPosition(4096));
    assert!(r1_attempt1.contains_barrier_for_epoch(Epoch(1)).await);

    // Attempt 2 after restart while n2 is unreachable: MUST reject local fast path.
    cluster.apply_fault(&FaultEvent::PartitionPair {
        a: "n1".to_owned(),
        b: "n2".to_owned(),
    });
    let r1_attempt2 = Arc::new(ReplicaState::open("p0", log1).await.expect("reopen n1 #2"));
    let mut owner2_retry =
        PartitionOwner::new("n1", head2.clone(), tok2.clone(), Arc::clone(&r1_attempt2))
            .expect("owner2 retry");
    assert!(matches!(
        owner2_retry.recover_and_activate(n1.env()).await,
        Err(ReplError::QuorumFailed { .. })
    ));

    // Expose poisoned n1 over the network; n3 takes over E3 while n2 is unreachable.
    cluster.network().set_handler(
        "n1",
        Arc::new(ReplicaRpcHandler {
            replica: Arc::clone(&r1_attempt2),
            log: Arc::clone(n1.env().sim_log().expect("sim_log1")),
        }),
    );
    cluster.apply_fault(&FaultEvent::PartitionPair {
        a: "n3".to_owned(),
        b: "n2".to_owned(),
    });
    let (head3, tok3) = run_a6_takeover(n3.env(), "n3", "n1", 10).await;
    assert_eq!(head3.prev_quorum, head2.prev_quorum);
    let r3 = Arc::new(
        ReplicaState::open("p0", n3.env().log_device().expect("log3"))
            .await
            .expect("r3"),
    );
    let mut owner3 =
        PartitionOwner::new("n3", head3.clone(), tok3.clone(), Arc::clone(&r3)).expect("owner3");
    assert!(
        matches!(
            owner3.recover_and_activate(n3.env()).await,
            Err(ReplError::QuorumFailed { .. })
        ),
        "n3 must reject poisoned n1 even though n1 holds Barrier(1) through pos 4096"
    );

    // Heal n2 and restore healthy handler -> n3 skips poisoned n1, recovers 4097..=4100 from n2.
    cluster.apply_fault(&FaultEvent::HealAll);
    cluster.network().set_handler("n2", n2_inner);
    assert_eq!(
        owner3
            .recover_and_activate(n3.env())
            .await
            .expect("n3 recovers full prefix from intact n2"),
        LogPosition(4101)
    );
    let snap = r3.snapshot_entries().await;
    assert_eq!(
        LogRecord::decode(&snap[&LogPosition(4100)].1).expect("pos 4100"),
        LogRecord::Data {
            payload: Bytes::from_static(b"val-4100")
        }
    );
}

fn install_replica_handler(
    cluster: &SimCluster,
    node_id: &str,
    env: &strata_sim::SimEnv,
    replica: &Arc<ReplicaState>,
) -> Arc<ReplicaRpcHandler> {
    let handler = Arc::new(ReplicaRpcHandler {
        replica: Arc::clone(replica),
        log: Arc::clone(env.sim_log().expect("sim_log")),
    });
    let cloned: Arc<ReplicaRpcHandler> = Arc::clone(&handler);
    cluster.network().set_handler(node_id, cloned);
    handler
}

async fn assert_data_payload(replica: &ReplicaState, pos: u64, expected: &[u8]) {
    let snap = replica.snapshot_entries().await;
    assert_eq!(
        LogRecord::decode(&snap[&LogPosition(pos)].1).expect("decode entry"),
        LogRecord::Data {
            payload: Bytes::copy_from_slice(expected),
        }
    );
}

#[tokio::test]
async fn interrupted_multichunk_replicate_cannot_poison_wiped_prev_quorum_follower() {
    // DUR-R1-01 Path B / CONC-CONV-02:
    // 1. Verify head.rs rejects re-adding a prev_quorum member while prev_quorum is pending.
    // 2. Normal RF-2 {n1, n2} -> RF-3 {n1, n2, n3} regrow at E2 (prev_quorum={E1, {n1, n2}}):
    //    wiped n2 receives Append Chunk 1 (1..=4096, containing Barrier(1)), then Chunk 2 fails.
    // 3. Both n2's local shrink/takeover and n3's shrink MUST reject poisoned n2 while n1 is down.
    // 4. Once n1 heals, E4 recovers all 1..=4101 from intact n1 with zero data loss.
    let (mut cluster, n1, n2, r1, _r2, head1, tok1) = setup_rf2_cluster(740).await;
    let n3 = cluster
        .add_node("n3", "az-c", DurabilityClass::Node, None)
        .expect("n3");
    let store = Arc::clone(cluster.store());

    let mut owner1 = PartitionOwner::new("n1", head1, tok1, Arc::clone(&r1)).expect("owner1");
    owner1.recover_and_activate(n1.env()).await.expect("act e1");
    seed_committed_rf2_entries(n1.env(), &mut owner1, 4100).await;

    let unactivated_shrink = owner1
        .head()
        .next_shrink_degraded("n1", 19)
        .expect("shrink");
    assert!(matches!(
        unactivated_shrink.next_add_learner("n2", 20),
        Err(CoordError::InvalidTransition(_))
    ));

    let head1_l = owner1.head().next_add_learner("n3", 21).expect("add n3");
    let tok1_l = must_cas_head(store.as_ref(), owner1.head_token(), &head1_l).await;
    let head2 = head1_l.next_promote_regrow("n3", 22).expect("promote n3");
    let tok2 = must_cas_head(store.as_ref(), &tok1_l, &head2).await;

    let log2 = n2.env().log_device().expect("log2");
    log2.reset(LogPoint::default()).await.expect("wipe log2");
    let r2_wiped = Arc::new(ReplicaState::open("p0", log2).await.expect("reopen n2"));
    let n2_inner = install_replica_handler(&cluster, "n2", n2.env(), &r2_wiped);
    cluster.network().set_handler(
        "n2",
        Arc::new(FailAfterNCallsHandler {
            inner: n2_inner,
            target_method: Some(METHOD_APPEND),
            allow_calls: 1, // Chunk 1 (1..=4096) succeeds; Chunk 2 fails
            seen: AtomicUsize::new(0),
        }),
    );

    let r3 = Arc::new(
        ReplicaState::open("p0", n3.env().log_device().expect("log3"))
            .await
            .expect("r3"),
    );
    install_replica_handler(&cluster, "n3", n3.env(), &r3);

    let mut owner2 =
        PartitionOwner::new("n1", head2.clone(), tok2.clone(), Arc::clone(&r1)).expect("owner2");
    assert!(matches!(
        owner2.recover_and_activate(n1.env()).await,
        Err(ReplError::QuorumFailed { .. })
    ));
    assert_eq!(r2_wiped.last_point().await.position, LogPosition(4096));
    assert!(r2_wiped.contains_barrier_for_epoch(Epoch(1)).await);

    let r2_reopened = Arc::new(ReplicaState::open("p0", log2).await.expect("reopen n2 #2"));
    install_replica_handler(&cluster, "n2", n2.env(), &r2_reopened);
    for peer in ["n2", "n3"] {
        cluster.apply_fault(&FaultEvent::PartitionPair {
            a: "n1".to_owned(),
            b: peer.to_owned(),
        });
    }

    let head3 = head2.next_shrink_degraded("n3", 30).expect("e3");
    let tok3 = must_cas_head(store.as_ref(), &tok2, &head3).await;
    let mut owner3 = PartitionOwner::new("n3", head3.clone(), tok3.clone(), r3).expect("owner3");
    assert!(matches!(
        owner3.recover_and_activate(n3.env()).await,
        Err(ReplError::QuorumFailed { .. })
    ));

    let head4_n2 = head3
        .next_takeover(
            "n2",
            40,
            Some(ArchiveFenceRef {
                survivor_node: "n3".to_owned(),
                next_seq: 1,
            }),
        )
        .expect("e4");
    let tok4_n2 = must_cas_head(store.as_ref(), &tok3, &head4_n2).await;
    let mut owner4_n2 =
        PartitionOwner::new("n2", head4_n2, tok4_n2, Arc::clone(&r2_reopened)).expect("owner4_n2");
    assert!(matches!(
        owner4_n2.recover_and_activate(n2.env()).await,
        Err(ReplError::QuorumFailed { .. })
    ));

    cluster.apply_fault(&FaultEvent::HealAll);
    assert_eq!(
        owner4_n2
            .recover_and_activate(n2.env())
            .await
            .expect("n2 recovers full prefix from intact n1"),
        LogPosition(4102)
    );
    assert_data_payload(&r2_reopened, 4100, b"val-4100").await;
}

#[tokio::test]
async fn interrupted_same_epoch_multichunk_catchup_rejects_partial_and_heals_on_completion() {
    // Same-epoch activated catch-up safety + liveness:
    // E1 RF-2 {n1, n2} commits 1..=4100; wiped n2 gets Chunk 1 (1..=4096) with
    // catchup_target=(4101, E1) while Chunk 2 fails -> incomplete until n1 completes catch-up,
    // after which healed n2 satisfies E2 prev_quorum alone with zero data loss.
    let (mut cluster, n1, n2, r1, _r2, head1, tok1) = setup_rf2_cluster(741).await;
    let n3 = cluster
        .add_node("n3", "az-c", DurabilityClass::Node, None)
        .expect("n3");
    let store = Arc::clone(cluster.store());

    let mut owner1 = PartitionOwner::new("n1", head1, tok1, Arc::clone(&r1)).expect("owner1");
    owner1.recover_and_activate(n1.env()).await.expect("act e1");
    seed_committed_rf2_entries(n1.env(), &mut owner1, 4100).await;

    let log2 = n2.env().log_device().expect("log2");
    log2.reset(LogPoint::default()).await.expect("wipe log2");
    let r2_wiped = Arc::new(ReplicaState::open("p0", log2).await.expect("reopen n2"));
    let n2_inner = install_replica_handler(&cluster, "n2", n2.env(), &r2_wiped);
    cluster.network().set_handler(
        "n2",
        Arc::new(FailAfterNCallsHandler {
            inner: n2_inner,
            target_method: Some(METHOD_APPEND),
            allow_calls: 2, // 0: LogMismatch -> backtrack to 1, 1: Chunk 1 (1..=4096), 2+: fail
            seen: AtomicUsize::new(0),
        }),
    );

    assert!(matches!(
        owner1
            .commit_batch(n1.env(), vec![Bytes::from_static(b"val-4101")])
            .await,
        Err(ReplError::QuorumFailed { .. })
    ));
    assert_eq!(r2_wiped.last_point().await.position, LogPosition(4096));

    let r2_reopened = Arc::new(ReplicaState::open("p0", log2).await.expect("reopen n2 #2"));
    let probe_req = ProbeRequest {
        partition_id: "p0".to_owned(),
        epoch: Epoch(1),
        entries_after: LogPosition(0),
        max_entries: 0,
    };
    match r2_reopened
        .handle_probe(log2, &probe_req)
        .await
        .expect("probe n2")
    {
        ProbeResponse::Ok {
            last_point,
            min_witness_point,
            ..
        } => {
            assert_eq!(last_point.position, LogPosition(4096));
            assert_eq!(min_witness_point.position, LogPosition(4101));
            assert!(!ReplicaMeta::point_ge(last_point, min_witness_point));
        }
        other @ ProbeResponse::Fenced { .. } => {
            panic!("expected ProbeResponse::Ok, got {other:?}")
        }
    }
    let mut bad_rehydrate = PartitionOwner::new(
        "n1",
        owner1.head().clone(),
        owner1.head_token().clone(),
        Arc::clone(&r2_reopened),
    )
    .expect("bad_rehydrate");
    assert!(matches!(
        bad_rehydrate.recover_and_activate(n2.env()).await,
        Err(ReplError::InvalidRequest(_))
    ));

    install_replica_handler(&cluster, "n2", n2.env(), &r2_reopened);
    owner1
        .commit_batch(n1.env(), vec![Bytes::from_static(b"val-4102")])
        .await
        .expect("complete catch-up to n2");
    assert_eq!(r2_reopened.last_point().await.position, LogPosition(4102));

    cluster.apply_fault(&FaultEvent::PartitionPair {
        a: "n1".to_owned(),
        b: "n3".to_owned(),
    });
    let head2 = owner1.head().next_takeover("n3", 25, None).expect("e2");
    let tok2 = must_cas_head(store.as_ref(), owner1.head_token(), &head2).await;
    let r3 = Arc::new(
        ReplicaState::open("p0", n3.env().log_device().expect("log3"))
            .await
            .expect("r3"),
    );
    let mut owner2 = PartitionOwner::new("n3", head2, tok2, Arc::clone(&r3)).expect("owner2");
    assert_eq!(
        owner2
            .recover_and_activate(n3.env())
            .await
            .expect("healed n2 satisfies prev_quorum after reaching catchup_target"),
        LogPosition(4103)
    );
    assert_data_payload(&r3, 4102, b"val-4102").await;
}
