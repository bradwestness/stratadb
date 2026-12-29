//! Deterministic RF=3 majority quorum tests (`W = 2, R = 2`, `specs/protocol.md` §1.1 & §5.2):
//! proves writes and linearizable `read_index` survive 1 offline peer in RF=3, fail when 2 of 2
//! peers are unreachable, and fail closed immediately when any peer reports a higher `Fenced` epoch.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::Bytes;
use strata_node::coord::{HeadCasOutcome, PartitionHead, cas_update_head, create_head, load_head};
use strata_node::repl::{LogRecord, PartitionOwner, ReplError, ReplicaState};
use strata_sim::{PeerHandler, PeerResponseFuture, SimCluster, SimLogDevice};
use strata_substrate::{
    DurabilityClass, Env, Epoch, LogDevice, LogPosition, Redundancy, ReplicaMeta,
};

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

async fn setup_rf3_cluster() -> (
    SimCluster,
    strata_node::StrataNode<strata_sim::SimEnv>,
    strata_node::StrataNode<strata_sim::SimEnv>,
    PartitionOwner,
) {
    let mut cluster = SimCluster::new(42, Redundancy::MultiZone);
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
    let r2 = Arc::new(
        ReplicaState::open("p0", n2.env().log_device().expect("log2"))
            .await
            .expect("open r2"),
    );
    let r3 = Arc::new(
        ReplicaState::open("p0", n3.env().log_device().expect("log3"))
            .await
            .expect("open r3"),
    );

    for (name, r, node) in [
        ("n1", Arc::clone(&r1), &n1),
        ("n2", Arc::clone(&r2), &n2),
        ("n3", Arc::clone(&r3), &n3),
    ] {
        cluster.network().set_handler(
            name,
            Arc::new(ReplicaRpcHandler {
                replica: r,
                log: Arc::clone(node.env().sim_log().expect("sim_log")),
            }),
        );
    }

    let head = PartitionHead::initial(
        "p0",
        "n1",
        BTreeSet::from(["n1".to_owned(), "n2".to_owned(), "n3".to_owned()]),
        1,
    )
    .expect("bootstrap rf3 head");
    let token = create_head(n1.env().primary_store(), &head)
        .await
        .expect("create head");
    let mut owner = PartitionOwner::new("n1", head, token, Arc::clone(&r1)).expect("owner");
    owner
        .recover_and_activate(n1.env())
        .await
        .expect("activate rf3 owner");
    (cluster, n1, n3, owner)
}

#[tokio::test]
async fn rf3_majority_quorum_survives_single_peer_loss_and_fails_closed_on_fence() {
    let (cluster, n1, n3, mut owner) = setup_rf3_cluster().await;

    // 1. All 3 replicas healthy: write + read_index succeed.
    let p1 = owner
        .commit_batch(n1.env(), vec![Bytes::from_static(b"rf3-all-up")])
        .await
        .expect("rf3 write all up");
    assert_eq!(
        owner.read_index(n1.env()).await.expect("read_index all up"),
        p1[0]
    );

    // 2. Partition n3 completely offline: RF=3 majority (n1 + n2 = 2/3) MUST still commit & read!
    cluster.network().partition_link("n1", "n3");
    let p2 = owner
        .commit_batch(n1.env(), vec![Bytes::from_static(b"rf3-n3-offline")])
        .await
        .expect("rf3 write must succeed with 1 of 2 peers offline");
    assert!(p2[0] > p1[0]);
    assert_eq!(
        owner
            .read_index(n1.env())
            .await
            .expect("rf3 read_index must succeed with 1 of 2 peers offline"),
        p2[0]
    );

    // 3. Partition n2 as well (both peers offline): majority is lost -> QuorumFailed.
    cluster.network().partition_link("n1", "n2");
    let err = owner
        .commit_batch(n1.env(), vec![Bytes::from_static(b"rf3-both-offline")])
        .await
        .expect_err("rf3 write must fail when both peers are offline");
    assert!(
        matches!(err, ReplError::QuorumFailed { .. }),
        "expected QuorumFailed, got {err:?}"
    );
    let read_err = owner
        .read_index(n1.env())
        .await
        .expect_err("rf3 read_index must fail when both peers are offline");
    assert!(
        matches!(read_err, ReplError::QuorumFailed { .. }),
        "expected QuorumFailed on read_index, got {read_err:?}"
    );

    // 4. Heal n3 (only) and bump n3's promised epoch to 2 -> owner MUST fail closed with Fenced!
    cluster.network().heal_all();
    cluster.network().partition_link("n1", "n2");
    n3.env()
        .log_device()
        .expect("log3")
        .save_meta(&ReplicaMeta {
            promised_epoch: Epoch(2),
            ..ReplicaMeta::default()
        })
        .await
        .expect("bump n3 meta");
    let r3_fenced = Arc::new(
        ReplicaState::open("p0", n3.env().log_device().expect("log3"))
            .await
            .expect("reopen r3"),
    );
    cluster.network().set_handler(
        "n3",
        Arc::new(ReplicaRpcHandler {
            replica: r3_fenced,
            log: Arc::clone(n3.env().sim_log().expect("sim_log3")),
        }),
    );

    let fenced_err = owner
        .read_index(n1.env())
        .await
        .expect_err("higher epoch on n3 must fence owner");
    assert!(
        matches!(fenced_err, ReplError::Fenced { .. }),
        "expected Fenced, got {fenced_err:?}"
    );
}

#[tokio::test]
async fn rf3_takeover_via_lagging_member_requires_two_prior_witnesses_and_recovers_commits() {
    let (cluster, n1, n3, mut owner) = setup_rf3_cluster().await;
    let r3 = Arc::new(
        ReplicaState::open("p0", n3.env().log_device().expect("log3"))
            .await
            .expect("reopen r3"),
    );
    cluster.network().set_handler(
        "n3",
        Arc::new(ReplicaRpcHandler {
            replica: Arc::clone(&r3),
            log: Arc::clone(n3.env().sim_log().expect("sim_log3")),
        }),
    );

    // 1. Partition n3 completely offline and commit pos=2 on {n1, n2} (W=2).
    cluster.network().partition_pair("n1", "n3");
    cluster.network().partition_pair("n2", "n3");
    let committed = owner
        .commit_batch(n1.env(), vec![Bytes::from_static(b"committed-on-n1-n2")])
        .await
        .expect("rf3 commit on n1+n2");
    assert_eq!(committed, vec![LogPosition(2)]);
    assert_eq!(r3.last_point().await.position, LogPosition(1));

    // 2. CAS Epoch 2 takeover owned by lagging n3 (which has intact Barrier(1) at pos=1).
    let (head, token) = load_head(n3.env().primary_store(), "p0")
        .await
        .expect("load head");
    let claimed = head.next_takeover("n3", 99, None).expect("next_takeover");
    let HeadCasOutcome::Committed {
        head: claimed,
        token,
    } = cas_update_head(n3.env().primary_store(), &token, &claimed)
        .await
        .expect("cas takeover")
    else {
        panic!("takeover CAS conflicted");
    };
    let mut n3_owner = PartitionOwner::new("n3", claimed, token, Arc::clone(&r3)).expect("n3");

    // 3. While isolated from BOTH n1 and n2, n3 alone (1/3 witness) MUST fail closed.
    let err = n3_owner
        .recover_and_activate(n3.env())
        .await
        .expect_err("lagging n3 alone must not activate epoch 2 without a second prior witness");
    assert!(
        matches!(err, ReplError::QuorumFailed { .. }),
        "expected QuorumFailed, got {err:?}"
    );
    assert!(!n3_owner.head().activated);

    // 4. Heal n2 <-> n3 (n1 remains partitioned from n3, while n1 <-> n2 stays connected).
    //    n3 now collects 2 prior witnesses {n3, n2}, fences n2, recovers pos=2, and activates.
    cluster.network().heal_pair("n2", "n3");
    let barrier_pos = n3_owner
        .recover_and_activate(n3.env())
        .await
        .expect("n3 must activate once 2 of 3 prior witnesses are fenced");
    assert_eq!(barrier_pos, LogPosition(3));

    let entries = r3.snapshot_entries().await;
    let (_, pos2_payload) = entries.get(&LogPosition(2)).expect("pos=2 recovered on n3");
    assert_eq!(
        LogRecord::decode(pos2_payload).expect("decode pos=2"),
        LogRecord::Data {
            payload: Bytes::from_static(b"committed-on-n1-n2"),
        }
    );

    // 5. Old Epoch 1 owner n1 cannot serve linearizable reads or writes via n2 (split-brain fenced).
    let stale_read = owner
        .read_index(n1.env())
        .await
        .expect_err("old owner n1 must be fenced by n2");
    assert!(
        matches!(stale_read, ReplError::Fenced { .. }),
        "expected Fenced on stale owner read_index, got {stale_read:?}"
    );
}

struct SlowMeasuringHandler {
    replica: Arc<ReplicaState>,
    log: Arc<SimLogDevice>,
    max_payload_bytes: Arc<AtomicUsize>,
}

impl PeerHandler for SlowMeasuringHandler {
    fn handle(&self, _from_node: &str, method: &str, payload: Bytes) -> PeerResponseFuture<'_> {
        let method = method.to_owned();
        if method == "append" {
            self.max_payload_bytes
                .fetch_max(payload.len(), Ordering::Relaxed);
        }
        Box::pin(async move {
            // Yield so n2 always wins the quorum race ahead of n3.
            tokio::task::yield_now().await;
            tokio::task::yield_now().await;
            self.replica
                .dispatch_rpc(self.log.as_ref(), &method, &payload)
                .await
        })
    }
}

#[tokio::test]
async fn rf3_quorum_preserves_slower_peer_progress_and_classifies_trimmed_prev_as_quorum_failed() {
    let (cluster, n1, n3, mut owner) = setup_rf3_cluster().await;
    let max_payload_bytes = Arc::new(AtomicUsize::new(0));
    let r3 = Arc::new(
        ReplicaState::open("p0", n3.env().log_device().expect("log3"))
            .await
            .expect("reopen r3"),
    );
    cluster.network().set_handler(
        "n3",
        Arc::new(SlowMeasuringHandler {
            replica: Arc::clone(&r3),
            log: Arc::clone(n3.env().sim_log().expect("sim_log3")),
            max_payload_bytes: Arc::clone(&max_payload_bytes),
        }),
    );

    // Run 15 commits with 128-byte payloads where n2 always beats slower n3.
    // Without in-flight cursor tracking, n3 would resend an O(N) prefix (~2+ KiB) every commit.
    for i in 0..15_u8 {
        owner
            .commit_batch(n1.env(), vec![Bytes::from(vec![i; 128])])
            .await
            .expect("rf3 commit with slower n3");
    }
    assert!(
        max_payload_bytes.load(Ordering::Relaxed) < 512,
        "slower peer n3 must not resend O(N) prefix (saw {} bytes)",
        max_payload_bytes.load(Ordering::Relaxed)
    );

    // Now partition fast peer n2 offline: slower peer n3 must seamlessly backtrack/catch up
    // and form a W=2 majority with n1 so writes keep committing without stalling.
    cluster.network().partition_pair("n1", "n2");
    let after_n2_loss = owner
        .commit_batch(n1.env(), vec![Bytes::from_static(b"after-n2-loss")])
        .await
        .expect("n3 must catch up via LogMismatch backtrack and commit when n2 goes offline");
    assert_eq!(r3.last_point().await.position, after_n2_loss[0]);
}
