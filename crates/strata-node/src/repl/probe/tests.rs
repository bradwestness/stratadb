use std::future::{Future, ready};
use std::sync::Arc;

use bytes::Bytes;
use rand::SeedableRng;
use rand::rngs::SmallRng;
use strata_substrate::memory::{ManualClock, MemoryLogDevice, MemoryObjectStore};
use strata_substrate::{DurabilityClass, LogError, LogReplayPage, TransportError};

use super::super::quorum_recovery::{probe_current_peers, reconcile_prev_quorum_if_needed};
use super::super::rpc::LogRecord;
use super::super::transport::replicate_to_peer;
use super::*;
use crate::coord::{OwnerHistoryEntry, PartitionHead, PrevQuorumRef, create_head};
use crate::repl::PartitionOwner;

mod archive;

struct ReplayLog {
    base: Option<LogPoint>,
    inner: MemoryLogDevice,
}

impl LogDevice for ReplayLog {
    fn durability(&self) -> DurabilityClass {
        self.inner.durability()
    }

    async fn append(
        &self,
        truncate_after: Option<LogPosition>,
        entries: &[LogEntry],
    ) -> Result<(), LogError> {
        self.inner.append(truncate_after, entries).await
    }

    fn reset(&self, _base: LogPoint) -> impl Future<Output = Result<(), LogError>> + Send {
        ready(Err(LogError::Io("unexpected reset during probe".into())))
    }

    async fn read(&self, from: LogPosition, max: usize) -> Result<Vec<LogEntry>, LogError> {
        self.inner.read(from, max).await
    }

    async fn read_for_replay(
        &self,
        from: LogPosition,
        max: usize,
    ) -> Result<LogReplayPage, LogError> {
        Ok(LogReplayPage {
            base: self.base,
            entries: self.read(from, max).await?,
        })
    }

    fn trim_before(
        &self,
        _position: LogPosition,
    ) -> impl Future<Output = Result<(), LogError>> + Send {
        ready(Err(LogError::Io("unexpected trim during probe".into())))
    }

    async fn save_meta(&self, meta: &ReplicaMeta) -> Result<(), LogError> {
        self.inner.save_meta(meta).await
    }

    async fn load_meta(&self) -> Result<Option<ReplicaMeta>, LogError> {
        self.inner.load_meta().await
    }
}

struct TestReplica {
    log: ReplayLog,
    state: Arc<ReplicaState>,
}

impl TestReplica {
    async fn new(base: Option<LogPoint>, entries: &[LogEntry]) -> Self {
        let inner = MemoryLogDevice::new();
        if let Some(base) = base {
            inner.reset(base).await.unwrap();
        }
        let tip_epoch = entries.last().map_or(Epoch(0), |entry| entry.epoch);
        inner
            .save_meta(&ReplicaMeta {
                promised_epoch: Epoch(2).max(base.unwrap_or_default().epoch).max(tip_epoch),
                min_witness_point: base.unwrap_or_default(),
            })
            .await
            .unwrap();
        inner.append(None, entries).await.unwrap();
        let log = ReplayLog { base, inner };
        let state = Arc::new(ReplicaState::open("p0", &log).await.unwrap());
        Self { log, state }
    }
}

#[derive(Default)]
struct ProbeTransport(BTreeMap<String, TestReplica>);

impl Transport for ProbeTransport {
    async fn call(
        &self,
        peer: &str,
        method: &str,
        payload: Bytes,
    ) -> Result<Bytes, TransportError> {
        let remote = self
            .0
            .get(peer)
            .ok_or_else(|| TransportError::Unreachable(peer.to_owned()))?;
        remote
            .state
            .dispatch_rpc(&remote.log, method, &payload)
            .await
    }
}

#[derive(Default)]
struct TestEnv {
    transport: ProbeTransport,
    store: MemoryObjectStore,
    clock: ManualClock,
    local_log: Option<ReplayLog>,
}

impl Env for TestEnv {
    type PrimaryStore = MemoryObjectStore;
    type Log = ReplayLog;
    type PeerTransport = ProbeTransport;
    type EnvClock = ManualClock;
    type Rng = SmallRng;

    fn primary_store(&self) -> &Self::PrimaryStore {
        &self.store
    }

    fn log_device(&self) -> Option<&Self::Log> {
        self.local_log.as_ref()
    }

    fn transport(&self) -> &Self::PeerTransport {
        &self.transport
    }

    fn clock(&self) -> &Self::EnvClock {
        &self.clock
    }

    fn with_rng<T>(&self, f: impl FnOnce(&mut Self::Rng) -> T) -> T {
        f(&mut SmallRng::seed_from_u64(42))
    }
}

const CONTEXT: ReplicationContext<'static> = ReplicationContext {
    partition_id: "p0",
    epoch: Epoch(3),
    commit_index: LogPosition(0),
};

fn point(position: u64, epoch: u64) -> LogPoint {
    LogPoint {
        position: LogPosition(position),
        epoch: Epoch(epoch),
    }
}

fn entry(point: LogPoint, record: &LogRecord) -> LogEntry {
    LogEntry {
        position: point.position,
        epoch: point.epoch,
        payload: record.encode().unwrap(),
    }
}

fn data(position: u64, epoch: u64) -> LogEntry {
    entry(
        point(position, epoch),
        &LogRecord::Data {
            payload: Bytes::from_static(b"data"),
        },
    )
}

async fn recover_prior(
    env: &TestEnv,
    local: &TestReplica,
    candidate: &str,
) -> Result<LogPosition, ReplError> {
    let mut head = PartitionHead::initial("p0", candidate, [candidate.into()].into(), 1).unwrap();
    head.epoch = CONTEXT.epoch;
    head.prev_quorum = Some(PrevQuorumRef {
        epoch: Epoch(2),
        replicas: ["a".into(), "b".into()].into(),
    });
    let mut prior = OwnerHistoryEntry::new(Epoch(2), "b");
    prior.first_position = Some(LogPosition(2));
    head.owner_history.insert(2, prior);
    let probed = probe_current_peers(
        env,
        &local.log,
        &head,
        &local.state,
        &[],
        CONTEXT.commit_index,
        &mut BTreeMap::new(),
    )
    .await?;
    reconcile_prev_quorum_if_needed(env, &local.log, candidate, &head, &local.state, &probed).await
}

async fn check_prior_recovery(reset_base: LogPoint, reset_entries: &[LogEntry]) {
    let prefix = [
        data(1, 1),
        entry(point(2, 2), &LogRecord::Barrier { epoch: Epoch(2) }),
    ];
    let local = TestReplica::new(None, &prefix).await;
    let reset = TestReplica::new(Some(reset_base), reset_entries).await;
    let mut env = TestEnv::default();
    env.transport.0.insert("a".into(), reset);

    // The reset peer alone provides neither the missing writes nor prior-quorum proof.
    assert!(matches!(
        recover_prior(&env, &local, "c").await,
        Err(ReplError::QuorumFailed { .. })
    ));
    assert_eq!(local.state.last_point().await, point(2, 2));

    let complete = [prefix.as_slice(), &[data(3, 2), data(4, 2)]].concat();
    env.transport
        .0
        .insert("b".into(), TestReplica::new(None, &complete).await);
    recover_prior(&env, &local, "c").await.unwrap();
    assert_eq!(local.state.entries_from(LogPosition(1), 10).await, complete);
    for peer in env.transport.0.values() {
        assert_eq!(
            peer.log.load_meta().await.unwrap().unwrap().promised_epoch,
            Epoch(3)
        );
    }
}

#[tokio::test]
async fn matching_base_only_peer_cannot_satisfy_prior_quorum() {
    check_prior_recovery(point(2, 2), &[]).await;
}

#[tokio::test]
async fn reset_backed_local_barrier_alone_cannot_satisfy_prior_quorum() {
    let barrier = entry(point(2, 2), &LogRecord::Barrier { epoch: Epoch(2) });
    let local = TestReplica::new(Some(point(1, 1)), &[barrier]).await;
    assert!(matches!(
        recover_prior(&TestEnv::default(), &local, "a").await,
        Err(ReplError::QuorumFailed { .. })
    ));
}

#[tokio::test]
async fn prior_recovery_skips_unmatched_newer_reset_peers() {
    check_prior_recovery(point(3, 2), &[]).await;
    check_prior_recovery(point(3, 2), &[data(4, 2)]).await;
}

#[tokio::test]
async fn complete_prior_witness_proves_published_barrier_at_or_below_local_base() {
    for base in [point(2, 2), point(3, 2)] {
        let local = TestReplica::new(Some(base), &[]).await;
        let mut env = TestEnv::default();
        let mut entries = [data(1, 1), data(2, 2), data(3, 2), data(4, 2)];
        env.transport
            .0
            .insert("b".into(), TestReplica::new(None, &entries).await);
        assert!(matches!(
            recover_prior(&env, &local, "c").await,
            Err(ReplError::QuorumFailed { .. })
        ));

        entries[1] = entry(point(2, 2), &LogRecord::Barrier { epoch: Epoch(2) });
        env.transport
            .0
            .insert("b".into(), TestReplica::new(None, &entries).await);
        recover_prior(&env, &local, "c").await.unwrap();
        assert_eq!(local.state.last_point().await, point(4, 2));
        assert_eq!(local.state.barrier_position_for_epoch(Epoch(2)).await, None);
    }
}

async fn probe(env: &TestEnv, local: &TestReplica) -> Option<ProbeSummary> {
    probe_peer_and_reconcile(
        env,
        &local.log,
        ProbeContext {
            rpc: CONTEXT,
            generation: 1,
        },
        &local.state,
        "peer",
        None,
        &mut BTreeMap::new(),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn reset_peer_suffix_is_adopted_from_a_matching_local_point_without_witness_credit() {
    let prefix = [data(1, 1), data(2, 2)];
    let local = TestReplica::new(None, &prefix).await;
    let suffix = [data(3, 2)];
    let peer = TestReplica::new(Some(point(2, 2)), &suffix).await;
    let mut env = TestEnv::default();
    env.transport.0.insert("peer".into(), peer);
    let summary = probe(&env, &local).await.unwrap();
    assert!(!summary.witness_complete);
    assert_eq!(local.state.last_entry().await, Some(suffix[0].clone()));
}

#[tokio::test]
async fn local_reset_recovery_checks_peer_point_before_adopting_suffix() {
    let base = point(2, 2);
    let local = TestReplica::new(Some(base), &[]).await;
    let mut env = TestEnv::default();

    for entries in [&[data(1, 1)][..], &[data(1, 1), data(2, 1), data(3, 2)]] {
        env.transport
            .0
            .insert("peer".into(), TestReplica::new(None, entries).await);
        assert!(probe(&env, &local).await.is_none());
        assert_eq!(local.state.last_point().await, base);
        assert_eq!(
            local.log.read(LogPosition(1), 10).await.unwrap(),
            [] as [LogEntry; 0]
        );
    }

    let entries = [data(1, 1), data(2, 2), data(3, 2)];
    env.transport
        .0
        .insert("peer".into(), TestReplica::new(None, &entries).await);
    assert!(probe(&env, &local).await.unwrap().witness_complete);
    assert_eq!(
        local.log.read(LogPosition(1), 10).await.unwrap(),
        entries[2..]
    );
}

fn activation_head(peers: &[&str]) -> PartitionHead {
    let mut head = PartitionHead::initial(
        "p0",
        "owner",
        peers
            .iter()
            .map(|peer| (*peer).to_owned())
            .chain(["owner".into()])
            .collect(),
        1,
    )
    .unwrap();
    head.epoch = CONTEXT.epoch;
    head.revision = 3;
    let mut prior = OwnerHistoryEntry::new(Epoch(2), "b");
    prior.first_position = Some(LogPosition(1));
    head.owner_history = [
        (2, prior),
        (head.epoch.0, OwnerHistoryEntry::new(head.epoch, "owner")),
    ]
    .into();
    head.prev_quorum = Some(PrevQuorumRef {
        epoch: Epoch(2),
        replicas: ["a".into(), "b".into()].into(),
    });
    head
}

async fn activation_owner(
    env: &TestEnv,
    local: Arc<ReplicaState>,
    head: PartitionHead,
) -> PartitionOwner {
    let token = create_head(&env.store, &head).await.unwrap();
    PartitionOwner::new("owner", head, token, local).unwrap()
}

#[tokio::test]
async fn activation_retry_confirms_barrier_at_peer_reset_base() {
    let target = point(17, 3);
    let mut entries = vec![entry(point(1, 2), &LogRecord::Barrier { epoch: Epoch(2) })];
    entries.extend((2..17).map(|position| data(position, 2)));
    entries.push(entry(target, &LogRecord::Barrier { epoch: Epoch(3) }));
    let local = TestReplica::new(None, &entries).await;
    let mut env = TestEnv {
        local_log: Some(local.log),
        ..TestEnv::default()
    };
    env.transport
        .0
        .insert("a".into(), TestReplica::new(Some(target), &[]).await);
    let mut owner = activation_owner(&env, Arc::clone(&local.state), activation_head(&["a"])).await;

    assert_eq!(
        owner.recover_and_activate(&env).await.unwrap(),
        target.position
    );
    assert!(owner.head().activated);
    assert_eq!(local.state.last_point().await, target);
    let peer = &env.transport.0["a"].state;
    assert_eq!(peer.last_point().await, target);
    assert_eq!(peer.last_entry().await, None);
}

#[tokio::test]
async fn activation_reprobes_earlier_reset_peer_after_prior_witness_fills_gap() {
    check_activation_reprobes_after_peer_catchup(&["a", "b"]).await;
    check_activation_reprobes_after_peer_catchup(&["a"]).await;
}

async fn check_activation_reprobes_after_peer_catchup(peers: &[&str]) {
    let base = point(7, 2);
    let mut entries = vec![entry(point(1, 2), &LogRecord::Barrier { epoch: Epoch(2) })];
    entries.extend((2..=7).map(|position| data(position, 2)));
    let local = TestReplica::new(None, &entries[..5]).await;
    let mut env = TestEnv {
        local_log: Some(local.log),
        ..TestEnv::default()
    };
    env.transport
        .0
        .insert("a".into(), TestReplica::new(Some(base), &[]).await);
    env.transport
        .0
        .insert("b".into(), TestReplica::new(None, &entries).await);
    let mut owner = activation_owner(&env, Arc::clone(&local.state), activation_head(peers)).await;

    let barrier = point(8, 3);
    assert_eq!(
        owner.recover_and_activate(&env).await.unwrap(),
        barrier.position
    );
    assert!(owner.head().activated);
    assert_eq!(local.state.last_point().await, barrier);
    assert_eq!(local.state.entries_from(LogPosition(1), 7).await, entries);
    assert_eq!(env.transport.0["a"].state.last_point().await, barrier);
}

#[tokio::test]
async fn replication_with_a_cursor_past_target_backtracks_and_honors_fencing() {
    let entries = [data(1, 2), data(2, 2)];
    let local = TestReplica::new(None, &entries).await;
    let mut env = TestEnv {
        local_log: Some(local.log),
        ..TestEnv::default()
    };
    env.transport
        .0
        .insert("peer".into(), TestReplica::new(None, &entries[..1]).await);
    let peer = &env.transport.0["peer"];
    let mut cursor = BTreeMap::from([("peer".into(), LogPosition(3))]);
    let target = LogPosition(2);
    replicate_to_peer(&env, CONTEXT, &local.state, "peer", target, &mut cursor)
        .await
        .unwrap();
    assert_eq!(peer.state.entries_from(LogPosition(1), 2).await, entries);
    assert_eq!(cursor["peer"], LogPosition(3));

    peer.state.fence_epoch(&peer.log, Epoch(4)).await.unwrap();
    assert!(matches!(
        replicate_to_peer(&env, CONTEXT, &local.state, "peer", target, &mut cursor).await,
        Err(ReplError::Fenced {
            promised_epoch: Epoch(4)
        })
    ));
}
