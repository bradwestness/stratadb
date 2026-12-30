//! Unit tests for deterministic time-travel `History` and point-in-time `as_of` queries.

use std::num::NonZeroU64;

use bytes::Bytes;
use strata_substrate::memory::{ManualClock, MemoryLogDevice, MemoryObjectStore, NoopTransport};
use strata_substrate::{Env, Epoch, LogDevice, LogEntry, LogPosition, Redundancy};

use crate::doc::{
    CommittedMutation, DeleteReason, DocLogRecord, DocRecordKind, DocumentExpiry, TtlMode,
};
use crate::feed::FeedError;
use crate::repl::{LogRecord, ReplicaState};

use super::{
    HistoryQuery, HistoryVersionEntry, filter_and_limit_history, read_key_as_of, read_key_history,
    resolve_as_of_entry, scan_key_history_batches_bounded,
};

struct TestEnv {
    store: MemoryObjectStore,
    log: MemoryLogDevice,
    transport: NoopTransport,
    clock: ManualClock,
    rng: std::sync::Mutex<rand::rngs::SmallRng>,
}

impl TestEnv {
    fn new() -> Self {
        use rand::SeedableRng;
        Self {
            store: MemoryObjectStore::new(Redundancy::MultiZone),
            log: MemoryLogDevice::new(),
            transport: NoopTransport,
            clock: ManualClock::new(0, 1_700_000_000_000_000),
            rng: std::sync::Mutex::new(rand::rngs::SmallRng::seed_from_u64(42)),
        }
    }
}

impl Env for TestEnv {
    type PrimaryStore = MemoryObjectStore;
    type Log = MemoryLogDevice;
    type PeerTransport = NoopTransport;
    type EnvClock = ManualClock;
    type Rng = rand::rngs::SmallRng;

    fn primary_store(&self) -> &Self::PrimaryStore {
        &self.store
    }
    fn log_device(&self) -> Option<&Self::Log> {
        Some(&self.log)
    }
    fn transport(&self) -> &Self::PeerTransport {
        &self.transport
    }
    fn clock(&self) -> &Self::EnvClock {
        &self.clock
    }
    fn local_node_epoch(&self, _node_id: &str) -> Option<NonZeroU64> {
        Some(NonZeroU64::MIN)
    }
    fn with_rng<T>(&self, f: impl FnOnce(&mut Self::Rng) -> T) -> T {
        let mut g = self.rng.lock().unwrap();
        f(&mut g)
    }
}

fn sample_entries() -> Vec<HistoryVersionEntry> {
    vec![
        HistoryVersionEntry {
            epoch: Epoch(1),
            position: LogPosition(1),
            committed_at_micros: 1_000,
            deleted: false,
            json: Some(Bytes::from_static(br#"{"v":1}"#)),
            expiry: DocumentExpiry::NEVER,
            delete_reason: None,
        },
        HistoryVersionEntry {
            epoch: Epoch(1),
            position: LogPosition(2),
            committed_at_micros: 2_000,
            deleted: false,
            json: Some(Bytes::from_static(br#"{"v":2}"#)),
            expiry: DocumentExpiry::NEVER,
            delete_reason: None,
        },
        HistoryVersionEntry {
            epoch: Epoch(1),
            position: LogPosition(3),
            committed_at_micros: 3_000,
            deleted: true,
            json: Some(Bytes::from_static(br#"{"v":2}"#)),
            expiry: DocumentExpiry::NEVER,
            delete_reason: Some(DeleteReason::Write),
        },
    ]
}

#[test]
fn resolve_as_of_handles_before_create_versions_and_delete() {
    let entries = sample_entries();
    assert!(resolve_as_of_entry(&entries, 500).is_none());
    assert_eq!(
        resolve_as_of_entry(&entries, 1_500).map(|e| e.position),
        Some(LogPosition(1))
    );
    assert_eq!(
        resolve_as_of_entry(&entries, 2_500).map(|e| e.position),
        Some(LogPosition(2))
    );
    assert!(resolve_as_of_entry(&entries, 3_000).is_none());
}

#[test]
fn resolve_as_of_handles_non_monotonic_timestamps_and_ttl_expiry() {
    let entries = vec![
        HistoryVersionEntry {
            epoch: Epoch(1),
            position: LogPosition(1),
            committed_at_micros: 5_000,
            deleted: false,
            json: Some(Bytes::from_static(br#"{"v":1}"#)),
            expiry: DocumentExpiry {
                ttl_mode: TtlMode::Duration,
                ttl_s: 1,
                expires_at_us: 10_000,
            },
            delete_reason: None,
        },
        HistoryVersionEntry {
            epoch: Epoch(2),
            position: LogPosition(2),
            committed_at_micros: 3_000,
            deleted: false,
            json: Some(Bytes::from_static(br#"{"v":2}"#)),
            expiry: DocumentExpiry::NEVER,
            delete_reason: None,
        },
    ];
    // Non-monotonic: pos 1 has timestamp 5_000 > pos 2's 3_000.
    assert_eq!(
        resolve_as_of_entry(&entries, 6_000).map(|e| e.position),
        Some(LogPosition(1))
    );
    // TTL-expired at exact expires_at_us = 10_000 and after.
    assert!(resolve_as_of_entry(&entries, 10_000).is_none());
    assert!(resolve_as_of_entry(&entries, 12_000).is_none());
}

#[test]
fn filter_and_limit_respects_bounds_and_reverse() {
    let entries = sample_entries();
    let filtered = filter_and_limit_history(
        entries,
        HistoryQuery {
            since_micros: Some(1_500),
            as_of_micros: Some(3_000),
            limit: 1,
            reverse: true,
        },
    );
    assert_eq!(filtered.len(), 1);
    assert_eq!(filtered[0].position, LogPosition(3));
    assert!(filtered[0].deleted);
}

fn encode_put_entry(
    pos: u64,
    key: &[u8],
    json: &'static [u8],
    ts: i64,
    expiry: DocumentExpiry,
) -> LogEntry {
    let doc_rec = DocLogRecord {
        kind: DocRecordKind::Put,
        updated_at_micros: ts,
        request_fingerprint: 0,
        idempotency_key: None,
        mutations: vec![CommittedMutation::Put {
            key: Bytes::copy_from_slice(key),
            new_json: Bytes::from_static(json),
            previous: None,
            expiry,
        }],
    };
    let payload = LogRecord::Data {
        payload: doc_rec.encode().expect("encode doc record"),
    }
    .encode()
    .expect("encode log record");
    LogEntry {
        epoch: Epoch(1),
        position: LogPosition(pos),
        payload,
    }
}

fn encode_barrier_entry(pos: u64) -> LogEntry {
    let payload = LogRecord::Barrier { epoch: Epoch(1) }
        .encode()
        .expect("encode barrier");
    LogEntry {
        epoch: Epoch(1),
        position: LogPosition(pos),
        payload,
    }
}

#[tokio::test]
async fn scan_continues_past_empty_control_batch_and_enforces_scan_limit() {
    let env = TestEnv::new();
    let target_key = b"k1";
    let mut entries = Vec::new();
    for pos in 1..=4 {
        entries.push(encode_barrier_entry(pos));
    }
    entries.push(encode_put_entry(
        5,
        target_key,
        br#"{"ok":true}"#,
        5_000,
        DocumentExpiry::NEVER,
    ));
    env.log.append(None, &entries).await.expect("append");
    let replica = ReplicaState::open("p0", &env.log).await.expect("open");
    replica.advance_commit_index(LogPosition(5)).await;

    let mut seen = Vec::new();
    let read_pos =
        scan_key_history_batches_bounded(&env, None, Some(&replica), "p0", target_key, 4, 4, |e| {
            seen.push(e);
        })
        .await
        .expect("scan past empty control batch");
    assert_eq!(read_pos, LogPosition(5));
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].position, LogPosition(5));

    let err = scan_key_history_batches_bounded(
        &env,
        None,
        Some(&replica),
        "p0",
        target_key,
        1,
        2,
        |_| {},
    )
    .await
    .expect_err("must fail when scan limit is exhausted");
    assert!(matches!(err, FeedError::ScanLimitExceeded { .. }));
}

#[tokio::test]
async fn read_key_as_of_handles_non_monotonic_timestamps_and_ttl_expiry() {
    let env = TestEnv::new();
    let key = b"k1";
    let expiring = DocumentExpiry {
        ttl_mode: TtlMode::Duration,
        ttl_s: 1,
        expires_at_us: 8_000,
    };
    let entries = vec![
        encode_put_entry(1, key, br#"{"v":1}"#, 5_000, expiring),
        encode_put_entry(2, key, br#"{"v":2}"#, 3_000, DocumentExpiry::NEVER),
    ];
    env.log.append(None, &entries).await.expect("append");
    let replica = ReplicaState::open("p0", &env.log).await.expect("open");
    replica.advance_commit_index(LogPosition(2)).await;

    // Non-monotonic: pos 1 (ts=5_000) wins over pos 2 (ts=3_000) at as_of=6_000.
    let (live, pos) = read_key_as_of(&env, None, Some(&replica), "p0", key, 6_000)
        .await
        .expect("as_of at 6_000");
    assert_eq!(pos, LogPosition(2));
    assert_eq!(live.as_ref().map(|e| e.position), Some(LogPosition(1)));
    assert_eq!(live.unwrap().expiry, expiring);

    // At as_of=8_000, pos 1 has expired via TTL -> returns None.
    let (expired, _) = read_key_as_of(&env, None, Some(&replica), "p0", key, 8_000)
        .await
        .expect("as_of at 8_000");
    assert!(expired.is_none());
}

#[tokio::test]
async fn read_key_history_propagates_position_expired_fail_closed() {
    let env = TestEnv::new();
    let mut entries = Vec::new();
    for pos in 1..=4 {
        entries.push(encode_put_entry(
            pos,
            b"k1",
            br#"{"v":1}"#,
            pos.cast_signed() * 1_000,
            DocumentExpiry::NEVER,
        ));
    }
    env.log.append(None, &entries).await.expect("append");
    env.log.trim_before(LogPosition(3)).await.expect("trim");
    let replica = ReplicaState::open("p0", &env.log).await.expect("open");
    replica.advance_commit_index(LogPosition(4)).await;

    let err = read_key_history(
        &env,
        None,
        Some(&replica),
        "p0",
        b"k1",
        HistoryQuery::default(),
    )
    .await
    .expect_err("must propagate PositionExpired instead of swallowing");
    assert!(matches!(
        err,
        FeedError::PositionExpired {
            earliest_available: LogPosition(3)
        }
    ));
}
