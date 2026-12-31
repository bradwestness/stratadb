//! Regression tests for true historical PITR (`pitr.rs`):
//! - TTL-at-target semantics (no dropping live-at-target docs expired at `now`, no resurrecting
//!   docs that were already expired before `target_timestamp_us`).
//! - Fail-closed rejection when log retention has evicted history past `target_timestamp_us`.

use std::collections::BTreeSet;
use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use strata_substrate::memory::{ManualClock, MemoryLogDevice, MemoryObjectStore, NoopTransport};
use strata_substrate::{Clock, Env, LogDevice, Redundancy};

use crate::coord::{PartitionHead, create_head};
use crate::doc::{
    DeleteRequest, DocStoreConfig, PartitionDocumentStore, PutRequest, ScanRequest, WriteExpiry,
};
use crate::ops::{AuditActor, OpsError, restore_to_point};
use crate::repl::{PartitionOwner, ReplicaState};

struct PitrTestEnv {
    store: MemoryObjectStore,
    log: MemoryLogDevice,
    clock: ManualClock,
    rng: std::sync::Mutex<rand::rngs::SmallRng>,
}

impl PitrTestEnv {
    fn new() -> Self {
        use rand::SeedableRng;
        Self {
            store: MemoryObjectStore::new(Redundancy::MultiZone),
            log: MemoryLogDevice::new(),
            clock: ManualClock::new(0, 1_700_000_000_000_000),
            rng: std::sync::Mutex::new(rand::rngs::SmallRng::seed_from_u64(42)),
        }
    }
}

impl Env for PitrTestEnv {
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
        &NoopTransport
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

async fn open_store(env: &PitrTestEnv, pid: &str) -> PartitionDocumentStore {
    let head = PartitionHead::initial(pid, "n1", BTreeSet::from(["n1".into()]), 1).unwrap();
    let tok = create_head(env.primary_store(), &head).await.unwrap();
    let replica = Arc::new(ReplicaState::open(pid, &env.log).await.unwrap());
    let owner = PartitionOwner::new("n1", head, tok, replica).unwrap();
    PartitionDocumentStore::open_and_activate(owner, env, DocStoreConfig::default())
        .await
        .unwrap()
}

fn enc(k: &str) -> Bytes {
    strata_keys::encode_tuple(&[strata_keys::KeyElement::String(k.to_owned())]).unwrap()
}

#[tokio::test]
async fn pitr_evaluates_ttl_at_target_timestamp_not_wall_now() {
    let src_env = PitrTestEnv::new();
    let tgt_env = PitrTestEnv::new();
    let mut src = open_store(&src_env, "p-src-ttl").await;
    let mut tgt = open_store(&tgt_env, "p-tgt-ttl").await;

    let t0 = src_env.clock.wall().0;
    // Doc A expires at t0 + 10s (alive at target t0 + 5s, expired at now t0 + 25s).
    src.put(
        &src_env,
        PutRequest {
            key: enc("alive_at_target"),
            json: Bytes::from_static(br#"{"v":"a"}"#),
            expiry: Some(WriteExpiry::TtlSeconds(10)),
            ..PutRequest::default()
        },
    )
    .await
    .unwrap();
    // Doc B expires at t0 + 2s (already expired before target t0 + 5s), then overwritten at t0 + 25s.
    src.put(
        &src_env,
        PutRequest {
            key: enc("expired_before_target"),
            json: Bytes::from_static(br#"{"v":"b-stale"}"#),
            expiry: Some(WriteExpiry::TtlSeconds(2)),
            ..PutRequest::default()
        },
    )
    .await
    .unwrap();
    // Doc C expires at t0 + 10s (alive at target t0 + 5s), then explicitly deleted at t0 + 25s.
    src.put(
        &src_env,
        PutRequest {
            key: enc("deleted_after_target"),
            json: Bytes::from_static(br#"{"v":"c-alive"}"#),
            expiry: Some(WriteExpiry::TtlSeconds(10)),
            ..PutRequest::default()
        },
    )
    .await
    .unwrap();

    let target_ts = t0 + 5_000_000;
    src_env.clock.advance(Duration::from_secs(25));

    // Overwrite Doc B and delete Doc C after target_ts (after both TTLs passed at wall-now).
    src.put(
        &src_env,
        PutRequest {
            key: enc("expired_before_target"),
            json: Bytes::from_static(br#"{"v":"b-new"}"#),
            ..PutRequest::default()
        },
    )
    .await
    .unwrap();
    src.delete(
        &src_env,
        DeleteRequest {
            key: enc("deleted_after_target"),
            if_version: None,
            idempotency_key: None,
        },
    )
    .await
    .unwrap();

    let rep = restore_to_point(
        &src_env,
        &tgt_env,
        1,
        &mut src,
        &mut tgt,
        target_ts,
        AuditActor {
            sub: "ops".into(),
            client_id: None,
        },
        "verify ttl at target",
    )
    .await
    .unwrap();
    assert_eq!(rep.restored_documents, 2);

    let scan = tgt
        .scan_linearizable(&tgt_env, &ScanRequest::default())
        .await
        .unwrap();
    let keys: BTreeSet<Bytes> = scan.documents.into_iter().map(|d| d.key).collect();
    assert!(keys.contains(&enc("alive_at_target")));
    assert!(keys.contains(&enc("deleted_after_target")));
    assert!(!keys.contains(&enc("expired_before_target")));
}

#[tokio::test]
async fn pitr_fails_closed_when_retained_log_starts_after_target_timestamp() {
    let src_env = PitrTestEnv::new();
    let mut src = open_store(&src_env, "p-src-gap").await;

    src.put(
        &src_env,
        PutRequest {
            key: enc("k1"),
            json: Bytes::from_static(br#"{"v":1}"#),
            ..PutRequest::default()
        },
    )
    .await
    .unwrap();
    let target_ts = src_env.clock.wall().0;

    src_env.clock.advance(Duration::from_secs(10));
    let _ = src
        .put(
            &src_env,
            PutRequest {
                key: enc("k1"),
                json: Bytes::from_static(br#"{"v":2}"#),
                ..PutRequest::default()
            },
        )
        .await
        .unwrap();
    src_env.clock.advance(Duration::from_secs(10));
    let v3 = src
        .put(
            &src_env,
            PutRequest {
                key: enc("k2"),
                json: Bytes::from_static(br#"{"v":3}"#),
                ..PutRequest::default()
            },
        )
        .await
        .unwrap()
        .version;

    // Evict local log strictly before v3 and reopen ReplicaState so earliest_available == v3 (after target_ts).
    src_env.log.trim_before(v3.position).await.unwrap();
    let trimmed_replica = ReplicaState::open("p-src-gap", &src_env.log).await.unwrap();
    trimmed_replica.advance_commit_index(v3.position).await;

    let mut state = super::pitr::PitrReplayState::default();
    let err = super::pitr::replay_feed_history_into_state(
        &src_env,
        src.owner().head(),
        &trimmed_replica,
        target_ts,
        &mut state,
    )
    .await
    .expect_err("must fail closed when log history before target expired");
    assert!(matches!(err, OpsError::InvalidArgument(_)), "got {err:?}");
}
