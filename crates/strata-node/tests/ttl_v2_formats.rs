//! Wire-format and backwards-compatibility tests for `DocLogRecord` v2 and `STST` v2
//! (`specs/formats.md` §3.1 & §4.1).

use std::num::NonZeroU64;

use bytes::{BufMut, Bytes, BytesMut};
use strata_node::doc::{
    CommittedMutation, DeleteReason, DocLogRecord, DocRecordKind, DocumentExpiry, DocumentVersion,
    PreviousDocSnapshot, TtlMode,
};
use strata_node::sst::{
    SST_BLOCK_TARGET, SstBuilder, SstError, SstReader, SstRecord, SstStore, manifest::ManifestScope,
};
use strata_substrate::{
    Epoch, LogPosition, Redundancy,
    memory::{ManualClock, MemoryLogDevice, MemoryObjectStore, NoopTransport},
};

struct TestEnv {
    store: MemoryObjectStore,
    clock: ManualClock,
    transport: NoopTransport,
    rng: std::sync::Mutex<rand::rngs::SmallRng>,
}

impl TestEnv {
    fn new() -> Self {
        use rand::SeedableRng;
        Self {
            store: MemoryObjectStore::new(Redundancy::MultiZone),
            clock: ManualClock::new(0, 1_700_000_000_000_000),
            transport: NoopTransport,
            rng: std::sync::Mutex::new(rand::rngs::SmallRng::seed_from_u64(42)),
        }
    }
}

impl strata_substrate::Env for TestEnv {
    type PrimaryStore = MemoryObjectStore;
    type Log = MemoryLogDevice;
    type PeerTransport = NoopTransport;
    type EnvClock = ManualClock;
    type Rng = rand::rngs::SmallRng;

    fn primary_store(&self) -> &Self::PrimaryStore {
        &self.store
    }

    fn log_device(&self) -> Option<&Self::Log> {
        None
    }

    fn transport(&self) -> &Self::PeerTransport {
        &self.transport
    }

    fn clock(&self) -> &Self::EnvClock {
        &self.clock
    }

    fn with_rng<T>(&self, f: impl FnOnce(&mut Self::Rng) -> T) -> T {
        let mut guard = self.rng.lock().unwrap();
        f(&mut guard)
    }
}

#[test]
fn doc_log_record_v2_roundtrip_and_v1_decode_compatibility() {
    let prev = PreviousDocSnapshot {
        json: Bytes::from_static(br#"{"v":1}"#),
        version: DocumentVersion {
            epoch: Epoch(1),
            position: LogPosition(2),
        },
        updated_at_micros: 1_000_000,
        expiry: DocumentExpiry {
            ttl_mode: TtlMode::Duration,
            ttl_s: 30,
            expires_at_us: 31_000_000,
        },
    };
    let rec = DocLogRecord {
        kind: DocRecordKind::Batch,
        updated_at_micros: 5_000_000,
        request_fingerprint: 0xdead_beef,
        idempotency_key: Some("ttl-idem-1".to_owned()),
        mutations: vec![
            CommittedMutation::Put {
                key: Bytes::from_static(b"k1"),
                new_json: Bytes::from_static(br#"{"v":2}"#),
                previous: Some(prev.clone()),
                expiry: DocumentExpiry {
                    ttl_mode: TtlMode::Default,
                    ttl_s: 60,
                    expires_at_us: 65_000_000,
                },
            },
            CommittedMutation::Patch {
                key: Bytes::from_static(b"k2"),
                new_json: Bytes::from_static(br#"{"v":3}"#),
                previous: prev.clone(),
                expiry: DocumentExpiry::NEVER,
            },
            CommittedMutation::Delete {
                key: Bytes::from_static(b"k3"),
                previous: prev,
                reason: DeleteReason::Expired,
            },
            CommittedMutation::NoopDelete {
                key: Bytes::from_static(b"k4"),
            },
        ],
    };
    let encoded = rec.encode().expect("encode v2");
    assert_eq!(encoded[0], 0x02, "new records must encode version 0x02");
    assert_eq!(DocLogRecord::decode(&encoded).expect("decode v2"), rec);

    // Hand-craft a legacy v1 Put + Delete record and verify v2 decoder reads it cleanly.
    let mut v1 = BytesMut::new();
    v1.put_u8(0x01); // version = 1
    v1.put_u8(DocRecordKind::Batch as u8);
    v1.put_i64(2_000_000);
    v1.put_u64(7);
    v1.put_u16(0); // no idempotency key
    v1.put_u16(2); // 2 mutations
    // Mutation 1: Put k1 {"a":1} with no previous
    v1.put_u8(0x01);
    v1.put_u16(2);
    v1.put_slice(b"k1");
    v1.put_u32(7);
    v1.put_slice(br#"{"a":1}"#);
    v1.put_u8(0);
    // Mutation 2: Delete k2 with v1 previous snapshot (no reason byte, no expiry bytes)
    v1.put_u8(0x03);
    v1.put_u16(2);
    v1.put_slice(b"k2");
    v1.put_u32(7);
    v1.put_slice(br#"{"b":2}"#);
    v1.put_u64(1);
    v1.put_u64(3);
    v1.put_i64(1_500_000);

    let decoded_v1 = DocLogRecord::decode(&v1).expect("decode legacy v1");
    assert_eq!(decoded_v1.mutations.len(), 2);
    assert_eq!(
        decoded_v1.mutations[0],
        CommittedMutation::Put {
            key: Bytes::from_static(b"k1"),
            new_json: Bytes::from_static(br#"{"a":1}"#),
            previous: None,
            expiry: DocumentExpiry::default(),
        }
    );
    assert_eq!(
        decoded_v1.mutations[1],
        CommittedMutation::Delete {
            key: Bytes::from_static(b"k2"),
            previous: PreviousDocSnapshot {
                json: Bytes::from_static(br#"{"b":2}"#),
                version: DocumentVersion {
                    epoch: Epoch(1),
                    position: LogPosition(3),
                },
                updated_at_micros: 1_500_000,
                expiry: DocumentExpiry::default(),
            },
            reason: DeleteReason::Write,
        }
    );
}

#[tokio::test]
async fn sst_v2_tracks_per_block_min_expires_at_and_populates_sst_ref() {
    let big_val = Bytes::from(vec![b'a'; SST_BLOCK_TARGET]);
    let rec_no_ttl = SstRecord {
        key: Bytes::from_static(b"a-no-ttl"),
        version: DocumentVersion {
            epoch: Epoch(1),
            position: LogPosition(1),
        },
        updated_at_micros: 100,
        value: Some(big_val.clone()),
        expiry: DocumentExpiry::NEVER,
    };
    let rec_later = SstRecord {
        key: Bytes::from_static(b"b-later"),
        version: DocumentVersion {
            epoch: Epoch(1),
            position: LogPosition(2),
        },
        updated_at_micros: 100,
        value: Some(Bytes::from_static(br#"{"b":1}"#)),
        expiry: DocumentExpiry {
            ttl_mode: TtlMode::Duration,
            ttl_s: 120,
            expires_at_us: 120_000_100,
        },
    };
    let rec_sooner = SstRecord {
        key: Bytes::from_static(b"c-sooner"),
        version: DocumentVersion {
            epoch: Epoch(1),
            position: LogPosition(3),
        },
        updated_at_micros: 100,
        value: Some(Bytes::from_static(br#"{"c":1}"#)),
        expiry: DocumentExpiry {
            ttl_mode: TtlMode::Default,
            ttl_s: 30,
            expires_at_us: 30_000_100,
        },
    };
    let rec_tombstone = SstRecord {
        key: Bytes::from_static(b"d-tombstone"),
        version: DocumentVersion {
            epoch: Epoch(1),
            position: LogPosition(4),
        },
        updated_at_micros: 100,
        value: None,
        expiry: DocumentExpiry::default(),
    };

    let mut builder = SstBuilder::new();
    for rec in [&rec_no_ttl, &rec_later, &rec_sooner, &rec_tombstone] {
        builder.add(rec).unwrap();
    }
    let bytes = builder.finish().unwrap();
    let reader = SstReader::open(bytes.clone()).unwrap();
    assert_eq!(reader.format_version(), 2);
    assert_eq!(reader.block_count(), 2);
    // Block 0 only contains rec_no_ttl (never expires) -> min_expires_at_us == None!
    assert_eq!(reader.block_min_expires_at_us(0), None);
    // Block 1 contains rec_later (120_000_100), rec_sooner (30_000_100), rec_tombstone -> 30_000_100!
    assert_eq!(reader.block_min_expires_at_us(1), Some(30_000_100));
    assert_eq!(reader.min_expires_at_us(), Some(30_000_100));

    for expected in [&rec_no_ttl, &rec_later, &rec_sooner, &rec_tombstone] {
        assert_eq!(reader.get(&expected.key).unwrap().as_ref(), Some(expected));
    }

    // SstStore::prepare populates SstRef.min_expires_at_us from the v2 SST!
    let env = TestEnv::new();
    let scope = ManifestScope::new(NonZeroU64::MIN, "0000000000000001").unwrap();
    let store = SstStore::new(&env, scope);
    let prepared = store.prepare(bytes).unwrap();
    let uploaded = store.upload(&prepared).await.unwrap();
    assert_eq!(uploaded.min_expires_at_us, Some(30_000_100));

    // Tombstone with non-zero TTL metadata must be rejected.
    let bad_tombstone = SstRecord {
        key: Bytes::from_static(b"bad"),
        version: DocumentVersion {
            epoch: Epoch(1),
            position: LogPosition(1),
        },
        updated_at_micros: 100,
        value: None,
        expiry: DocumentExpiry::NEVER,
    };
    let mut bad_builder = SstBuilder::new();
    assert!(matches!(
        bad_builder.add(&bad_tombstone),
        Err(SstError::InvalidRecord(_))
    ));
}
