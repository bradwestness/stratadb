//! v1.0 Golden Format Compatibility & Forward-Compatibility Test Suite (`specs/formats.md`).
//!
//! Pins binary wire layouts (`strata-keys`, `STLE`, `STSG`, `STFN`, `STST`, `STEN` chunked
//! `AES-256-GCM`) and verifies every persisted JSON coordination record ignores unknown fields
//! for safe rolling upgrades.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;
use std::sync::Mutex;

use bytes::Bytes;
use rand::SeedableRng;
use strata_keys::{KeyElement, KeyspaceId, encode_stored_key};
use strata_node::archive::{Segment, SegmentBuilder, SegmentFence, SegmentHeader};
use strata_node::catalog::{KeyspaceSchema, PartitionRoutingEntry, RoutingPointer, RoutingTable};
use strata_node::coord::{
    LivenessRecord, LivenessRenewer, PartitionHead, RetentionClass, create_head, head_path,
    load_head,
};
use strata_node::doc::{DocumentExpiry, DocumentVersion};
use strata_node::dr::{
    ClusterGenerationMarker, RegionDrState, RegionState, WitnessLease, WitnessLeaseConfig,
    WitnessLeaseGuard, WitnessStandbyObserver, WitnessTakeoverOutcome, WitnessTakeoverRequest,
    should_mirror_path,
};
use strata_node::feed::ConsumerWindowState;
use strata_node::ops::{AuditActor, AuditRecord, UpgradeGate, unsafe_recover_head};
use strata_node::repl::{STLE_VERSION_V1, StleHeader, StleKind, decode_stle, encode_stle};
use strata_node::security::{
    DEK_LEN, ENVELOPE_MAGIC, ENVELOPE_VERSION, EnvelopeCipher, EnvelopeHeader,
    KeyManagementService, LocalStaticKms, NONCE_LEN, SecurityError,
};
use strata_node::sst::manifest::{CurrentManifest, SstManifest};
use strata_node::sst::{SstBuilder, SstReader, SstRecord};
use strata_substrate::memory::{ManualClock, MemoryLogDevice, MemoryObjectStore, NoopTransport};
use strata_substrate::{Env, Epoch, LogPosition, Redundancy};

struct TestEnv {
    store: MemoryObjectStore,
    log: MemoryLogDevice,
    transport: NoopTransport,
    clock: ManualClock,
    rng: Mutex<rand::rngs::SmallRng>,
}

impl TestEnv {
    fn new(wall_us: u64) -> Self {
        Self {
            store: MemoryObjectStore::new(Redundancy::MultiZone),
            log: MemoryLogDevice::new(),
            transport: NoopTransport,
            clock: ManualClock::new(0, wall_us),
            rng: Mutex::new(rand::rngs::SmallRng::seed_from_u64(0x10_C0_41)),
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
    fn with_rng<T>(&self, f: impl FnOnce(&mut Self::Rng) -> T) -> T {
        let mut guard = self.rng.lock().unwrap();
        f(&mut guard)
    }
}

#[test]
fn golden_strata_keys_tuple_encoding_bytes_and_order() {
    let ks = KeyspaceId::new(1).unwrap();
    let k_null = encode_stored_key(ks, &[KeyElement::Null]).unwrap();
    let k_bytes =
        encode_stored_key(ks, &[KeyElement::Bytes(Bytes::from_static(&[0x00, 0x01]))]).unwrap();
    let k_str = encode_stored_key(ks, &[KeyElement::String("a\0b".to_owned())]).unwrap();
    let k_neg = encode_stored_key(ks, &[KeyElement::Int64(-1)]).unwrap();
    let k_zero = encode_stored_key(ks, &[KeyElement::Int64(0)]).unwrap();
    let k_pos = encode_stored_key(ks, &[KeyElement::Int64(1)]).unwrap();
    let k_bool_f = encode_stored_key(ks, &[KeyElement::Bool(false)]).unwrap();
    let k_bool_t = encode_stored_key(ks, &[KeyElement::Bool(true)]).unwrap();

    // Pinned v1.0 wire bytes (`specs/formats.md` §2.2).
    assert_eq!(k_null.as_ref(), &[0, 0, 0, 1, 0x00]);
    assert_eq!(
        k_bytes.as_ref(),
        &[0, 0, 0, 1, 0x01, 0x00, 0xFF, 0x01, 0x00]
    );
    assert_eq!(
        k_str.as_ref(),
        &[0, 0, 0, 1, 0x02, b'a', 0x00, 0xFF, b'b', 0x00]
    );
    assert_eq!(k_neg.as_ref(), &[0, 0, 0, 1, 0x13, 0xFE]);
    assert_eq!(k_zero.as_ref(), &[0, 0, 0, 1, 0x14]);
    assert_eq!(k_pos.as_ref(), &[0, 0, 0, 1, 0x15, 0x01]);
    assert_eq!(k_bool_f.as_ref(), &[0, 0, 0, 1, 0x26]);
    assert_eq!(k_bool_t.as_ref(), &[0, 0, 0, 1, 0x27]);

    assert!(k_null < k_bytes && k_bytes < k_str && k_str < k_neg);
    assert!(k_neg < k_zero && k_zero < k_pos && k_pos < k_bool_f && k_bool_f < k_bool_t);
}

#[test]
fn golden_stle_stsg_stfn_stst_binary_roundtrips() {
    let header = StleHeader {
        version: STLE_VERSION_V1,
        kind: StleKind::Write,
        flags: 0,
        partition_id: 7,
        epoch: Epoch(3),
        position: LogPosition(42),
        hlc_us: 1_700_000_000_000_000,
        prev_epoch: Epoch(3),
    };
    let frame = encode_stle(&header, b"golden-payload").unwrap();
    assert_eq!(&frame[0..4], b"STLE");
    assert_eq!(frame.len(), 60 + b"golden-payload".len());
    let decoded = decode_stle(&frame).unwrap();
    assert_eq!(decoded.header, header);
    assert_eq!(decoded.payload.as_ref(), b"golden-payload");

    let mut seg = SegmentBuilder::new(SegmentHeader {
        node_epoch: 9,
        sequence: 1,
        created_at_ms: 1_700_000_000_000,
    })
    .unwrap();
    seg.push(Epoch(3), &frame).unwrap();
    let seg_bytes = seg.finish();
    assert_eq!(&seg_bytes[0..4], b"STSG");
    let parsed_seg = Segment::decode(&seg_bytes).unwrap();
    assert_eq!(parsed_seg.header.node_epoch, 9);
    assert_eq!(parsed_seg.runs().len(), 1);

    let fence = SegmentFence {
        fenced_node_epoch: 9,
        sequence: 2,
        fenced_by_epoch: 4,
        created_at_ms: 1_700_000_000_123,
    };
    let fence_bytes = fence.encode().unwrap();
    assert_eq!(&fence_bytes[0..4], b"STFN");
    assert_eq!(fence_bytes.len(), 44);
    assert_eq!(SegmentFence::decode(&fence_bytes).unwrap(), fence);

    let mut sst = SstBuilder::new();
    sst.add(&SstRecord {
        key: Bytes::from_static(&[0, 0, 0, 1, 0x02, b'k', 0x00]),
        version: DocumentVersion {
            epoch: Epoch(1),
            position: LogPosition(1),
        },
        updated_at_micros: 1_700_000_000_000_000,
        value: Some(Bytes::from_static(br#"{"v":1}"#)),
        expiry: DocumentExpiry::default(),
    })
    .unwrap();
    let sst_bytes = sst.finish().unwrap();
    assert_eq!(
        &sst_bytes[sst_bytes.len() - 48..sst_bytes.len() - 44],
        b"STST"
    );
    let sst_reader = SstReader::open(sst_bytes).unwrap();
    assert_eq!(sst_reader.block_count(), 1);
}

#[test]
fn golden_sten_v1_aes_gcm_chunked_envelope_and_decrypt_only_kek_rotation() {
    let mut kms = LocalStaticKms::new();
    kms.insert_key("kek-v1", [0x11_u8; DEK_LEN]);
    let cipher = EnvelopeCipher::new(kms);

    let dek = [0x42_u8; DEK_LEN];
    let nonce = [0x09_u8; NONCE_LEN];
    let aad = b"gen-1/partitions/p0/sst/01J.sst";
    let plaintext = b"0123456789abcdefghijklmnopqrstuvwxyzABCD";
    let sealed = cipher
        .encrypt_with_chunk_size("kek-v1", &dek, &nonce, aad, plaintext, 16)
        .unwrap();

    assert_eq!(&sealed[0..4], &ENVELOPE_MAGIC);
    assert_eq!(sealed[4], ENVELOPE_VERSION);
    let hdr = EnvelopeHeader::parse(&sealed).unwrap();
    assert_eq!(hdr.chunk_size, 16);
    assert_eq!(hdr.plaintext_len, 40);
    assert_eq!(hdr.chunk_count(), 3);
    assert_eq!(hdr.total_encoded_len().unwrap(), sealed.len() as u64);

    let (kid, dec) = cipher.decrypt(aad, &sealed).unwrap();
    assert_eq!(kid, "kek-v1");
    assert_eq!(dec.as_ref(), plaintext);

    let (chunks, byte_range) = hdr.chunk_range_for_plaintext(18, 30).unwrap();
    assert_eq!(chunks, 1..2);
    let start = usize::try_from(byte_range.start).unwrap();
    let end = usize::try_from(byte_range.end).unwrap();
    let chunk_plain = cipher
        .decrypt_chunks(
            &hdr,
            &sealed[..hdr.header_len],
            aad,
            chunks,
            &sealed[start..end],
        )
        .unwrap();
    assert_eq!(chunk_plain.as_ref(), &plaintext[16..32]);

    let mut rotated = LocalStaticKms::new();
    rotated.insert_decrypt_only_key("kek-v1", [0x11_u8; DEK_LEN]);
    rotated.insert_key("kek-v2", [0x22_u8; DEK_LEN]);
    assert!(matches!(
        rotated.wrap_dek("kek-v1", &dek),
        Err(SecurityError::InvalidConfig(_))
    ));
    let rotated_cipher = EnvelopeCipher::new(rotated);
    let (kid_old, dec_old) = rotated_cipher.decrypt(aad, &sealed).unwrap();
    assert_eq!(kid_old, "kek-v1");
    assert_eq!(dec_old.as_ref(), plaintext);
}

#[test]
fn persisted_json_coordination_records_ignore_unknown_future_fields() {
    let head_json = br#"{
        "partition_id": "p0",
        "generation": 1,
        "epoch": 2,
        "revision": 3,
        "write_nonce": 9,
        "owner": "n1",
        "owner_node_epoch": 1,
        "replicas": ["n1"],
        "learners": [],
        "target_rf": 1,
        "degraded": false,
        "activated": true,
        "tier_profile": "full",
        "retention_class": "hot",
        "state": "active",
        "owner_history": {
            "2": { "partition_epoch": 2, "node_id": "n1", "node_epoch": 1, "first_position": 1 }
        },
        "future_v2_field": { "ignored": true }
    }"#;
    let head: PartitionHead = serde_json::from_slice(head_json).unwrap();
    assert_eq!(head.retention_class, RetentionClass::Hot);

    let liveness_json = br#"{
        "node_id": "n1",
        "zone": "z1",
        "advertise_addr": "http://127.0.0.1:7400",
        "incarnation": 3,
        "heartbeat_seq": 5,
        "write_nonce": 1,
        "wall_us": 1000,
        "future_v2_liveness_flag": 123
    }"#;
    let liveness: LivenessRecord = serde_json::from_slice(liveness_json).unwrap();
    assert_eq!(liveness.incarnation, 3);

    let schema_json = br#"{
        "generation": 1,
        "keyspace_id": 1,
        "namespace": "default",
        "keyspace": "orders",
        "schema_version": 1,
        "state_version": 1,
        "key_levels": [{"name": "id", "level_type": "string"}],
        "group_depth": 1,
        "tier_profile": "full",
        "retention_class": "standard",
        "updated_at_ms": 1000,
        "future_v2_option": "ignored"
    }"#;
    let _schema: KeyspaceSchema = serde_json::from_slice(schema_json).unwrap();

    let routing_json = br#"{
        "generation": 1,
        "keyspace_id": 1,
        "namespace": "default",
        "keyspace": "orders",
        "version": 1,
        "updated_at_ms": 10,
        "partitions": [{
            "partition_id": "p0",
            "epoch": 1,
            "owner": "n1",
            "replicas": ["n1"],
            "future_entry_field": true
        }],
        "future_table_field": 99
    }"#;
    let rt: RoutingTable = serde_json::from_slice(routing_json).unwrap();
    assert_eq!(rt.partitions.len(), 1);
    let entry: &PartitionRoutingEntry = &rt.partitions[0];
    assert_eq!(entry.partition_id, "p0");
}

#[test]
fn persisted_json_manifest_dr_ops_records_ignore_unknown_future_fields() {
    let _ptr: RoutingPointer = serde_json::from_slice(
        br#"{"generation":1,"namespace":"default","keyspace":"orders","version":1,"updated_at_ms":1,"future":1}"#,
    )
    .unwrap();
    let _manifest: SstManifest = serde_json::from_slice(
        br#"{"generation":1,"manifest_version":1,"partition_id":"p0","writer_epoch":1,"applied_position":1,"applied_hlc_us":1,"levels":[],"future":1}"#,
    )
    .unwrap();
    let _cur: CurrentManifest = serde_json::from_slice(
        br#"{"generation":1,"partition_id":"p0","manifest_version":1,"writer_epoch":1,"applied_position":1,"updated_at_ms":1,"reserved_through":1,"write_nonce":1,"manifest_crc32c":1,"future":1}"#,
    )
    .unwrap();
    let _disp: ConsumerWindowState = serde_json::from_slice(
        br#"{"partition_id":"p0","acked_floor":5,"future_consumer_opt":true}"#,
    )
    .unwrap();
    let _dr: RegionDrState = serde_json::from_slice(
        br#"{"region_id":"us-east-1","role":"active","generation":1,"future_dr":true}"#,
    )
    .unwrap();
    let _gen: ClusterGenerationMarker = serde_json::from_slice(
        br#"{"generation":2,"promoted_region":"us-west-2","promoted_at_us":500,"future":1}"#,
    )
    .unwrap();
    let _lease: WitnessLease = serde_json::from_slice(
        br#"{"active_region_id":"r1","generation":1,"holder_node_id":"n1","lease_epoch":1,"renewed_at_us":10,"expires_at_us":20,"future":1}"#,
    )
    .unwrap();
    let _gate: UpgradeGate = serde_json::from_slice(
        br#"{"paused":false,"target_version":"1.0.0","updated_at_us":1,"reason":"ok","future":1}"#,
    )
    .unwrap();
    let _audit: AuditRecord = serde_json::from_slice(
        br#"{"record_id":"1-00000001","generation":1,"timestamp_us":1,"actor":{"sub":"op"},"action":"scrub","target":"p0","reason":"r","outcome":"clean","future":1}"#,
    )
    .unwrap();
}

#[test]
fn dr_mirror_includes_cuts_catalogs_and_keyspace_claims() {
    assert!(should_mirror_path(
        "gen-1/partitions/p0/manifests/cuts/10-1.bin"
    ));
    assert!(should_mirror_path(
        "gen-1/partitions/p0/journal-cuts/r-00000000000000000002-abcd.json"
    ));
    assert!(should_mirror_path("gen-1/catalogs/n1/1/20260101T0000.json"));
    assert!(should_mirror_path("gen-1/keyspace_ids/00000001.claim"));
    assert!(!should_mirror_path("cluster/nodes/n1"));
}

#[tokio::test]
async fn unsafe_recover_retires_deposed_owner_node_epoch() {
    let env = TestEnv::new(1_700_000_000_000_000);
    let mut head =
        PartitionHead::initial("p0", "n1", BTreeSet::from(["n1".to_owned()]), 1).unwrap();
    head.owner_node_epoch = 7;
    head.activated = true;
    head.owner_history.get_mut(&1).unwrap().node_epoch = 7;
    create_head(env.primary_store(), &head).await.unwrap();

    let mut renewer = LivenessRenewer::new("n1", "z1", "http://127.0.0.1:7400", 7).unwrap();
    renewer.renew(&env).await.unwrap();

    let report = unsafe_recover_head(
        &env,
        1,
        "p0",
        "n2",
        "zone-1 permanently lost",
        AuditActor::local_operator(),
    )
    .await
    .unwrap();
    assert_eq!(report.new_owner, "n2");
    assert_eq!(report.new_epoch, 2);

    assert!(renewer.renew(&env).await.is_err());
    let (loaded, _) = load_head(env.primary_store(), "p0").await.unwrap();
    assert_eq!(loaded.owner, "n2");
    let _ = head_path("p0").unwrap();
}

#[tokio::test]
async fn witness_standby_observer_blocks_takeover_under_wall_clock_skew() {
    let witness_store = MemoryObjectStore::new(Redundancy::MultiZone);
    let standby_store = MemoryObjectStore::new(Redundancy::MultiZone);
    let primary_clock = ManualClock::new(1_000_000_000, 1_700_000_000_000_000);
    let mut guard = WitnessLeaseGuard::new(WitnessLeaseConfig {
        region_id: "region-a".to_owned(),
        holder_node_id: "n1".to_owned(),
        ttl_us: 10_000_000,
        safety_margin_us: 2_000_000,
        active_region_endpoint: None,
    })
    .unwrap();
    guard
        .acquire_or_renew(&witness_store, &primary_clock, NonZeroU64::MIN)
        .await
        .unwrap();

    // Standby's wall clock is skewed +1 HOUR ahead of primary, but monotonic clock starts at 0!
    let skewed_standby_clock = ManualClock::new(0, 1_700_003_600_000_000);
    let mut observer = WitnessStandbyObserver::new();
    let req = WitnessTakeoverRequest {
        standby_region_id: "region-b".to_owned(),
        target_owner_node_id: "n2".to_owned(),
        new_replicas: BTreeSet::from(["n2".to_owned()]),
        active_region_endpoint: None,
        ttl_us: 10_000_000,
        takeover_grace_us: 5_000_000,
        reason: "auto".to_owned(),
    };

    let first = observer
        .try_takeover(
            &witness_store,
            &standby_store,
            &skewed_standby_clock,
            &req,
            AuditActor::local_operator(),
        )
        .await
        .unwrap();
    assert!(matches!(
        first,
        WitnessTakeoverOutcome::LeaseStillValid { .. }
    ));

    skewed_standby_clock.advance(std::time::Duration::from_secs(14));
    let still_wait = observer
        .try_takeover(
            &witness_store,
            &standby_store,
            &skewed_standby_clock,
            &req,
            AuditActor::local_operator(),
        )
        .await
        .unwrap();
    assert!(matches!(
        still_wait,
        WitnessTakeoverOutcome::LeaseStillValid { .. }
    ));

    skewed_standby_clock.advance(std::time::Duration::from_secs(2));
    let promoted = observer
        .try_takeover(
            &witness_store,
            &standby_store,
            &skewed_standby_clock,
            &req,
            AuditActor::local_operator(),
        )
        .await
        .unwrap();
    assert!(matches!(promoted, WitnessTakeoverOutcome::Promoted { .. }));
    let _ = (RegionState::Active, BTreeMap::<String, String>::new());
}
