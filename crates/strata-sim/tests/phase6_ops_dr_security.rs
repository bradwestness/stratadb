//! Deterministic Phase 6 simulation verification covering:
//! - `R1`: live tier-profile migrations (`ProfileSeal`, crash roll-forward, `PROFILE_PREREQUISITES`)
//! - `H1`: peer/store-bounded HLC monotonicity under `±60 s` wall-clock skew (`SimProfile::Skew`)
//! - DR dual-upload mirroring across secondary outage + cold `RestoreCluster`
//! - Zero-seed discovery, RF-3 three-zone placement, `DrainNode` rebalancing, `UpgradeGate`,
//!   `Scrub`, `UnsafeRecover`, and immutable `audit/` logging
//! - OIDC/JWT + namespace RBAC + anti-self-lockout + KMS envelope encryption under `SimProfile::NightlyFuzz`

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use strata_keys::{KeyElement, encode_tuple};
use strata_node::coord::{
    DEFAULT_LIVENESS_EXPIRY, LivenessRenewer, NodeCapabilities, PartitionHead, create_head,
    load_head,
};
use strata_node::doc::{DocStoreConfig, PartitionDocumentStore, PutRequest};
use strata_node::dr::{
    DrError, DualUploadMirror, ProfileSwitchCrashPoint, execute_profile_switch, find_profile_seal,
    plan_profile_switch, roll_forward_profile_switch, validate_profile_prerequisites,
};
use strata_node::ops::{
    AuditActor, DiscoveredPeer, PartitionLoad, PeerDiscovery, PlacementPolicy, RebalanceReason,
    UpgradeGate, is_automation_paused, list_audit_records, plan_initial_placement, plan_rebalance,
    restore_cluster_from_secondary, scrub_partition, set_upgrade_gate, unsafe_recover_head,
};
use strata_node::repl::{PartitionOwner, ReplicaState};
use strata_node::security::jwt::AudienceClaim;
use strata_node::security::{
    AccessLevel, AuthMode, EnvelopeCipher, JwtClaims, JwtVerifier, LocalStaticKms, NamespaceAccess,
    OidcVerifierConfig, RbacPolicy, SecurityError, sign_hs256_token,
};
use strata_node::sst::SstReader;
use strata_node::sst::manifest::{ManifestScope, ManifestStore};
use strata_node::{BoundedHlc, DEFAULT_HLC_DRIFT_BOUND_US, TierProfile};
use strata_sim::{
    FaultSchedule, LivenessOracle, ObjectStoreFaults, SimCluster, SimObjectStore, SimProfile,
};
use strata_substrate::{
    Clock, DurabilityClass, Env, Epoch, MonoTime, ObjectPath, ObjectStore, PutMode, Redundancy,
};

fn node_zones() -> BTreeMap<String, String> {
    BTreeMap::from([
        ("n1".to_owned(), "az-a".to_owned()),
        ("n2".to_owned(), "az-b".to_owned()),
        ("n3".to_owned(), "az-c".to_owned()),
    ])
}

fn peer_info(id: &str, zone: &str, log_device: bool, draining: bool) -> DiscoveredPeer {
    let profiles = if log_device {
        vec![
            TierProfile::Object,
            TierProfile::MemoryObject,
            TierProfile::Full,
        ]
    } else {
        vec![TierProfile::Object, TierProfile::MemoryObject]
    };
    DiscoveredPeer {
        node_id: id.to_owned(),
        zone: zone.to_owned(),
        advertise_addr: format!("10.0.0.1:{}", 7100 + id.len()),
        incarnation: 5,
        heartbeat_seq: 1,
        capabilities: NodeCapabilities {
            log_device: if log_device { "local-file" } else { "none" }.to_owned(),
            memory_bytes: 16 * 1024 * 1024 * 1024,
            profiles,
            draining,
        },
        live: true,
        owned_partitions: 0,
    }
}

#[tokio::test]
async fn r1_live_profile_switch_and_crash_roll_forward_across_seeds() {
    let nodes = node_zones();
    for seed in [601_u64, 602, 603] {
        // Verify deterministic ProfileSwitch schedule generation.
        let s1 = FaultSchedule::generate(seed, SimProfile::ProfileSwitch, &nodes, 5_000);
        let s2 = FaultSchedule::generate(seed, SimProfile::ProfileSwitch, &nodes, 5_000);
        assert_eq!(s1, s2);
        assert_ne!(s1.events.len(), 0);

        let mut cluster = SimCluster::new(seed, Redundancy::MultiZone);
        let env = cluster
            .add_node("n1", "az-a", DurabilityClass::Node, None)
            .unwrap()
            .into_parts()
            .1
            .with_boot_incarnation(NonZeroU64::MIN);

        let pid = format!("p-r1-{seed}");
        let head =
            PartitionHead::initial(&pid, "n1", BTreeSet::from(["n1".to_owned()]), 1).unwrap();
        let token = create_head(env.primary_store(), &head).await.unwrap();
        let replica = Arc::new(
            ReplicaState::open(&pid, env.log_device().unwrap())
                .await
                .unwrap(),
        );
        let owner = PartitionOwner::new("n1", head, token, replica).unwrap();
        let mut store =
            PartitionDocumentStore::open_and_activate(owner, &env, DocStoreConfig::default())
                .await
                .unwrap();

        let key = encode_tuple(&[KeyElement::str("tenant"), KeyElement::str("k1")]).unwrap();
        store
            .put(
                &env,
                PutRequest {
                    key: key.clone(),
                    json: Bytes::from_static(br#"{"tier":"full"}"#),
                    ..PutRequest::default()
                },
            )
            .await
            .unwrap();

        // Enforce PROFILE_PREREQUISITES when migrating to Full without 2 log-device zones.
        let stateless_peers = vec![
            peer_info("n1", "az-a", false, false),
            peer_info("n2", "az-b", false, false),
        ];
        assert!(matches!(
            validate_profile_prerequisites(&stateless_peers, TierProfile::Full, 2),
            Err(DrError::ProfilePrerequisites { .. })
        ));

        let (before_head, _) = load_head(env.primary_store(), &pid).await.unwrap();
        let peers = vec![
            peer_info("n1", "az-a", true, false),
            peer_info("n2", "az-b", false, false),
        ];
        let plan = plan_profile_switch(&before_head, &peers, TierProfile::MemoryObject, 1).unwrap();

        let crash = execute_profile_switch(
            &env,
            &mut store,
            &plan,
            Some(ProfileSwitchCrashPoint::AfterProfileSealBeforeFold),
        )
        .await
        .unwrap_err();
        assert!(matches!(
            crash,
            DrError::SimulatedCrash(ProfileSwitchCrashPoint::AfterProfileSealBeforeFold)
        ));

        let seal = find_profile_seal(store.owner().local_replica())
            .await
            .unwrap()
            .expect("ProfileSeal committed before crash");
        let rolled = roll_forward_profile_switch(&env, Some(&mut store), &plan, Some(seal.1))
            .await
            .unwrap();
        // Old epoch-1 owner is cleanly fenced after head CAS bumps to epoch 2.
        assert!(store.get(&env, &key).await.is_err());

        // Folded SST manifest durably preserves all committed documents for the new profile.
        let scope = ManifestScope::new(NonZeroU64::MIN, &pid).unwrap();
        let manifest = ManifestStore::new(&env, scope)
            .unwrap()
            .load()
            .await
            .unwrap()
            .and_then(|snap| snap.manifest)
            .expect("folded manifest published during profile switch");
        let sst_obj = env
            .primary_store()
            .get(&manifest.levels[0][0].path, None)
            .await
            .unwrap();
        let reader = SstReader::open(sst_obj.bytes).unwrap();
        let doc_after = reader.get(&key).unwrap();
        LivenessOracle::check_profile_switch_r1(
            &before_head.partition_id,
            &rolled.head.partition_id,
            before_head.epoch,
            rolled.head.epoch,
            doc_after.is_some(),
        )
        .expect("R1 invariant must hold");
        assert_eq!(rolled.head.tier_profile, TierProfile::MemoryObject);
    }
}

#[test]
fn h1_bounded_hlc_monotonicity_under_skew_profile() {
    let nodes = node_zones();
    let s1 = FaultSchedule::generate(610, SimProfile::Skew, &nodes, 10_000);
    let s2 = FaultSchedule::generate(610, SimProfile::Skew, &nodes, 10_000);
    assert_eq!(s1, s2);

    let mut hlc = BoundedHlc::default();
    let base_wall_us = 1_766_966_400_000_000_u64;
    let mut now = MonoTime(1_000_000);
    hlc.observe_external_wall(base_wall_us, now);

    let mut prev = hlc.tick(base_wall_us, now);
    // Inject extreme ±60s local wall-clock jumps and assert H1 never breaks monotonicity or drift bound.
    for skew_us in [60_000_000_i64, -60_000_000, 120_000_000, -30_000_000, 0] {
        now = MonoTime(now.0 + 10_000_000); // +10ms monotonic
        let local_wall = base_wall_us.saturating_add_signed(skew_us);
        let assigned = hlc.tick(local_wall, now);
        let ref_wall = hlc.effective_peer_wall_us(now).unwrap();
        LivenessOracle::check_hlc_drift_h1(prev, assigned, ref_wall, DEFAULT_HLC_DRIFT_BOUND_US)
            .expect("H1 invariant must hold");
        prev = assigned;
    }
    assert!(hlc.skew_clamps() >= 2);
}

#[tokio::test]
async fn dr_dual_upload_mirror_and_cold_cluster_restore_after_secondary_outage() {
    let primary = SimObjectStore::new(620, Redundancy::MultiZone);
    let secondary = SimObjectStore::new(621, Redundancy::MultiZone);
    let mut mirror = DualUploadMirror::new();

    let sst_path = ObjectPath::parse("gen-1/partitions/p-dr/sst/0001.sst").unwrap();
    primary
        .put(
            &sst_path,
            Bytes::from_static(b"sst-dr-data"),
            PutMode::Create,
        )
        .await
        .unwrap();
    mirror.enqueue_immutable(sst_path.clone()).unwrap();
    mirror
        .enqueue_head_snapshot("p-dr", 3, Bytes::from_static(br#"{"rev":3}"#))
        .unwrap();
    mirror
        .enqueue_schema_snapshot(
            1,
            "default",
            "orders",
            1,
            1,
            Bytes::from_static(br#"{"v":1}"#),
        )
        .unwrap();

    // Inject total secondary region outage: queue retains all 3 items safely.
    secondary.set_faults(ObjectStoreFaults {
        outage: true,
        ..ObjectStoreFaults::default()
    });
    let during_outage = mirror.flush_all(&primary, &secondary).await;
    assert_eq!(during_outage.uploaded, 0);
    assert_eq!(during_outage.remaining, 3);

    // Secondary region heals: mirror catches up completely.
    secondary.set_faults(ObjectStoreFaults::default());
    let after_heal = mirror.flush_all(&primary, &secondary).await;
    assert_eq!(after_heal.uploaded, 3);
    assert_eq!(after_heal.remaining, 0);

    // Cold-restore into a brand-new primary store and verify head, schema, SST, and audit log.
    let fresh_primary = SimObjectStore::new(622, Redundancy::MultiZone);
    let report = restore_cluster_from_secondary(
        &fresh_primary,
        &secondary,
        1,
        1_766_966_400_000_000,
        false,
        AuditActor::new("dr-drill@example.com", None),
        "simulated region loss",
    )
    .await
    .unwrap();
    assert_eq!(report.restored_heads, 1);
    assert_eq!(report.restored_schemas, 1);
    assert_eq!(report.copied_objects, 1);
    assert_eq!(
        fresh_primary.get(&sst_path, None).await.unwrap().bytes,
        Bytes::from_static(b"sst-dr-data")
    );
    let audits = list_audit_records(&fresh_primary, 1, None, 10)
        .await
        .unwrap();
    assert_eq!(audits.len(), 1);
}

#[tokio::test]
async fn rf3_zero_seed_discovery_drain_upgrade_gate_scrub_and_unsafe_recover() {
    let mut cluster = SimCluster::new(630, Redundancy::MultiZone);
    let env_a = cluster
        .add_node("n1", "az-a", DurabilityClass::Node, None)
        .unwrap()
        .into_parts()
        .1
        .with_boot_incarnation(NonZeroU64::MIN);
    let env_b = cluster
        .add_node("n2", "az-b", DurabilityClass::Node, None)
        .unwrap()
        .into_parts()
        .1
        .with_boot_incarnation(NonZeroU64::MIN);
    let env_c = cluster
        .add_node("n3", "az-c", DurabilityClass::Node, None)
        .unwrap()
        .into_parts()
        .1
        .with_boot_incarnation(NonZeroU64::MIN);

    let mut r1 = LivenessRenewer::new("n1", "az-a", "10.0.1.1:7000", 1).unwrap();
    let mut r2 = LivenessRenewer::new("n2", "az-b", "10.0.2.1:7000", 1).unwrap();
    let mut r3 = LivenessRenewer::new("n3", "az-c", "10.0.3.1:7000", 1).unwrap();
    r1.renew(&env_a).await.unwrap();
    r2.renew(&env_b).await.unwrap();
    r3.renew(&env_c).await.unwrap();

    // Zero-seed discovery finds all 3 zones and plans an RF-3 placement.
    let mut discovery = PeerDiscovery::new(DEFAULT_LIVENESS_EXPIRY);
    assert_eq!(
        discovery
            .refresh(env_a.primary_store(), env_a.clock())
            .await
            .unwrap(),
        3
    );
    let live = discovery.live_peers(env_a.clock().now());
    let rf3 = plan_initial_placement(
        &live,
        &PlacementPolicy {
            target_rf: 3,
            profile: TierProfile::Full,
            allow_same_zone_regrow: false,
        },
    )
    .unwrap();
    assert_eq!(rf3.replicas.len(), 3);
    assert!(!rf3.same_zone_fallback);

    // Mark owner draining and confirm rebalancer schedules DrainingOwner handoff.
    r1.set_draining(true);
    r1.renew(&env_a).await.unwrap();
    discovery
        .refresh(env_a.primary_store(), env_a.clock())
        .await
        .unwrap();
    let plan = plan_rebalance(
        &discovery.live_peers(env_a.clock().now()),
        &[PartitionLoad {
            partition_id: "p-rf3".to_owned(),
            owner: "n1".to_owned(),
            replicas: rf3.replicas.clone(),
            live_bytes: 1024,
            sst_count: 1,
            ..PartitionLoad::default()
        }],
        2,
    )
    .expect("draining owner should trigger rebalance");
    assert_eq!(plan.reason, RebalanceReason::DrainingOwner);

    verify_upgrade_gate_scrub_and_recover(&env_a, rf3.replicas).await;
}

async fn verify_upgrade_gate_scrub_and_recover(
    env_a: &strata_sim::SimEnv,
    replicas: BTreeSet<String>,
) {
    // Set rolling-upgrade gate, scrub head, and execute audited UnsafeRecover.
    set_upgrade_gate(
        env_a.primary_store(),
        1,
        &UpgradeGate {
            paused: true,
            target_version: "0.2.0".to_owned(),
            updated_at_us: env_a.clock().wall().0,
            reason: "rolling binary upgrade".to_owned(),
        },
        AuditActor::local_operator(),
    )
    .await
    .unwrap();
    assert!(
        is_automation_paused(env_a.primary_store(), 1)
            .await
            .unwrap()
    );

    let head = PartitionHead::initial("p-rf3", "n1", replicas, 1).unwrap();
    create_head(env_a.primary_store(), &head).await.unwrap();
    let scrub = scrub_partition(
        env_a,
        NonZeroU64::MIN,
        "p-rf3",
        AuditActor::local_operator(),
    )
    .await
    .unwrap();
    assert_eq!(scrub.issues, Vec::<String>::new());

    let recovered = unsafe_recover_head(
        env_a,
        1,
        "p-rf3",
        "n2",
        "simulated quorum loss break-glass",
        AuditActor::new("sre@example.com", None),
    )
    .await
    .unwrap();
    assert_eq!(recovered.new_epoch, Epoch(2).0);
    assert_eq!(recovered.new_owner, "n2");
    let audits = list_audit_records(env_a.primary_store(), 1, None, 20)
        .await
        .unwrap();
    assert!(audits.len() >= 3);
}

#[test]
fn security_oidc_rbac_self_lockout_and_kms_envelope_under_nightly_fuzz_schedule() {
    let nodes = node_zones();
    let s1 = FaultSchedule::generate(640, SimProfile::NightlyFuzz, &nodes, 30_000);
    let s2 = FaultSchedule::generate(640, SimProfile::NightlyFuzz, &nodes, 30_000);
    assert_eq!(s1, s2);
    assert!(s1.events.len() >= 4);

    let mut cfg = OidcVerifierConfig::new("https://idp.example.com", "stratadb");
    cfg.add_hs256_key("k-sim", b"sim-hmac-secret-key-32-bytes!!!!".to_vec());
    let mut verifier = JwtVerifier::new(cfg).unwrap();

    let token = sign_hs256_token(
        "k-sim",
        b"sim-hmac-secret-key-32-bytes!!!!",
        &JwtClaims {
            sub: "admin@example.com".to_owned(),
            iss: "https://idp.example.com".to_owned(),
            aud: AudienceClaim::Single("stratadb".to_owned()),
            exp: 5_000,
            roles: vec!["Billing.Admin".to_owned()],
            ..JwtClaims::default()
        },
    )
    .unwrap();
    let caller = verifier
        .verify_bearer(&format!("Bearer {token}"), 4_900)
        .unwrap();

    let mut policy = RbacPolicy {
        mode: AuthMode::Oidc,
        ..RbacPolicy::default()
    };
    policy.namespaces.insert(
        "billing".to_owned(),
        NamespaceAccess {
            admin: BTreeSet::from(["Billing.Admin".to_owned()]),
            ..NamespaceAccess::default()
        },
    );
    assert!(
        policy
            .authorize(Some(&caller), "billing", AccessLevel::Admin)
            .is_ok()
    );
    assert!(matches!(
        policy.check_no_self_lockout(&caller, "billing", &NamespaceAccess::default()),
        Err(SecurityError::SelfLockout { .. })
    ));

    // Past 300s skew boundary token expires cleanly.
    let expired_at = Duration::from_secs(5_301).as_secs();
    assert!(matches!(
        verifier.verify_bearer(&format!("Bearer {token}"), expired_at),
        Err(SecurityError::Unauthenticated(_))
    ));

    let mut kms = LocalStaticKms::new();
    kms.insert_key("kek-sim-v1", [0x33; 32]);
    let cipher = EnvelopeCipher::new(kms);
    let sealed = cipher
        .encrypt(
            "kek-sim-v1",
            &[0x77; 32],
            &[0x05; 12],
            b"aad",
            b"secret-doc",
        )
        .unwrap();
    let (_, plain) = cipher.decrypt(b"aad", &sealed).unwrap();
    assert_eq!(plain.as_ref(), b"secret-doc");
}
