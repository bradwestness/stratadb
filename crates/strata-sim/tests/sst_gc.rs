//! Deterministic simulation tests for lineage-aware two-scan base-store GC (`I10`).

#[path = "sst_gc/fixture.rs"]
mod fixture;

use std::num::NonZeroU64;
use std::time::Duration;

use bytes::Bytes;
use strata_node::doc::{ArchivedJournalCut, DocumentReplayContext};
use strata_node::repl::crc32c;
use strata_node::sst::manifest::{CurrentManifest, ManifestScope};
use strata_node::sst::{
    BaseSnapshot, DEFAULT_GC_GRACE, GarbageCollector, GcConfig, GcError, GcPinnedRoots,
};
use strata_sim::ObjectStoreFaults;
use strata_substrate::{Env, LogPoint, LogPosition, ObjectPath, ObjectStore, PutMode, StoreError};

use fixture::{GEN, PARTITION_A, PARTITION_B, exists, fold_and_compact_overlap, key, open_owner};

#[tokio::test]
async fn two_scan_one_hour_grace_reclaims_overlapping_compaction_artifacts() {
    let (store, env, mut docs, scope) = open_owner(42, PARTITION_A).await;
    let (fold1, fold2, compacted) = fold_and_compact_overlap(&env, &mut docs, &scope).await;
    let old_sst_1 = fold1.manifest.as_ref().unwrap().levels[0][0].path.clone();
    let old_sst_2 = fold2.manifest.as_ref().unwrap().levels[0][0].path.clone();
    let live_sst = compacted.manifest.as_ref().unwrap().levels[1][0]
        .path
        .clone();
    let m1 = scope.manifest_path(NonZeroU64::new(1).unwrap()).unwrap();
    let m2 = scope.manifest_path(NonZeroU64::new(2).unwrap()).unwrap();
    let m3 = scope.manifest_path(NonZeroU64::new(3).unwrap()).unwrap();
    let m4 = scope.manifest_path(NonZeroU64::new(4).unwrap()).unwrap();
    let cut_path = scope
        .cut_checkpoint_path(LogPoint {
            position: fold1.current.applied_position,
            epoch: fold1.current.writer_epoch,
        })
        .unwrap();

    let mut gc = GarbageCollector::new(GcConfig::new(GEN)).unwrap();
    let pins = GcPinnedRoots::default();

    // Scan 1: m-2 + old_sst_1 are protected by the preserved cut checkpoint;
    // m-1, m-3, and old_sst_2 are tracked with zero deletions.
    let s1 = gc.sweep(&env, &pins).await.unwrap();
    assert_eq!(s1.partitions_scanned, 1);
    assert_eq!(s1.deleted_tables, 0);
    assert_eq!(s1.deleted_manifests, 0);
    assert_eq!(s1.tracked_candidates, 3);

    // Scan 2 just before 1 h grace: still deletes nothing.
    store
        .world_clock()
        .advance(DEFAULT_GC_GRACE.saturating_sub(Duration::from_secs(1)));
    let s2 = gc.sweep(&env, &pins).await.unwrap();
    assert_eq!(s2.deleted_tables, 0);
    assert_eq!(s2.deleted_manifests, 0);
    assert!(exists(&env, &old_sst_2).await);

    // Scan 3 at >= 1 h grace: deletes m-1, m-3, and old_sst_2; keeps cut checkpoint & live base.
    store.world_clock().advance(Duration::from_secs(1));
    let s3 = gc.sweep(&env, &pins).await.unwrap();
    assert_eq!(s3.deleted_tables, 1);
    assert_eq!(s3.deleted_manifests, 2);
    assert_eq!(s3.tracked_candidates, 0);
    assert!(!exists(&env, &old_sst_2).await);
    assert!(!exists(&env, &m1).await);
    assert!(!exists(&env, &m3).await);
    assert!(exists(&env, &old_sst_1).await);
    assert!(exists(&env, &m2).await);
    assert!(exists(&env, &live_sst).await);
    assert!(exists(&env, &m4).await);

    // Once the obsolete cut checkpoint is retired, m-2 and old_sst_1 follow two-scan grace.
    env.primary_store().delete(&cut_path).await.unwrap();
    assert_eq!(gc.sweep(&env, &pins).await.unwrap().tracked_candidates, 2);
    store.world_clock().advance(DEFAULT_GC_GRACE);
    let s4 = gc.sweep(&env, &pins).await.unwrap();
    assert_eq!(s4.deleted_tables, 1);
    assert_eq!(s4.deleted_manifests, 1);
    assert!(!exists(&env, &old_sst_1).await);
    assert!(!exists(&env, &m2).await);

    let base = BaseSnapshot::load(&env, scope).await.unwrap();
    assert_eq!(base.get(&key("alpha")).await.unwrap().unwrap().value, None);
    assert_eq!(
        base.get(&key("beta")).await.unwrap().unwrap().value,
        Some(Bytes::from_static(br#"{"v":9}"#))
    );
}

#[tokio::test]
async fn cross_partition_split_lineage_protects_inherited_parent_sst() {
    let (store, env, mut docs, parent_scope) = open_owner(43, PARTITION_A).await;
    let (_, fold2, _) = fold_and_compact_overlap(&env, &mut docs, &parent_scope).await;
    // old_sst_2 has no cut checkpoint in parent p0, so ONLY child p1 protects it.
    let inherited = fold2.manifest.as_ref().unwrap().levels[0][0].clone();

    let child_scope = ManifestScope::new(GEN, PARTITION_B).unwrap();
    let child_v1 = NonZeroU64::new(1).unwrap();
    let mut child_manifest = fold2.manifest.clone().unwrap();
    child_manifest.partition_id = PARTITION_B.into();
    child_manifest.manifest_version = child_v1;
    child_manifest.levels = vec![vec![inherited.clone()], Vec::new()];
    let manifest_bytes = Bytes::from(serde_json::to_vec(&child_manifest).unwrap());
    let manifest_crc = crc32c(&manifest_bytes);
    env.primary_store()
        .put(
            &child_scope.manifest_path(child_v1).unwrap(),
            manifest_bytes,
            PutMode::Create,
        )
        .await
        .unwrap();
    let mut child_current = fold2.current.clone();
    child_current.partition_id = PARTITION_B.into();
    child_current.manifest_version = 1;
    child_current.reserved_through = 1;
    child_current.manifest_crc32c = Some(manifest_crc);
    env.primary_store()
        .put(
            &child_scope.current_path().unwrap(),
            Bytes::from(serde_json::to_vec(&child_current).unwrap()),
            PutMode::Create,
        )
        .await
        .unwrap();

    let mut gc = GarbageCollector::new(GcConfig::new(GEN)).unwrap();
    let pins = GcPinnedRoots::default();
    gc.sweep(&env, &pins).await.unwrap();
    store.world_clock().advance(DEFAULT_GC_GRACE);
    let report = gc.sweep(&env, &pins).await.unwrap();
    assert_eq!(report.partitions_scanned, 2);
    // Parent p0's superseded manifests are deleted, while inherited SST survives for child p1.
    assert_eq!(report.deleted_tables, 0);
    assert_eq!(report.deleted_manifests, 2);
    assert!(exists(&env, &inherited.path).await);

    // Once child p1 drops its reference, inherited SST enters fresh two-scan grace.
    let child_v2 = NonZeroU64::new(2).unwrap();
    let mut empty_manifest = child_manifest;
    empty_manifest.manifest_version = child_v2;
    empty_manifest.levels = vec![Vec::new(), Vec::new()];
    let bytes2 = Bytes::from(serde_json::to_vec(&empty_manifest).unwrap());
    let crc2 = crc32c(&bytes2);
    env.primary_store()
        .put(
            &child_scope.manifest_path(child_v2).unwrap(),
            bytes2,
            PutMode::Create,
        )
        .await
        .unwrap();
    let cur_token = env
        .primary_store()
        .head(&child_scope.current_path().unwrap())
        .await
        .unwrap()
        .token;
    let mut updated_current = child_current;
    updated_current.manifest_version = 2;
    updated_current.reserved_through = 2;
    updated_current.manifest_crc32c = Some(crc2);
    env.primary_store()
        .put(
            &child_scope.current_path().unwrap(),
            Bytes::from(serde_json::to_vec(&updated_current).unwrap()),
            PutMode::Update(cur_token),
        )
        .await
        .unwrap();

    let after_unlink = gc.sweep(&env, &pins).await.unwrap();
    assert_eq!(after_unlink.deleted_tables, 0);
    assert!(exists(&env, &inherited.path).await);

    store.world_clock().advance(DEFAULT_GC_GRACE);
    let reclaimed = gc.sweep(&env, &pins).await.unwrap();
    assert_eq!(reclaimed.deleted_tables, 1);
    assert_eq!(reclaimed.deleted_manifests, 1);
    assert!(!exists(&env, &inherited.path).await);
}

#[tokio::test]
async fn cut_checkpoints_journal_cuts_pitr_and_extra_pins_protect_objects() {
    let (store, env, mut docs, scope) = open_owner(44, PARTITION_A).await;
    let (fold1, fold2, _) = fold_and_compact_overlap(&env, &mut docs, &scope).await;
    let old_sst_1 = fold1.manifest.as_ref().unwrap().levels[0][0].path.clone();
    let old_sst_2 = fold2.manifest.as_ref().unwrap().levels[0][0].path.clone();
    let m1 = scope.manifest_path(NonZeroU64::new(1).unwrap()).unwrap();
    let m3 = scope.manifest_path(NonZeroU64::new(3).unwrap()).unwrap();

    // 1. Preserve fold1 via archived journal cut record in `journal-cuts/`.
    let cut_point = LogPoint {
        position: fold1.current.applied_position,
        epoch: fold1.current.writer_epoch,
    };
    let expiration = LogPoint {
        position: LogPosition(cut_point.position.0 + 1),
        epoch: cut_point.epoch,
    };
    let replay = DocumentReplayContext::new(scope.clone(), cut_point, expiration, &fold1).unwrap();
    let raw = replay.encode();
    let mut sealed_context = Vec::with_capacity(raw.len() + 32);
    sealed_context.extend_from_slice(b"STNJDOC2");
    sealed_context.extend_from_slice(&raw[8..76]);
    sealed_context.extend_from_slice(&[0xa5; 32]);
    sealed_context.extend_from_slice(&raw[76..]);
    let head = docs.owner().head();
    let archived_cut: ArchivedJournalCut = serde_json::from_value(serde_json::json!({
        "version": 1,
        "generation": head.generation,
        "partition_id": head.partition_id,
        "owner": head.owner,
        "owner_boot": head.owner_node_epoch,
        "owner_epoch": head.epoch.0,
        "head_revision": head.revision,
        "previous": null,
        "context": sealed_context,
    }))
    .unwrap();
    archived_cut
        .publish(env.primary_store(), &scope)
        .await
        .unwrap();

    // 2. Preserve old_sst_2 via PITR checkpoint in `gen-1/pitr/`.
    let pitr_path = ObjectPath::parse("gen-1/pitr/cp-001.json").unwrap();
    let pitr_body = serde_json::json!({
        "manifests": [],
        "tables": [old_sst_2.as_str()]
    });
    env.primary_store()
        .put(
            &pitr_path,
            Bytes::from(serde_json::to_vec(&pitr_body).unwrap()),
            PutMode::Create,
        )
        .await
        .unwrap();

    // 3. Pin m-3 via caller extra_pins (simulating active Snapshot cursor).
    let mut pins = GcPinnedRoots::default();
    pins.manifests.insert(m3.clone());

    let mut gc = GarbageCollector::new(GcConfig::new(GEN)).unwrap();
    gc.sweep(&env, &pins).await.unwrap();
    store.world_clock().advance(DEFAULT_GC_GRACE);
    let report = gc.sweep(&env, &pins).await.unwrap();
    assert_eq!(report.deleted_tables, 0);
    assert_eq!(report.deleted_manifests, 0);
    assert!(exists(&env, &old_sst_1).await);
    assert!(exists(&env, &old_sst_2).await);
    assert!(exists(&env, &m1).await);
    assert!(exists(&env, &m3).await);

    // Unpinning m-3 starts a fresh two-scan grace window for m-3 only.
    let empty_pins = GcPinnedRoots::default();
    assert_eq!(
        gc.sweep(&env, &empty_pins).await.unwrap().deleted_manifests,
        0
    );
    store.world_clock().advance(DEFAULT_GC_GRACE);
    let after_unpin = gc.sweep(&env, &empty_pins).await.unwrap();
    assert_eq!(after_unpin.deleted_manifests, 1);
    assert_eq!(after_unpin.deleted_tables, 0);
    assert!(!exists(&env, &m3).await);
    assert!(exists(&env, &old_sst_1).await);
    assert!(exists(&env, &old_sst_2).await);
}

#[tokio::test]
async fn reserved_in_flight_manifests_and_store_faults_fail_closed() {
    let (store, env, mut docs, scope) = open_owner(45, PARTITION_A).await;
    fold_and_compact_overlap(&env, &mut docs, &scope).await;

    // Reserve manifest v5 via `current.reserved_through = 5` and stage `m-000000000005.json`.
    let current_path = scope.current_path().unwrap();
    let current_obj = env.primary_store().get(&current_path, None).await.unwrap();
    let mut current: CurrentManifest = serde_json::from_slice(&current_obj.bytes).unwrap();
    current.reserved_through = 5;
    env.primary_store()
        .put(
            &current_path,
            Bytes::from(serde_json::to_vec(&current).unwrap()),
            PutMode::Update(current_obj.token),
        )
        .await
        .unwrap();
    let staged_v5 = scope.manifest_path(NonZeroU64::new(5).unwrap()).unwrap();
    env.primary_store()
        .put(&staged_v5, Bytes::from_static(b"{}"), PutMode::Create)
        .await
        .unwrap();

    // Limit deletes per sweep to 2 to verify bounded batching.
    let mut cfg = GcConfig::new(GEN);
    cfg.max_deletes_per_sweep = 2;
    let mut gc = GarbageCollector::new(cfg).unwrap();
    let pins = GcPinnedRoots::default();
    gc.sweep(&env, &pins).await.unwrap();
    assert_eq!(gc.tracked_candidates(), 3); // m-1, m-3, old_sst_2; v5 is reserved!
    assert!(exists(&env, &staged_v5).await);

    // Advance past grace, then inject an outage fault on the store: must fail closed!
    store.world_clock().advance(DEFAULT_GC_GRACE);
    store.set_faults(ObjectStoreFaults {
        outage: true,
        ..Default::default()
    });
    let err = gc.sweep(&env, &pins).await.unwrap_err();
    assert!(matches!(err, GcError::Store(StoreError::Unavailable(_))));
    assert_eq!(gc.tracked_candidates(), 3);
    store.set_faults(ObjectStoreFaults::default());

    // Once healthy, bounded deletes reclaim at most 2 per sweep; v5 stays untouched.
    let pass1 = gc.sweep(&env, &pins).await.unwrap();
    assert_eq!(pass1.deleted_tables + pass1.deleted_manifests, 2);
    let pass2 = gc.sweep(&env, &pins).await.unwrap();
    assert_eq!(pass2.deleted_tables + pass2.deleted_manifests, 1);
    assert_eq!(gc.tracked_candidates(), 0);
    assert!(exists(&env, &staged_v5).await);
}

#[tokio::test]
async fn version_token_replacement_and_re_pinning_reset_grace_window() {
    let (store, env, mut docs, scope) = open_owner(46, PARTITION_A).await;
    let (_, fold2, _) = fold_and_compact_overlap(&env, &mut docs, &scope).await;
    let target = fold2.manifest.as_ref().unwrap().levels[0][0].path.clone();

    let mut gc = GarbageCollector::new(GcConfig::new(GEN)).unwrap();
    let empty_pins = GcPinnedRoots::default();

    // Scan 1 records target at t=0.
    gc.sweep(&env, &empty_pins).await.unwrap();
    store
        .world_clock()
        .advance(DEFAULT_GC_GRACE.saturating_sub(Duration::from_secs(10)));

    // Overwriting target with a new VersionToken must reset its grace timer.
    let token = env.primary_store().head(&target).await.unwrap().token;
    env.primary_store()
        .put(
            &target,
            Bytes::from_static(b"replaced"),
            PutMode::Update(token),
        )
        .await
        .unwrap();
    store.world_clock().advance(Duration::from_secs(20));
    let s2 = gc.sweep(&env, &empty_pins).await.unwrap();
    assert_eq!(s2.deleted_tables, 0);
    assert!(exists(&env, &target).await);

    // Temporarily pinning target clears it from the candidate table completely.
    let mut pins = GcPinnedRoots::default();
    pins.tables.insert(target.clone());
    store
        .world_clock()
        .advance(DEFAULT_GC_GRACE.saturating_sub(Duration::from_secs(1)));
    gc.sweep(&env, &pins).await.unwrap();
    store.world_clock().advance(Duration::from_secs(10));
    assert_eq!(gc.sweep(&env, &empty_pins).await.unwrap().deleted_tables, 0);
    assert!(exists(&env, &target).await);

    // Full grace after re-recording deletes it.
    store.world_clock().advance(DEFAULT_GC_GRACE);
    assert_eq!(gc.sweep(&env, &empty_pins).await.unwrap().deleted_tables, 1);
    assert!(!exists(&env, &target).await);
}
