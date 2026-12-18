use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use strata_node::coord::{MAX_OWNER_HISTORY, head_path};
use strata_node::repl::crc32c;
use strata_substrate::ObjectPath;

use super::*;

#[tokio::test]
async fn planned_restore_accepts_a_verified_barrier_after_legacy_history() {
    let store = MemoryObjectStore::default();
    let mut legacy = initial_head();
    let entry = legacy.owner_history.get_mut(&1).unwrap();
    entry.first_position = None;
    entry.last_position = None;
    let token = create_head(&store, &legacy).await.unwrap();
    let (claimed, token) = claim(&store, &legacy, &token, SECOND, SECOND_STAMP).await;
    let active = activate_a5(&claimed, claimed.revision + 1, LogPosition(3));
    let HeadCasOutcome::Committed { head, token } =
        cas_update_head(&store, &token, &active).await.unwrap()
    else {
        panic!("expected activation after the legacy epoch");
    };
    let frames = [
        barrier_frame(1, 1, 0),
        write_frame(2, 1, 1),
        barrier_frame(3, 2, 1),
        write_frame(4, 2, 2),
    ];
    let seal = write_and_seal(&store, &head, &frames[2..]).await;
    claim(&store, &head, &token, "node-c", SECOND_STAMP + 1).await;
    let snapshot = TakeoverSnapshot::load(&store, PARTITION).await.unwrap();
    let anchor = LogPoint {
        position: LogPosition(3),
        epoch: Epoch(2),
    };
    let plan = plan_sealed_recovery(&snapshot, anchor, &[&seal])
        .await
        .unwrap();
    let entries: Vec<_> = frames
        .iter()
        .map(|frame| stle_to_log_entry(frame).unwrap().1)
        .collect();
    let log = MemoryLogDevice::default();
    log.append(None, &entries[..3]).await.unwrap();
    let replica = ReplicaState::open(PARTITION, &log).await.unwrap();
    replica.advance_commit_index(anchor.position).await;
    let restored = restore_fenced_journal(&snapshot, plan.sources(), &replica, &log, anchor)
        .await
        .unwrap();
    assert_eq!(restored.archived_through.position, LogPosition(4));
    assert_eq!(restored.barrier, LogPosition(5));
    assert_eq!(log.read(LogPosition(1), 4).await.unwrap(), entries);
}

// Freeze the pre-upgrade wire shapes. Deserialization drops unknown history
// fields just as a pre-upgrade reader would before checksumming or rewriting.
#[derive(Deserialize, Serialize)]
struct OldEntry {
    partition_epoch: Epoch,
    node_id: String,
    #[serde(default)]
    node_epoch: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    first_position: Option<LogPosition>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    last_position: Option<LogPosition>,
}

#[derive(Deserialize, Serialize)]
struct OldHead {
    owner_history: BTreeMap<u64, OldEntry>,
    #[serde(flatten)]
    fields: BTreeMap<String, serde_json::Value>,
}

#[derive(Deserialize)]
struct OldCheckpoint {
    #[serde(flatten)]
    payload: OldCheckpointPayload,
    checksum_crc32c: u32,
}

#[derive(Deserialize, Serialize)]
struct OldCheckpointPayload {
    schema_version: u32,
    generation: u64,
    partition_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    previous: Option<ObjectPath>,
    entries: Vec<OldEntry>,
}

async fn rewrite_inline_head_as_old_node(store: &MemoryObjectStore) -> VersionToken {
    let path = head_path(PARTITION).unwrap();
    let object = store.get(&path, None).await.unwrap();
    let mut head: OldHead = serde_json::from_slice(&object.bytes).unwrap();
    let revision = head.fields["revision"].as_u64().unwrap();
    head.fields.insert("revision".into(), (revision + 1).into());
    head.fields
        .insert("write_nonce".into(), (revision + 1).into());
    store
        .put(
            &path,
            Bytes::from(serde_json::to_vec(&head).unwrap()),
            PutMode::Update(object.token),
        )
        .await
        .unwrap()
        .token
}

async fn verify_checkpoint_checksums_as_old_node(store: &MemoryObjectStore) {
    let path = head_path(PARTITION).unwrap();
    let object = store.get(&path, None).await.unwrap();
    let head: OldHead = serde_json::from_slice(&object.bytes).unwrap();
    let checkpoint: ObjectPath =
        serde_json::from_value(head.fields["history_checkpoint"].clone()).unwrap();
    let bytes = serde_json::to_vec(&(&checkpoint, &head.owner_history)).unwrap();
    assert_eq!(
        head.fields["history_checkpoint_crc32c"].as_u64(),
        Some(u64::from(crc32c(&bytes)))
    );
    let object = store.get(&checkpoint, None).await.unwrap();
    let checkpoint: OldCheckpoint = serde_json::from_slice(&object.bytes).unwrap();
    let bytes = serde_json::to_vec(&checkpoint.payload).unwrap();
    assert_eq!(checkpoint.checksum_crc32c, crc32c(&bytes));
    assert_eq!(checkpoint.payload.entries[0].partition_epoch, Epoch(2));
    assert_eq!(checkpoint.payload.entries[0].last_position, None);
}

#[tokio::test]
async fn ordinary_claims_preserve_old_inline_writes_and_checkpoint_reads() {
    let store = MemoryObjectStore::default();
    let owner = initial_head();
    let token = create_head(&store, &owner).await.unwrap();
    let (head, token) = claim(&store, &owner, &token, SECOND, SECOND_STAMP).await;
    claim_legacy(&store, &head, &token).await;
    let old_token = rewrite_inline_head_as_old_node(&store).await;
    let (mut head, mut token) = strata_node::coord::load_head(&store, PARTITION)
        .await
        .unwrap();
    assert_eq!(token, old_token);
    assert!(!head.owner_history[&2].is_abandoned());

    while head.epoch.0 < MAX_OWNER_HISTORY as u64 + 2 {
        (head, token) = claim_legacy(&store, &head, &token).await;
    }
    verify_checkpoint_checksums_as_old_node(&store).await;
}

async fn claim_legacy(
    store: &MemoryObjectStore,
    old: &PartitionHead,
    token: &VersionToken,
) -> (PartitionHead, VersionToken) {
    let next = next_claim(old, SECOND, SECOND_STAMP);
    let HeadCasOutcome::Committed { head, token } =
        cas_update_head(store, token, &next).await.unwrap()
    else {
        panic!("expected a takeover claim");
    };
    (head, token)
}

#[tokio::test]
async fn a_legacy_zero_last_position_does_not_prove_abandonment() {
    let store = MemoryObjectStore::default();
    let owner = initial_head();
    let token = create_head(&store, &owner).await.unwrap();
    let sealed = write_and_seal(&store, &owner, &[barrier_frame(1, 1, 0)]).await;
    let (unactivated, token) = claim(&store, &owner, &token, SECOND, SECOND_STAMP).await;
    let mut legacy = unactivated.next_activate(unactivated.revision + 1).unwrap();
    legacy
        .owner_history
        .get_mut(&legacy.epoch.0)
        .unwrap()
        .last_position = Some(LogPosition(0));
    let path = head_path(PARTITION).unwrap();
    let token = store
        .put(
            &path,
            legacy.to_json_bytes().unwrap(),
            PutMode::Update(token),
        )
        .await
        .unwrap()
        .token;
    claim(&store, &legacy, &token, "node-c", SECOND_STAMP + 1).await;
    let snapshot = TakeoverSnapshot::load(&store, PARTITION).await.unwrap();
    let log = MemoryLogDevice::default();
    let replica = ReplicaState::open(PARTITION, &log).await.unwrap();
    let result = restore_fenced_journal(
        &snapshot,
        &first_source(&sealed),
        &replica,
        &log,
        LogPoint::default(),
    )
    .await;
    assert!(matches!(
        result,
        Err(FencedRestoreError::Replica(ReplError::Coord(_)))
    ));
    assert_empty_journal(&log).await;
}

#[tokio::test]
async fn a_legacy_activation_without_a5_evidence_cannot_restore_a_sealed_prefix() {
    let store = MemoryObjectStore::default();
    let mut owner = initial_head();
    owner.owner_history.get_mut(&1).unwrap().last_position = None;
    let token = create_head(&store, &owner).await.unwrap();
    let sealed = write_and_seal(&store, &owner, &[barrier_frame(1, 1, 0)]).await;
    claim(&store, &owner, &token, SECOND, SECOND_STAMP).await;
    let snapshot = TakeoverSnapshot::load(&store, PARTITION).await.unwrap();
    let log = MemoryLogDevice::default();
    let replica = ReplicaState::open(PARTITION, &log).await.unwrap();
    assert!(matches!(
        restore_fenced_journal(
            &snapshot,
            &first_source(&sealed),
            &replica,
            &log,
            LogPoint::default(),
        )
        .await,
        Err(FencedRestoreError::MissingA5Watermark)
    ));
    assert_empty_journal(&log).await;
}

#[tokio::test]
async fn a_legacy_activation_cannot_be_skipped_to_restore_an_older_owner() {
    let store = MemoryObjectStore::default();
    let owner = initial_head();
    let token = create_head(&store, &owner).await.unwrap();
    let sealed = write_and_seal(&store, &owner, &[barrier_frame(1, 1, 0)]).await;
    let (legacy, token) = claim(&store, &owner, &token, SECOND, SECOND_STAMP).await;
    let legacy = legacy.next_activate(legacy.revision + 1).unwrap();
    let path = head_path(PARTITION).unwrap();
    let token = store
        .put(
            &path,
            legacy.to_json_bytes().unwrap(),
            PutMode::Update(token),
        )
        .await
        .unwrap()
        .token;
    claim(&store, &legacy, &token, "node-c", SECOND_STAMP + 1).await;
    let snapshot = TakeoverSnapshot::load(&store, PARTITION).await.unwrap();
    let log = MemoryLogDevice::default();
    let replica = ReplicaState::open(PARTITION, &log).await.unwrap();
    let result = restore_fenced_journal(
        &snapshot,
        &first_source(&sealed),
        &replica,
        &log,
        LogPoint::default(),
    )
    .await;
    assert!(
        matches!(result, Err(FencedRestoreError::Replica(ReplError::Coord(
        strata_node::coord::CoordError::InvalidTransition(reason)
    ))) if reason.contains("activation evidence for epoch 2"))
    );
    assert_empty_journal(&log).await;
}
