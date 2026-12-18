use bytes::Bytes;
use serde::Serialize;
use strata_node::coord::{
    CoordError, HeadCasOutcome, MAX_OWNER_HISTORY, OwnerHistoryEntry, PartitionHead,
    cas_update_head, head_path, load_head, load_owner_history_entry,
};
use strata_node::repl::crc32c;
use strata_substrate::memory::MemoryObjectStore;
use strata_substrate::{Epoch, LogPosition, ObjectPath, ObjectStore, PutMode, StoreError};

use super::{GENERATION, PARTITION, advance, checkpoint, initial, successor};

fn checkpoint_fixture(previous: Option<&ObjectPath>, entry: OwnerHistoryEntry) -> Bytes {
    #[derive(Serialize)]
    struct Payload<'a> {
        schema_version: u32,
        generation: u64,
        partition_id: &'static str,
        #[serde(skip_serializing_if = "Option::is_none")]
        previous: Option<&'a ObjectPath>,
        entries: [OwnerHistoryEntry; 1],
    }
    let payload = Payload {
        schema_version: 1,
        generation: GENERATION,
        partition_id: PARTITION,
        previous,
        entries: [entry],
    };
    let checksum = crc32c(&serde_json::to_vec(&payload).unwrap());
    let mut body = serde_json::to_value(payload).unwrap();
    body["checksum_crc32c"] = checksum.into();
    Bytes::from(body.to_string())
}

#[tokio::test]
async fn corrupt_inline_incarnation_cannot_be_loaded_or_spilled() {
    let store = MemoryObjectStore::default();
    let (head, token) = initial(&store).await;
    let (head, token) = advance(&store, head, token, 2).await;
    let activation = head.next_activate_at(10, Some(LogPosition(20))).unwrap();
    let HeadCasOutcome::Committed { head, token } =
        cas_update_head(&store, &token, &activation).await.unwrap()
    else {
        panic!("activation must commit");
    };
    let (head, token) = advance(&store, head, token, MAX_OWNER_HISTORY as u64 + 1).await;
    let path = head_path(PARTITION).unwrap();
    let original = store.get(&path, None).await.unwrap();
    let mut body: serde_json::Value = serde_json::from_slice(&original.bytes).unwrap();
    body["owner_history"]["2"]["node_epoch"] = (head.owner_history[&2].node_epoch + 1).into();
    let stored = store
        .put(&path, Bytes::from(body.to_string()), PutMode::Update(token))
        .await
        .unwrap();

    assert!(matches!(
        load_head(&store, PARTITION).await,
        Err(CoordError::Codec(msg)) if msg.contains("checksum mismatch")
    ));
    assert!(matches!(
        cas_update_head(&store, &stored.token, &successor(&head)).await,
        Err(CoordError::Codec(msg)) if msg.contains("checksum mismatch")
    ));
    assert!(matches!(
        store.head(&checkpoint(2)).await,
        Err(StoreError::NotFound(_))
    ));
}

#[tokio::test]
async fn a_checkpointed_head_cannot_redirect_or_drop_its_history_reference() {
    let store = MemoryObjectStore::default();
    let (head, token) = initial(&store).await;
    let (head, token) = advance(&store, head, token, 2).await;
    let activation = head.next_activate_at(10, Some(LogPosition(20))).unwrap();
    let HeadCasOutcome::Committed { head, token } =
        cas_update_head(&store, &token, &activation).await.unwrap()
    else {
        panic!("activation must commit");
    };
    let (head, token) = advance(&store, head, token, MAX_OWNER_HISTORY as u64 + 3).await;
    assert_eq!(
        load_owner_history_entry(&store, &head, Epoch(2))
            .await
            .unwrap()
            .unwrap()
            .first_position,
        Some(LogPosition(20))
    );

    let path = head_path(PARTITION).unwrap();
    let original = store.get(&path, None).await.unwrap();
    let body = std::str::from_utf8(&original.bytes).unwrap();
    let corrupted = body.replace(checkpoint(3).as_str(), checkpoint(1).as_str());
    assert_ne!(body, corrupted);
    let stored = store
        .put(&path, Bytes::from(corrupted), PutMode::Update(token))
        .await
        .unwrap();
    assert!(matches!(
        load_head(&store, PARTITION).await,
        Err(CoordError::Codec(msg)) if msg.contains("checksum mismatch")
    ));
    assert!(matches!(
        cas_update_head(&store, &stored.token, &successor(&head)).await,
        Err(CoordError::Codec(msg)) if msg.contains("checksum mismatch")
    ));
    assert!(matches!(
        store.head(&checkpoint(4)).await,
        Err(StoreError::NotFound(_))
    ));

    let original: serde_json::Value = serde_json::from_slice(&original.bytes).unwrap();
    for field in [
        "history_checkpoint",
        "history_checkpoint_crc32c",
        "checkpoint_revision",
    ] {
        let mut damaged = original.clone();
        let fields = damaged.as_object_mut().unwrap();
        let removed = fields.remove(field).unwrap();
        if field == "checkpoint_revision" {
            fields.insert("revision".into(), removed);
        }
        assert!(
            matches!(
                PartitionHead::from_json_bytes(&serde_json::to_vec(&damaged).unwrap()),
                Err(CoordError::Codec(msg)) if msg.contains("checkpointed head requires")
            ),
            "invalid checkpointed head accepted after removing {field}"
        );
    }
}

#[tokio::test]
async fn a_token_matched_head_cas_requires_an_advancing_revision_before_checkpoint_io() {
    let store = MemoryObjectStore::default();
    let (head, token) = initial(&store).await;
    let (head, token) = advance(&store, head, token, MAX_OWNER_HISTORY as u64).await;
    let mut same_epoch = head.clone();
    same_epoch.write_nonce += 1;
    let mut next = successor(&head);
    next.revision = head.revision - 1;
    for proposal in [&same_epoch, &next] {
        assert!(matches!(
            cas_update_head(&store, &token, proposal).await,
            Err(CoordError::InvalidTransition(msg)) if msg.contains("revision")
        ));
        assert!(matches!(
            store.head(&checkpoint(1)).await,
            Err(StoreError::NotFound(_))
        ));
    }
    assert_eq!(load_head(&store, PARTITION).await.unwrap(), (head, token));
}

#[tokio::test]
async fn checksum_detects_a_predecessor_redirect_to_an_earlier_valid_checkpoint() {
    let store = MemoryObjectStore::default();
    let (head, token) = initial(&store).await;
    let (head, token) = advance(&store, head, token, 2).await;
    let activation = head.next_activate_at(10, Some(LogPosition(20))).unwrap();
    let HeadCasOutcome::Committed { head, token } =
        cas_update_head(&store, &token, &activation).await.unwrap()
    else {
        panic!("activation must commit");
    };
    let (head, _) = advance(&store, head, token, MAX_OWNER_HISTORY as u64 + 4).await;
    assert!(
        load_owner_history_entry(&store, &head, Epoch(2))
            .await
            .unwrap()
            .unwrap()
            .first_position
            .is_some()
    );

    let path = checkpoint(4);
    let original = store.get(&path, None).await.unwrap();
    let body = std::str::from_utf8(&original.bytes).unwrap();
    let corrupted = body.replace(checkpoint(3).as_str(), checkpoint(1).as_str());
    assert_ne!(body, corrupted);
    store
        .put(
            &path,
            Bytes::from(corrupted),
            PutMode::Update(original.token),
        )
        .await
        .unwrap();
    assert!(matches!(
        load_owner_history_entry(&store, &head, Epoch(2)).await,
        Err(CoordError::Codec(msg)) if msg.contains("checksum mismatch")
    ));
}

#[tokio::test]
async fn a_successor_cannot_publish_activation_evidence_in_its_epoch_advancing_cas() {
    let store = MemoryObjectStore::default();
    let (head, token) = initial(&store).await;
    let mut next = successor(&head);
    next.owner_history
        .get_mut(&next.epoch.0)
        .unwrap()
        .first_position = Some(LogPosition(20));
    assert!(matches!(
        PartitionHead::from_json_bytes(&serde_json::to_vec(&next).unwrap()),
        Err(CoordError::Codec(_))
    ));
    assert!(matches!(
        cas_update_head(&store, &token, &next).await,
        Err(CoordError::Codec(_))
    ));

    next.activated = true;
    assert!(matches!(
        cas_update_head(&store, &token, &next).await,
        Err(CoordError::InvalidTransition(_))
    ));
    assert_eq!(load_head(&store, PARTITION).await.unwrap(), (head, token));
}

#[tokio::test]
async fn conflicting_checkpoint_prevents_the_head_from_evicting_inline_history() {
    let store = MemoryObjectStore::default();
    let (head, token) = initial(&store).await;
    let (head, token) = advance(&store, head, token, MAX_OWNER_HISTORY as u64).await;
    let mut entry = head.owner_history[&1].clone();
    entry.node_id = "node-b".into();
    let conflict = checkpoint_fixture(None, entry);
    store
        .put(&checkpoint(1), conflict, PutMode::Create)
        .await
        .unwrap();

    let next = successor(&head);
    assert!(matches!(
        cas_update_head(&store, &token, &next).await,
        Err(CoordError::InvalidTransition(_))
    ));
    assert_eq!(load_head(&store, PARTITION).await.unwrap(), (head, token));
}

#[tokio::test]
async fn missing_checkpoint_is_distinct_from_an_unknown_upload_epoch() {
    let store = MemoryObjectStore::default();
    let (head, token) = initial(&store).await;
    let (head, _) = advance(&store, head, token, MAX_OWNER_HISTORY as u64 + 1).await;
    store.delete(&checkpoint(1)).await.unwrap();
    assert!(matches!(
        load_owner_history_entry(&store, &head, Epoch(1)).await,
        Err(CoordError::Store(StoreError::NotFound(path))) if path == checkpoint(1)
    ));
    assert!(
        load_owner_history_entry(&store, &head, Epoch(999))
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn rejects_cross_generation_references_and_nondescending_checkpoint_chains() {
    let store = MemoryObjectStore::default();
    let (head, token) = initial(&store).await;
    let (mut head, _) = advance(&store, head, token, MAX_OWNER_HISTORY as u64).await;
    head.history_checkpoint = Some(
        ObjectPath::parse(format!(
            "gen-8/partitions/{PARTITION}/history/e-000000000001.json"
        ))
        .unwrap(),
    );
    assert!(head.validate().is_err());

    // Publish a malformed object directly to exercise the reader's cycle check.
    let oldest = head.owner_history.remove(&1).unwrap();
    let path = checkpoint(1);
    head.history_checkpoint = Some(path.clone());
    let body = checkpoint_fixture(Some(&path), oldest);
    store.put(&path, body, PutMode::Create).await.unwrap();
    assert!(matches!(
        load_owner_history_entry(&store, &head, Epoch(1)).await,
        Err(CoordError::Codec(_))
    ));
}
