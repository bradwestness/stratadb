use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use strata_substrate::memory::MemoryObjectStore;
use strata_substrate::{
    ByteRange, Object, ObjectMeta, ObjectPath, PutMode, Redundancy, StoreError, Stored,
    VersionToken,
};

use crate::archive::{CatalogError, load_catalog};

use super::*;

#[tokio::test]
async fn unreadable_catalog_is_reported_only_if_the_prefix_cannot_be_proved() {
    terminal_catalog_error_is_deferred(false).await;
}

#[tokio::test]
async fn corrupt_catalog_is_reported_only_if_the_prefix_cannot_be_proved() {
    terminal_catalog_error_is_deferred(true).await;
}

#[tokio::test]
async fn checkpoint_keeps_bookmarked_slots_beyond_catalog_position_hints() {
    let first = initial_head();
    let second = next_owner(&first, "node-b", 4);
    let third = return_to_uploader(&first, &second, 5);
    let entries = vec![
        barrier(1, 1),
        write(2, b"first"),
        write(3, b"recovered"),
        barrier(4, 2),
        barrier(5, 3),
        LogEntry {
            epoch: third.epoch,
            ..write(6, b"retained")
        },
    ];
    let fixture = Fixture::with_history(third.clone(), entries).await;
    let class = first.retention_class;
    fixture.publish_for(&first, &fixture.entries[..2]).await;
    let unreadable = fixture
        .publish_windows(&third, 120_000, &[(class, 2, &fixture.entries[4..5])])
        .await;
    fixture
        .publish_windows(&third, 180_000, &[(class, 3, &fixture.entries[2..3])])
        .await;
    fixture.publish_for(&second, &fixture.entries[3..4]).await;
    fixture.install().await;

    verify_with_unreadable_catalog(&fixture, unreadable)
        .await
        .unwrap();
}

#[tokio::test]
async fn checkpoint_uses_cataloged_duplicate_to_reach_an_earlier_slot() {
    let fixture = Fixture::new().await;
    let owner = &fixture.head;
    let class = owner.retention_class;
    fixture.publish_for(owner, &fixture.entries[..1]).await;
    fixture
        .publish_windows(
            owner,
            120_000,
            &[(RetentionClass::Hot, 1, &fixture.entries[1..2])],
        )
        .await;
    let unreadable = fixture
        .publish_windows(owner, 180_000, &[(class, 2, &fixture.entries[2..3])])
        .await;
    fixture
        .publish_windows(owner, 240_000, &[(class, 3, &fixture.entries[1..2])])
        .await;
    fixture.install().await;

    verify_with_unreadable_catalog(&fixture, unreadable)
        .await
        .unwrap();
}

async fn verify_with_unreadable_catalog(
    fixture: &Fixture,
    path: ObjectPath,
) -> Result<(), FencedRestoreError> {
    let store = CatalogRead {
        store: &fixture.store,
        action: ReadAction::Fail(StoreError::Unreadable {
            path: path.clone(),
            reason: "access denied".into(),
        }),
        path,
    };
    let snapshot = TakeoverSnapshot::load(&store, PARTITION).await.unwrap();
    verify_durable(
        &fixture.log,
        &fixture.local,
        &snapshot,
        Some(&fixture.older),
    )
    .await
}

async fn terminal_catalog_error_is_deferred(corrupt: bool) {
    let fixture = Fixture::new().await;
    let inaccessible = fixture
        .publish_for(&fixture.head, &fixture.entries[..3])
        .await;
    fixture.install().await;
    let error = if corrupt {
        StoreError::Corrupt {
            path: inaccessible.clone(),
            reason: "malformed representation".into(),
        }
    } else {
        StoreError::Unreadable {
            path: inaccessible.clone(),
            reason: "access denied".into(),
        }
    };
    let store = CatalogRead {
        store: &fixture.store,
        path: inaccessible.clone(),
        action: ReadAction::Fail(error),
    };
    let snapshot = TakeoverSnapshot::load(&store, PARTITION).await.unwrap();

    let result = verify_durable(
        &fixture.log,
        &fixture.local,
        &snapshot,
        Some(&fixture.older),
    )
    .await;
    let Err(FencedRestoreError::Replay(FencedReplayError::Replay(ReplayError::InvalidCatalog {
        path,
        error: CatalogError::Store(error),
    }))) = result
    else {
        panic!("expected the catalog read error, got {result:?}");
    };
    assert_eq!(path, inaccessible);
    match error {
        StoreError::Corrupt { path, .. } if corrupt => assert_eq!(path, inaccessible),
        StoreError::Unreadable { path, .. } if !corrupt => assert_eq!(path, inaccessible),
        error => panic!("unexpected catalog read error: {error}"),
    }

    let catalog = original_catalog(&fixture).await;
    publish_alternate(&fixture, catalog).await;

    verify_durable(
        &fixture.log,
        &fixture.local,
        &snapshot,
        Some(&fixture.older),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn malformed_catalog_keeps_its_path_and_decode_error_until_proof_completes() {
    let fixture = Fixture::new().await;
    let path = fixture
        .publish_for(&fixture.head, &fixture.entries[..3])
        .await;
    fixture.install().await;
    let catalog = original_catalog(&fixture).await;
    replace_catalog(&fixture, &path, Bytes::from_static(b"{")).await;

    let result = verify_older(&fixture).await;
    assert!(matches!(
        result,
        Err(FencedRestoreError::Replay(FencedReplayError::Replay(
            ReplayError::InvalidCatalog { path: failed, error: CatalogError::Codec(source) }
        ))) if failed == path && source.is_eof()
    ));

    publish_alternate(&fixture, catalog).await;
    verify_older(&fixture).await.unwrap();
}

#[tokio::test]
async fn invalid_catalog_keeps_its_path_and_validation_error() {
    let fixture = Fixture::new().await;
    let path = fixture
        .publish_for(&fixture.head, &fixture.entries[..3])
        .await;
    fixture.install().await;
    let mut invalid = serde_json::to_value(original_catalog(&fixture).await).unwrap();
    invalid["schema_version"] = serde_json::json!(0);
    replace_catalog(
        &fixture,
        &path,
        serde_json::to_vec(&invalid).unwrap().into(),
    )
    .await;

    let result = verify_older(&fixture).await;
    assert!(matches!(
        result,
        Err(FencedRestoreError::Replay(FencedReplayError::Replay(
            ReplayError::InvalidCatalog { path: failed, error: CatalogError::Format(reason) }
        ))) if failed == path && reason.contains("schema")
    ));
}

async fn replace_catalog(fixture: &Fixture, path: &ObjectPath, bytes: Bytes) {
    let version = fixture.store.head(path).await.unwrap().token;
    fixture
        .store
        .put(path, bytes, PutMode::Update(version))
        .await
        .unwrap();
}

#[tokio::test]
async fn handoff_during_an_incomplete_catalog_scan_reports_head_changed() {
    let fixture = Fixture::new().await;
    let path = fixture
        .publish_for(&fixture.head, &fixture.entries[..2])
        .await;
    fixture.install().await;
    assert!(matches!(
        verify_older(&fixture).await,
        Err(FencedRestoreError::Anchor(_))
    ));

    let (head, token) = load_head(&fixture.store, PARTITION).await.unwrap();
    let successor = head
        .next_takeover("node-b", head.write_nonce + 1, Some(outgoing_fence(&head)))
        .unwrap();
    let store = CatalogRead {
        store: &fixture.store,
        path,
        action: ReadAction::HandOff(Box::new(successor), token),
    };
    let snapshot = TakeoverSnapshot::load(&store, PARTITION).await.unwrap();
    let result = verify_durable(
        &fixture.log,
        &fixture.local,
        &snapshot,
        Some(&fixture.older),
    )
    .await;
    assert!(matches!(
        result,
        Err(FencedRestoreError::Replay(FencedReplayError::HeadChanged))
    ));
}

async fn original_catalog(fixture: &Fixture) -> crate::archive::NodeCatalog {
    load_catalog(
        &fixture.store,
        fixture.head.generation,
        NODE,
        fixture.head.owner_node_epoch,
        60_000,
    )
    .await
    .unwrap()
    .unwrap()
}

async fn publish_alternate(fixture: &Fixture, mut catalog: crate::archive::NodeCatalog) {
    catalog.created_at_ms = 120_000;
    let alternate = crate::archive::catalog_path(
        fixture.head.generation,
        NODE,
        fixture.head.owner_node_epoch,
        catalog.created_at_ms,
    )
    .unwrap();
    fixture
        .store
        .put(
            &alternate,
            serde_json::to_vec(&catalog).unwrap().into(),
            PutMode::Create,
        )
        .await
        .unwrap();
}

pub(super) struct CatalogRead<'a> {
    pub(super) store: &'a MemoryObjectStore,
    pub(super) path: ObjectPath,
    pub(super) action: ReadAction<'a>,
}

pub(super) enum ReadAction<'a> {
    Fail(StoreError),
    FailSlots(std::collections::BTreeMap<ObjectPath, StoreError>),
    FailReread(&'a AtomicU64),
    HandOff(Box<PartitionHead>, VersionToken),
    CountSlots(&'a AtomicU64),
    FinalAttachment(&'a super::planned_overlap::attachment::FinalAttachment),
}

impl ObjectStore for CatalogRead<'_> {
    fn redundancy(&self) -> Redundancy {
        self.store.redundancy()
    }

    async fn get(&self, path: &ObjectPath, range: Option<ByteRange>) -> Result<Object, StoreError> {
        match &self.action {
            ReadAction::Fail(error) if path == &self.path => return Err(error.clone()),
            ReadAction::FailSlots(errors) => {
                if let Some(error) = errors.get(path) {
                    return Err(error.clone());
                }
            }
            ReadAction::FailReread(reads) if path == &self.path => {
                if reads.fetch_add(1, Ordering::Relaxed) > 0 {
                    return Err(StoreError::Unreadable {
                        path: path.clone(),
                        reason: "slot became unreadable after its first read".into(),
                    });
                }
            }
            ReadAction::HandOff(successor, token) if path == &self.path => {
                commit_head(self.store, token, successor).await;
            }
            ReadAction::CountSlots(reads) if path.is_direct_child_of(&self.path) => {
                reads.fetch_add(1, Ordering::Relaxed);
            }
            _ => {}
        }
        let result = self.store.get(path, range).await;
        if let ReadAction::FinalAttachment(hook) = &self.action {
            hook.after_read(path, &self.path).await;
        }
        result
    }

    async fn head(&self, path: &ObjectPath) -> Result<ObjectMeta, StoreError> {
        self.store.head(path).await
    }

    async fn put(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
    ) -> Result<Stored, StoreError> {
        self.store.put(path, body, mode).await
    }

    async fn list(
        &self,
        prefix: Option<&ObjectPath>,
        after: Option<&ObjectPath>,
    ) -> Result<Vec<ObjectMeta>, StoreError> {
        self.store.list(prefix, after).await
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        self.store.delete(path).await
    }
}
