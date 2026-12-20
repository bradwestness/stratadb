use std::collections::BTreeSet;

use strata_substrate::memory::MemoryObjectStore;
use strata_substrate::{ByteRange, LogPoint, LogPosition, Object, ObjectMeta, Redundancy, Stored};

use super::super::{ExpirationFold, FoldCheckpoint};
use super::*;
use crate::coord::A5ArchiveMode;

mod head_pin;

fn head() -> PartitionHead {
    let initial =
        PartitionHead::initial("p0", "node-a", BTreeSet::from(["node-a".into()]), 1).unwrap();
    initial
        .next_activate_with_node_epoch(
            2,
            Some(LogPosition(1)),
            NonZeroU64::new(7),
            A5ArchiveMode::Legacy,
        )
        .unwrap()
}

fn replay(cut: u64) -> DocumentReplayContext {
    let point = |position| LogPoint {
        position: LogPosition(position),
        epoch: Epoch(1),
    };
    let mut replay = DocumentReplayContext::from_cut(
        ManifestScope::new(NonZeroU64::MIN, "p0").unwrap(),
        point(cut),
        LogPosition(cut),
        10,
        point(cut + 1),
        FoldCheckpoint {
            version: NonZeroU64::MIN,
            checksum: 42,
        },
    )
    .unwrap();
    replay.sealed_prefix_digest = Some([0xa5; 32]);
    replay
        .pin_expiration_fold(ExpirationFold {
            checkpoint: FoldCheckpoint {
                version: NonZeroU64::MIN.saturating_add(1),
                checksum: 12,
            },
            suffix_digest: [0x12; 32],
        })
        .unwrap();
    replay
}

#[tokio::test]
async fn immutable_chain_round_trips_full_context_and_retries_preserve_the_object() {
    let store = MemoryObjectStore::default();
    let head = head();
    let first_replay = replay(3);
    let scope = &first_replay.scope;
    let first = ArchivedJournalCut::new(&head, &first_replay, None).unwrap();
    let first_ref = first.publish(&store, scope).await.unwrap();
    let path = first_ref.object_path(scope).unwrap();
    let version = store.head(&path).await.unwrap().token;
    assert_eq!(first.publish(&store, scope).await.unwrap(), first_ref);
    assert_eq!(store.head(&path).await.unwrap().token, version);

    let next = head.next_acknowledge_a5(3, LogPosition(6)).unwrap();
    let later_replay = replay(5);
    let later = ArchivedJournalCut::new(&next, &later_replay, Some(first_ref)).unwrap();
    let later_ref = later.publish(&store, scope).await.unwrap();
    assert!(later_ref.head_revision() > first_ref.head_revision());
    let loaded = ArchivedJournalCut::load(&store, scope, later_ref)
        .await
        .unwrap();
    assert_eq!(
        loaded.owner(),
        ("node-a", NonZeroU64::new(7).unwrap(), Epoch(1))
    );
    assert_eq!(loaded.replay_context(scope).unwrap(), later_replay);
    let prior = ArchivedJournalCut::load(&store, scope, loaded.previous().unwrap())
        .await
        .unwrap();
    assert_eq!(prior.replay_context(scope).unwrap(), first_replay);
    assert!(prior.previous().is_none());
}

#[tokio::test]
async fn rejects_wrong_scope_conflicting_bytes_and_oversized_objects() {
    let store = MemoryObjectStore::default();
    let replay = replay(3);
    let scope = &replay.scope;
    let other = ManifestScope::new(scope.generation(), "p1").unwrap();
    let record = ArchivedJournalCut::new(&head(), &replay, None).unwrap();
    assert!(record.publish(&store, &other).await.is_err());
    let reference = record.publish(&store, scope).await.unwrap();
    let bytes = serde_json::to_vec(&record).unwrap();
    store
        .put(
            &reference.object_path(&other).unwrap(),
            Bytes::from(bytes),
            PutMode::Create,
        )
        .await
        .unwrap();
    assert!(
        ArchivedJournalCut::load(&store, &other, reference)
            .await
            .is_err()
    );

    let path = reference.object_path(scope).unwrap();
    let original = store.head(&path).await.unwrap().token;
    let changed = store
        .put(
            &path,
            Bytes::from_static(b"changed"),
            PutMode::Update(original),
        )
        .await
        .unwrap();
    assert!(matches!(
        ArchivedJournalCut::load(&store, scope, reference).await,
        Err(ArchivedJournalCutError::Invalid("record digest mismatch"))
    ));
    assert!(record.publish(&store, scope).await.is_err());
    assert_eq!(store.head(&path).await.unwrap().token, changed.token);

    let oversized = vec![0; usize::try_from(MAX_RECORD_BYTES + 1).unwrap()];
    store
        .put(
            &path,
            Bytes::from(oversized),
            PutMode::Update(changed.token),
        )
        .await
        .unwrap();
    assert!(matches!(
        ArchivedJournalCut::load(&store, scope, reference).await,
        Err(ArchivedJournalCutError::Invalid(
            "oversized replay evidence"
        ))
    ));
}

#[tokio::test]
async fn cannot_publish_a_chain_with_a_predecessor_in_another_partition() {
    let store = MemoryObjectStore::default();
    let head = head();
    let mut other_head = head.clone();
    other_head.partition_id = "p1".into();
    let replay = replay(3);
    let mut other_replay = replay.clone();
    other_replay.scope = ManifestScope::new(NonZeroU64::MIN, "p1").unwrap();
    let other = ArchivedJournalCut::new(&other_head, &other_replay, None).unwrap();
    let other_ref = other.publish(&store, &other_replay.scope).await.unwrap();

    let next = head.next_acknowledge_a5(3, LogPosition(6)).unwrap();
    let cut = ArchivedJournalCut::new(&next, &replay, Some(other_ref)).unwrap();
    assert!(matches!(
        cut.publish(&store, &replay.scope).await,
        Err(ArchivedJournalCutError::Store(StoreError::NotFound(_)))
    ));
    assert_eq!(store.list(None, None).await.unwrap().len(), 1);
}

#[tokio::test]
async fn context_on_the_wire_requires_a_json_byte_array() {
    let store = MemoryObjectStore::default();
    let replay = replay(3);
    let record = ArchivedJournalCut::new(&head(), &replay, None).unwrap();
    let mut body = serde_json::to_value(&record).unwrap();
    assert!(body["context"].is_array());
    body["context"] = "STNJDOC3".into();
    let bytes = Bytes::from(serde_json::to_vec(&body).unwrap());
    let reference = ArchivedJournalCutRef::for_bytes(record.head_revision, &bytes);
    let path = reference.object_path(&replay.scope).unwrap();
    store.put(&path, bytes, PutMode::Create).await.unwrap();
    assert!(matches!(
        ArchivedJournalCut::load(&store, &replay.scope, reference).await,
        Err(ArchivedJournalCutError::Json(_))
    ));
}

struct UnknownCreate {
    inner: MemoryObjectStore,
    apply: bool,
    readback_error: Option<StoreError>,
}

impl ObjectStore for UnknownCreate {
    fn redundancy(&self) -> Redundancy {
        self.inner.redundancy()
    }

    async fn get(&self, path: &ObjectPath, range: Option<ByteRange>) -> Result<Object, StoreError> {
        self.inner.get(path, range).await
    }

    async fn get_for_readback(
        &self,
        path: &ObjectPath,
        range: Option<ByteRange>,
    ) -> Result<Object, StoreError> {
        if let Some(error) = &self.readback_error {
            return Err(error.clone());
        }
        self.inner.get_for_readback(path, range).await
    }

    async fn head(&self, path: &ObjectPath) -> Result<ObjectMeta, StoreError> {
        self.inner.head(path).await
    }

    async fn put(
        &self,
        path: &ObjectPath,
        bytes: Bytes,
        mode: PutMode,
    ) -> Result<Stored, StoreError> {
        assert!(matches!(mode, PutMode::Create));
        if self.apply {
            self.inner.put(path, bytes, mode).await?;
        }
        Err(StoreError::Indeterminate("lost create result".into()))
    }

    async fn list(
        &self,
        prefix: Option<&ObjectPath>,
        start_after: Option<&ObjectPath>,
    ) -> Result<Vec<ObjectMeta>, StoreError> {
        self.inner.list(prefix, start_after).await
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        self.inner.delete(path).await
    }
}

#[tokio::test]
async fn ambiguous_create_returns_a_reference_only_after_durable_readback() {
    let replay = replay(3);
    let scope = &replay.scope;
    let record = ArchivedJournalCut::new(&head(), &replay, None).unwrap();
    let persisted = UnknownCreate {
        inner: MemoryObjectStore::default(),
        apply: true,
        readback_error: None,
    };
    let reference = record.publish(&persisted, scope).await.unwrap();
    assert_eq!(
        ArchivedJournalCut::load(&persisted, scope, reference)
            .await
            .unwrap(),
        record
    );

    let unavailable = UnknownCreate {
        inner: MemoryObjectStore::default(),
        apply: false,
        readback_error: None,
    };
    assert!(matches!(
        record.publish(&unavailable, scope).await,
        Err(ArchivedJournalCutError::Store(StoreError::Indeterminate(_)))
    ));
}

#[tokio::test]
async fn failed_readback_preserves_the_original_indeterminate_create() {
    let replay = replay(3);
    let scope = &replay.scope;
    let record = ArchivedJournalCut::new(&head(), &replay, None).unwrap();
    let bytes = serde_json::to_vec(&record).unwrap();
    let reference = ArchivedJournalCutRef::for_bytes(record.head_revision, &bytes);
    let path = reference.object_path(scope).unwrap();

    for readback_error in [
        StoreError::AlreadyExists(path.clone()),
        StoreError::Precondition(path.clone()),
        StoreError::Unreadable {
            path: path.clone(),
            reason: "readback denied".into(),
        },
        StoreError::Corrupt {
            path,
            reason: "response body exceeds the declared byte range".into(),
        },
    ] {
        let store = UnknownCreate {
            inner: MemoryObjectStore::default(),
            apply: true,
            readback_error: Some(readback_error),
        };

        let error = record.publish(&store, scope).await.unwrap_err();
        assert!(
            matches!(&error, ArchivedJournalCutError::Store(StoreError::Indeterminate(message))
                if message == "lost create result"),
            "expected the original indeterminate create error, got {error:?}"
        );

        let loaded = ArchivedJournalCut::load(&store.inner, scope, reference)
            .await
            .unwrap();
        assert_eq!(loaded, record);
    }
}

#[tokio::test]
async fn ambiguous_create_rejects_mismatched_or_oversized_readback_bytes() {
    let replay = replay(3);
    let scope = &replay.scope;
    let record = ArchivedJournalCut::new(&head(), &replay, None).unwrap();
    let bytes = serde_json::to_vec(&record).unwrap();
    let reference = ArchivedJournalCutRef::for_bytes(record.head_revision, &bytes);
    let path = reference.object_path(scope).unwrap();

    for (bytes, expected) in [
        (
            Bytes::from_static(b"changed"),
            "immutable replay evidence differs",
        ),
        (
            Bytes::from(vec![0; usize::try_from(MAX_RECORD_BYTES + 1).unwrap()]),
            "oversized replay evidence",
        ),
    ] {
        let store = UnknownCreate {
            inner: MemoryObjectStore::default(),
            apply: false,
            readback_error: None,
        };
        store
            .inner
            .put(&path, bytes, PutMode::Create)
            .await
            .unwrap();
        let error = record.publish(&store, scope).await.unwrap_err();
        assert!(
            matches!(&error, ArchivedJournalCutError::Invalid(reason) if *reason == expected),
            "expected {expected}, got {error:?}"
        );
    }
}

#[test]
fn rejects_non_archive_context_future_epoch_and_future_predecessor() {
    let head = head();
    let replay = replay(3);
    let mut no_digest = replay.clone();
    no_digest.expiration_fold = None;
    no_digest.sealed_prefix_digest = None;
    assert!(ArchivedJournalCut::new(&head, &no_digest, None).is_err());

    let mut future = replay.clone();
    future.expiration_entry.epoch = Epoch(2);
    assert!(ArchivedJournalCut::new(&head, &future, None).is_err());

    let future =
        ArchivedJournalCutRef::for_bytes(NonZeroU64::new(head.revision + 1).unwrap(), b"future");
    assert!(ArchivedJournalCut::new(&head, &replay, Some(future)).is_err());
}
