use std::sync::atomic::{AtomicBool, Ordering};

use strata_node::coord::{CoordError, head::head_path};
use strata_substrate::{ByteRange, Object, ObjectMeta, Redundancy, Stored};

use super::*;

#[tokio::test]
async fn rebuilt_same_boot_owner_rehydrates_after_reclaiming_its_barrier() {
    let dir = tempfile::tempdir().unwrap();
    let (env, documents, context, cut, expiration) = legacy_cut(dir.path()).await;
    publish_fold(&documents, &env).await;
    let owner = documents.owner();
    let log = &env.env.log;
    let context = context
        .capture_archived_recovery_prefix(owner, &env, BTreeMap::new())
        .await
        .unwrap()
        .into_context(owner.head_token(), &live_anchor(log))
        .unwrap();
    assert!(context.encode().starts_with(b"STNJDOC3"));
    reclaim_first_cut(log, &context, expiration).await;
    assert_live_checkpoint(owner, log, &context).await;
    let replica = Arc::clone(owner.local_replica());
    assert_eq!(replica.replay_base().await, cut);
    assert!(!replica.has_intact_barrier_for_epoch(cut.epoch).await);
    let head = owner.head().clone();
    let token = owner.head_token().clone();
    drop(documents);

    let mut rebuilt = PartitionOwner::new(OWNER, head.clone(), token, replica).unwrap();
    assert_eq!(
        rebuilt.recover_and_activate(&env).await.unwrap(),
        expiration.position
    );
    assert!(rebuilt.is_ready());
    assert_eq!(rebuilt.head(), &head);
    let mut documents = PartitionDocumentStore::open_recovered_with_overlay(
        rebuilt,
        &env,
        DocStoreConfig::default(),
    )
    .await
    .unwrap();
    let committed = put_point(
        documents
            .put(&env, put_request("after-owner-rebuild"))
            .await
            .unwrap()
            .version,
    );
    assert_eq!(committed.position.0, expiration.position.0 + 1);
    assert_eq!(committed.epoch, cut.epoch);
}

#[tokio::test]
async fn same_boot_recovers_an_ambiguous_a5_commit_after_reclaiming_its_barrier() {
    let dir = tempfile::tempdir().unwrap();
    let (env, mut documents, context, cut, expiration) = legacy_cut(dir.path()).await;
    publish_fold(&documents, &env).await;
    let owner = documents.owner();
    let anchor = live_anchor(&env.env.log);
    let context = context
        .capture_archived_recovery_prefix(owner, &env, BTreeMap::new())
        .await
        .unwrap()
        .into_context(owner.head_token(), &anchor)
        .unwrap();
    assert!(context.encode().starts_with(b"STNJDOC3"));
    reclaim_first_cut(&env.env.log, &context, expiration).await;
    assert_live_checkpoint(owner, &env.env.log, &context).await;
    assert_eq!(owner.local_replica().replay_base().await, cut);
    assert!(
        !owner
            .local_replica()
            .has_intact_barrier_for_epoch(cut.epoch)
            .await
    );
    let boot = owner.head().owner_node_epoch;

    let store = LostWatermarkReceipt {
        inner: env.shared_primary_store(),
        head_path: head_path(PARTITION).unwrap(),
        lose_receipt: AtomicBool::new(true),
        fail_readback: AtomicBool::new(false),
    };
    let env = ScopedJournalEnv {
        env: env.env.with_store(store),
        partition: PARTITION,
    };
    let request = put_request("ambiguous-after-trim");
    assert!(matches!(
        documents.put(&env, request.clone()).await,
        Err(DocError::Repl(ReplError::Coord(
            CoordError::AmbiguousWrite(_)
        )))
    ));

    let committed = documents.owner().local_replica().last_point().await;
    assert_eq!(committed.position.0, expiration.position.0 + 1);
    let (head, _) = load_head(env.primary_store(), PARTITION).await.unwrap();
    assert_eq!(
        head.owner_history[&head.epoch.0].last_position,
        Some(committed.position)
    );
    assert_eq!(documents.owner().commit_index(), expiration.position);
    assert!(documents.owner().is_ready());
    assert!(matches!(
        documents.get(&env, &request.key).await,
        Err(DocError::Repl(ReplError::EpochNotActivated { epoch })) if epoch == cut.epoch
    ));
    assert!(!documents.owner().is_ready());

    let recovered = documents.get(&env, &request.key).await.unwrap().unwrap();
    assert_eq!(recovered.json, request.json);
    assert_eq!(put_point(recovered.version), committed);
    assert!(documents.put(&env, request).await.unwrap().deduplicated);
    assert!(documents.owner().is_ready());
    assert_eq!(documents.owner().head().epoch, cut.epoch);
    assert_eq!(documents.owner().head().owner_node_epoch, boot);
}

struct LostWatermarkReceipt {
    inner: Arc<MemoryObjectStore>,
    head_path: ObjectPath,
    lose_receipt: AtomicBool,
    fail_readback: AtomicBool,
}

impl ObjectStore for LostWatermarkReceipt {
    fn redundancy(&self) -> Redundancy {
        self.inner.redundancy()
    }

    async fn get(&self, path: &ObjectPath, range: Option<ByteRange>) -> Result<Object, StoreError> {
        if path == &self.head_path && self.fail_readback.swap(false, Ordering::Relaxed) {
            return Err(StoreError::Unavailable("watermark readback failed".into()));
        }
        self.inner.get(path, range).await
    }

    async fn head(&self, path: &ObjectPath) -> Result<ObjectMeta, StoreError> {
        self.inner.head(path).await
    }

    async fn list(
        &self,
        prefix: Option<&ObjectPath>,
        start_after: Option<&ObjectPath>,
    ) -> Result<Vec<ObjectMeta>, StoreError> {
        self.inner.list(prefix, start_after).await
    }

    async fn put(
        &self,
        path: &ObjectPath,
        bytes: Bytes,
        mode: PutMode,
    ) -> Result<Stored, StoreError> {
        let stored = self.inner.put(path, bytes, mode).await?;
        if path == &self.head_path && self.lose_receipt.swap(false, Ordering::Relaxed) {
            self.fail_readback.store(true, Ordering::Relaxed);
            return Err(StoreError::Indeterminate("watermark receipt lost".into()));
        }
        Ok(stored)
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        self.inner.delete(path).await
    }
}
