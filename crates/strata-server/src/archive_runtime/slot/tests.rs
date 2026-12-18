use std::future::pending;
use std::path::Path;
use std::pin::pin;
use std::time::Duration;

use bytes::Bytes;
use strata_keys::{KeyElement, encode_tuple};
use strata_node::coord::fence_local_promised_epoch;
use strata_node::doc::PutRequest;
use strata_substrate::{
    ByteRange, DurabilityClass, Epoch, LogEntry, LogError, Object, ObjectMeta, ObjectPath, PutMode,
    Redundancy, ReplicaMeta, StoreError, Stored,
};
use tokio::sync::Notify;

use super::*;
use crate::{RunningNode, dev_config};

struct PausedSlotRead<'a, S> {
    store: &'a S,
    started: Notify,
    release: Notify,
}

impl<S: ObjectStore> ObjectStore for PausedSlotRead<'_, S> {
    fn redundancy(&self) -> Redundancy {
        self.store.redundancy()
    }

    async fn get(&self, path: &ObjectPath, range: Option<ByteRange>) -> Result<Object, StoreError> {
        if Path::new(path.as_str())
            .extension()
            .is_some_and(|ext| ext.eq_ignore_ascii_case("stsg"))
        {
            self.started.notify_one();
            self.release.notified().await;
        }
        self.store.get(path, range).await
    }

    async fn head(&self, path: &ObjectPath) -> Result<ObjectMeta, StoreError> {
        self.store.head(path).await
    }

    async fn put(
        &self,
        path: &ObjectPath,
        bytes: Bytes,
        mode: PutMode,
    ) -> Result<Stored, StoreError> {
        self.store.put(path, bytes, mode).await
    }

    async fn list(
        &self,
        prefix: Option<&ObjectPath>,
        start_after: Option<&ObjectPath>,
    ) -> Result<Vec<ObjectMeta>, StoreError> {
        self.store.list(prefix, start_after).await
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        self.store.delete(path).await
    }
}

struct PausedAppend<'a, L> {
    log: &'a L,
    started: Notify,
}

impl<L: LogDevice> LogDevice for PausedAppend<'_, L> {
    fn durability(&self) -> DurabilityClass {
        self.log.durability()
    }

    async fn append(
        &self,
        after: Option<LogPosition>,
        entries: &[LogEntry],
    ) -> Result<(), LogError> {
        if entries.is_empty() {
            self.log.append(after, entries).await
        } else {
            self.started.notify_one();
            pending().await
        }
    }

    async fn reset(&self, base: LogPoint) -> Result<(), LogError> {
        self.log.reset(base).await
    }

    async fn read(&self, from: LogPosition, max: usize) -> Result<Vec<LogEntry>, LogError> {
        self.log.read(from, max).await
    }

    async fn trim_before(&self, position: LogPosition) -> Result<(), LogError> {
        self.log.trim_before(position).await
    }

    async fn save_meta(&self, meta: &ReplicaMeta) -> Result<(), LogError> {
        self.log.save_meta(meta).await
    }

    async fn load_meta(&self) -> Result<Option<ReplicaMeta>, LogError> {
        self.log.load_meta().await
    }
}

async fn archived_write(node: &RunningNode) -> (DocumentVersion, VerifiedSlot) {
    let ctx = node.context();
    let owner = ctx.owner_store().await.unwrap();
    let version = owner
        .lock()
        .await
        .put(
            ctx.env.as_ref(),
            PutRequest {
                key: encode_tuple(&[KeyElement::String("archived".into())]).unwrap(),
                json: Bytes::from_static(b"{}"),
                if_version: None,
                if_not_exists: false,
                idempotency_key: None,
            },
        )
        .await
        .unwrap()
        .version;
    ctx.archive_durability.wait(ctx, version).await.unwrap();
    let slot = ctx.archive_durability.test_slot(version.position).unwrap();
    (version, slot)
}

async fn start_node(dir: &Path) -> RunningNode {
    let mut config = dev_config("node-a".into(), "zone-a".into(), dir, true);
    "127.0.0.1:0".clone_into(&mut config.network.listen_addr);
    RunningNode::start(config).await.unwrap()
}

#[tokio::test]
async fn canceled_later_append_preserves_the_earlier_archive_proof() {
    let dir = tempfile::tempdir().unwrap();
    let node = start_node(dir.path()).await;
    let (version, slot) = archived_write(&node).await;
    let ctx = node.context();
    let replica = ctx.replica.as_ref().unwrap();
    let log = ctx.env.log_device().unwrap();
    let original = log.read(version.position, 1).await.unwrap().remove(0);
    let paused = PausedSlotRead {
        store: ctx.env.primary_store(),
        started: Notify::new(),
        release: Notify::new(),
    };

    let readback = slot.verify_in(&paused, &ctx.partition_id, replica, log, version);
    let check = async {
        paused.started.notified().await;
        let prev = LogPoint {
            position: version.position,
            epoch: version.epoch,
        };
        let next = [LogEntry {
            position: LogPosition(version.position.0 + 1),
            ..original.clone()
        }];
        // The second append reaches journal I/O, then its caller is canceled.
        let journal = PausedAppend {
            log,
            started: Notify::new(),
        };
        {
            let mut append = pin!(replica.append_as_owner(
                &journal,
                &ctx.partition_id,
                version.epoch,
                prev,
                &next,
            ));
            tokio::select! {
                biased;
                result = &mut append => panic!("append finished before cancellation: {result:?}"),
                () = journal.started.notified() => {}
            }
        }
        assert!(
            !replica
                .matches_cached_commit(version.epoch, &original)
                .await
        );
        paused.release.notify_one();
    };
    let (verified, ()) = tokio::time::timeout(Duration::from_secs(3), async {
        tokio::join!(readback, check)
    })
    .await
    .unwrap();
    assert!(verified.unwrap());

    let next_epoch = Epoch(version.epoch.0 + 1);
    let mut meta = log.load_meta().await.unwrap().unwrap();
    meta.promised_epoch = next_epoch;
    log.save_meta(&meta).await.unwrap();
    assert!(!slot.verify(ctx, version).await.unwrap());
    node.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_durable_fence_during_slot_read_invalidates_a_clean_cached_proof() {
    let dir = tempfile::tempdir().unwrap();
    let node = start_node(dir.path()).await;
    let (version, slot) = archived_write(&node).await;
    let ctx = node.context();
    let replica = ctx.replica.as_ref().unwrap();
    let log = ctx.env.log_device().unwrap();
    let original = log.read(version.position, 1).await.unwrap().remove(0);
    let paused = PausedSlotRead {
        store: ctx.env.primary_store(),
        started: Notify::new(),
        release: Notify::new(),
    };
    let readback = slot.verify_in(&paused, &ctx.partition_id, replica, log, version);
    let fence = async {
        paused.started.notified().await;
        fence_local_promised_epoch(ctx.env.as_ref(), Epoch(version.epoch.0 + 1))
            .await
            .unwrap();
        assert!(
            replica
                .matches_cached_commit(version.epoch, &original)
                .await
        );
        paused.release.notify_one();
    };
    let (verified, ()) = tokio::time::timeout(Duration::from_secs(3), async {
        tokio::join!(readback, fence)
    })
    .await
    .unwrap();
    assert!(!verified.unwrap());
    node.shutdown().await.unwrap();
}
