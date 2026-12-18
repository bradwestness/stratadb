use rand::SeedableRng;
use rand::rngs::SmallRng;
use strata_keys::{KeyElement, encode_tuple};
use strata_node::archive::{Segment, segment_path};
use strata_node::coord::RetentionClass;
use strata_node::doc::PutRequest;
use strata_substrate::ObjectStore;
use strata_substrate::memory::{ManualClock, MemoryLogDevice, MemoryObjectStore, NoopTransport};

use super::*;
use crate::{RunningNode, dev_config};

pub(super) struct ArchiveEnv<S = MemoryObjectStore> {
    store: S,
    clock: ManualClock,
    transport: NoopTransport,
}

impl Default for ArchiveEnv {
    fn default() -> Self {
        Self::with_store(MemoryObjectStore::default())
    }
}

impl<S> ArchiveEnv<S> {
    pub(super) fn with_store(store: S) -> Self {
        Self {
            store,
            clock: ManualClock::default(),
            transport: NoopTransport,
        }
    }
}

impl<S: ObjectStore + 'static> Env for ArchiveEnv<S> {
    type PrimaryStore = S;
    type Log = MemoryLogDevice;
    type PeerTransport = NoopTransport;
    type EnvClock = ManualClock;
    type Rng = SmallRng;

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
        f(&mut SmallRng::seed_from_u64(0))
    }
}

async fn seed_journal(node: &RunningNode, writes: usize) -> UploaderConfig {
    let ctx = node.context();
    let store = ctx.owner_store().await.unwrap();
    let mut store = store.lock().await;
    for i in 0..writes {
        store
            .put(
                node.env().as_ref(),
                PutRequest {
                    key: encode_tuple(&[KeyElement::String(format!("doc-{i}"))]).unwrap(),
                    json: Bytes::from_static(b"{}"),
                    if_version: None,
                    if_not_exists: false,
                    idempotency_key: None,
                },
            )
            .await
            .unwrap();
    }
    let head = store.owner().head();
    UploaderConfig {
        generation: head.generation,
        retention_class: head.retention_class,
        node_id: ctx.node_id.clone(),
        node_epoch: node.env().local_node_epoch(&ctx.node_id).unwrap().get(),
        flush_tick: FLUSH_TICK,
        max_in_flight: 1,
    }
}

#[tokio::test]
async fn first_flush_spans_multiple_committed_journal_pages() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = dev_config("node-a".into(), "zone-a".into(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut config.network.listen_addr);
    let node = RunningNode::start(config).await.unwrap();
    let writes = READ_ENTRIES * 3;
    let config = seed_journal(&node, writes).await;
    let path = segment_path(
        config.generation,
        RetentionClass::Standard,
        &config.node_id,
        config.node_epoch,
        1,
    )
    .unwrap();
    // Keep the archive clock stopped until the source has crossed three journal pages.
    let env = Arc::new(ArchiveEnv::default());
    let (handle, uploader) = SegmentUploader::new(Arc::clone(&env), config.clone()).unwrap();
    let worker = tokio::spawn(uploader.run());
    let mut cursor = ArchiveCursor::default();
    let timeout = Duration::from_secs(5);
    tokio::time::timeout(
        timeout,
        cursor.queue_committed(node.context(), &config, 0, &handle),
    )
    .await
    .expect("queue all available journal pages before the first flush")
    .unwrap();
    assert_eq!(cursor.pending.len(), writes + 1);
    assert_eq!(cursor.landed, LogPosition(0));

    env.clock.advance(FLUSH_TICK);
    tokio::time::timeout(timeout, cursor.land_next())
        .await
        .unwrap()
        .unwrap();
    let object = env.store.get(&path, None).await.unwrap();
    let segment = Segment::decode(&object.bytes).unwrap();
    let [run] = segment.runs() else {
        panic!("expected a single contiguous run")
    };
    assert_eq!(run.index().first_pos, LogPosition(1));
    assert!(run.index().last_pos.0 > u64::try_from(READ_ENTRIES).unwrap());

    drop(handle);
    tokio::time::timeout(timeout, worker)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    cursor.drain_receipts().await.unwrap();
    assert_eq!(
        cursor.landed,
        LogPosition(u64::try_from(writes + 1).unwrap())
    );
    node.shutdown().await.unwrap();
}
