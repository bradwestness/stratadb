use bytes::Bytes;
use rand::SeedableRng;
use rand::rngs::SmallRng;
use strata_host::{TonicPeerTransport, TonicTransportConfig};
use strata_keys::{KeyElement, encode_tuple};
use strata_node::archive::{Segment, UploadHandle};
use strata_node::doc::PutRequest;
use strata_substrate::memory::{ManualClock, MemoryLogDevice, MemoryObjectStore, NoopTransport};
use strata_substrate::{LogPoint, ObjectStore};

use super::*;
use crate::{RunningNode, dev_config};

mod uploader_lifecycle;

#[tokio::test]
async fn replacement_receipts_rewind_the_live_slot_index_to_their_predecessor() {
    use strata_node::coord::RetentionClass;
    use strata_substrate::Epoch;

    let ctx = test_context();
    let reporter = ctx.archive_durability.reporter();
    let stream = Arc::new(slot::SlotStream {
        generation: 1,
        retention_class: RetentionClass::Standard,
        incarnation: ArchiveIncarnation {
            node_id: ctx.node_id.clone(),
            node_epoch: 4,
        },
    });
    let old = NonZeroU64::MIN;
    let replacement = NonZeroU64::new(2).unwrap();
    reporter.land(&stream, old, LogPoint::default(), LogPosition(3));
    let after = LogPoint {
        epoch: Epoch(1),
        position: LogPosition(1),
    };
    reporter.land(&stream, replacement, after, LogPosition(2));

    let original = ctx.archive_durability.test_slot(LogPosition(1)).unwrap();
    assert_eq!(original.sequence, old);
    assert_eq!(original.through, after.position);
    assert_eq!(
        ctx.archive_durability
            .test_slot(LogPosition(2))
            .unwrap()
            .sequence,
        replacement
    );
    assert!(ctx.archive_durability.test_slot(LogPosition(3)).is_none());
}

fn journal_queue(handle: UploadHandle) -> (JournalUploadQueue, JournalReceiptCollector) {
    JournalUploadQueue::new(
        handle,
        ArchivePartition::P0,
        LogPoint::default(),
        MAX_PENDING_RECEIPTS,
    )
    .unwrap()
}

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
async fn first_flush_spans_multiple_journal_pages_while_owner_mutex_is_held() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = dev_config("node-a".into(), "zone-a".into(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut config.network.listen_addr);
    let node = RunningNode::start(config).await.unwrap();
    let writes = 96;
    let config = seed_journal(&node, writes).await;
    // Keep the archive clock stopped until the source has crossed three journal pages.
    let env = Arc::new(ArchiveEnv::default());
    let (handle, uploader) =
        SegmentUploader::new_for_partition(Arc::clone(&env), config.clone(), ArchivePartition::P0)
            .unwrap();
    let worker = tokio::spawn(uploader.run());
    let (queue, mut pending) = journal_queue(handle);
    let queue = Mutex::new(queue);
    let timeout = Duration::from_secs(5);
    let owner = node.context().owner_store().await.unwrap();
    // A subsequent mutation can keep the store locked across peer I/O.
    let locked = owner.lock().await;
    let applied = locked.subscribe_archive_prefix();
    tokio::time::timeout(timeout, queue_committed(node.context(), &queue, &applied))
        .await
        .expect("queue all available journal pages before the first flush")
        .unwrap();
    assert_eq!(
        queue.lock().await.queued().position,
        LogPosition(u64::try_from(writes + 1).unwrap())
    );

    env.clock.advance(FLUSH_TICK);
    let receipt = tokio::time::timeout(timeout, pending.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let object = env.store.get(&receipt.segment.path, None).await.unwrap();
    let segment = Segment::decode(&object.bytes).unwrap();
    let [run] = segment.runs() else {
        panic!("expected a single contiguous run")
    };
    assert_eq!(run.index().first_pos, LogPosition(1));
    assert!(run.index().last_pos.0 > 32);

    drop(queue);
    tokio::time::timeout(timeout, worker)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    drop(locked);
    node.shutdown().await.unwrap();
}

pub(super) fn test_context() -> ServerContext {
    ServerContext::new(
        "node-a".into(),
        "zone-a".into(),
        "http://127.0.0.1:9000".into(),
        "p0".into(),
        "default".into(),
        "default".into(),
        Arc::new(ServerEnv::new(
            ConfiguredObjectStore::Memory(MemoryObjectStore::default()),
            None,
            TonicPeerTransport::new(TonicTransportConfig::default()),
        )),
        None,
    )
}
