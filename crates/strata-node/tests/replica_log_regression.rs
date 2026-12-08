//! Regression tests for `strata-node::repl` replica log safety:
//! - `read_committed_slice` fail-closed handling on trimmed prefixes and internal gaps (`I8`/`I2`)
//! - `needs_resync` serialization around cancelled `save_meta` calls in `ensure_promised_epoch`
//!   and `ensure_min_witness_point` against asynchronous `LogDevice` write queues.

use std::collections::BTreeMap;
use std::future::{Future, ready};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use bytes::Bytes;
use strata_node::repl::{
    AppendRequest, AppendResponse, LogRecord, MAX_RPC_ENTRIES_WIRE_BYTES, ProbeRequest,
    ProbeResponse, ReadIndexRequest, ReadIndexResponse, ReplError, ReplicaState,
};
use strata_substrate::memory::MemoryLogDevice;
use strata_substrate::{
    DurabilityClass, Epoch, LogDevice, LogEntry, LogError, LogPoint, LogPosition, ReplicaMeta,
};
use tokio::sync::{Notify, mpsc, oneshot};

fn data_entry(pos: u64, epoch: u64, payload: &'static [u8]) -> LogEntry {
    LogEntry {
        position: LogPosition(pos),
        epoch: Epoch(epoch),
        payload: LogRecord::Data {
            payload: Bytes::from_static(payload),
        }
        .encode()
        .expect("encode data"),
    }
}

fn barrier_entry(pos: u64, epoch: u64) -> LogEntry {
    LogEntry {
        position: LogPosition(pos),
        epoch: Epoch(epoch),
        payload: LogRecord::Barrier {
            epoch: Epoch(epoch),
        }
        .encode()
        .expect("encode barrier"),
    }
}

#[tokio::test]
async fn read_committed_slice_rejects_trimmed_prefix_and_serves_retained_suffix() {
    let log = MemoryLogDevice::new();
    let replica = ReplicaState::open("p0", &log).await.expect("open replica");
    let entries = vec![
        barrier_entry(1, 1),
        data_entry(2, 1, b"e2"),
        data_entry(3, 1, b"e3"),
        data_entry(4, 1, b"e4"),
        data_entry(5, 1, b"e5"),
    ];
    let resp = replica
        .handle_append(
            &log,
            &AppendRequest {
                partition_id: "p0".to_owned(),
                epoch: Epoch(1),
                prev: LogPoint::default(),
                entries,
                leader_commit: LogPosition(5),
                catchup_target: None,
            },
        )
        .await
        .expect("append");
    assert!(matches!(resp, AppendResponse::Accepted { .. }));

    // Trim committed prefix 1..=2 and reload ReplicaState from the trimmed log.
    log.trim_before(LogPosition(3)).await.expect("trim prefix");
    let reloaded = ReplicaState::open("p0", &log)
        .await
        .expect("reopen trimmed replica");
    reloaded.advance_commit_index(LogPosition(5)).await;

    // Requesting any trimmed committed position MUST fail closed instead of skipping to pos 3.
    for missing in [1_u64, 2] {
        let err = reloaded
            .read_committed_slice(
                &log,
                "p0",
                Epoch(1),
                LogPosition(missing),
                16,
                MAX_RPC_ENTRIES_WIRE_BYTES,
            )
            .await
            .expect_err("trimmed prefix must fail closed");
        assert!(
            matches!(err, ReplError::InvalidRequest(_)),
            "expected InvalidRequest for trimmed pos {missing}, got {err:?}"
        );
    }

    // Requesting the first retained position succeeds with contiguous entries 3..=5.
    let slice = reloaded
        .read_committed_slice(
            &log,
            "p0",
            Epoch(1),
            LogPosition(3),
            16,
            MAX_RPC_ENTRIES_WIRE_BYTES,
        )
        .await
        .expect("retained suffix succeeds");
    assert!(slice.reached_tip);
    assert_eq!(slice.commit_index, LogPosition(5));
    let positions: Vec<u64> = slice.entries.iter().map(|e| e.position.0).collect();
    assert_eq!(positions, vec![3, 4, 5]);
}

/// Read-only mock `LogDevice` returning a non-contiguous entry set (`1, 2, 4`) to verify
/// `read_committed_slice` fails closed with `ReplError::Codec` on internal gaps.
struct GappedLogDevice {
    meta: ReplicaMeta,
    entries: BTreeMap<LogPosition, LogEntry>,
}

impl LogDevice for GappedLogDevice {
    fn durability(&self) -> DurabilityClass {
        DurabilityClass::Node
    }

    fn append(
        &self,
        _truncate_after: Option<LogPosition>,
        _entries: &[LogEntry],
    ) -> impl Future<Output = Result<(), LogError>> + Send {
        ready(Ok(()))
    }

    fn reset(&self, _base: LogPoint) -> impl Future<Output = Result<(), LogError>> + Send {
        ready(Ok(()))
    }

    fn read(
        &self,
        from: LogPosition,
        max: usize,
    ) -> impl Future<Output = Result<Vec<LogEntry>, LogError>> + Send {
        ready(Ok(self
            .entries
            .range(from..)
            .take(max)
            .map(|(_, e)| e.clone())
            .collect()))
    }

    fn trim_before(
        &self,
        _position: LogPosition,
    ) -> impl Future<Output = Result<(), LogError>> + Send {
        ready(Ok(()))
    }

    fn save_meta(&self, _meta: &ReplicaMeta) -> impl Future<Output = Result<(), LogError>> + Send {
        ready(Ok(()))
    }

    fn load_meta(&self) -> impl Future<Output = Result<Option<ReplicaMeta>, LogError>> + Send {
        ready(Ok(Some(self.meta.clone())))
    }
}

#[tokio::test]
async fn read_committed_slice_rejects_internal_gap() {
    let mut entries = BTreeMap::new();
    entries.insert(LogPosition(1), barrier_entry(1, 1));
    entries.insert(LogPosition(2), data_entry(2, 1, b"e2"));
    // Position 3 intentionally missing to simulate a corrupted/gapped log.
    entries.insert(LogPosition(4), data_entry(4, 1, b"e4"));
    let log = GappedLogDevice {
        meta: ReplicaMeta {
            promised_epoch: Epoch(1),
            min_witness_point: LogPoint::default(),
        },
        entries,
    };
    let replica = ReplicaState::open("p0", &log).await.expect("open gapped");
    replica.advance_commit_index(LogPosition(4)).await;

    let err = replica
        .read_committed_slice(
            &log,
            "p0",
            Epoch(1),
            LogPosition(1),
            16,
            MAX_RPC_ENTRIES_WIRE_BYTES,
        )
        .await
        .expect_err("internal gap must fail closed");
    assert!(
        matches!(err, ReplError::Codec(_)),
        "expected Codec error for internal gap, got {err:?}"
    );
}

enum QueuedOp {
    Append {
        truncate_after: Option<LogPosition>,
        entries: Vec<LogEntry>,
        reply: oneshot::Sender<Result<(), LogError>>,
    },
    SaveMeta {
        meta: ReplicaMeta,
        reply: oneshot::Sender<Result<(), LogError>>,
    },
}

struct SharedAsyncLogState {
    meta: Option<ReplicaMeta>,
    entries: BTreeMap<LogPosition, LogEntry>,
}

/// Models `FormattedJournal`'s asynchronous FIFO `WriteQueue`: `save_meta` and `append`
/// execute in order on a background writer task while `load_meta` and `read` inspect
/// `shared_state` directly. A test gate pauses a targeted `save_meta` mid-flush so we can
/// deterministically cancel the caller future and verify subsequent RPCs serialize behind it.
struct QueuedAsyncLog {
    shared: Arc<RwLock<SharedAsyncLogState>>,
    tx: mpsc::UnboundedSender<QueuedOp>,
    save_meta_paused: Arc<Notify>,
    release_save_meta: Arc<Notify>,
    barrier_append_enqueued: Arc<Notify>,
    pause_next_save_meta: Arc<std::sync::atomic::AtomicBool>,
}

impl QueuedAsyncLog {
    fn spawn() -> Self {
        let shared = Arc::new(RwLock::new(SharedAsyncLogState {
            meta: None,
            entries: BTreeMap::new(),
        }));
        let (tx, mut rx) = mpsc::unbounded_channel::<QueuedOp>();
        let save_meta_paused = Arc::new(Notify::new());
        let release_save_meta = Arc::new(Notify::new());
        let barrier_append_enqueued = Arc::new(Notify::new());
        let pause_next_save_meta = Arc::new(std::sync::atomic::AtomicBool::new(false));

        let writer_shared = Arc::clone(&shared);
        let writer_paused = Arc::clone(&save_meta_paused);
        let writer_release = Arc::clone(&release_save_meta);
        let writer_flag = Arc::clone(&pause_next_save_meta);

        tokio::spawn(async move {
            while let Some(op) = rx.recv().await {
                match op {
                    QueuedOp::SaveMeta { meta, reply } => {
                        if writer_flag.swap(false, std::sync::atomic::Ordering::SeqCst) {
                            let release = writer_release.notified();
                            tokio::pin!(release);
                            release.as_mut().enable();
                            writer_paused.notify_one();
                            release.await;
                        }
                        {
                            let mut guard = writer_shared.write().expect("state lock");
                            guard.meta = Some(meta);
                        }
                        let _ = reply.send(Ok(()));
                    }
                    QueuedOp::Append {
                        truncate_after,
                        entries,
                        reply,
                    } => {
                        {
                            let mut guard = writer_shared.write().expect("state lock");
                            if let Some(after) = truncate_after {
                                guard.entries.retain(|pos, _| *pos <= after);
                            }
                            for entry in entries {
                                guard.entries.insert(entry.position, entry);
                            }
                        }
                        let _ = reply.send(Ok(()));
                    }
                }
            }
        });

        Self {
            shared,
            tx,
            save_meta_paused,
            release_save_meta,
            barrier_append_enqueued,
            pause_next_save_meta,
        }
    }

    fn arm_pause_next_save_meta(&self) {
        self.pause_next_save_meta
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }
}

impl LogDevice for QueuedAsyncLog {
    fn durability(&self) -> DurabilityClass {
        DurabilityClass::Node
    }

    async fn append(
        &self,
        truncate_after: Option<LogPosition>,
        entries: &[LogEntry],
    ) -> Result<(), LogError> {
        let is_barrier = truncate_after.is_none() && entries.is_empty();
        let (reply_tx, reply_rx) = oneshot::channel();
        self.tx
            .send(QueuedOp::Append {
                truncate_after,
                entries: entries.to_vec(),
                reply: reply_tx,
            })
            .map_err(|_| LogError::Io("writer closed".to_owned()))?;
        if is_barrier {
            self.barrier_append_enqueued.notify_waiters();
        }
        reply_rx
            .await
            .map_err(|_| LogError::Io("writer dropped reply".to_owned()))?
    }

    fn reset(&self, _base: LogPoint) -> impl Future<Output = Result<(), LogError>> + Send {
        ready(Ok(()))
    }

    fn read(
        &self,
        from: LogPosition,
        max: usize,
    ) -> impl Future<Output = Result<Vec<LogEntry>, LogError>> + Send {
        let guard = self.shared.read().expect("state lock");
        ready(Ok(guard
            .entries
            .range(from..)
            .take(max)
            .map(|(_, e)| e.clone())
            .collect()))
    }

    fn trim_before(
        &self,
        _position: LogPosition,
    ) -> impl Future<Output = Result<(), LogError>> + Send {
        ready(Ok(()))
    }

    async fn save_meta(&self, meta: &ReplicaMeta) -> Result<(), LogError> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.tx
            .send(QueuedOp::SaveMeta {
                meta: meta.clone(),
                reply: reply_tx,
            })
            .map_err(|_| LogError::Io("writer closed".to_owned()))?;
        reply_rx
            .await
            .map_err(|_| LogError::Io("writer dropped reply".to_owned()))?
    }

    fn load_meta(&self) -> impl Future<Output = Result<Option<ReplicaMeta>, LogError>> + Send {
        let guard = self.shared.read().expect("state lock");
        ready(Ok(guard.meta.clone()))
    }
}

#[tokio::test]
async fn cancelled_save_meta_in_ensure_promised_epoch_forces_resync_before_stale_rpc() {
    let log = Arc::new(QueuedAsyncLog::spawn());
    let replica = Arc::new(
        ReplicaState::open("p0", log.as_ref())
            .await
            .expect("open replica"),
    );

    // Establish epoch 1 with durable entries 1..=2.
    let init = replica
        .handle_append(
            log.as_ref(),
            &AppendRequest {
                partition_id: "p0".to_owned(),
                epoch: Epoch(1),
                prev: LogPoint::default(),
                entries: vec![barrier_entry(1, 1), data_entry(2, 1, b"v1")],
                leader_commit: LogPosition(2),
                catchup_target: None,
            },
        )
        .await
        .expect("init append");
    assert!(matches!(init, AppendResponse::Accepted { .. }));

    // Arm the writer gate, issue Probe(epoch = 2), wait until SaveMeta(2) is mid-flush,
    // then cancel (drop) the Probe task before SaveMeta(2) finishes committing.
    log.arm_pause_next_save_meta();
    let paused = log.save_meta_paused.notified();
    tokio::pin!(paused);
    paused.as_mut().enable();

    let probe_replica = Arc::clone(&replica);
    let probe_log = Arc::clone(&log);
    let probe_task = tokio::spawn(async move {
        let _ = probe_replica
            .handle_probe(
                probe_log.as_ref(),
                &ProbeRequest {
                    partition_id: "p0".to_owned(),
                    epoch: Epoch(2),
                    entries_after: LogPosition(0),
                    max_entries: 16,
                },
            )
            .await;
    });
    tokio::time::timeout(Duration::from_secs(3), paused)
        .await
        .expect("SaveMeta(2) reached writer gate");
    probe_task.abort();
    let _ = probe_task.await;

    // A stale epoch-1 ReadIndex must serialize behind the queued SaveMeta(2) via
    // `resync_from_log_inner` (empty barrier append) instead of reading stale epoch 1.
    let barrier_seen = log.barrier_append_enqueued.notified();
    tokio::pin!(barrier_seen);
    barrier_seen.as_mut().enable();

    let read_replica = Arc::clone(&replica);
    let read_log = Arc::clone(&log);
    let read_task = tokio::spawn(async move {
        read_replica
            .handle_read_index(
                read_log.as_ref(),
                &ReadIndexRequest {
                    partition_id: "p0".to_owned(),
                    epoch: Epoch(1),
                    read_index: LogPosition(2),
                },
            )
            .await
    });

    tokio::time::timeout(Duration::from_secs(3), barrier_seen)
        .await
        .expect("stale ReadIndex must enqueue resync barrier behind pending SaveMeta");
    log.release_save_meta.notify_one();

    let read_resp = tokio::time::timeout(Duration::from_secs(3), read_task)
        .await
        .expect("read_index completes")
        .expect("join read_task")
        .expect("read_index rpc ok");
    assert_eq!(
        read_resp,
        ReadIndexResponse::Fenced {
            promised_epoch: Epoch(2),
        }
    );
}

#[tokio::test]
async fn cancelled_save_meta_in_ensure_min_witness_point_forces_resync_before_next_rpc() {
    let log = Arc::new(QueuedAsyncLog::spawn());
    let replica = Arc::new(
        ReplicaState::open("p0", log.as_ref())
            .await
            .expect("open replica"),
    );

    // Fence replica at epoch 2 first so the next Append only needs `ensure_min_witness_point`
    // (not `ensure_promised_epoch`).
    let fenced = replica
        .fence_epoch(log.as_ref(), Epoch(2))
        .await
        .expect("fence epoch 2");
    assert_eq!(fenced, Epoch(2));

    // Arm the writer gate so `ensure_min_witness_point` pauses mid-`save_meta`, then cancel it.
    log.arm_pause_next_save_meta();
    let paused = log.save_meta_paused.notified();
    tokio::pin!(paused);
    paused.as_mut().enable();

    let append_replica = Arc::clone(&replica);
    let append_log = Arc::clone(&log);
    let catchup_target = LogPoint {
        position: LogPosition(4),
        epoch: Epoch(2),
    };
    let append_task = tokio::spawn(async move {
        let _ = append_replica
            .handle_append(
                append_log.as_ref(),
                &AppendRequest {
                    partition_id: "p0".to_owned(),
                    epoch: Epoch(2),
                    prev: LogPoint::default(),
                    entries: vec![barrier_entry(1, 1)],
                    leader_commit: LogPosition(0),
                    catchup_target: Some(catchup_target),
                },
            )
            .await;
    });

    tokio::time::timeout(Duration::from_secs(3), paused)
        .await
        .expect("SaveMeta(min_witness_point) reached writer gate");
    append_task.abort();
    let _ = append_task.await;

    // The subsequent Probe(epoch = 2) must run `resync_from_log_inner`, drain the pending
    // `SaveMeta(min_witness_point)`, and report the durable `min_witness_point`.
    let barrier_seen = log.barrier_append_enqueued.notified();
    tokio::pin!(barrier_seen);
    barrier_seen.as_mut().enable();

    let probe_replica = Arc::clone(&replica);
    let probe_log = Arc::clone(&log);
    let probe_task = tokio::spawn(async move {
        probe_replica
            .handle_probe(
                probe_log.as_ref(),
                &ProbeRequest {
                    partition_id: "p0".to_owned(),
                    epoch: Epoch(2),
                    entries_after: LogPosition(0),
                    max_entries: 16,
                },
            )
            .await
    });

    tokio::time::timeout(Duration::from_secs(3), barrier_seen)
        .await
        .expect("subsequent Probe must enqueue resync barrier behind pending SaveMeta");
    log.release_save_meta.notify_one();

    let probe_resp = tokio::time::timeout(Duration::from_secs(3), probe_task)
        .await
        .expect("probe completes")
        .expect("join probe_task")
        .expect("probe rpc ok");
    match probe_resp {
        ProbeResponse::Ok {
            min_witness_point, ..
        } => {
            assert_eq!(min_witness_point, catchup_target);
        }
        other @ ProbeResponse::Fenced { .. } => {
            panic!("expected ProbeResponse::Ok with witness point, got {other:?}")
        }
    }
}
