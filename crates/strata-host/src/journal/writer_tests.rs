//! White-box unit tests for [`super::JournalWriter`] failure isolation, rollback faulting,
//! and group-commit reply semantics.

use std::fs::OpenOptions;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use bytes::Bytes;
use strata_substrate::{Epoch, LogDevice, LogEntry, LogError, LogPoint, LogPosition, ReplicaMeta};
use tempfile::TempDir;
use tokio::sync::oneshot;

use super::{JournalWriter, WriterExitGuard};
use crate::journal::codec::JournalOp;
use crate::journal::queue::{JournalMetrics, WriteQueue, WriteRequest};
use crate::journal::recovery::open_and_recover;
use crate::journal::segment_io::segment_path;
use crate::journal::state::SharedJournalState;
use crate::journal::{FormattedJournal, JournalConfig};

fn make_req(
    op: JournalOp,
    approx_bytes: usize,
) -> (WriteRequest, oneshot::Receiver<Result<(), LogError>>) {
    let (reply, rx) = oneshot::channel();
    (
        WriteRequest {
            op,
            approx_bytes,
            reply,
        },
        rx,
    )
}

#[test]
fn write_and_rollback_failure_faults_writer_and_blocks_subsequent_batches() {
    let dir = TempDir::new().expect("tempdir");
    let cfg = JournalConfig::default();
    let (mut recovered, _lock) =
        open_and_recover(dir.path(), cfg.max_frame_bytes).expect("recover");
    // Replace active_file with a read-only handle so both write_all and rollback set_len fail.
    let seg1 = segment_path(dir.path(), 1);
    recovered.active_file = OpenOptions::new().read(true).open(&seg1).expect("open ro");
    let shared = Arc::new(RwLock::new(SharedJournalState::new(
        recovered.state.clone(),
    )));
    let metrics = Arc::new(JournalMetrics::default());
    let mut writer = JournalWriter::new(
        dir.path().to_path_buf(),
        cfg,
        recovered,
        Arc::clone(&shared),
        metrics,
    );

    let (tx1, rx1) = oneshot::channel();
    writer.process_batch(vec![WriteRequest {
        op: JournalOp::SaveMeta(ReplicaMeta {
            promised_epoch: Epoch(7),
            ..ReplicaMeta::default()
        }),
        approx_bytes: 16,
        reply: tx1,
    }]);
    assert!(matches!(
        rx1.blocking_recv().expect("reply 1"),
        Err(LogError::Io(_))
    ));
    assert!(writer.faulted.is_some(), "writer must enter faulted state");
    // Shared read-path state must also be marked faulted so read() / load_meta() fail closed.
    let shared_err = shared
        .read()
        .expect("shared read")
        .check_healthy()
        .expect_err("shared state must report faulted");
    assert!(
        shared_err.to_string().contains("faulted"),
        "expected faulted error, got {shared_err}"
    );

    // Even if the active file is restored to a writable handle, a faulted writer must refuse
    // further mutations until reopen/recovery.
    writer.active_file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&seg1)
        .expect("reopen rw");
    let (tx2, rx2) = oneshot::channel();
    writer.process_batch(vec![WriteRequest {
        op: JournalOp::SaveMeta(ReplicaMeta {
            promised_epoch: Epoch(8),
            ..ReplicaMeta::default()
        }),
        approx_bytes: 16,
        reply: tx2,
    }]);
    let err = rx2
        .blocking_recv()
        .expect("reply 2")
        .expect_err("faulted writer must reject subsequent batches");
    assert!(
        err.to_string().contains("faulted"),
        "expected faulted error, got {err}"
    );
}

fn meta(epoch: u64) -> ReplicaMeta {
    ReplicaMeta {
        promised_epoch: Epoch(epoch),
        ..ReplicaMeta::default()
    }
}

#[test]
fn failed_batch_commit_rejects_dependent_noops_and_dependent_errors_but_acks_independent_noops() {
    let dir = TempDir::new().expect("tempdir");
    let cfg = JournalConfig::default();
    let (recovered, _lock) = open_and_recover(dir.path(), cfg.max_frame_bytes).expect("recover");
    let shared = Arc::new(RwLock::new(SharedJournalState::new(
        recovered.state.clone(),
    )));
    let metrics = Arc::new(JournalMetrics::default());
    let mut writer = JournalWriter::new(
        dir.path().to_path_buf(),
        cfg,
        recovered,
        Arc::clone(&shared),
        metrics,
    );

    // Seed durable meta = Epoch(1).
    let (req_seed, rx_seed) = make_req(JournalOp::SaveMeta(meta(1)), 16);
    writer.process_batch(vec![req_seed]);
    rx_seed
        .blocking_recv()
        .expect("seed reply")
        .expect("seed ok");

    // Force disk write failure on the next coalesced batch by swapping in a read-only handle.
    let seg1 = segment_path(dir.path(), 1);
    writer.active_file = OpenOptions::new().read(true).open(&seg1).expect("open ro");

    let entry1 = LogEntry {
        position: LogPosition(1),
        epoch: Epoch(5),
        payload: Bytes::from_static(b"entry-1"),
    };
    let (req_indep, rx_indep_noop) = make_req(JournalOp::SaveMeta(meta(1)), 16);
    let (req_meta5, rx_meta5) = make_req(JournalOp::SaveMeta(meta(5)), 16);
    let (req_dep_noop, rx_dep_noop) = make_req(JournalOp::SaveMeta(meta(5)), 16);
    let (req_append1, rx_append1) = make_req(
        JournalOp::Append {
            truncate_after: None,
            entries: vec![entry1.clone()],
        },
        64,
    );
    let (req_dep_err, rx_dep_err) = make_req(
        JournalOp::Append {
            truncate_after: None,
            entries: vec![entry1],
        },
        64,
    );
    writer.process_batch(vec![
        req_indep,
        req_meta5,
        req_dep_noop,
        req_append1,
        req_dep_err,
    ]);

    // Independent no-op against already-durable Epoch(1) succeeds.
    assert!(rx_indep_noop.blocking_recv().expect("indep").is_ok());
    // Mutating ops, dependent no-op, and dependent speculative error all fail with Io.
    assert!(matches!(
        rx_meta5.blocking_recv().expect("meta5"),
        Err(LogError::Io(_))
    ));
    assert!(matches!(
        rx_dep_noop.blocking_recv().expect("dep_noop"),
        Err(LogError::Io(_))
    ));
    assert!(matches!(
        rx_append1.blocking_recv().expect("append1"),
        Err(LogError::Io(_))
    ));
    assert!(matches!(
        rx_dep_err.blocking_recv().expect("dep_err"),
        Err(LogError::Io(_))
    ));

    let guard = shared.read().expect("shared read");
    assert!(guard.faulted.is_some(), "shared state must be faulted");
    assert_eq!(
        guard.state.meta,
        Some(ReplicaMeta {
            promised_epoch: Epoch(1),
            ..ReplicaMeta::default()
        })
    );
    assert!(guard.state.entries.is_empty());
}

#[tokio::test]
async fn faulted_formatted_journal_fails_closed_on_read_and_load_meta() {
    let dir = TempDir::new().expect("tempdir");
    let journal = FormattedJournal::open_local(dir.path()).expect("open");
    journal
        .save_meta(&ReplicaMeta {
            promised_epoch: Epoch(5),
            ..ReplicaMeta::default()
        })
        .await
        .expect("save meta");
    journal
        .append(
            None,
            &[LogEntry {
                position: LogPosition(1),
                epoch: Epoch(5),
                payload: Bytes::from_static(b"durable-before-fault"),
            }],
        )
        .await
        .expect("append");

    // Simulate a writer fault propagated into shared_state (e.g. post-rename sync_dir failure).
    {
        let mut guard = journal.shared_state.write().expect("shared write");
        guard.faulted = Some("simulated post-rename sync_dir EIO".to_owned());
    }

    let read_err = journal
        .read(LogPosition(1), 10)
        .await
        .expect_err("read must fail closed once writer faults");
    assert!(matches!(read_err, LogError::Io(_)), "got {read_err:?}");
    assert!(read_err.to_string().contains("faulted"), "got {read_err}");

    let meta_err = journal
        .load_meta()
        .await
        .expect_err("load_meta must fail closed once writer faults");
    assert!(matches!(meta_err, LogError::Io(_)), "got {meta_err:?}");
    assert!(meta_err.to_string().contains("faulted"), "got {meta_err}");
}

#[test]
fn segment_id_u64_max_does_not_wrap_or_panic_and_group_commit_delay_max_is_safe() {
    let dir = TempDir::new().expect("tempdir");
    let cfg = JournalConfig {
        group_commit_delay: Duration::MAX,
        max_segment_bytes: 1,
        compact_threshold_bytes: 1,
        ..JournalConfig::default()
    };
    let (recovered, _lock) = open_and_recover(dir.path(), cfg.max_frame_bytes).expect("recover");
    let shared = Arc::new(RwLock::new(SharedJournalState::new(
        recovered.state.clone(),
    )));
    let metrics = Arc::new(JournalMetrics::default());
    let mut writer = JournalWriter::new(
        dir.path().to_path_buf(),
        cfg,
        recovered,
        Arc::clone(&shared),
        metrics,
    );
    writer.active_segment_id = u64::MAX;

    // Reset (snapshot commit) must return Err(LogError::Io) instead of wrapping to segment 0.
    let (tx_reset, rx_reset) = oneshot::channel();
    writer.process_batch(vec![WriteRequest {
        op: JournalOp::Reset(LogPoint {
            position: LogPosition(10),
            epoch: Epoch(1),
        }),
        approx_bytes: 24,
        reply: tx_reset,
    }]);
    let reset_err = rx_reset
        .blocking_recv()
        .expect("reset reply")
        .expect_err("u64::MAX segment id reset must fail cleanly");
    assert!(
        reset_err.to_string().contains("overflow"),
        "expected overflow error, got {reset_err}"
    );
    assert!(
        !segment_path(dir.path(), 0).exists(),
        "segment id must never wrap around to 0"
    );

    // Normal append + trim exceeding max_segment_bytes / compact_threshold_bytes must succeed
    // without panicking or wrapping rotation/compaction segment IDs.
    let (tx_append, rx_append) = oneshot::channel();
    writer.process_batch(vec![WriteRequest {
        op: JournalOp::Append {
            truncate_after: None,
            entries: vec![LogEntry {
                position: LogPosition(1),
                epoch: Epoch(1),
                payload: Bytes::from_static(b"still-writable"),
            }],
        },
        approx_bytes: 64,
        reply: tx_append,
    }]);
    rx_append
        .blocking_recv()
        .expect("append reply")
        .expect("append must succeed without panicking on rotation overflow");
    assert!(!segment_path(dir.path(), 0).exists());

    // Queue with Duration::MAX group_commit_delay must not panic on Instant overflow.
    let queue = WriteQueue::new();
    let (tx_q, _rx_q) = oneshot::channel();
    queue
        .submit(WriteRequest {
            op: JournalOp::SaveMeta(ReplicaMeta {
                promised_epoch: Epoch(1),
                ..ReplicaMeta::default()
            }),
            approx_bytes: 16,
            reply: tx_q,
        })
        .expect("submit");
    let batch = queue.next_batch(&cfg).expect("batch");
    assert_eq!(batch.len(), 1);
}

#[test]
fn writer_exit_guard_drains_queue_and_faults_shared_state_on_panic() {
    let queue = Arc::new(WriteQueue::new());
    let shared = Arc::new(RwLock::new(SharedJournalState::default()));

    let (tx1, rx1) = oneshot::channel();
    queue
        .submit(WriteRequest {
            op: JournalOp::SaveMeta(ReplicaMeta {
                promised_epoch: Epoch(3),
                ..ReplicaMeta::default()
            }),
            approx_bytes: 16,
            reply: tx1,
        })
        .expect("submit queued req");

    let q_clone = Arc::clone(&queue);
    let s_clone = Arc::clone(&shared);
    let panic_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
        let _guard = WriterExitGuard {
            queue: &q_clone,
            shared_state: s_clone,
        };
        panic!("simulated writer panic");
    }));
    assert!(panic_res.is_err());

    // Queued caller is immediately unblocked with an Io error instead of deadlocking.
    let err = rx1
        .blocking_recv()
        .expect("queued reply must be sent")
        .expect_err("queued request must fail on writer panic");
    assert!(matches!(err, LogError::Io(_)), "got {err:?}");

    // Subsequent submissions fail immediately instead of enqueuing into a dead queue.
    let (tx2, _rx2) = oneshot::channel();
    let submit_err = queue
        .submit(WriteRequest {
            op: JournalOp::SaveMeta(ReplicaMeta {
                promised_epoch: Epoch(4),
                ..ReplicaMeta::default()
            }),
            approx_bytes: 16,
            reply: tx2,
        })
        .expect_err("submit after writer panic must fail immediately");
    assert!(matches!(submit_err, LogError::Io(_)), "got {submit_err:?}");

    // Shared read-path state is faulted on abnormal writer unwind.
    assert!(shared.read().expect("shared read").check_healthy().is_err());
}
