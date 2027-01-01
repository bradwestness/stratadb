//! Deterministic regression tests for `feed_runner` (LH-01, LH-02, LH-03, LH-06).

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use strata_keys::KeyElement;
use strata_substrate::Redundancy;
use strata_substrate::memory::MemoryObjectStore;
use stratadb_client::KeyspaceRef;
use tokio::sync::watch;

use super::{CheckpointSink, FeedStream};
use crate::config::ExportConfig;
use crate::cursor::encode_positions_token as encode_positions;
use crate::error::LakehouseError;
use crate::exporter::{LakehouseExporter, SyncReport};
use crate::feed_buffer::{FeedBatchBuffer, FeedBufferEvent};
use crate::record::{ExportOp, ExportRecord};

const DAY_2027_01_01_US: i64 = 1_798_761_600_000_000;

/// Faithfully mimics `FeedSubscription`'s deferred `pending_positions` semantics:
/// `cursor_positions` advances ONLY when a strictly greater position, `Heartbeat`, `Lineage`,
/// or stream close occurs.
struct ScriptedFeedStream {
    cursor_positions: BTreeMap<String, u64>,
    pending_positions: BTreeMap<String, u64>,
    events: VecDeque<(Duration, FeedBufferEvent)>,
    next_event_at: Option<tokio::time::Instant>,
    repeat_heartbeat: Option<(Duration, String, u64, u64)>,
    hold_open_when_empty: bool,
}

impl ScriptedFeedStream {
    fn new(initial: &[(&str, u64)], events: Vec<(Duration, FeedBufferEvent)>) -> Self {
        Self {
            cursor_positions: initial
                .iter()
                .map(|(pid, pos)| ((*pid).to_owned(), *pos))
                .collect(),
            pending_positions: BTreeMap::new(),
            events: events.into(),
            next_event_at: None,
            repeat_heartbeat: None,
            hold_open_when_empty: true,
        }
    }

    fn apply_event_to_cursor(&mut self, ev: &FeedBufferEvent) {
        match ev {
            FeedBufferEvent::Change {
                partition_id,
                position,
                ..
            } => match self.pending_positions.get_mut(partition_id) {
                Some(pending) if *position > *pending => {
                    let completed = *pending;
                    *pending = *position;
                    let entry = self
                        .cursor_positions
                        .entry(partition_id.clone())
                        .or_insert(0);
                    *entry = (*entry).max(completed);
                }
                Some(_) => {}
                None => {
                    self.pending_positions
                        .insert(partition_id.clone(), *position);
                }
            },
            FeedBufferEvent::Heartbeat {
                partition_id,
                position,
                ..
            } => {
                if self
                    .pending_positions
                    .get(partition_id)
                    .is_some_and(|&p| p <= *position)
                {
                    self.pending_positions.remove(partition_id);
                }
                let entry = self
                    .cursor_positions
                    .entry(partition_id.clone())
                    .or_insert(0);
                *entry = (*entry).max(*position);
            }
            FeedBufferEvent::Lineage { partition_id } => {
                self.pending_positions.remove(partition_id);
                self.cursor_positions.remove(partition_id);
            }
            FeedBufferEvent::Other => {}
        }
    }
}

impl FeedStream for ScriptedFeedStream {
    async fn next_buffer_event(
        &mut self,
        _namespace: &str,
        _keyspace: &str,
        _include_previous: bool,
    ) -> Result<Option<FeedBufferEvent>, LakehouseError> {
        if let Some((delay, _)) = self.events.front() {
            if !delay.is_zero() {
                let deadline = *self
                    .next_event_at
                    .get_or_insert_with(|| tokio::time::Instant::now() + *delay);
                tokio::time::sleep_until(deadline).await;
            }
            self.next_event_at = None;
            let (_, ev) = self.events.pop_front().unwrap();
            self.apply_event_to_cursor(&ev);
            return Ok(Some(ev));
        }
        if let Some((delay, pid, epoch, pos)) = self.repeat_heartbeat.clone() {
            tokio::time::sleep(delay).await;
            let ev = FeedBufferEvent::Heartbeat {
                partition_id: pid,
                epoch,
                position: pos,
            };
            self.apply_event_to_cursor(&ev);
            return Ok(Some(ev));
        }
        if self.hold_open_when_empty {
            std::future::pending::<()>().await;
        }
        for (pid, pending) in std::mem::take(&mut self.pending_positions) {
            let entry = self.cursor_positions.entry(pid).or_insert(0);
            *entry = (*entry).max(pending);
        }
        Ok(None)
    }

    fn cursor_token(&self) -> Result<String, LakehouseError> {
        Ok(encode_positions(&self.cursor_positions))
    }

    fn partition_positions(&self) -> BTreeMap<String, u64> {
        self.cursor_positions.clone()
    }
}

struct RecordingCheckpointSink {
    calls: Mutex<Vec<Vec<(String, u64, u64)>>>,
    fail: bool,
}

impl RecordingCheckpointSink {
    fn ok() -> Self {
        Self {
            calls: Mutex::new(Vec::new()),
            fail: false,
        }
    }

    fn failing() -> Self {
        Self {
            calls: Mutex::new(Vec::new()),
            fail: true,
        }
    }

    fn calls(&self) -> Vec<Vec<(String, u64, u64)>> {
        self.calls.lock().unwrap().clone()
    }
}

impl CheckpointSink for RecordingCheckpointSink {
    fn save_checkpoints(
        &self,
        _ks: &KeyspaceRef,
        _consumer_group: &str,
        cursors: &[(String, u64, u64)],
    ) -> impl std::future::Future<Output = Result<(), LakehouseError>> + Send {
        self.calls.lock().unwrap().push(cursors.to_vec());
        if self.fail {
            return std::future::ready(Err(LakehouseError::InvalidConfig(
                "injected checkpoint failure".into(),
            )));
        }
        std::future::ready(Ok(()))
    }
}

fn change_ev(pid: &str, epoch: u64, position: u64, id: &str) -> FeedBufferEvent {
    FeedBufferEvent::Change {
        partition_id: pid.to_owned(),
        epoch,
        position,
        record: Box::new(ExportRecord {
            key: vec![KeyElement::String(id.to_owned())],
            key_json: format!("[\"{id}\"]"),
            namespace: "ns".to_owned(),
            keyspace: "ks".to_owned(),
            partition_id: pid.to_owned(),
            op: ExportOp::Upsert,
            epoch: i64::try_from(epoch).unwrap_or(i64::MAX),
            position: i64::try_from(position).unwrap_or(i64::MAX),
            committed_at_micros: DAY_2027_01_01_US,
            delete_reason: None,
            document_json: Some(format!(r#"{{"id":"{id}"}}"#)),
            previous_json: None,
        }),
    }
}

#[tokio::test]
async fn lh01_idle_drain_confirms_tail_via_heartbeat_and_persists_exact_cursor() {
    let store = Arc::new(MemoryObjectStore::new(Redundancy::SingleZone));
    let mut cfg = ExportConfig::new("ns", "ks");
    cfg.idle_timeout = Duration::from_millis(30);
    let exp = LakehouseExporter::new(Arc::clone(&store), cfg).unwrap();

    // Seed initial snapshot state at p0=10.
    let tok_10 = encode_positions(&BTreeMap::from([("p0".to_owned(), 10)]));
    let init = exp
        .export_records(&[], Some(tok_10))
        .await
        .unwrap()
        .unwrap();
    let mut report = SyncReport {
        state: init.state,
        ..SyncReport::default()
    };

    // Change at pos=11 arrives immediately, then confirming Heartbeat arrives AFTER idle_timeout.
    let mut sub = ScriptedFeedStream::new(
        &[("p0", 10)],
        vec![
            (Duration::ZERO, change_ev("p0", 2, 11, "k11")),
            (
                Duration::from_millis(60),
                FeedBufferEvent::Heartbeat {
                    partition_id: "p0".to_owned(),
                    epoch: 2,
                    position: 11,
                },
            ),
        ],
    );
    let sink = RecordingCheckpointSink::ok();
    let ks = KeyspaceRef::new("ns", "ks");
    let mut buf = FeedBatchBuffer::new();

    exp.drain_idle_batch_from(&mut sub, &mut buf, Duration::from_millis(500))
        .await
        .unwrap();
    exp.flush_confirmed(&sink, &ks, &sub, &mut buf, &mut report)
        .await
        .unwrap();

    let tok_11 = encode_positions(&BTreeMap::from([("p0".to_owned(), 11)]));
    assert_eq!(report.commits, 1);
    assert_eq!(report.exported_records, 1);
    assert_eq!(report.state.cursor_token.as_deref(), Some(tok_11.as_str()));
    assert_eq!(sink.calls(), vec![vec![("p0".to_owned(), 2, 11)]]);
}

#[tokio::test]
async fn lh01_unconfirmed_tail_never_flushes_with_stale_cursor() {
    let store = Arc::new(MemoryObjectStore::new(Redundancy::SingleZone));
    let mut cfg = ExportConfig::new("ns", "ks");
    cfg.idle_timeout = Duration::from_millis(20);
    let exp = LakehouseExporter::new(Arc::clone(&store), cfg).unwrap();

    let tok_10 = encode_positions(&BTreeMap::from([("p0".to_owned(), 10)]));
    let init = exp
        .export_records(&[], Some(tok_10.clone()))
        .await
        .unwrap()
        .unwrap();
    let mut report = SyncReport {
        state: init.state,
        ..SyncReport::default()
    };

    // Change at pos=11 with NO confirming heartbeat before tail_confirm_timeout.
    let mut sub = ScriptedFeedStream::new(
        &[("p0", 10)],
        vec![(Duration::ZERO, change_ev("p0", 2, 11, "k11"))],
    );
    let sink = RecordingCheckpointSink::ok();
    let ks = KeyspaceRef::new("ns", "ks");
    let mut buf = FeedBatchBuffer::new();

    exp.drain_idle_batch_from(&mut sub, &mut buf, Duration::from_millis(30))
        .await
        .unwrap();
    exp.flush_confirmed(&sink, &ks, &sub, &mut buf, &mut report)
        .await
        .unwrap();

    // Must NOT commit pos=11 with stale p0=10 cursor!
    assert_eq!(report.commits, 0);
    assert_eq!(report.exported_records, 0);
    assert_eq!(report.state.cursor_token.as_deref(), Some(tok_10.as_str()));
}

#[tokio::test]
async fn lh01_multi_op_atomic_batch_is_never_split_across_cursor_boundary() {
    let store = Arc::new(MemoryObjectStore::new(Redundancy::SingleZone));
    let mut cfg = ExportConfig::new("ns", "ks");
    cfg.max_rows_per_file = 1;
    cfg.flush_interval = Duration::from_secs(60);
    let exp = LakehouseExporter::new(Arc::clone(&store), cfg).unwrap();

    let tok_10 = encode_positions(&BTreeMap::from([("p0".to_owned(), 10)]));
    let init = exp
        .export_records(&[], Some(tok_10))
        .await
        .unwrap()
        .unwrap();
    let mut report = SyncReport {
        state: init.state,
        ..SyncReport::default()
    };

    let mut sub = ScriptedFeedStream::new(
        &[("p0", 10)],
        vec![
            (Duration::ZERO, change_ev("p0", 3, 11, "op0")),
            (Duration::ZERO, change_ev("p0", 3, 11, "op1")),
            (Duration::ZERO, change_ev("p0", 3, 12, "op2")),
            (
                Duration::ZERO,
                FeedBufferEvent::Heartbeat {
                    partition_id: "p0".to_owned(),
                    epoch: 3,
                    position: 12,
                },
            ),
        ],
    );
    sub.hold_open_when_empty = false;

    let sink = RecordingCheckpointSink::ok();
    let ks = KeyspaceRef::new("ns", "ks");
    let (_tx, mut rx) = watch::channel(false);

    exp.run_continuous_stream(
        &sink,
        &ks,
        &mut sub,
        &mut rx,
        Duration::from_millis(100),
        &mut report,
    )
    .await
    .unwrap();

    // Commit 1 flushes BOTH ops of pos=11 together (cursor p0=11); Commit 2 flushes pos=12 (cursor p0=12).
    assert_eq!(report.commits, 2);
    assert_eq!(report.exported_records, 3);
    let tok_12 = encode_positions(&BTreeMap::from([("p0".to_owned(), 12)]));
    assert_eq!(report.state.cursor_token.as_deref(), Some(tok_12.as_str()));
}

#[tokio::test]
async fn lh02_heartbeats_faster_than_idle_timeout_do_not_hang_drain() {
    let store = Arc::new(MemoryObjectStore::new(Redundancy::SingleZone));
    let mut cfg = ExportConfig::new("ns", "ks");
    cfg.idle_timeout = Duration::from_millis(80);
    let exp = LakehouseExporter::new(Arc::clone(&store), cfg).unwrap();

    let mut sub = ScriptedFeedStream::new(&[("p0", 10)], Vec::new());
    sub.repeat_heartbeat = Some((Duration::from_millis(15), "p0".to_owned(), 2, 10));
    let mut buf = FeedBatchBuffer::new();

    tokio::time::timeout(
        Duration::from_secs(2),
        exp.drain_idle_batch_from(&mut sub, &mut buf, Duration::from_millis(50)),
    )
    .await
    .expect("drain_idle_batch must terminate even under continuous heartbeats")
    .unwrap();
    assert_eq!(buf.confirmed_len(), 0);
}

#[tokio::test]
async fn lh03_continuous_exits_on_pre_signaled_shutdown_and_dropped_sender() {
    let store = Arc::new(MemoryObjectStore::new(Redundancy::SingleZone));
    let mut cfg = ExportConfig::new("ns", "ks");
    cfg.flush_interval = Duration::from_secs(60);
    let exp = LakehouseExporter::new(Arc::clone(&store), cfg).unwrap();
    let ks = KeyspaceRef::new("ns", "ks");
    let sink = RecordingCheckpointSink::ok();

    // Case A: shutdown already true before entering loop.
    let (_tx_true, mut rx_true) = watch::channel(true);
    let mut sub_a = ScriptedFeedStream::new(&[("p0", 1)], Vec::new());
    let mut report_a = SyncReport::default();
    tokio::time::timeout(
        Duration::from_secs(2),
        exp.run_continuous_stream(
            &sink,
            &ks,
            &mut sub_a,
            &mut rx_true,
            Duration::from_millis(50),
            &mut report_a,
        ),
    )
    .await
    .expect("pre-signaled shutdown must return immediately")
    .unwrap();

    // Case B: shutdown sender dropped while value is false -> must exit cleanly (no busy-loop).
    let (tx_drop, mut rx_drop) = watch::channel(false);
    drop(tx_drop);
    let mut sub_b = ScriptedFeedStream::new(&[("p0", 1)], Vec::new());
    let mut report_b = SyncReport::default();
    tokio::time::timeout(
        Duration::from_secs(2),
        exp.run_continuous_stream(
            &sink,
            &ks,
            &mut sub_b,
            &mut rx_drop,
            Duration::from_millis(50),
            &mut report_b,
        ),
    )
    .await
    .expect("dropped shutdown sender must exit cleanly without busy-looping")
    .unwrap();
}

#[tokio::test]
async fn lh06_checkpoint_error_clears_confirmed_and_chunks_above_1024_cursors() {
    let store = Arc::new(MemoryObjectStore::new(Redundancy::SingleZone));
    let exp = LakehouseExporter::new(Arc::clone(&store), ExportConfig::new("ns", "ks")).unwrap();
    let ks = KeyspaceRef::new("ns", "ks");

    // 1. Failing checkpoint sink must NOT leave committed records in confirmed or fail flush.
    let mut sub = ScriptedFeedStream::new(
        &[("p0", 10)],
        vec![
            (Duration::ZERO, change_ev("p0", 5, 11, "k11")),
            (
                Duration::ZERO,
                FeedBufferEvent::Heartbeat {
                    partition_id: "p0".to_owned(),
                    epoch: 5,
                    position: 11,
                },
            ),
        ],
    );
    let mut buf = FeedBatchBuffer::new();
    for _ in 0..2 {
        let ev = sub
            .next_buffer_event("ns", "ks", false)
            .await
            .unwrap()
            .unwrap();
        buf.push_event(ev);
    }
    let fail_sink = RecordingCheckpointSink::failing();
    let mut report = SyncReport::default();
    exp.flush_confirmed(&fail_sink, &ks, &sub, &mut buf, &mut report)
        .await
        .unwrap();
    assert_eq!(report.commits, 1);
    assert_eq!(report.exported_records, 1);
    assert_eq!(buf.confirmed_len(), 0);
    assert_eq!(fail_sink.calls().len(), 1);

    // 2. Chunking > 1024 cursors into <= 1024 per RPC.
    let ok_sink = RecordingCheckpointSink::ok();
    let many_cursors: Vec<(String, u64, u64)> = (0..2500)
        .map(|i| (format!("p{i:04}"), 2, u64::try_from(i + 1).unwrap()))
        .collect();
    exp.mirror_checkpoints(&ok_sink, &ks, &many_cursors).await;
    let sizes: Vec<usize> = ok_sink.calls().iter().map(Vec::len).collect();
    assert_eq!(sizes, vec![1024, 1024, 452]);
}
