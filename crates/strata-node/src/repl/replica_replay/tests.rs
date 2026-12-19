use std::collections::VecDeque;
use std::future::{Future, ready};
use std::sync::Mutex;

use bytes::Bytes;
use strata_substrate::{DurabilityClass, LogError, LogReplayPage, ReplicaMeta};
use tokio::sync::watch;

use super::*;

struct PagedLog {
    pages: Mutex<VecDeque<(LogPosition, LogReplayPage)>>,
}

impl PagedLog {
    fn new(pages: impl IntoIterator<Item = (u64, LogReplayPage)>) -> Self {
        Self {
            pages: Mutex::new(
                pages
                    .into_iter()
                    .map(|(from, page)| (LogPosition(from), page))
                    .collect(),
            ),
        }
    }
}

fn unsupported<T: Send>() -> impl Future<Output = Result<T, LogError>> + Send {
    ready(Err(LogError::Io("expected only replay page reads".into())))
}

impl LogDevice for PagedLog {
    fn durability(&self) -> DurabilityClass {
        DurabilityClass::Process
    }

    fn append(
        &self,
        _truncate_after: Option<LogPosition>,
        _entries: &[LogEntry],
    ) -> impl Future<Output = Result<(), LogError>> + Send {
        unsupported()
    }

    fn reset(&self, _base: LogPoint) -> impl Future<Output = Result<(), LogError>> + Send {
        unsupported()
    }

    fn read(
        &self,
        _from: LogPosition,
        _max: usize,
    ) -> impl Future<Output = Result<Vec<LogEntry>, LogError>> + Send {
        unsupported()
    }

    fn read_for_replay(
        &self,
        from: LogPosition,
        max: usize,
    ) -> impl Future<Output = Result<LogReplayPage, LogError>> + Send {
        let (expected, page) = self
            .pages
            .lock()
            .unwrap()
            .pop_front()
            .expect("extra replay read");
        assert_eq!(from, expected);
        assert_eq!(max, PAGE_SIZE);
        ready(Ok(page))
    }

    fn trim_before(
        &self,
        _position: LogPosition,
    ) -> impl Future<Output = Result<(), LogError>> + Send {
        unsupported()
    }

    fn save_meta(&self, _meta: &ReplicaMeta) -> impl Future<Output = Result<(), LogError>> + Send {
        unsupported()
    }

    fn load_meta(&self) -> impl Future<Output = Result<Option<ReplicaMeta>, LogError>> + Send {
        unsupported()
    }
}

fn page(base: Option<u64>, positions: &[u64]) -> LogReplayPage {
    LogReplayPage {
        base: base.map(|position| LogPoint {
            position: LogPosition(position),
            epoch: Epoch(1),
        }),
        entries: positions
            .iter()
            .map(|&position| LogEntry {
                position: LogPosition(position),
                epoch: Epoch(1),
                payload: Bytes::new(),
            })
            .collect(),
    }
}

#[tokio::test]
async fn explicit_replay_base_requires_a_contiguous_suffix() {
    let log = PagedLog::new([(1, page(Some(20), &[22]))]);
    assert!(matches!(
        RecoveredReplicaLog::open(&log, Epoch(1)).await,
        Err(ReplError::Codec(message)) if message.contains("position 21 (found 22)")
    ));
}

#[tokio::test]
async fn rejects_a_changed_base_even_on_an_empty_page() {
    let log = PagedLog::new([(1, page(Some(20), &[21])), (22, page(Some(21), &[]))]);
    assert!(matches!(
        RecoveredReplicaLog::open(&log, Epoch(1)).await,
        Err(ReplError::Codec(message)) if message.contains("base changed")
    ));
}

#[tokio::test]
async fn unpromised_log_cannot_claim_a_nonempty_base() {
    let log = PagedLog::new([(1, page(Some(20), &[]))]);
    assert!(matches!(
        RecoveredReplicaLog::open(&log, Epoch(0)).await,
        Err(ReplError::Codec(message)) if message.contains("invalid local journal base")
    ));
}

#[tokio::test]
async fn replay_stops_at_the_maximum_log_position() {
    for base in [None, Some(u64::MAX - 1)] {
        let log = PagedLog::new([(1, page(base, &[u64::MAX]))]);
        let recovered = RecoveredReplicaLog::open(&log, Epoch(1)).await.unwrap();
        assert!(recovered.entries.contains_key(&LogPosition(u64::MAX)));
    }
}

#[tokio::test]
async fn tail_reconciliation_checks_the_base_before_discarding_entries() {
    let log = PagedLog::new([(21, page(Some(21), &[]))]);
    let original = page(Some(20), &[21]);
    let mut replica = ReplicaInner {
        promise: watch::Sender::new(Epoch(1)),
        min_witness_point: LogPoint::default(),
        replay_base: original.base,
        commit_index: LogPosition(20),
        entries: original
            .entries
            .into_iter()
            .map(|entry| (entry.position, entry))
            .collect(),
        resync: JournalResync::Tail(LogPosition(21)),
    };
    assert!(matches!(
        reconcile_tail(&log, &mut replica, LogPosition(21)).await,
        Err(ReplError::Codec(message)) if message.contains("base changed")
    ));
    assert!(replica.entries.contains_key(&LogPosition(21)));
}
