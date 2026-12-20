use std::future::{Future, ready};
use std::sync::Mutex;

use strata_substrate::{
    DurabilityClass, LogError, LogReplayIncarnation, LogReplayView, ReplicaMeta,
};

use super::*;
use crate::repl::replica_log::JournalResync;

const EPOCH: Epoch = Epoch(1);
const SUCCESSOR: Epoch = Epoch(2);
const CUT: LogPoint = LogPoint {
    position: LogPosition(1),
    epoch: EPOCH,
};
const EXPIRATION: LogPoint = LogPoint {
    position: LogPosition(2),
    epoch: EPOCH,
};
const TAIL: LogPosition = LogPosition(3);

enum JournalChange {
    Trim,
    Fence,
    TrimInFlight(Epoch),
}

enum TailRead {
    Trim(Epoch),
    Gap,
    ReloadError,
}

struct JournalState {
    anchor: LogReplayAnchor,
    promise: Epoch,
    trim_in_flight: bool,
    change_on_meta_read: Option<JournalChange>,
    tail_read: Option<TailRead>,
}

struct SelectionJournal(Mutex<JournalState>);

impl SelectionJournal {
    async fn open() -> (Self, ReplicaState) {
        let log = Self(Mutex::new(JournalState {
            anchor: LogReplayAnchor {
                base: LogReplayBase {
                    point: LogPoint::default(),
                    context: None,
                },
                incarnation: LogReplayIncarnation::default(),
                reset_count: 0,
            },
            promise: EPOCH,
            trim_in_flight: false,
            change_on_meta_read: None,
            tail_read: None,
        }));
        let replica = ReplicaState::open("partition", &log).await.unwrap();
        replica.advance_commit_index(EXPIRATION.position).await;
        (log, replica)
    }

    fn change_on_meta_read(&self, change: JournalChange) {
        self.0.lock().unwrap().change_on_meta_read = Some(change);
    }

    async fn interrupt_append(&self, replica: &ReplicaState, tail_read: TailRead) {
        replica.inner.lock().await.resync = JournalResync::Tail(TAIL);
        self.0.lock().unwrap().tail_read = Some(tail_read);
    }
}

fn unexpected_write() -> impl Future<Output = Result<(), LogError>> + Send {
    ready(Err(LogError::Io("unexpected journal write".into())))
}

impl LogDevice for SelectionJournal {
    fn durability(&self) -> DurabilityClass {
        DurabilityClass::Process
    }

    fn append(
        &self,
        after: Option<LogPosition>,
        entries: &[LogEntry],
    ) -> impl Future<Output = Result<(), LogError>> + Send {
        ready(if after.is_none() && entries.is_empty() {
            Ok(())
        } else {
            Err(LogError::Io("unexpected journal write".into()))
        })
    }

    fn reset(&self, _base: LogPoint) -> impl Future<Output = Result<(), LogError>> + Send {
        unexpected_write()
    }

    async fn read(&self, from: LogPosition, max: usize) -> Result<Vec<LogEntry>, LogError> {
        Ok(self.read_replay_view(from, max).await?.entries)
    }

    fn read_replay_view(
        &self,
        from: LogPosition,
        max: usize,
    ) -> impl Future<Output = Result<LogReplayView, LogError>> + Send {
        let mut state = self.0.lock().unwrap();
        if matches!(state.tail_read, Some(TailRead::ReloadError)) {
            return ready(Err(LogError::Io("retained replay page unavailable".into())));
        }
        let mut gap = None;
        if from == TAIL {
            // Resync has already checked the old anchor when it reads the tail.
            match state.tail_read.take() {
                Some(TailRead::Trim(promise)) => {
                    state.anchor.base.point = CUT;
                    state.promise = promise;
                }
                Some(TailRead::Gap) => {
                    gap = Some(LogPoint {
                        position: LogPosition(4),
                        epoch: EPOCH,
                    });
                }
                None | Some(TailRead::ReloadError) => {}
            }
        }
        let base = state.anchor.base.clone();
        let entries = [CUT, EXPIRATION]
            .into_iter()
            .chain(gap)
            .filter(|point| point.position > base.point.position && point.position >= from)
            .take(max)
            .map(|point| LogEntry {
                position: point.position,
                epoch: point.epoch,
                payload: bytes::Bytes::new(),
            })
            .collect();
        ready(Ok(LogReplayView {
            base: Some(base),
            entries,
        }))
    }

    fn trim_before(
        &self,
        _position: LogPosition,
    ) -> impl Future<Output = Result<(), LogError>> + Send {
        unexpected_write()
    }

    fn save_meta(&self, _meta: &ReplicaMeta) -> impl Future<Output = Result<(), LogError>> + Send {
        unexpected_write()
    }

    fn load_meta(&self) -> impl Future<Output = Result<Option<ReplicaMeta>, LogError>> + Send {
        let mut state = self.0.lock().unwrap();
        let meta = ReplicaMeta {
            promised_epoch: state.promise,
            ..ReplicaMeta::default()
        };
        // Publish a journal change after the metadata snapshot and before selection
        // can use it, without acquiring the replica mutex.
        match state.change_on_meta_read.take() {
            Some(JournalChange::Trim) => state.anchor.base.point = CUT,
            Some(JournalChange::Fence) => state.promise = SUCCESSOR,
            Some(JournalChange::TrimInFlight(promise)) => {
                state.promise = promise;
                state.trim_in_flight = true;
            }
            None => {}
        }
        ready(Ok(Some(meta)))
    }

    fn with_replay_anchor<T>(
        &self,
        inspect: impl FnOnce(Option<LogReplayAnchor>) -> T,
    ) -> Result<Option<T>, LogError> {
        let state = self.0.lock().unwrap();
        Ok((!state.trim_in_flight).then(|| inspect(Some(state.anchor.clone()))))
    }

    fn with_promised_replay_anchor(
        &self,
        epoch: Epoch,
        inspect: impl FnOnce(Option<LogReplayAnchor>) -> bool,
    ) -> Result<Option<bool>, LogError> {
        let state = self.0.lock().unwrap();
        if state.trim_in_flight {
            return Ok(None);
        }
        Ok(Some(
            epoch == state.promise && inspect(Some(state.anchor.clone())),
        ))
    }
}

#[tokio::test]
async fn cut_selection_rejects_a_trim_during_the_promise_read() {
    let (log, replica) = SelectionJournal::open().await;
    log.change_on_meta_read(JournalChange::Trim);

    assert!(matches!(
        replica
            .committed_entry_for_cut(&log, EPOCH, CUT, EXPIRATION.position)
            .await,
        Err(ReplError::ReplayAnchorChanged)
    ));
    assert!(
        replica
            .committed_entry_for_cut(&log, EPOCH, CUT, EXPIRATION.position)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(replica.replay_base().await, CUT);
}

#[tokio::test]
async fn cut_selection_observes_a_fence_after_the_promise_read() {
    let (log, replica) = SelectionJournal::open().await;
    log.change_on_meta_read(JournalChange::Fence);

    assert!(matches!(
        replica
            .committed_entry_for_cut(&log, EPOCH, CUT, EXPIRATION.position)
            .await,
        Err(ReplError::Fenced {
            promised_epoch: SUCCESSOR
        })
    ));
    assert_eq!(replica.promised_epoch().await, SUCCESSOR);
}

#[tokio::test]
async fn cut_selection_observes_a_successor_fence_during_in_flight_trim() {
    let (log, replica) = SelectionJournal::open().await;
    let promise = replica.watch_promise();
    log.change_on_meta_read(JournalChange::TrimInFlight(SUCCESSOR));

    assert!(matches!(
        replica
            .committed_entry_for_cut(&log, EPOCH, CUT, EXPIRATION.position)
            .await,
        Err(ReplError::Fenced {
            promised_epoch: SUCCESSOR
        })
    ));
    assert!(promise.has_changed().unwrap());
    assert_eq!(*promise.borrow(), SUCCESSOR);
}

#[tokio::test]
async fn cut_selection_retries_an_in_flight_trim_without_a_successor_fence() {
    let (log, replica) = SelectionJournal::open().await;
    let promise = replica.watch_promise();
    log.change_on_meta_read(JournalChange::TrimInFlight(EPOCH));

    assert!(matches!(
        replica
            .committed_entry_for_cut(&log, EPOCH, CUT, EXPIRATION.position)
            .await,
        Err(ReplError::ReplayAnchorChanged)
    ));
    assert!(!promise.has_changed().unwrap());
}

#[tokio::test]
async fn cut_selection_retries_a_trim_during_tail_resync() {
    let (log, replica) = SelectionJournal::open().await;
    log.interrupt_append(&replica, TailRead::Trim(EPOCH)).await;

    assert!(matches!(
        replica
            .committed_entry_for_cut(&log, EPOCH, CUT, EXPIRATION.position)
            .await,
        Err(ReplError::ReplayAnchorChanged)
    ));
    assert!(
        replica
            .committed_entry_for_cut(&log, EPOCH, CUT, EXPIRATION.position)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(replica.replay_base().await, CUT);
}

#[tokio::test]
async fn cut_selection_prioritizes_fencing_when_a_trim_interrupts_tail_resync() {
    let (log, replica) = SelectionJournal::open().await;
    log.interrupt_append(&replica, TailRead::Trim(SUCCESSOR))
        .await;

    assert!(matches!(
        replica
            .committed_entry_for_cut(&log, EPOCH, CUT, EXPIRATION.position)
            .await,
        Err(ReplError::Fenced {
            promised_epoch: SUCCESSOR
        })
    ));
}

#[tokio::test]
async fn cut_selection_preserves_a_tail_resync_error_with_a_stable_anchor() {
    let (log, replica) = SelectionJournal::open().await;
    log.interrupt_append(&replica, TailRead::Gap).await;

    assert!(matches!(
        replica
            .committed_entry_for_cut(&log, EPOCH, CUT, EXPIRATION.position)
            .await,
        Err(ReplError::Codec(message)) if message == "non-contiguous journal tail at position 3 (found 4)"
    ));
}

#[tokio::test]
async fn cut_selection_preserves_a_reload_error_after_a_confirmed_trim() {
    let (log, replica) = SelectionJournal::open().await;
    log.interrupt_append(&replica, TailRead::ReloadError).await;
    log.0.lock().unwrap().anchor.base.point = CUT;

    for _ in 0..2 {
        assert!(matches!(
            replica
                .committed_entry_for_cut(&log, EPOCH, CUT, EXPIRATION.position)
                .await,
            Err(ReplError::Log(LogError::Io(message))) if message == "retained replay page unavailable"
        ));
        assert_eq!(replica.replay_base().await, LogPoint::default());
    }
}

#[tokio::test]
async fn cut_replay_rejects_a_trim_adopted_after_entry_selection() {
    let (log, replica) = SelectionJournal::open().await;
    let (boundary, _) = replica
        .committed_entry_for_cut(&log, EPOCH, CUT, EXPIRATION.position)
        .await
        .unwrap()
        .unwrap();
    log.0.lock().unwrap().anchor.base.point = CUT;
    replica.resync(&log).await.unwrap();
    assert_eq!(replica.replay_base().await, CUT);
    assert!(matches!(
        replica.confirm_cut_replay(&log, EPOCH, &boundary).await,
        Err(ReplError::ReplayAnchorChanged)
    ));
}

#[tokio::test]
async fn committed_entry_lookup_preserves_the_tail_resync_error_during_trim() {
    let (log, replica) = SelectionJournal::open().await;
    log.interrupt_append(&replica, TailRead::Trim(EPOCH)).await;

    assert!(matches!(
        replica
            .committed_document_entry(&log, EPOCH, EXPIRATION)
            .await,
        Err(ReplError::Codec(_))
    ));
}

#[tokio::test]
async fn committed_entry_lookup_allows_a_later_owner_epoch_and_matches_the_entry_epoch() {
    let (log, replica) = SelectionJournal::open().await;
    assert!(
        replica
            .committed_document_entry(&log, SUCCESSOR, EXPIRATION)
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        replica
            .committed_document_entry(
                &log,
                SUCCESSOR,
                LogPoint {
                    epoch: SUCCESSOR,
                    ..EXPIRATION
                }
            )
            .await
            .unwrap()
            .is_none()
    );
}
