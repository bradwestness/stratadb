//! Deterministic majority-quorum peer replication and read-index fan-out (`I1`, `I5`).
//!
//! For a partition with `total = peers.len() + 1` replicas (owner + peers), a strict majority
//! requires `majority = total / 2 + 1` replicas, so `peers_needed = peers.len().div_ceil(2)`:
//! - RF=1 (`0` peers): `0` peers needed.
//! - RF=2 (`1` peer):  `1` peer needed (`W = 2, R = 2`).
//! - RF=3 (`2` peers): `1` peer needed (`W = 2, R = 2`), surviving 1 offline/stalled peer.

use std::collections::BTreeMap;
use std::future::{Future, poll_fn};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::Poll;
use std::time::Duration;

use strata_substrate::{Epoch, LogPosition};

use super::error::ReplError;
use super::replica::ReplicaState;
use super::transport::{
    ReplicationContext, confirm_read_index_peer, confirm_read_index_peer_with_timeout,
    replicate_to_peer_cursor, replicate_to_peer_with_timeout_cursor,
};

/// Shared per-peer replication cursor updated incrementally on every `Accepted` or `LogMismatch`
/// step so cancelled or timed-out quorum futures never discard backtrack or chunk progress.
pub(crate) struct PeerCursor {
    next_pos: AtomicU64,
    in_flight_next: AtomicU64,
}

impl PeerCursor {
    #[must_use]
    pub(crate) const fn new(initial: LogPosition) -> Self {
        Self {
            next_pos: AtomicU64::new(initial.0),
            in_flight_next: AtomicU64::new(0),
        }
    }

    pub(crate) fn load(&self) -> LogPosition {
        LogPosition(self.next_pos.load(Ordering::Relaxed))
    }

    pub(crate) fn store(&self, pos: LogPosition) {
        self.next_pos.store(pos.0, Ordering::Relaxed);
        self.in_flight_next.store(0, Ordering::Relaxed);
    }

    pub(crate) fn set_in_flight(&self, next_pos: LogPosition) {
        self.in_flight_next.store(next_pos.0, Ordering::Relaxed);
    }

    pub(crate) fn clear_in_flight(&self) {
        self.in_flight_next.store(0, Ordering::Relaxed);
    }

    /// Returns the next position to persist into `peer_next_pos`. When `advance_in_flight` is
    /// `true` (the peer's `Append` was still in-flight when majority quorum completed), advances
    /// to the sent batch boundary so slower peers remain O(1) instead of resending from pos 1.
    #[must_use]
    pub(crate) fn finish(&self, advance_in_flight: bool) -> LogPosition {
        let confirmed = self.next_pos.load(Ordering::Relaxed);
        if advance_in_flight {
            let in_flight = self.in_flight_next.load(Ordering::Relaxed);
            if in_flight > confirmed {
                return LogPosition(in_flight);
            }
        }
        LogPosition(confirmed)
    }
}

const MAX_ACTIVE_REPLICATE_RPCS: usize = 1024;

/// Number of peer acknowledgements required beyond the local owner for strict majority quorum.
#[must_use]
pub(crate) const fn peer_quorum_needed(peer_count: usize) -> usize {
    peer_count.div_ceil(2)
}

type QuorumFut<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;
type PeerAckFut<'a> = QuorumFut<'a, Result<String, ReplError>>;

fn record_quorum_error(slot: &mut Option<ReplError>, err: ReplError) {
    match (slot.as_ref(), &err) {
        (None, _) => *slot = Some(err),
        (Some(existing), ReplError::QuorumFailed { .. })
            if !matches!(existing, ReplError::QuorumFailed { .. }) =>
        {
            *slot = Some(err);
        }
        _ => {}
    }
}

/// Deterministically polls `futs` concurrently in index order until `needed` succeed,
/// finishing each poll pass so sibling peers initiate RPCs and advance cursors together,
/// immediately propagating any `ReplError::Fenced`, and preferring `ReplError::QuorumFailed`
/// when quorum is lost so shrink-aware loops are not masked by unrelated peer-local errors.
async fn poll_quorum<T, F>(
    mut futs: Vec<Option<QuorumFut<'_, Result<T, ReplError>>>>,
    needed: usize,
    mut on_ok: F,
) -> Result<(), ReplError>
where
    F: FnMut(T),
{
    if needed == 0 {
        return Ok(());
    }
    let total = futs.len();
    let max_failures = total.saturating_sub(needed);
    let mut acked = 0_usize;
    let mut failed = 0_usize;
    let mut preferred_err: Option<ReplError> = None;

    poll_fn(|cx| {
        for slot in &mut futs {
            let Some(fut) = slot.as_mut() else {
                continue;
            };
            if let Poll::Ready(res) = fut.as_mut().poll(cx) {
                *slot = None;
                match res {
                    Ok(val) => {
                        on_ok(val);
                        acked += 1;
                    }
                    Err(err @ ReplError::Fenced { .. }) => {
                        return Poll::Ready(Err(err));
                    }
                    Err(err) => {
                        record_quorum_error(&mut preferred_err, err);
                        failed += 1;
                    }
                }
            }
        }
        if acked >= needed {
            return Poll::Ready(Ok(()));
        }
        if failed > max_failures {
            let out = preferred_err.take().unwrap_or(ReplError::QuorumFailed {
                position: LogPosition(0),
                reason: "quorum failed".to_owned(),
            });
            return Poll::Ready(Err(out));
        }
        Poll::Pending
    })
    .await
}

fn init_peer_cursors(
    peers: &[String],
    peer_next_pos: &BTreeMap<String, LogPosition>,
) -> Vec<(String, PeerCursor)> {
    peers
        .iter()
        .map(|peer| {
            let initial = peer_next_pos.get(peer).copied().unwrap_or(LogPosition(1));
            (peer.clone(), PeerCursor::new(initial))
        })
        .collect()
}

fn commit_peer_cursors(
    cursors: &[(String, PeerCursor)],
    peer_next_pos: &mut BTreeMap<String, LogPosition>,
    advance_in_flight: bool,
) {
    for (peer, cursor) in cursors {
        peer_next_pos.insert(peer.clone(), cursor.finish(advance_in_flight));
    }
}

/// Replicates `target_pos` to `peers` concurrently until a strict majority (`W`) acknowledges.
pub(crate) async fn replicate_peer_quorum<E: strata_substrate::Env>(
    env: &E,
    ctx: ReplicationContext<'_>,
    local_replica: &ReplicaState,
    peers: &[String],
    target_pos: LogPosition,
    peer_next_pos: &mut BTreeMap<String, LogPosition>,
) -> Result<(), ReplError> {
    let needed = peer_quorum_needed(peers.len());
    if needed == 0 {
        return Ok(());
    }
    let cursors = init_peer_cursors(peers, peer_next_pos);
    let res = {
        let futs: Vec<Option<PeerAckFut<'_>>> = cursors
            .iter()
            .map(|(peer, cursor)| {
                let peer_name = peer.as_str();
                let fut: PeerAckFut<'_> = Box::pin(async move {
                    replicate_to_peer_cursor(
                        env,
                        ctx,
                        local_replica,
                        peer_name,
                        target_pos,
                        cursor,
                        MAX_ACTIVE_REPLICATE_RPCS,
                        true,
                    )
                    .await?;
                    Ok(peer_name.to_owned())
                });
                Some(fut)
            })
            .collect();
        poll_quorum(futs, needed, |_| {}).await
    };
    commit_peer_cursors(&cursors, peer_next_pos, res.is_ok());
    res
}

/// Bounded-timeout majority peer replication used by shrink-aware commit loops.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn replicate_peer_quorum_with_timeout<E: strata_substrate::Env>(
    env: &E,
    ctx: ReplicationContext<'_>,
    local_replica: &ReplicaState,
    peers: &[String],
    target_pos: LogPosition,
    peer_next_pos: &mut BTreeMap<String, LogPosition>,
    timeout: Duration,
) -> Result<Vec<String>, ReplError> {
    let needed = peer_quorum_needed(peers.len());
    if needed == 0 {
        return Ok(Vec::new());
    }
    let cursors = init_peer_cursors(peers, peer_next_pos);
    let mut acked_peers = Vec::with_capacity(needed);
    let res = {
        let futs: Vec<Option<PeerAckFut<'_>>> = cursors
            .iter()
            .map(|(peer, cursor)| {
                let peer_name = peer.as_str();
                let fut: PeerAckFut<'_> = Box::pin(async move {
                    replicate_to_peer_with_timeout_cursor(
                        env,
                        ctx,
                        local_replica,
                        peer_name,
                        target_pos,
                        cursor,
                        MAX_ACTIVE_REPLICATE_RPCS,
                        true,
                        timeout,
                    )
                    .await?;
                    Ok(peer_name.to_owned())
                });
                Some(fut)
            })
            .collect();
        poll_quorum(futs, needed, |peer| acked_peers.push(peer)).await
    };
    commit_peer_cursors(&cursors, peer_next_pos, res.is_ok());
    res?;
    Ok(acked_peers)
}

/// Confirms linearizable read-index authority across a strict majority (`R`) of `peers` (`I5`).
pub(crate) async fn confirm_read_index_quorum<E: strata_substrate::Env>(
    env: &E,
    partition_id: &str,
    epoch: Epoch,
    target: LogPosition,
    peers: &[String],
) -> Result<(), ReplError> {
    let needed = peer_quorum_needed(peers.len());
    if needed == 0 {
        return Ok(());
    }
    let futs: Vec<Option<QuorumFut<'_, Result<(), ReplError>>>> = peers
        .iter()
        .map(|peer| {
            let peer_name = peer.as_str();
            let fut: QuorumFut<'_, Result<(), ReplError>> = Box::pin(confirm_read_index_peer(
                env,
                partition_id,
                epoch,
                target,
                peer_name,
            ));
            Some(fut)
        })
        .collect();
    poll_quorum(futs, needed, |()| {}).await
}

/// Bounded-timeout majority read-index confirmation used by shrink-aware read loops.
pub(crate) async fn confirm_read_index_quorum_with_timeout<E: strata_substrate::Env>(
    env: &E,
    partition_id: &str,
    epoch: Epoch,
    target: LogPosition,
    peers: &[String],
    timeout: Duration,
) -> Result<Vec<String>, ReplError> {
    let needed = peer_quorum_needed(peers.len());
    if needed == 0 {
        return Ok(Vec::new());
    }
    let futs: Vec<Option<QuorumFut<'_, Result<String, ReplError>>>> = peers
        .iter()
        .map(|peer| {
            let peer_name = peer.clone();
            let fut: QuorumFut<'_, Result<String, ReplError>> = Box::pin(async move {
                confirm_read_index_peer_with_timeout(
                    env,
                    partition_id,
                    epoch,
                    target,
                    &peer_name,
                    timeout,
                )
                .await?;
                Ok(peer_name)
            });
            Some(fut)
        })
        .collect();
    let mut acked_peers = Vec::with_capacity(needed);
    poll_quorum(futs, needed, |peer| acked_peers.push(peer)).await?;
    Ok(acked_peers)
}

#[cfg(test)]
mod tests {
    use super::*;
    use strata_substrate::memory::MemoryLogDevice;
    use strata_substrate::{LogDevice, LogEntry, LogPoint, ReplicaMeta};

    #[tokio::test]
    async fn read_append_slice_returns_quorum_failed_when_prev_pos_precedes_replay_base() {
        let log = MemoryLogDevice::new();
        let base = LogPoint {
            position: LogPosition(5),
            epoch: Epoch(1),
        };
        log.reset(base).await.expect("reset");
        log.save_meta(&ReplicaMeta {
            promised_epoch: Epoch(1),
            min_witness_point: base,
        })
        .await
        .expect("save meta");
        log.append(
            None,
            &[LogEntry {
                position: LogPosition(6),
                epoch: Epoch(1),
                payload: super::super::LogRecord::Data {
                    payload: bytes::Bytes::from_static(b"v6"),
                }
                .encode()
                .expect("encode"),
            }],
        )
        .await
        .expect("append");
        let replica = ReplicaState::open("p0", &log).await.expect("open");
        let err = replica
            .read_append_slice(&log, Epoch(1), LogPosition(2), LogPosition(6), 16, 4096)
            .await
            .expect_err("prev_pos=1 < replay_base=5 must fail");
        assert!(
            matches!(err, ReplError::QuorumFailed { .. }),
            "expected QuorumFailed for trimmed prev_pos, got {err:?}"
        );
    }

    #[tokio::test]
    async fn poll_quorum_prefers_quorum_failed_over_unrelated_peer_error_and_propagates_fenced() {
        let futs: Vec<Option<QuorumFut<'_, Result<(), ReplError>>>> = vec![
            Some(Box::pin(async {
                Err(ReplError::InvalidRequest("peer-local".into()))
            })),
            Some(Box::pin(async {
                Err(ReplError::QuorumFailed {
                    position: LogPosition(2),
                    reason: "timed out".into(),
                })
            })),
        ];
        let err = poll_quorum(futs, 1, |()| {})
            .await
            .expect_err("quorum lost");
        assert!(
            matches!(err, ReplError::QuorumFailed { .. }),
            "expected QuorumFailed to win over peer-local error, got {err:?}"
        );

        let futs_fenced: Vec<Option<QuorumFut<'_, Result<(), ReplError>>>> = vec![
            Some(Box::pin(async { Ok(()) })),
            Some(Box::pin(async {
                Err(ReplError::Fenced {
                    promised_epoch: Epoch(9),
                })
            })),
        ];
        let err = poll_quorum(futs_fenced, 1, |()| {})
            .await
            .expect_err("Fenced in same poll tick must override Ok");
        assert!(matches!(
            err,
            ReplError::Fenced {
                promised_epoch: Epoch(9)
            }
        ));
    }
}
