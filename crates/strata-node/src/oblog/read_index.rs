//! Coalesced node-wide owner read-index `GET` verification (`specs/protocol.md` §2.3).
//!
//! For RF 1, `object`, and `memory-object` owners, linearizable `Consistency::Owner` reads
//! confirm that this node's `node_epoch` in `cluster/nodes/{node_id}` has not been superseded.
//! All concurrent reads arriving while one liveness `GET` is in flight share the single next
//! `GET` round rather than issuing one `GET` per request, preserving linearizability while
//! bounding object-store GET load and tail latency.

use std::num::NonZeroU64;
use std::sync::{Mutex, PoisonError};

use strata_substrate::{Env, StoreError};
use tokio::sync::{Mutex as AsyncMutex, oneshot};

use crate::coord::CoordError;
use crate::coord::liveness::require_current_boot;

use super::OblogError;

#[derive(Clone, Debug)]
enum RoundError {
    Fenced,
    Unavailable(String),
    Invalid(String),
}

impl From<CoordError> for RoundError {
    fn from(err: CoordError) -> Self {
        match err {
            CoordError::SupersededBoot { .. } | CoordError::OwnerStillLive { .. } => Self::Fenced,
            CoordError::Store(StoreError::Unavailable(msg) | StoreError::Indeterminate(msg)) => {
                Self::Unavailable(msg)
            }
            other => Self::Invalid(other.to_string()),
        }
    }
}

impl From<RoundError> for OblogError {
    fn from(err: RoundError) -> Self {
        match err {
            RoundError::Fenced => Self::Fenced,
            RoundError::Unavailable(msg) => Self::Store(StoreError::Unavailable(msg)),
            RoundError::Invalid(msg) => Self::Coord(CoordError::Codec(msg)),
        }
    }
}

type WaiterTx = oneshot::Sender<Result<(), RoundError>>;

/// Coalesces concurrent node-wide `cluster/nodes/{node_id}` read-index `GET` checks (`§2.3`).
pub struct CoalescedNodeEpochChecker {
    node_id: String,
    node_epoch: NonZeroU64,
    /// Serializes live `GET` rounds so at most one liveness `GET` is in flight at a time.
    gate: AsyncMutex<()>,
    /// Next queued cohort waiting for the next `GET` round to begin.
    ///
    /// `Some(waiters)` means a designated leader is waiting on `gate` to run one `GET`
    /// for itself plus `waiters`. Once that leader acquires `gate`, it takes the cohort
    /// and resets this slot to `None`, so any arrival after the `GET` starts forms the
    /// following cohort (preserving linearizability without starving any caller).
    pending: Mutex<Option<Vec<WaiterTx>>>,
}

impl CoalescedNodeEpochChecker {
    /// Constructs a checker confirming `(node_id, node_epoch)` remains unsuperseded.
    #[must_use]
    pub fn new(node_id: impl Into<String>, node_epoch: NonZeroU64) -> Self {
        Self {
            node_id: node_id.into(),
            node_epoch,
            gate: AsyncMutex::new(()),
            pending: Mutex::new(None),
        }
    }

    /// Returns the number of callers currently queued for the next coalesced `GET` round.
    #[must_use]
    pub fn pending_cohort_len(&self) -> usize {
        let guard = self.pending.lock().unwrap_or_else(PoisonError::into_inner);
        guard.as_ref().map_or(0, |waiters| waiters.len() + 1)
    }

    /// Confirms that this node's boot `node_epoch` is still current in object storage.
    ///
    /// If another `GET` is already in flight, this caller joins the next coalesced round so
    /// the confirming `GET` is guaranteed to begin *after* this call arrived (linearizable)
    /// while sharing a single object-store `GET` across all concurrent arrivals.
    pub async fn confirm<E: Env>(&self, env: &E) -> Result<(), OblogError> {
        let waiter = {
            let mut guard = self.pending.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(waiters) = guard.as_mut() {
                let (tx, rx) = oneshot::channel();
                waiters.push(tx);
                Some(rx)
            } else {
                *guard = Some(Vec::new());
                None
            }
        };

        if let Some(rx) = waiter {
            return match rx.await {
                Ok(Ok(())) => Ok(()),
                Ok(Err(err)) => Err(err.into()),
                Err(_) => Err(OblogError::Store(StoreError::Unavailable(
                    "coalesced read-index round cancelled".into(),
                ))),
            };
        }

        let mut leader = PendingLeaderGuard {
            checker: self,
            armed: true,
        };
        let _gate_guard = self.gate.lock().await;
        let cohort = {
            let mut guard = self.pending.lock().unwrap_or_else(PoisonError::into_inner);
            leader.armed = false;
            guard.take().unwrap_or_default()
        };

        let outcome = run_single_check(env, &self.node_id, self.node_epoch).await;
        for tx in cohort {
            let _ = tx.send(outcome.clone());
        }
        outcome.map_err(Into::into)
    }
}

struct PendingLeaderGuard<'a> {
    checker: &'a CoalescedNodeEpochChecker,
    armed: bool,
}

impl Drop for PendingLeaderGuard<'_> {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let mut guard = self
            .checker
            .pending
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        guard.take();
    }
}

async fn run_single_check<E: Env>(
    env: &E,
    node_id: &str,
    node_epoch: NonZeroU64,
) -> Result<(), RoundError> {
    require_current_boot(env.primary_store(), node_id, node_epoch)
        .await
        .map_err(RoundError::from)
}
