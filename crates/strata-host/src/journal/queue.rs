//! Group-commit submission queue and runtime metrics for [`super::FormattedJournal`].

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Condvar, Mutex};
use std::time::Instant;

use strata_substrate::LogError;
use tokio::sync::oneshot;

use super::JournalConfig;
use super::codec::JournalOp;

pub(crate) struct WriteRequest<T = JournalOp> {
    pub op: T,
    pub approx_bytes: usize,
    pub reply: oneshot::Sender<Result<(), LogError>>,
}

struct QueueState<T> {
    pending: VecDeque<WriteRequest<T>>,
    closed: bool,
}

/// Thread-safe submission queue supporting zero-latency coalescing and optional timed batching.
pub(crate) struct WriteQueue<T = JournalOp> {
    state: Mutex<QueueState<T>>,
    notify: Condvar,
}

impl<T> WriteQueue<T> {
    pub(crate) fn new() -> Self {
        Self {
            state: Mutex::new(QueueState {
                pending: VecDeque::new(),
                closed: false,
            }),
            notify: Condvar::new(),
        }
    }

    pub(crate) fn submit(&self, req: WriteRequest<T>) -> Result<(), LogError> {
        let mut guard = self
            .state
            .lock()
            .map_err(|e| LogError::Io(format!("journal queue lock poisoned: {e}")))?;
        if guard.closed {
            return Err(LogError::Io("journal writer is shut down".to_owned()));
        }
        guard.pending.push_back(req);
        self.notify.notify_one();
        Ok(())
    }

    pub(crate) fn close(&self) {
        if let Ok(mut guard) = self.state.lock() {
            guard.closed = true;
            self.notify.notify_all();
        }
    }

    /// Closes the queue and fails all currently queued requests immediately.
    ///
    /// Called when the writer thread exits so callers never deadlock waiting on `rx.await`.
    pub(crate) fn close_and_drain(&self, reason: &str) {
        let drained: Vec<WriteRequest<T>> = {
            let mut guard = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.closed = true;
            self.notify.notify_all();
            guard.pending.drain(..).collect()
        };
        for req in drained {
            let _ = req.reply.send(Err(LogError::Io(reason.to_owned())));
        }
    }

    /// Blocks until at least one request arrives, then coalesces additional queued requests.
    pub(crate) fn next_batch(&self, cfg: &JournalConfig) -> Option<Vec<WriteRequest<T>>> {
        let mut guard = self.state.lock().ok()?;
        while guard.pending.is_empty() && !guard.closed {
            guard = self.notify.wait(guard).ok()?;
        }
        if guard.pending.is_empty() {
            return None;
        }

        let mut batch = Vec::new();
        let mut batch_bytes = 0_usize;
        drain_available(&mut guard.pending, &mut batch, &mut batch_bytes, cfg);

        if !cfg.group_commit_delay.is_zero()
            && !batch_full(&batch, batch_bytes, cfg)
            && let Some(deadline) = Instant::now().checked_add(cfg.group_commit_delay)
        {
            while !guard.closed && !batch_full(&batch, batch_bytes, cfg) {
                let now = Instant::now();
                if now >= deadline {
                    break;
                }
                let remaining = deadline.saturating_duration_since(now);
                let (next_guard, wait_res) = self.notify.wait_timeout(guard, remaining).ok()?;
                guard = next_guard;
                drain_available(&mut guard.pending, &mut batch, &mut batch_bytes, cfg);
                if wait_res.timed_out() {
                    break;
                }
            }
        }
        Some(batch)
    }
}

const fn effective_max_batch_bytes(cfg: &JournalConfig) -> usize {
    if cfg.max_batch_bytes < cfg.max_frame_bytes {
        cfg.max_batch_bytes
    } else {
        cfg.max_frame_bytes
    }
}

const fn batch_full<T>(batch: &[WriteRequest<T>], batch_bytes: usize, cfg: &JournalConfig) -> bool {
    batch.len() >= cfg.max_batch_ops || batch_bytes >= effective_max_batch_bytes(cfg)
}

fn drain_available<T>(
    pending: &mut VecDeque<WriteRequest<T>>,
    batch: &mut Vec<WriteRequest<T>>,
    batch_bytes: &mut usize,
    cfg: &JournalConfig,
) {
    let max_bytes = effective_max_batch_bytes(cfg);
    while let Some(front) = pending.front() {
        if !batch.is_empty()
            && (batch.len() >= cfg.max_batch_ops
                || batch_bytes.saturating_add(front.approx_bytes) > max_bytes)
        {
            break;
        }
        if let Some(req) = pending.pop_front() {
            *batch_bytes = batch_bytes.saturating_add(req.approx_bytes);
            batch.push(req);
        }
    }
}

/// Atomic runtime counters exposed via [`super::FormattedJournal::metrics`].
#[derive(Default)]
pub(crate) struct JournalMetrics {
    pub commits: AtomicU64,
    pub fsyncs: AtomicU64,
    pub batched_ops: AtomicU64,
    pub bytes_written: AtomicU64,
    pub rotations: AtomicU64,
    pub compactions: AtomicU64,
}

/// Snapshot of runtime durability and group-commit counters.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct JournalMetricsSnapshot {
    /// Total mutating requests committed across `append`, `reset`, `trim_before`, and `save_meta`.
    pub commits: u64,
    /// Total `fdatasync` / atomic segment sync flushes performed.
    pub fsyncs: u64,
    /// Total durable operations written inside `CommitBatch` frames.
    pub batched_ops: u64,
    /// Total framed bytes written to segment files.
    pub bytes_written: u64,
    /// Total segment rotations performed.
    pub rotations: u64,
    /// Total snapshot compactions performed.
    pub compactions: u64,
}

impl JournalMetrics {
    #[must_use]
    pub(crate) fn snapshot(&self) -> JournalMetricsSnapshot {
        JournalMetricsSnapshot {
            commits: self.commits.load(Ordering::Relaxed),
            fsyncs: self.fsyncs.load(Ordering::Relaxed),
            batched_ops: self.batched_ops.load(Ordering::Relaxed),
            bytes_written: self.bytes_written.load(Ordering::Relaxed),
            rotations: self.rotations.load(Ordering::Relaxed),
            compactions: self.compactions.load(Ordering::Relaxed),
        }
    }
}
