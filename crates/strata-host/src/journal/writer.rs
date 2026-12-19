//! Dedicated group-commit writer thread for [`super::FormattedJournal`].

use std::fs::{self, File};
use std::io::{Seek, SeekFrom, Write};
use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::{Arc, RwLock};

use strata_substrate::LogError;
use tokio::sync::oneshot;

use super::JournalConfig;
use super::codec::{JournalOp, encode_batch_frame};
use super::header::SegmentHeader;
use super::queue::{JournalMetrics, WriteQueue, WriteRequest};
use super::recovery::RecoveredJournal;
use super::segment_io::{
    AtomicSegmentError, segment_path, sync_dir, write_atomic_segment, write_snapshot_segment,
};
use super::state::{JournalState, SharedJournalState, StagedCursor, build_post_reset_state};

pub(crate) struct JournalWriter {
    dir: PathBuf,
    config: JournalConfig,
    local_state: JournalState,
    shared_state: Arc<RwLock<SharedJournalState>>,
    metrics: Arc<JournalMetrics>,
    active_segment_id: u64,
    active_file: File,
    active_len: u64,
    segment_ids: Vec<u64>,
    total_disk_bytes: u64,
    faulted: Option<String>,
}

struct WriterExitGuard<'a> {
    queue: &'a WriteQueue,
    shared_state: Arc<RwLock<SharedJournalState>>,
}

impl Drop for WriterExitGuard<'_> {
    fn drop(&mut self) {
        let panicked = std::thread::panicking();
        let reason = if panicked {
            "journal writer thread panicked"
        } else {
            "journal writer exited"
        };
        self.queue.close_and_drain(reason);
        if panicked
            && let Ok(mut shared) = self.shared_state.write()
            && shared.faulted.is_none()
        {
            shared.faulted = Some(reason.to_owned());
        }
    }
}

struct StagedBatch {
    disk_ops: Vec<JournalOp>,
    pending_replies: Vec<oneshot::Sender<Result<(), LogError>>>,
    independent_noop_replies: Vec<oneshot::Sender<Result<(), LogError>>>,
    dependent_noop_replies: Vec<oneshot::Sender<Result<(), LogError>>>,
    dependent_err_replies: Vec<(oneshot::Sender<Result<(), LogError>>, LogError)>,
    saw_reset: bool,
    saw_trim: bool,
}

impl JournalWriter {
    pub(crate) fn new(
        dir: PathBuf,
        config: JournalConfig,
        recovered: RecoveredJournal,
        shared_state: Arc<RwLock<SharedJournalState>>,
        metrics: Arc<JournalMetrics>,
    ) -> Self {
        Self {
            dir,
            config,
            local_state: recovered.state,
            shared_state,
            metrics,
            active_segment_id: recovered.active_segment_id,
            active_file: recovered.active_file,
            active_len: recovered.active_len,
            segment_ids: recovered.segment_ids,
            total_disk_bytes: recovered.total_disk_bytes,
            faulted: None,
        }
    }

    pub(crate) fn run(mut self, queue: &WriteQueue) {
        let _exit_guard = WriterExitGuard {
            queue,
            shared_state: Arc::clone(&self.shared_state),
        };
        while let Some(batch) = queue.next_batch(&self.config) {
            self.process_batch(batch);
        }
    }

    fn enter_fault(&mut self, reason: String) {
        self.faulted = Some(reason.clone());
        if let Ok(mut shared) = self.shared_state.write() {
            shared.faulted = Some(reason);
        }
    }

    fn process_batch(&mut self, batch: Vec<WriteRequest>) {
        if let Some(reason) = &self.faulted {
            let msg = format!("journal writer faulted: {reason}");
            for req in batch {
                let _ = req.reply.send(Err(LogError::Io(msg.clone())));
            }
            return;
        }

        let staged = self.stage_batch(batch);
        if staged.disk_ops.is_empty() {
            for reply in staged.independent_noop_replies {
                let _ = reply.send(Ok(()));
            }
            return;
        }

        let commit_res = self.commit_staged(&staged);

        for reply in staged.independent_noop_replies {
            let _ = reply.send(Ok(()));
        }

        match commit_res {
            Ok(()) => {
                self.metrics
                    .commits
                    .fetch_add(staged.pending_replies.len() as u64, Ordering::Relaxed);
                for reply in staged.pending_replies {
                    let _ = reply.send(Ok(()));
                }
                for reply in staged.dependent_noop_replies {
                    let _ = reply.send(Ok(()));
                }
                for (reply, err) in staged.dependent_err_replies {
                    let _ = reply.send(Err(err));
                }
            }
            Err(err) => {
                let msg = err.to_string();
                for reply in staged.pending_replies {
                    let _ = reply.send(Err(LogError::Io(msg.clone())));
                }
                for reply in staged.dependent_noop_replies {
                    let _ = reply.send(Err(LogError::Io(msg.clone())));
                }
                for (reply, _) in staged.dependent_err_replies {
                    let _ = reply.send(Err(LogError::Io(msg.clone())));
                }
            }
        }
    }

    fn commit_staged(&mut self, staged: &StagedBatch) -> Result<(), LogError> {
        let promised = self
            .local_state
            .meta
            .as_ref()
            .map(|meta| meta.promised_epoch);
        let writes_meta = staged.disk_ops.iter().any(
            |op| matches!(op, JournalOp::SaveMeta(meta) if Some(meta.promised_epoch) > promised),
        );
        if writes_meta {
            self.set_writing_meta(true)?;
        }
        let result = if staged.saw_reset {
            self.commit_via_snapshot(&staged.disk_ops)
        } else {
            self.commit_to_active_segment(&staged.disk_ops, staged.saw_trim)
        };
        if writes_meta {
            self.set_writing_meta(false)?;
        }
        result
    }

    fn set_writing_meta(&self, writing: bool) -> Result<(), LogError> {
        self.shared_state
            .write()
            .map_err(|e| LogError::Io(format!("shared journal state lock poisoned: {e}")))?
            .writing_meta = writing;
        Ok(())
    }

    fn stage_batch(&self, batch: Vec<WriteRequest>) -> StagedBatch {
        let mut cursor = StagedCursor::from_state(&self.local_state);
        let mut staged = StagedBatch {
            disk_ops: Vec::with_capacity(batch.len()),
            pending_replies: Vec::with_capacity(batch.len()),
            independent_noop_replies: Vec::new(),
            dependent_noop_replies: Vec::new(),
            dependent_err_replies: Vec::new(),
            saw_reset: false,
            saw_trim: false,
        };

        for req in batch {
            match cursor.stage_op(&req.op) {
                Ok(true) => {
                    if matches!(req.op, JournalOp::Reset(_)) {
                        staged.saw_reset = true;
                    }
                    if matches!(req.op, JournalOp::TrimBefore(_)) {
                        staged.saw_trim = true;
                    }
                    staged.disk_ops.push(req.op);
                    staged.pending_replies.push(req.reply);
                }
                Ok(false) => {
                    if staged.disk_ops.is_empty() {
                        staged.independent_noop_replies.push(req.reply);
                    } else {
                        staged.dependent_noop_replies.push(req.reply);
                    }
                }
                Err(err) => {
                    if staged.disk_ops.is_empty() {
                        let _ = req.reply.send(Err(err));
                    } else {
                        staged.dependent_err_replies.push((req.reply, err));
                    }
                }
            }
        }
        staged
    }

    fn commit_to_active_segment(
        &mut self,
        ops: &[JournalOp],
        saw_trim: bool,
    ) -> Result<(), LogError> {
        let frame = encode_batch_frame(ops, self.config.max_frame_bytes)?;
        if let Err(err) = self.active_file.write_all(&frame) {
            if let Err(rb_err) = self.rollback_active_tail() {
                self.enter_fault(format!(
                    "write failed ({err}) and rollback failed ({rb_err})"
                ));
            }
            return Err(LogError::Io(format!("write journal batch: {err}")));
        }
        if let Err(err) = self.active_file.sync_data() {
            let _ = self.rollback_active_tail();
            self.enter_fault(format!("fdatasync journal batch failed: {err}"));
            return Err(LogError::Io(format!("fdatasync journal batch: {err}")));
        }

        let frame_len = frame.len() as u64;
        self.active_len = self.active_len.saturating_add(frame_len);
        self.total_disk_bytes = self.total_disk_bytes.saturating_add(frame_len);
        self.metrics.fsyncs.fetch_add(1, Ordering::Relaxed);
        self.metrics
            .batched_ops
            .fetch_add(ops.len() as u64, Ordering::Relaxed);
        self.metrics
            .bytes_written
            .fetch_add(frame_len, Ordering::Relaxed);

        if let Err(err) = self.apply_durable_ops(ops) {
            self.enter_fault(format!("failed to apply durable ops in memory: {err}"));
            return Err(err);
        }
        self.maybe_compact_or_rotate(saw_trim);
        Ok(())
    }

    fn rollback_active_tail(&mut self) -> std::io::Result<()> {
        self.active_file.set_len(self.active_len)?;
        self.active_file.sync_data()?;
        self.active_file.seek(SeekFrom::Start(self.active_len))?;
        Ok(())
    }

    fn maybe_compact_or_rotate(&mut self, saw_trim: bool) {
        let should_compact = saw_trim
            && (self.total_disk_bytes >= self.config.compact_threshold_bytes
                || self.segment_ids.len() > 1);
        let mut compacted = false;
        if should_compact {
            match self.compact_current_state() {
                Ok(()) => compacted = true,
                Err(AtomicSegmentError::PreRename(_)) => {}
                Err(AtomicSegmentError::PostRename(err)) => {
                    self.enter_fault(err.to_string());
                    return;
                }
            }
        }
        if !compacted && self.active_len >= self.config.max_segment_bytes {
            match self.rotate_continuation_segment() {
                Ok(()) | Err(AtomicSegmentError::PreRename(_)) => {}
                Err(AtomicSegmentError::PostRename(err)) => {
                    self.enter_fault(err.to_string());
                }
            }
        }
    }

    fn commit_via_snapshot(&mut self, ops: &[JournalOp]) -> Result<(), LogError> {
        let mut next_state = build_post_reset_state(&self.local_state, ops)?;
        let next_id = self
            .active_segment_id
            .checked_add(1)
            .ok_or_else(|| LogError::Io("journal segment id overflow".to_owned()))?;
        let (file, len, bytes_written) = match write_snapshot_segment(
            &self.dir,
            next_id,
            &next_state,
            self.config.max_frame_bytes,
            self.config.max_batch_bytes,
        ) {
            Ok(res) => res,
            Err(AtomicSegmentError::PreRename(err)) => return Err(err),
            Err(AtomicSegmentError::PostRename(err)) => {
                self.enter_fault(err.to_string());
                return Err(err);
            }
        };

        let old_ids = std::mem::replace(&mut self.segment_ids, vec![next_id]);
        self.active_segment_id = next_id;
        self.active_file = file;
        self.active_len = len;
        self.total_disk_bytes = len;
        self.remove_old_segments(&old_ids);

        std::mem::swap(&mut self.local_state, &mut next_state);
        if let Ok(mut shared) = self.shared_state.write() {
            shared.state = self.local_state.clone();
        }
        self.metrics.fsyncs.fetch_add(1, Ordering::Relaxed);
        self.metrics
            .batched_ops
            .fetch_add(ops.len() as u64, Ordering::Relaxed);
        self.metrics
            .bytes_written
            .fetch_add(bytes_written, Ordering::Relaxed);
        self.metrics.rotations.fetch_add(1, Ordering::Relaxed);
        self.metrics.compactions.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    fn apply_durable_ops(&mut self, ops: &[JournalOp]) -> Result<(), LogError> {
        for op in ops {
            self.local_state.apply_op(op)?;
        }
        let mut shared = self
            .shared_state
            .write()
            .map_err(|e| LogError::Io(format!("shared journal state lock poisoned: {e}")))?;
        for op in ops {
            shared.state.apply_op(op)?;
        }
        Ok(())
    }

    fn compact_current_state(&mut self) -> Result<(), AtomicSegmentError> {
        let next_id = self.active_segment_id.checked_add(1).ok_or_else(|| {
            AtomicSegmentError::PreRename(LogError::Io("journal segment id overflow".to_owned()))
        })?;
        let (file, len, bytes_written) = write_snapshot_segment(
            &self.dir,
            next_id,
            &self.local_state,
            self.config.max_frame_bytes,
            self.config.max_batch_bytes,
        )?;
        let old_ids = std::mem::replace(&mut self.segment_ids, vec![next_id]);
        self.active_segment_id = next_id;
        self.active_file = file;
        self.active_len = len;
        self.total_disk_bytes = len;
        self.remove_old_segments(&old_ids);

        self.metrics.fsyncs.fetch_add(1, Ordering::Relaxed);
        self.metrics
            .bytes_written
            .fetch_add(bytes_written, Ordering::Relaxed);
        self.metrics.rotations.fetch_add(1, Ordering::Relaxed);
        self.metrics.compactions.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    fn rotate_continuation_segment(&mut self) -> Result<(), AtomicSegmentError> {
        let next_id = self.active_segment_id.checked_add(1).ok_or_else(|| {
            AtomicSegmentError::PreRename(LogError::Io("journal segment id overflow".to_owned()))
        })?;
        let header = SegmentHeader {
            segment_id: next_id,
            is_snapshot: false,
            base: self.local_state.base,
            last_position: self.local_state.last_position,
            trimmed_before: self.local_state.trimmed_before,
            meta: self.local_state.meta.clone(),
            snapshot_bytes: 0,
        };
        let (file, len) = write_atomic_segment(&self.dir, &header, &[])?;
        self.active_segment_id = next_id;
        self.active_file = file;
        self.active_len = len;
        self.segment_ids.push(next_id);
        self.total_disk_bytes = self.total_disk_bytes.saturating_add(len);
        self.metrics.fsyncs.fetch_add(1, Ordering::Relaxed);
        self.metrics.bytes_written.fetch_add(len, Ordering::Relaxed);
        self.metrics.rotations.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    fn remove_old_segments(&self, old_ids: &[u64]) {
        let mut removed_any = false;
        for &old_id in old_ids {
            if fs::remove_file(segment_path(&self.dir, old_id)).is_ok() {
                removed_any = true;
            }
        }
        if removed_any {
            let _ = sync_dir(&self.dir);
        }
    }
}

#[cfg(test)]
#[path = "writer_tests.rs"]
mod tests;
