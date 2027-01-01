//! Frame application, cache invalidation, and pending-commit helpers for [`super::OblogOwner`].

use std::collections::BTreeMap;

use bytes::Bytes;
use strata_substrate::LogPosition;

use crate::archive::{UploadError, UploadReceipt};
use crate::doc::DocLogRecord;
use crate::repl::StleKind;

use super::cache::{OblogLruCache, OblogOverlayEntry};
use super::{CommittedOblogFrame, OblogError, WarmDocument};

/// A submitted batch awaiting contiguous `seq` prefix confirmation in object storage (`O1`).
pub struct PendingOblogCommit {
    pub(super) receipt: UploadReceipt,
    pub(super) frames: Vec<CommittedOblogFrame>,
}

impl PendingOblogCommit {
    /// Returns the assigned log positions for this pending batch.
    #[must_use]
    pub fn positions(&self) -> Vec<LogPosition> {
        self.frames.iter().map(|f| f.position).collect()
    }

    /// Waits until the contiguous landed `seq` prefix covers this batch's segment.
    ///
    /// Returns `Err(OblogError::Fenced)` if the uploader was fenced (`STFN`) or stopped before
    /// the contiguous prefix reached this batch.
    pub async fn wait(self) -> Result<Vec<CommittedOblogFrame>, OblogError> {
        self.receipt.wait().await.map_err(map_upload_error)?;
        Ok(self.frames)
    }
}

pub(super) fn build_initial_overlay(
    replayed: &[CommittedOblogFrame],
    base_applied_position: LogPosition,
) -> (
    BTreeMap<Bytes, OblogOverlayEntry>,
    usize,
    crate::hlc::BoundedHlc,
) {
    let mut overlay = BTreeMap::new();
    let mut overlay_bytes = 0usize;
    let mut hlc = crate::hlc::BoundedHlc::default();
    for frame in replayed {
        hlc.observe_committed_hlc(frame.hlc_us);
        if frame.position > base_applied_position {
            apply_frame_to_overlay(&mut overlay, &mut overlay_bytes, frame);
        }
    }
    (overlay, overlay_bytes, hlc)
}

pub(super) fn apply_frame_to_overlay(
    overlay: &mut BTreeMap<Bytes, OblogOverlayEntry>,
    overlay_bytes: &mut usize,
    frame: &CommittedOblogFrame,
) {
    if frame.kind != StleKind::Write {
        return;
    }
    let Ok(record) = DocLogRecord::decode(&frame.payload) else {
        return;
    };
    for (key, value) in record
        .mutations
        .iter()
        .filter_map(crate::doc::CommittedMutation::effect_with_expiry)
    {
        let next_entry = match value {
            Some((json, expiry)) => OblogOverlayEntry::Put(WarmDocument {
                json: json.clone(),
                epoch: frame.epoch,
                position: frame.position,
                updated_at_micros: record.updated_at_micros,
                expiry,
            }),
            None => OblogOverlayEntry::Delete {
                epoch: frame.epoch,
                position: frame.position,
                updated_at_micros: record.updated_at_micros,
            },
        };
        let next_size = next_entry.approx_bytes(key.len());
        if let Some(prev) = overlay.insert(key.clone(), next_entry) {
            *overlay_bytes = overlay_bytes.saturating_sub(prev.approx_bytes(key.len()));
        }
        *overlay_bytes = overlay_bytes.saturating_add(next_size);
    }
}

pub(super) fn invalidate_read_cache_for_frame(
    cache: &mut OblogLruCache,
    frame: &CommittedOblogFrame,
) {
    if frame.kind != StleKind::Write || cache.is_empty() {
        return;
    }
    let Ok(record) = DocLogRecord::decode(&frame.payload) else {
        return;
    };
    for (key, _) in record
        .mutations
        .iter()
        .filter_map(crate::doc::CommittedMutation::effect_with_expiry)
    {
        cache.remove(key);
    }
}

pub(super) fn prepare_write_frames(
    partition_frame_id: u64,
    epoch: strata_substrate::Epoch,
    mut prev_epoch: strata_substrate::Epoch,
    mut next_pos: LogPosition,
    hlc_us: u64,
    payloads: Vec<Bytes>,
) -> Result<
    (
        Vec<CommittedOblogFrame>,
        LogPosition,
        strata_substrate::Epoch,
    ),
    OblogError,
> {
    let mut prepared = Vec::with_capacity(payloads.len());
    for payload in payloads {
        let raw_stle = encode_stle_frame(
            partition_frame_id,
            epoch,
            prev_epoch,
            StleKind::Write,
            next_pos,
            hlc_us,
            &payload,
        )?;
        prepared.push(CommittedOblogFrame {
            epoch,
            position: next_pos,
            kind: StleKind::Write,
            hlc_us,
            payload,
            raw_stle,
        });
        next_pos = LogPosition(next_pos.0.saturating_add(1));
        prev_epoch = epoch;
    }
    Ok((prepared, next_pos, prev_epoch))
}

pub(super) fn encode_stle_frame(
    partition_frame_id: u64,
    epoch: strata_substrate::Epoch,
    prev_epoch: strata_substrate::Epoch,
    kind: StleKind,
    position: LogPosition,
    hlc_us: u64,
    payload: &[u8],
) -> Result<Bytes, OblogError> {
    let header = crate::repl::StleHeader {
        version: crate::repl::STLE_VERSION_V1,
        kind,
        flags: 0,
        partition_id: partition_frame_id,
        epoch,
        position,
        hlc_us,
        prev_epoch,
    };
    Ok(crate::repl::encode_stle(&header, payload)?)
}

pub(super) fn map_upload_error(err: UploadError) -> OblogError {
    match err {
        UploadError::SlotOccupied(_) | UploadError::Stopped => OblogError::Fenced,
        other => OblogError::Upload(other),
    }
}

pub(super) fn scan_profile_seal(
    committed: &[CommittedOblogFrame],
    min_position: LogPosition,
) -> Option<(
    strata_substrate::Epoch,
    LogPosition,
    crate::TierProfile,
    crate::TierProfile,
)> {
    for frame in committed.iter().rev() {
        if frame.position < min_position {
            break;
        }
        if frame.kind == StleKind::ProfileSeal
            && let Ok(crate::repl::LogRecord::ProfileSeal { from, to }) =
                crate::repl::LogRecord::decode(&frame.payload)
        {
            return Some((frame.epoch, frame.position, from, to));
        }
    }
    None
}

pub(super) fn scan_split_seal(
    committed: &[CommittedOblogFrame],
) -> Option<(LogPosition, crate::repl::LogRecord)> {
    for frame in committed.iter().rev() {
        if frame.kind == StleKind::Seal
            && let Ok(rec @ crate::repl::LogRecord::Seal { .. }) =
                crate::repl::LogRecord::decode(&frame.payload)
        {
            return Some((frame.position, rec));
        }
    }
    None
}

pub(super) fn trim_committed_tail(
    committed: &mut Vec<CommittedOblogFrame>,
    has_sst_base: bool,
    base_applied_position: LogPosition,
    max_keep: usize,
) {
    if !has_sst_base || committed.len() <= max_keep {
        return;
    }
    let excess = committed.len().saturating_sub(max_keep);
    let safe_drop = committed
        .iter()
        .take(excess)
        .take_while(|f| f.position <= base_applied_position)
        .count();
    if safe_drop > 0 {
        committed.drain(0..safe_drop);
    }
}
