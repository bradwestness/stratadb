//! Compact out-of-order acknowledgement bitmap and monotonic `acked_floor` tracker.
//!
//! Handles both single-op log entries and multi-op `Batch` commits (multiple `op_index`es at
//! the same `LogPosition`) while bounding memory strictly to [`MAX_ACK_BITMAP_BITS`].

use std::collections::{BTreeMap, BTreeSet};

use super::state::{ConsumerWindowState, RecordId};
use crate::feed::FeedError;

/// Hard upper bound on bitset span above `acked_floor` (8 KiB max bitmap memory).
pub const MAX_ACK_BITMAP_BITS: usize = 65_536;

/// Hard upper bound on distinct partially-acked multi-op positions persisted in state.
pub const MAX_PARTIAL_ACKED_POSITIONS: usize = 16_384;

/// Tracks acknowledged `(position, op_index)` records above `acked_floor`, collapsing
/// contiguous completed positions into `acked_floor` so persisted state stays compact.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AckTracker {
    acked_floor: u64,
    acked_bitmap: Vec<u64>,
    partial_acked_ops: BTreeMap<u64, BTreeSet<u32>>,
    expected_ops: BTreeMap<u64, BTreeSet<u32>>,
}

impl AckTracker {
    /// Constructs a tracker starting at `acked_floor = 0`.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Restores a tracker from persisted [`ConsumerWindowState`], validating bitmap & map bounds.
    pub fn from_state(state: &ConsumerWindowState) -> Result<Self, FeedError> {
        let max_words = MAX_ACK_BITMAP_BITS / 64;
        if state.acked_bitmap.len() > max_words {
            return Err(FeedError::Codec(format!(
                "persisted acked_bitmap length {} exceeds limit {max_words}",
                state.acked_bitmap.len()
            )));
        }
        if state.partial_acked_ops.len() > MAX_PARTIAL_ACKED_POSITIONS {
            return Err(FeedError::Codec(format!(
                "persisted partial_acked_ops length {} exceeds limit {MAX_PARTIAL_ACKED_POSITIONS}",
                state.partial_acked_ops.len()
            )));
        }
        let mut tracker = Self {
            acked_floor: state.acked_floor,
            acked_bitmap: state.acked_bitmap.clone(),
            partial_acked_ops: BTreeMap::new(),
            expected_ops: BTreeMap::new(),
        };
        for (&pos, ops) in &state.partial_acked_ops {
            if pos <= state.acked_floor || tracker.is_position_bit_set(pos) {
                continue;
            }
            if !tracker.within_bitmap_span(pos) {
                return Err(FeedError::Codec(format!(
                    "persisted partial_acked_ops position {pos} exceeds max span above floor {}",
                    state.acked_floor
                )));
            }
            if !ops.is_empty() {
                tracker.partial_acked_ops.insert(pos, ops.clone());
            }
        }
        tracker.advance_floor();
        Ok(tracker)
    }

    /// Highest contiguous log position whose records are all acknowledged (or control-only).
    #[must_use]
    pub const fn acked_floor(&self) -> u64 {
        self.acked_floor
    }

    /// Compact bitset words for positions strictly above `acked_floor`.
    #[must_use]
    pub fn acked_bitmap(&self) -> &[u64] {
        &self.acked_bitmap
    }

    /// Partially acknowledged multi-op positions strictly above `acked_floor`.
    #[must_use]
    pub const fn partial_acked_ops(&self) -> &BTreeMap<u64, BTreeSet<u32>> {
        &self.partial_acked_ops
    }

    /// Returns `true` if `pos` is strictly within the bounded bitmap window above `acked_floor`.
    #[must_use]
    pub fn within_bitmap_span(&self, pos: u64) -> bool {
        if pos <= self.acked_floor {
            return true;
        }
        pos.saturating_sub(self.acked_floor) <= MAX_ACK_BITMAP_BITS as u64
    }

    /// Fast-forwards `acked_floor` directly to `target_pos` when `target_pos > acked_floor` and
    /// no unacked holes exist above `acked_floor` (empty control-only run).
    pub fn fast_forward_control_through(&mut self, target_pos: u64) -> bool {
        if target_pos <= self.acked_floor
            || !self.acked_bitmap.is_empty()
            || !self.partial_acked_ops.is_empty()
            || !self.expected_ops.is_empty()
        {
            return false;
        }
        self.acked_floor = target_pos;
        true
    }

    /// Registers the complete set of `op_index`es observed for `pos` during log ingestion.
    /// Positions with empty `op_indices` (e.g. `Barrier` / `NoopDelete`) are immediately marked
    /// complete so `acked_floor` never stalls on control entries.
    pub fn register_position(
        &mut self,
        pos: u64,
        op_indices: BTreeSet<u32>,
    ) -> Result<(), FeedError> {
        if pos <= self.acked_floor || self.is_position_bit_set(pos) {
            return Ok(());
        }
        self.ensure_within_span(pos)?;
        if op_indices.is_empty() {
            return self.set_position_complete(pos);
        }
        let all_already_acked = self
            .partial_acked_ops
            .get(&pos)
            .is_some_and(|acked| op_indices.iter().all(|op| acked.contains(op)));
        if all_already_acked {
            self.partial_acked_ops.remove(&pos);
            return self.set_position_complete(pos);
        }
        self.expected_ops.insert(pos, op_indices);
        Ok(())
    }

    /// Returns `true` if `id` has already been acknowledged.
    #[must_use]
    pub fn is_acked(&self, id: RecordId) -> bool {
        if id.position <= self.acked_floor || self.is_position_bit_set(id.position) {
            return true;
        }
        self.partial_acked_ops
            .get(&id.position)
            .is_some_and(|ops| ops.contains(&id.op_index))
    }

    /// Marks `id` acknowledged and advances `acked_floor` across any newly contiguous completed
    /// positions. Returns `true` if state changed.
    pub fn mark_acked(&mut self, id: RecordId) -> Result<bool, FeedError> {
        if self.is_acked(id) {
            return Ok(false);
        }
        self.ensure_within_span(id.position)?;
        let complete = match self.expected_ops.get(&id.position) {
            Some(expected) if expected.len() > 1 => {
                let entry = self.partial_acked_ops.entry(id.position).or_default();
                entry.insert(id.op_index);
                expected.iter().all(|op| entry.contains(op))
            }
            _ => true,
        };
        if complete {
            self.partial_acked_ops.remove(&id.position);
            self.expected_ops.remove(&id.position);
            self.set_position_complete(id.position)?;
        }
        Ok(true)
    }

    /// Monotonically merges `other` into `self` (used during CAS conflict resolution on save),
    /// collapsing any partially-acked multi-op positions that now satisfy `expected_ops`.
    pub fn merge_from(&mut self, other: &Self) -> Result<(), FeedError> {
        if other.acked_floor > self.acked_floor {
            self.advance_floor_to(other.acked_floor);
        }
        for (word_idx, &word) in other.acked_bitmap.iter().enumerate() {
            let mut rem = word;
            while rem != 0 {
                let tz = u64::from(rem.trailing_zeros());
                let pos = other
                    .acked_floor
                    .saturating_add(1)
                    .saturating_add((word_idx as u64) * 64 + tz);
                if pos > self.acked_floor {
                    self.ensure_within_span(pos)?;
                    self.partial_acked_ops.remove(&pos);
                    self.expected_ops.remove(&pos);
                    self.set_position_complete(pos)?;
                }
                rem &= rem - 1;
            }
        }
        let mut completed_multi: Vec<u64> = Vec::new();
        for (&pos, ops) in &other.partial_acked_ops {
            if pos <= self.acked_floor || self.is_position_bit_set(pos) {
                continue;
            }
            self.ensure_within_span(pos)?;
            let merged = self.partial_acked_ops.entry(pos).or_default();
            merged.extend(ops.iter().copied());
            if self
                .expected_ops
                .get(&pos)
                .is_some_and(|exp| exp.iter().all(|op| merged.contains(op)))
            {
                completed_multi.push(pos);
            }
        }
        for pos in completed_multi {
            self.partial_acked_ops.remove(&pos);
            self.expected_ops.remove(&pos);
            self.set_position_complete(pos)?;
        }
        self.advance_floor();
        Ok(())
    }

    fn ensure_within_span(&self, pos: u64) -> Result<(), FeedError> {
        if !self.within_bitmap_span(pos) {
            return Err(FeedError::InvalidRequest(format!(
                "ack position {pos} exceeds max bitmap span {MAX_ACK_BITMAP_BITS} above floor {}",
                self.acked_floor
            )));
        }
        Ok(())
    }

    fn is_position_bit_set(&self, pos: u64) -> bool {
        if pos <= self.acked_floor {
            return true;
        }
        let Ok(offset) = usize::try_from(pos - self.acked_floor - 1) else {
            return false;
        };
        let word_idx = offset / 64;
        let bit_idx = offset % 64;
        self.acked_bitmap
            .get(word_idx)
            .is_some_and(|w| (w & (1_u64 << bit_idx)) != 0)
    }

    fn set_position_complete(&mut self, pos: u64) -> Result<(), FeedError> {
        if pos <= self.acked_floor {
            return Ok(());
        }
        self.ensure_within_span(pos)?;
        let offset = usize::try_from(pos - self.acked_floor - 1).map_err(|_| {
            FeedError::InvalidRequest("ack position offset exceeds usize".to_owned())
        })?;
        let word_idx = offset / 64;
        let bit_idx = offset % 64;
        if word_idx >= self.acked_bitmap.len() {
            self.acked_bitmap.resize(word_idx + 1, 0);
        }
        self.acked_bitmap[word_idx] |= 1_u64 << bit_idx;
        self.advance_floor();
        Ok(())
    }

    fn advance_floor(&mut self) {
        let mut shift = 0usize;
        for &word in &self.acked_bitmap {
            if word == u64::MAX {
                shift += 64;
            } else {
                shift += word.trailing_ones() as usize;
                break;
            }
        }
        if shift > 0 {
            self.shift_bitmap_right(shift);
            self.acked_floor = self.acked_floor.saturating_add(shift as u64);
            let floor = self.acked_floor;
            self.partial_acked_ops.retain(|&pos, _| pos > floor);
            self.expected_ops.retain(|&pos, _| pos > floor);
        }
    }

    fn advance_floor_to(&mut self, target_floor: u64) {
        if target_floor <= self.acked_floor {
            return;
        }
        let delta = target_floor - self.acked_floor;
        if let Ok(shift) = usize::try_from(delta)
            && shift < self.acked_bitmap.len().saturating_mul(64)
        {
            self.shift_bitmap_right(shift);
        } else {
            self.acked_bitmap.clear();
        }
        self.acked_floor = target_floor;
        self.partial_acked_ops.retain(|&pos, _| pos > target_floor);
        self.expected_ops.retain(|&pos, _| pos > target_floor);
    }

    fn shift_bitmap_right(&mut self, bits: usize) {
        let whole_words = bits / 64;
        let rem_bits = bits % 64;
        if whole_words >= self.acked_bitmap.len() {
            self.acked_bitmap.clear();
            return;
        }
        if whole_words > 0 {
            self.acked_bitmap.drain(..whole_words);
        }
        if rem_bits > 0 {
            let len = self.acked_bitmap.len();
            for i in 0..len {
                let low = self.acked_bitmap[i] >> rem_bits;
                let high = self
                    .acked_bitmap
                    .get(i + 1)
                    .map_or(0, |next| next << (64 - rem_bits));
                self.acked_bitmap[i] = low | high;
            }
        }
        while self.acked_bitmap.last() == Some(&0) {
            self.acked_bitmap.pop();
        }
    }
}
