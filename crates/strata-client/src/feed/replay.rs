//! Pure per-partition batch-replay and cursor state machine for `Subscribe` workers.
//!
//! Defers advancing the resumable `committed_pos` until a strictly greater position, `Heartbeat`,
//! or `Sealed` confirms all operations of an atomic `Batch` have been delivered, and tracks the
//! exact count of ops already emitted at `in_flight_pos` so mid-batch reopens resume without data
//! loss or duplicate delivery (`specs/client-behavior.md` §5).

use strata_proto::v1;

use crate::types::DocVersion;
use crate::wire::version_from_proto;

use super::FeedChangeEvent;

#[derive(Clone, Debug)]
pub(super) enum PartitionStartSpec {
    Now,
    Beginning,
    FromCheckpoint,
    Cursor { position: u64, epoch: u64 },
}

/// Pure state machine tracking committed vs in-flight multi-op batch positions per partition.
#[derive(Default)]
pub(super) struct BatchReplayTracker {
    committed_pos: Option<u64>,
    committed_epoch: u64,
    in_flight_pos: Option<u64>,
    delivered_at_in_flight: u32,
    replay_skip_remaining: u32,
}

impl BatchReplayTracker {
    pub(super) fn from_start(spec: &PartitionStartSpec) -> Self {
        match spec {
            PartitionStartSpec::Cursor { position, epoch } => Self {
                committed_pos: Some(*position),
                committed_epoch: *epoch,
                ..Self::default()
            },
            _ => Self::default(),
        }
    }

    pub(super) fn prepare_reopen(&mut self) {
        self.replay_skip_remaining = self.delivered_at_in_flight;
    }

    pub(super) fn build_start_from(
        &self,
        partition_id: &str,
        fallback: &PartitionStartSpec,
    ) -> v1::subscribe_request::StartFrom {
        if let Some(pos) = self.committed_pos {
            return make_cursor_start(partition_id, pos, self.committed_epoch);
        }
        match fallback {
            PartitionStartSpec::Now => v1::subscribe_request::StartFrom::FromLatest(true),
            PartitionStartSpec::Beginning => v1::subscribe_request::StartFrom::FromBeginning(true),
            PartitionStartSpec::FromCheckpoint => {
                v1::subscribe_request::StartFrom::FromCheckpoint(true)
            }
            PartitionStartSpec::Cursor { position, epoch } => {
                make_cursor_start(partition_id, *position, *epoch)
            }
        }
    }

    /// Processes an incoming `SubscribeItem`, returning `false` when it is an already-delivered
    /// op replayed after a mid-batch stream reopen.
    pub(super) fn accept_item(&mut self, item: &v1::SubscribeItem) -> bool {
        match item.item.as_ref() {
            Some(v1::subscribe_item::Item::Change(ch)) => self.accept_change(ch),
            Some(v1::subscribe_item::Item::Heartbeat(hb)) => self.accept_heartbeat(hb),
            Some(v1::subscribe_item::Item::Sealed(_)) => self.accept_sealed(),
            None => false,
        }
    }

    fn accept_change(&mut self, ch: &v1::ChangeEvent) -> bool {
        let pos = ch.cursor.as_ref().map_or(0, |c| c.position);
        let epoch = ch.cursor.as_ref().map_or(0, |c| c.epoch);
        if epoch > 0 {
            self.committed_epoch = epoch;
        }
        if self.in_flight_pos == Some(pos) && self.replay_skip_remaining > 0 {
            self.replay_skip_remaining -= 1;
            return false;
        }
        match self.in_flight_pos {
            Some(prev) if pos < prev => return false,
            Some(prev) if pos > prev => {
                self.committed_pos = Some(prev);
                self.in_flight_pos = Some(pos);
                self.delivered_at_in_flight = 1;
                self.replay_skip_remaining = 0;
            }
            Some(_) => {
                self.delivered_at_in_flight = self.delivered_at_in_flight.saturating_add(1);
            }
            None => {
                if self.committed_pos.is_none() && pos > 0 {
                    self.committed_pos = Some(pos - 1);
                }
                self.in_flight_pos = Some(pos);
                self.delivered_at_in_flight = 1;
                self.replay_skip_remaining = 0;
            }
        }
        true
    }

    fn accept_heartbeat(&mut self, hb: &v1::FeedCursor) -> bool {
        if hb.epoch > 0 {
            self.committed_epoch = hb.epoch;
        }
        if hb.position > 0 || self.committed_pos.is_some() {
            let next = self
                .committed_pos
                .map_or(hb.position, |c| c.max(hb.position));
            self.committed_pos = Some(next);
        }
        if self.in_flight_pos.is_some_and(|p| p <= hb.position) {
            self.clear_in_flight();
        }
        true
    }

    fn accept_sealed(&mut self) -> bool {
        self.clear_in_flight();
        true
    }

    fn clear_in_flight(&mut self) {
        self.in_flight_pos = None;
        self.delivered_at_in_flight = 0;
        self.replay_skip_remaining = 0;
    }
}

fn make_cursor_start(
    partition_id: &str,
    position: u64,
    epoch: u64,
) -> v1::subscribe_request::StartFrom {
    let eff_epoch = if position == 0 { 0 } else { epoch.max(1) };
    v1::subscribe_request::StartFrom::Cursor(v1::FeedCursor {
        partition_id: partition_id.to_owned(),
        epoch: eff_epoch,
        position,
    })
}

pub(crate) fn change_event_from_proto(ch: v1::ChangeEvent, op_index: u32) -> FeedChangeEvent {
    let cur = ch.cursor.unwrap_or_default();
    let (is_delete, delete_reason, old_json, new_json, version) = match ch.kind {
        Some(v1::change_event::Kind::Upsert(u)) => (
            false,
            None,
            u.old_json,
            Some(u.new_json),
            version_from_proto(u.version),
        ),
        Some(v1::change_event::Kind::Delete(d)) => (
            true,
            crate::wire::delete_reason_from_proto(d.reason),
            Some(d.old_json),
            None,
            version_from_proto(d.version),
        ),
        None => (false, None, None, None, DocVersion::default()),
    };
    let key = ch.key.map_or_default(|tk| {
        tk.components
            .into_iter()
            .filter_map(|kv| crate::wire::key_elem_from_proto(kv).ok())
            .collect()
    });
    FeedChangeEvent {
        partition_id: cur.partition_id,
        epoch: cur.epoch,
        position: cur.position,
        op_index,
        key,
        encoded_key: ch.encoded_key,
        committed_at_micros: ch.committed_at_micros,
        is_delete,
        delete_reason,
        old_json,
        new_json,
        version,
    }
}
