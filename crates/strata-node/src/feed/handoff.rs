//! Multi-segment `Snapshot -> Subscribe` handoff builder (`specs/client-behavior.md` §5).

use std::collections::BTreeMap;

use bytes::Bytes;
use strata_substrate::LogPosition;

use super::cursor::{CursorSet, HandoffSegment};

/// Accumulates streamed `Snapshot` batch cuts across one or more partitions and builds a
/// gap-free [`CursorSet`] ready for `Subscribe` (`specs/client-behavior.md` §5).
#[derive(Clone, Debug, Default)]
pub struct SnapshotHandoffBuilder {
    partitions: BTreeMap<String, Vec<HandoffSegment>>,
}

impl SnapshotHandoffBuilder {
    /// Creates an empty builder.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            partitions: BTreeMap::new(),
        }
    }

    /// Records one streamed `Snapshot` batch covering `(prev_resume_after, last_key]` (or
    /// unbounded upper when `done == true`) read at `snapshot_position`.
    ///
    /// Adjacent segments sharing the exact same `snapshot_position` are coalesced automatically.
    pub fn record_batch(
        &mut self,
        partition_id: &str,
        prev_resume_after: Option<&[u8]>,
        last_key: Option<&[u8]>,
        snapshot_position: LogPosition,
        done: bool,
    ) {
        let min_key = prev_resume_after.map_or_default(next_key_after);
        let max_key = if done {
            None
        } else {
            last_key.map(Bytes::copy_from_slice)
        };
        let segs = self.partitions.entry(partition_id.to_owned()).or_default();
        if let Some(prev) = segs.last_mut()
            && prev.snapshot_position == snapshot_position
        {
            prev.max_key_inclusive = max_key;
            return;
        }
        segs.push(HandoffSegment {
            min_key_inclusive: min_key,
            max_key_inclusive: max_key,
            snapshot_position,
        });
    }

    /// Discards all recorded snapshot segments for `partition_id` (used when a partition
    /// splits mid-snapshot so its covering children are snapshotted cleanly from scratch).
    pub fn remove_partition(&mut self, partition_id: &str) {
        self.partitions.remove(partition_id);
    }

    /// Consumes recorded segments and produces a [`CursorSet`] whose starting position for
    /// each partition is `min(segment.snapshot_position)`.
    ///
    /// Partitions with a single uniform `snapshot_position` need no handoff filter table at all;
    /// partitions with multiple cut positions attach their exact segment table so `Subscribe`
    /// suppresses already-seen changes with zero gaps and zero duplicates.
    #[must_use]
    pub fn finish(self) -> CursorSet {
        let mut out = CursorSet::new();
        for (pid, segs) in self.partitions {
            let Some(min_pos) = segs.iter().map(|s| s.snapshot_position).min() else {
                continue;
            };
            let max_pos = segs
                .iter()
                .map(|s| s.snapshot_position)
                .max()
                .unwrap_or(min_pos);
            out.partitions.insert(pid.clone(), min_pos);
            if max_pos > min_pos {
                out.handoff.insert(pid, segs);
            }
        }
        out
    }
}

/// Returns the lexicographically smallest byte slice strictly greater than `key`.
fn next_key_after(key: &[u8]) -> Bytes {
    let mut next = Vec::with_capacity(key.len() + 1);
    next.extend_from_slice(key);
    next.push(0);
    Bytes::from(next)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::feed::LineageEvent;

    #[test]
    fn cursor_set_token_round_trips_and_rejects_malformed_inputs() {
        let mut set = CursorSet::new();
        set.partitions.insert("p0".into(), LogPosition(10));
        set.handoff.insert(
            "p0".into(),
            vec![
                HandoffSegment {
                    min_key_inclusive: Bytes::new(),
                    max_key_inclusive: Some(Bytes::from_static(b"k50")),
                    snapshot_position: LogPosition(10),
                },
                HandoffSegment {
                    min_key_inclusive: Bytes::from_static(b"k50\0"),
                    max_key_inclusive: None,
                    snapshot_position: LogPosition(14),
                },
            ],
        );

        let token = set.encode_token().unwrap();
        assert!(token.starts_with("v1."));
        let decoded = CursorSet::decode_token(&token).unwrap();
        assert_eq!(decoded, set);

        assert!(CursorSet::decode_token("v2.abc").is_err());
        assert!(CursorSet::decode_token("v1.!!!").is_err());
        assert!(CursorSet::decode_token("v1.a").is_err());
    }

    #[test]
    fn multi_segment_handoff_suppresses_already_snapshotted_writes_and_prunes_past_max() {
        let mut builder = SnapshotHandoffBuilder::new();
        builder.record_batch("p0", None, Some(b"k20"), LogPosition(10), false);
        builder.record_batch("p0", Some(b"k20"), Some(b"k50"), LogPosition(10), false);
        builder.record_batch("p0", Some(b"k50"), Some(b"k90"), LogPosition(12), true);

        let mut cursor = builder.finish();
        assert_eq!(cursor.partitions.get("p0"), Some(&LogPosition(10)));
        // First two batches at pos 10 coalesced into one segment!
        assert_eq!(cursor.handoff["p0"].len(), 2);

        // Concurrent write to k10 at pos 11 (after seg 1 cut 10): MUST be delivered!
        assert!(cursor.should_deliver("p0", b"k10", LogPosition(11)));
        // Concurrent write to k80 at pos 12 (already in seg 2 cut 12): MUST be suppressed!
        assert!(!cursor.should_deliver("p0", b"k80", LogPosition(12)));
        // Write at pos 13 (> max cut 12): delivered, and advancing to 12+ prunes handoff table!
        assert!(cursor.should_deliver("p0", b"k80", LogPosition(13)));
        cursor.advance("p0", LogPosition(12));
        assert!(!cursor.handoff.contains_key("p0"));
    }

    #[test]
    fn apply_lineage_replaces_parent_with_children_at_seal_position() {
        let mut cursor = CursorSet::new();
        cursor.partitions.insert("p0".into(), LogPosition(42));
        cursor.apply_lineage(&LineageEvent {
            partition_id: "p0".into(),
            seal_position: LogPosition(42),
            split_key: Bytes::from_static(b"m"),
            child_partition_ids: vec!["p1".into(), "p2".into()],
        });
        assert!(!cursor.partitions.contains_key("p0"));
        assert_eq!(cursor.partitions.get("p1"), Some(&LogPosition(0)));
        assert_eq!(cursor.partitions.get("p2"), Some(&LogPosition(0)));
    }
}
