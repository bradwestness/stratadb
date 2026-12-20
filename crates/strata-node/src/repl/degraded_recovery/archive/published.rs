//! Verifies a reclaimed cut against independently recoverable legacy uploads.

use std::collections::BTreeMap;

use sha2::Digest;
use strata_substrate::{LogEntry, LogPoint, LogPosition, ObjectStore};

use crate::coord::PartitionHead;
use crate::repl::recovery_anchor::{hash_entry, scoped_digest};
use crate::repl::{LogRecord, ReplError, degraded::DegradedHistory};

use super::{Archive, Segment, Span};

impl Archive {
    pub(in crate::repl::degraded_recovery) async fn verify_activation_barrier(
        &self,
        store: &impl ObjectStore,
        head: &PartitionHead,
        barrier: LogPoint,
    ) -> Result<(), ReplError> {
        let missing = || {
            ReplError::InvalidRequest(format!(
                "legacy A5 archive has no matching activation barrier at {barrier:?}"
            ))
        };
        let (_, span) = self
            .spans
            .range(..=barrier.position)
            .next_back()
            .filter(|(_, span)| span.end >= barrier.position)
            .ok_or_else(missing)?;
        let (_, entries) = self
            .read_span(
                store,
                &head.partition_id,
                barrier.position,
                Span {
                    end: barrier.position,
                    ..*span
                },
            )
            .await?;
        if entries.first().is_some_and(|entry| {
            entry.epoch == barrier.epoch
                && LogRecord::decode(&entry.payload).is_ok_and(|record| {
                    record
                        == LogRecord::Barrier {
                            epoch: barrier.epoch,
                        }
                })
        }) {
            return Ok(());
        }
        Err(missing())
    }

    /// Checks that published uploads back the exact cut and any retained A5 witness.
    pub(in crate::repl::degraded_recovery) async fn verify_published_prefix(
        &self,
        store: &impl ObjectStore,
        head: &PartitionHead,
        cut: LogPoint,
        expiration: Option<&LogEntry>,
        expected_digest: Option<[u8; 32]>,
    ) -> Result<(), ReplError> {
        let missing = || missing_coverage(cut);
        let through = expiration.map_or(cut.position, |entry| entry.position);
        let prefix = || self.spans().take_while(|(start, _)| *start <= through);
        // A pending upload may win overlap selection even when it copies the
        // published prefix byte for byte. Preserve that selection for suffix
        // recovery and check an independent published view when needed.
        let needs_published_view = prefix().any(|(_, span)| {
            self.segments[span.segment]
                .published_end
                .is_none_or(|end| end < span.end.min(through))
        });
        let published = if needs_published_view {
            Some(self.published_prefix(store, head, through).await?)
        } else {
            None
        };

        let mut digest = expected_digest.map(|_| scoped_digest(head));
        let mut last = LogPoint::default();
        for (start, span) in prefix() {
            if last.position.0.checked_add(1) != Some(start.0) {
                return Err(missing());
            }
            let end = span.end.min(through);
            let (_, entries) = self
                .read_span(store, &head.partition_id, start, Span { end, ..span })
                .await?;
            last = verify_span_boundary(&entries, last, cut, expiration)?;
            if let Some(digest) = &mut digest {
                for entry in entries
                    .iter()
                    .take_while(|entry| entry.position <= cut.position)
                {
                    hash_entry(digest, entry);
                }
            }
            if let Some(published) = &published
                && !published
                    .matches_entries(store, &head.partition_id, start, end, &entries)
                    .await?
            {
                return Err(missing());
            }
        }
        if last.position != through {
            return Err(missing());
        }
        if let Some((digest, expected)) = digest.zip(expected_digest)
            && <[u8; 32]>::from(digest.finalize()) != expected
        {
            return Err(ReplError::InvalidRequest(format!(
                "legacy A5 archive disagrees with the verified journal digest through {cut:?}"
            )));
        }
        Ok(())
    }

    async fn published_prefix(
        &self,
        store: &impl ObjectStore,
        head: &PartitionHead,
        through: LogPosition,
    ) -> Result<Self, ReplError> {
        let segments = self.segments.iter().filter_map(|segment| {
            let end = segment.published_end?.min(through);
            (segment.start <= end).then(|| Segment {
                retained_end: end,
                ..segment.clone()
            })
        });
        let mut published = Self {
            segments: segments.collect(),
            spans: BTreeMap::new(),
            check: self.check,
        };
        let mut history = DegradedHistory::default();
        for index in 0..published.segments.len() {
            published.merge(store, head, &mut history, index).await?;
        }
        Ok(published)
    }

    async fn matches_entries(
        &self,
        store: &impl ObjectStore,
        partition: &str,
        start: LogPosition,
        end: LogPosition,
        mut expected: &[LogEntry],
    ) -> Result<bool, ReplError> {
        for (&key, &span) in self.spans.range(self.overlapping_start(start)..=end) {
            let start = key.max(start);
            let end = span.end.min(end);
            let (_, entries) = self
                .read_span(store, partition, start, Span { end, ..span })
                .await?;
            let Some(remaining) = expected.strip_prefix(entries.as_slice()) else {
                return Ok(false);
            };
            expected = remaining;
        }
        Ok(expected.is_empty())
    }
}

fn verify_span_boundary(
    entries: &[LogEntry],
    previous: LogPoint,
    cut: LogPoint,
    expiration: Option<&LogEntry>,
) -> Result<LogPoint, ReplError> {
    let (Some(first), Some(last)) = (entries.first(), entries.last()) else {
        return Err(missing_coverage(cut));
    };
    if first.epoch < previous.epoch {
        return Err(missing_coverage(cut));
    }
    if (first.position..=last.position).contains(&cut.position)
        && !entries
            .iter()
            .any(|entry| entry.position == cut.position && entry.epoch == cut.epoch)
    {
        return Err(missing_coverage(cut));
    }
    if let Some(expected) = expiration.filter(|expected| expected.position == last.position)
        && expected != last
    {
        return Err(ReplError::InvalidRequest(format!(
            "legacy A5 archive disagrees with retained expiration entry at {:?}",
            last.position
        )));
    }
    Ok(LogPoint {
        position: last.position,
        epoch: last.epoch,
    })
}

fn missing_coverage(cut: LogPoint) -> ReplError {
    ReplError::InvalidRequest(format!(
        "legacy A5 archive has no published coverage through the reclaimed cut {cut:?}"
    ))
}
