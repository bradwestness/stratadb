//! Resolves archive overlap using segment references. Decoded payloads are
//! limited to the incoming segment and one overlapping segment.

use std::collections::BTreeMap;

use strata_substrate::{Epoch, LogEntry, LogPosition, ObjectPath, ObjectStore, VersionToken};

use crate::coord::PartitionHead;

use super::super::degraded::{
    DegradedHistory, DegradedListing, StoreCheck, parse_degraded_segment_path,
    validate_degraded_segment,
};
use super::super::error::ReplError;
use super::super::rpc::{DegradedSegment, LogRecord, MAX_REPL_RPC_BYTES, decode_rpc};

mod published;

#[derive(Clone)]
struct Segment {
    path: ObjectPath,
    read_token: Option<VersionToken>,
    epoch: Epoch,
    start: LogPosition,
    end: LogPosition,
    retained_end: LogPosition,
    published_end: Option<LogPosition>,
    copied_only: bool,
}

impl Segment {
    async fn select(
        store: &impl ObjectStore,
        head: &PartitionHead,
        history: &mut DegradedHistory,
        prefix: &str,
        path: ObjectPath,
        through: LogPosition,
    ) -> Result<Option<Self>, ReplError> {
        let (epoch, start, end) = parse_degraded_segment_path(prefix, &path)?;
        // Even uploads beyond the cut can reveal a successor.
        if epoch > head.epoch {
            return Err(ReplError::Fenced {
                promised_epoch: epoch,
            });
        }
        if start > through {
            return Ok(None);
        }
        let limit = history.upload_limit(store, head, epoch).await?;
        let retained = limit.retained_end(end.min(through));
        Ok(retained
            .or_else(|| limit.copied_end(head, end.min(through)))
            .filter(|&limit| limit >= start)
            .map(|retained_end| Self {
                path,
                read_token: None,
                epoch,
                start,
                end,
                retained_end,
                // An activation also publishes preceding entries copied
                // into its upload, before the barrier for that epoch.
                published_end: retained
                    .zip(limit.committed_range())
                    .map(|(end, committed)| end.min(*committed.end())),
                copied_only: retained.is_none(),
            }))
    }

    async fn read<S: ObjectStore>(
        &self,
        store: &S,
        partition: &str,
        check: StoreCheck,
    ) -> Result<(VersionToken, Vec<LogEntry>), ReplError> {
        let path = &self.path;
        let obj = store
            .get(path, Some(0..(MAX_REPL_RPC_BYTES as u64 + 1)))
            .await
            .map_err(|err| {
                check.store_error(
                    err,
                    self.end,
                    &format!("degraded segment read failed for {path}"),
                )
            })?;
        if obj.bytes.len() > MAX_REPL_RPC_BYTES {
            return Err(ReplError::Codec(format!(
                "degraded segment {path} exceeds {MAX_REPL_RPC_BYTES} bytes"
            )));
        }
        if self
            .read_token
            .as_ref()
            .is_some_and(|token| *token != obj.token)
        {
            return Err(ReplError::Codec(format!(
                "degraded segment {path} changed during recovery"
            )));
        }
        let seg: DegradedSegment = decode_rpc(&obj.bytes)?;
        validate_degraded_segment(&seg, partition, self.epoch, self.start, self.end)?;
        Ok((obj.token, seg.entries))
    }

    fn window<'a>(
        &self,
        entries: &'a [LogEntry],
        start: LogPosition,
        end: LogPosition,
    ) -> Result<&'a [LogEntry], ReplError> {
        let offset = |pos: LogPosition| usize::try_from(pos.0.checked_sub(self.start.0)?).ok();
        let range = offset(start)
            .zip(offset(end))
            .and_then(|(first, last)| entries.get(first..=last));
        range.ok_or_else(|| ReplError::Codec("invalid degraded segment window".into()))
    }
}

#[derive(Clone, Copy)]
pub(super) struct Span {
    segment: usize,
    pub(super) end: LogPosition,
}

/// A disjoint index of retained archive spans, with no decoded payloads.
pub(super) struct Archive {
    segments: Vec<Segment>,
    check: StoreCheck,
    spans: BTreeMap<LogPosition, Span>,
}

impl Archive {
    pub(super) async fn load<S: ObjectStore>(
        store: &S,
        head: &PartitionHead,
        check: StoreCheck,
        through: LogPosition,
    ) -> Result<Self, ReplError> {
        let mut history = DegradedHistory::default();
        let mut segments = discover(store, head, &mut history, check, through).await?;
        segments.sort_by_key(|s| (s.copied_only, s.epoch, s.start, s.end));
        segments.dedup_by(|a, b| a.path == b.path);
        let mut archive = Self {
            segments,
            check,
            spans: BTreeMap::new(),
        };
        if archive.has_epoch(head.epoch) && !head.degraded {
            return Err(ReplError::Codec(format!(
                "unexpected degraded segment for non-degraded epoch {}",
                head.epoch.0
            )));
        }
        for index in 0..archive.segments.len() {
            if archive.segments[index].copied_only {
                archive
                    .fill_from_copy(store, head, &mut history, index)
                    .await?;
            } else {
                archive.merge(store, head, &mut history, index).await?;
            }
        }
        archive.discard_disconnected_copies();
        Ok(archive)
    }

    fn discard_disconnected_copies(&mut self) {
        let mut next = Some(1);
        self.spans.retain(|start, span| {
            if next == Some(start.0) {
                next = span.end.0.checked_add(1);
                true
            } else {
                // Retained uploads still participate in archive gap validation.
                !self.segments[span.segment].copied_only
            }
        });
    }

    // An abandoned upload can fill missing positions in the carried A5 prefix.
    // It has no authority to replace a retained span or supply its own epoch.
    async fn fill_from_copy<S: ObjectStore>(
        &mut self,
        store: &S,
        head: &PartitionHead,
        history: &mut DegradedHistory,
        index: usize,
    ) -> Result<(), ReplError> {
        let segment = &self.segments[index];
        let gaps = self.gaps(segment.start, segment.retained_end);
        if gaps.is_empty() {
            return Ok(());
        }
        let (token, entries) = segment.read(store, &head.partition_id, self.check).await?;
        for (start, end) in gaps {
            for run in segment
                .window(&entries, start, end)?
                .chunk_by(|a, b| a.epoch == b.epoch)
            {
                if run[0].epoch >= segment.epoch {
                    break;
                }
                if let Some((start, end)) = Self::authorized_copy(store, head, history, run).await?
                {
                    self.spans.insert(
                        start,
                        Span {
                            segment: index,
                            end,
                        },
                    );
                }
            }
        }
        self.segments[index].read_token = Some(token);
        Ok(())
    }

    async fn authorized_copy<S: ObjectStore>(
        store: &S,
        head: &PartitionHead,
        history: &mut DegradedHistory,
        entries: &[LogEntry],
    ) -> Result<Option<(LogPosition, LogPosition)>, ReplError> {
        let limit = history.upload_limit(store, head, entries[0].epoch).await?;
        let Some(committed) = limit.committed_range() else {
            return Ok(None);
        };
        let start = entries.partition_point(|entry| entry.position < *committed.start());
        let end = entries.partition_point(|entry| entry.position <= *committed.end());
        let Some(window) = entries.get(start..end).filter(|window| !window.is_empty()) else {
            return Ok(None);
        };
        let matches_activation = |entry: &LogEntry| {
            let barrier = LogRecord::decode(&entry.payload)
                .is_ok_and(|record| record == LogRecord::Barrier { epoch: entry.epoch });
            barrier == (entry.position == *committed.start())
        };
        Ok(window
            .iter()
            .all(matches_activation)
            .then(|| (window[0].position, window[window.len() - 1].position)))
    }

    fn gaps(&self, mut start: LogPosition, end: LogPosition) -> Vec<(LogPosition, LogPosition)> {
        let mut gaps = Vec::new();
        for (&next, span) in self.spans.range(self.overlapping_start(start)..=end) {
            if start < next {
                gaps.push((start, LogPosition(next.0 - 1)));
            }
            if span.end >= end {
                return gaps;
            }
            start = LogPosition(span.end.0 + 1);
        }
        gaps.push((start, end));
        gaps
    }

    fn overlapping_start(&self, position: LogPosition) -> LogPosition {
        self.spans
            .range(..=position)
            .next_back()
            .filter(|(_, span)| span.end >= position)
            .map_or(position, |(&start, _)| start)
    }

    async fn merge<S: ObjectStore>(
        &mut self,
        store: &S,
        head: &PartitionHead,
        history: &mut DegradedHistory,
        index: usize,
    ) -> Result<(), ReplError> {
        let partition = &head.partition_id;
        let (token, entries) = self.segments[index]
            .read(store, partition, self.check)
            .await?;
        // A provider may expose more version fields on a GET than on a LIST.
        self.segments[index].read_token = Some(token);
        let incoming = &self.segments[index];
        for run in incoming
            .window(&entries, incoming.start, incoming.retained_end)?
            .chunk_by(|a, b| a.epoch == b.epoch)
        {
            let entry = &run[0];
            if history
                .upload_limit(store, head, entry.epoch)
                .await?
                .is_abandoned()
            {
                return Err(ReplError::Codec(format!(
                    "retained upload {} contains abandoned epoch {} at position {}",
                    incoming.path, entry.epoch.0, entry.position.0
                )));
            }
        }
        let first_span = self.overlapping_start(incoming.start);
        let mut end = incoming.retained_end;
        if let Some(diff) = self
            .first_difference(store, partition, incoming, &entries)
            .await?
        {
            let tail = incoming.window(&entries, diff, incoming.retained_end)?;
            self.validate_truncation(store, partition, incoming.epoch, diff, tail)
                .await?;
            end = LogPosition(u64::MAX);
        }

        let after_insert = self
            .spans
            .range(first_span..=end)
            .next_back()
            .filter(|(_, span)| span.end > end)
            .map(|(_, span)| *span);
        let keys: Vec<_> = self
            .spans
            .range(first_span..=end)
            .map(|(&start, _)| start)
            .collect();
        for start in keys {
            if start < incoming.start {
                if let Some(span) = self.spans.get_mut(&start) {
                    span.end = LogPosition(incoming.start.0 - 1);
                }
            } else {
                self.spans.remove(&start);
            }
        }
        if let Some(span) = after_insert {
            self.spans.insert(LogPosition(end.0 + 1), span);
        }
        self.spans.insert(
            incoming.start,
            Span {
                segment: index,
                end: incoming.retained_end,
            },
        );
        Ok(())
    }

    async fn first_difference<S: ObjectStore>(
        &self,
        store: &S,
        partition: &str,
        incoming: &Segment,
        entries: &[LogEntry],
    ) -> Result<Option<LogPosition>, ReplError> {
        let first = self.overlapping_start(incoming.start);
        for (&start, span) in self.spans.range(first..=incoming.retained_end) {
            let old = &self.segments[span.segment];
            let (_, previous) = old.read(store, partition, self.check).await?;
            let start = start.max(incoming.start);
            let end = span.end.min(incoming.retained_end);
            let old_entries = old.window(&previous, start, end)?;
            let incoming_entries = incoming.window(entries, start, end)?;
            if let Some((entry, _)) = incoming_entries
                .iter()
                .zip(old_entries)
                .find(|(a, b)| a != b)
            {
                return Ok(Some(entry.position));
            }
        }
        Ok(None)
    }

    async fn validate_truncation<S: ObjectStore>(
        &self,
        store: &S,
        partition: &str,
        incoming_epoch: Epoch,
        diff: LogPosition,
        tail: &[LogEntry],
    ) -> Result<(), ReplError> {
        for (&start, span) in self.spans.range(self.overlapping_start(diff)..) {
            let old = &self.segments[span.segment];
            let (_, previous) = old.read(store, partition, self.check).await?;
            for entry in old.window(&previous, start.max(diff), span.end)? {
                if old.epoch >= incoming_epoch
                    || entry.epoch >= incoming_epoch
                    || tail.binary_search_by_key(&entry.epoch, |e| e.epoch).is_ok()
                {
                    return Err(ReplError::Codec(format!(
                        "I4 violation in degraded segments: epoch {} cannot truncate entry at pos {} from epoch {} (segment epoch {})",
                        incoming_epoch.0, entry.position.0, entry.epoch.0, old.epoch.0
                    )));
                }
            }
        }
        Ok(())
    }

    pub(super) fn spans(&self) -> impl Iterator<Item = (LogPosition, Span)> + '_ {
        self.spans.iter().map(|(&start, &span)| (start, span))
    }

    pub(super) fn first_copied_position(&self) -> Option<LogPosition> {
        self.spans()
            .find_map(|(start, span)| self.segments[span.segment].copied_only.then_some(start))
    }

    pub(super) fn has_epoch(&self, epoch: Epoch) -> bool {
        self.segments.iter().any(|seg| seg.epoch == epoch)
    }

    pub(super) async fn read_span<S: ObjectStore>(
        &self,
        store: &S,
        partition: &str,
        start: LogPosition,
        span: Span,
    ) -> Result<(Epoch, Vec<LogEntry>), ReplError> {
        let seg = &self.segments[span.segment];
        let (_, mut entries) = seg.read(store, partition, self.check).await?;
        entries.retain(|entry| entry.position >= start && entry.position <= span.end);
        Ok((seg.epoch, entries))
    }
}

async fn discover(
    store: &impl ObjectStore,
    head: &PartitionHead,
    history: &mut DegradedHistory,
    check: StoreCheck,
    through: LogPosition,
) -> Result<Vec<Segment>, ReplError> {
    let mut listing = DegradedListing::new(store, &head.partition_id)?;
    let mut segments = Vec::new();
    while let Some(paths) = listing
        .next(|err| check.store_error(err, LogPosition(0), "degraded segment list failed"))
        .await?
    {
        for path in paths {
            if let Some(segment) =
                Segment::select(store, head, history, &listing.prefix_slash, path, through).await?
            {
                segments.push(segment);
            }
        }
        tokio::task::yield_now().await;
    }
    Ok(segments)
}
