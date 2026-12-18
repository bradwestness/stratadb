//! Resolves archive overlap using segment references. Decoded payloads are
//! limited to the incoming segment and one overlapping segment.

use std::collections::BTreeMap;

use strata_substrate::{
    Epoch, LogEntry, LogPosition, ObjectMeta, ObjectPath, ObjectStore, VersionToken,
};

use crate::coord::PartitionHead;

use super::super::degraded::{
    DegradedHistory, parse_degraded_segment_path, validate_degraded_segment,
};
use super::super::error::ReplError;
use super::super::rpc::{DegradedSegment, MAX_REPL_RPC_BYTES, decode_rpc};

struct Segment {
    path: ObjectPath,
    read_token: Option<VersionToken>,
    epoch: Epoch,
    start: LogPosition,
    end: LogPosition,
    retained_end: LogPosition,
}

impl Segment {
    async fn read<S: ObjectStore>(
        &self,
        store: &S,
        partition: &str,
    ) -> Result<(VersionToken, Vec<LogEntry>), ReplError> {
        let path = &self.path;
        let obj = store
            .get(path, Some(0..(MAX_REPL_RPC_BYTES as u64 + 1)))
            .await
            .map_err(|err| ReplError::QuorumFailed {
                position: self.end,
                reason: format!("degraded segment read failed for {path}: {err}"),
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
    spans: BTreeMap<LogPosition, Span>,
}

impl Archive {
    pub(super) async fn load<S: ObjectStore>(
        store: &S,
        head: &PartitionHead,
        prefix: &str,
        listed: Vec<ObjectMeta>,
    ) -> Result<Self, ReplError> {
        let mut segments = Vec::new();
        let mut history = DegradedHistory::default();
        for object in listed {
            let (epoch, start, end) = parse_degraded_segment_path(prefix, &object.path)?;
            if epoch > head.epoch {
                return Err(ReplError::Fenced {
                    promised_epoch: epoch,
                });
            }
            let Some(retained_end) = history
                .retained_end(store, head, epoch, end)
                .await?
                .filter(|&limit| limit >= start)
            else {
                continue;
            };
            segments.push(Segment {
                path: object.path,
                read_token: None,
                epoch,
                start,
                end,
                retained_end,
            });
        }
        segments.sort_by_key(|s| (s.epoch, s.start, s.end));
        let mut archive = Self {
            segments,
            spans: BTreeMap::new(),
        };
        if archive.has_epoch(head.epoch) && !head.degraded {
            return Err(ReplError::Codec(format!(
                "unexpected degraded segment for non-degraded epoch {}",
                head.epoch.0
            )));
        }
        for index in 0..archive.segments.len() {
            archive.merge(store, &head.partition_id, index).await?;
        }
        Ok(archive)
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
        partition: &str,
        index: usize,
    ) -> Result<(), ReplError> {
        let (token, entries) = self.segments[index].read(store, partition).await?;
        // A provider may expose more version fields on a GET than on a LIST.
        self.segments[index].read_token = Some(token);
        let incoming = &self.segments[index];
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
            let (_, previous) = old.read(store, partition).await?;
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
            let (_, previous) = old.read(store, partition).await?;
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

    pub(super) fn has_epoch(&self, epoch: Epoch) -> bool {
        self.segments.last().is_some_and(|seg| seg.epoch == epoch)
    }

    pub(super) async fn read_span<S: ObjectStore>(
        &self,
        store: &S,
        partition: &str,
        start: LogPosition,
        span: Span,
    ) -> Result<(Epoch, Vec<LogEntry>), ReplError> {
        let seg = &self.segments[span.segment];
        let (_, mut entries) = seg.read(store, partition).await?;
        entries.retain(|entry| entry.position >= start && entry.position <= span.end);
        Ok((seg.epoch, entries))
    }
}
