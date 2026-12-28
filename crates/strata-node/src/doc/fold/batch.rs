//! A bounded, sorted overlay of complete committed document log entries.

use std::collections::BTreeMap;

use bytes::Bytes;
use strata_substrate::{Epoch, LogEntry, LogPosition};

use crate::repl::LogRecord;
use crate::sst::{
    MAX_SST_BYTES, SstRecord,
    manifest::{FoldedReplay, ManifestPrefix, SstManifest},
};

use super::FoldError;
use crate::doc::{CommittedMutation, DocLogRecord, DocumentExpiry, DocumentVersion};

const MAX_FOLD_ENTRIES: usize = 65_536;

pub(super) struct FoldBatch {
    prefix: ManifestPrefix,
    last_entry_epoch: Option<Epoch>,
    input_bytes: usize,
    entry_count: usize,
    records: BTreeMap<Bytes, SstRecord>,
}

impl FoldBatch {
    pub(super) fn new(previous: Option<&SstManifest>) -> Self {
        Self::after(previous.map_or(
            ManifestPrefix {
                applied_position: LogPosition(0),
                applied_hlc_us: 0,
                folded_replay: Some(FoldedReplay {
                    applied_epoch: Epoch(0),
                    last_mutation_position: LogPosition(0),
                }),
            },
            SstManifest::prefix,
        ))
    }

    pub(super) fn after(prefix: ManifestPrefix) -> Self {
        Self {
            prefix,
            last_entry_epoch: None,
            input_bytes: 0,
            entry_count: 0,
            records: BTreeMap::new(),
        }
    }

    pub(super) const fn applied(&self) -> LogPosition {
        self.prefix.applied_position
    }

    pub(super) const fn last_entry_epoch(&self) -> Option<Epoch> {
        self.last_entry_epoch
    }

    /// Charges input before decoding so one batch can never split a journal entry.
    pub(super) fn try_apply(&mut self, entry: &LogEntry) -> Result<bool, FoldError> {
        let total = self.input_bytes + entry.payload.len();
        if total > MAX_SST_BYTES || self.entry_count >= MAX_FOLD_ENTRIES {
            return Ok(false);
        }
        if let LogRecord::Data { payload } = LogRecord::decode(&entry.payload)? {
            self.apply_mutations(entry, &DocLogRecord::decode(&payload)?);
        } else if let Some(replay) = &mut self.prefix.folded_replay {
            replay.applied_epoch = entry.epoch;
        }
        self.prefix.applied_position = entry.position;
        self.last_entry_epoch = Some(entry.epoch);
        self.input_bytes = total;
        self.entry_count += 1;
        Ok(true)
    }

    fn apply_mutations(&mut self, entry: &LogEntry, record: &DocLogRecord) {
        let version = DocumentVersion {
            epoch: entry.epoch,
            position: entry.position,
        };
        let timestamp = record.updated_at_micros;
        let hlc = u64::try_from(timestamp).unwrap_or_default();
        if self.prefix.folded_replay.is_some() || hlc >= self.prefix.applied_hlc_us {
            self.prefix.folded_replay = Some(FoldedReplay {
                applied_epoch: entry.epoch,
                last_mutation_position: entry.position,
            });
        }
        self.prefix.applied_hlc_us = self.prefix.applied_hlc_us.max(hlc);
        for (key, effect) in record
            .mutations
            .iter()
            .filter_map(CommittedMutation::effect_with_expiry)
        {
            let (value, expiry) = match effect {
                Some((json, expiry)) => (Some(json.clone()), expiry),
                None => (None, DocumentExpiry::default()),
            };
            self.records.insert(
                key.clone(),
                SstRecord {
                    key: key.clone(),
                    version,
                    updated_at_micros: timestamp,
                    value,
                    expiry,
                },
            );
        }
    }

    pub(super) fn finish(self) -> (ManifestPrefix, impl Iterator<Item = SstRecord>) {
        (self.prefix, self.records.into_values())
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use strata_substrate::{Epoch, LogEntry};

    use crate::doc::DocRecordKind;

    use super::*;

    fn entry(position: u64, epoch: u64, record: &LogRecord) -> LogEntry {
        LogEntry {
            epoch: Epoch(epoch),
            position: LogPosition(position),
            payload: record.encode().unwrap(),
        }
    }

    fn noop(position: u64, epoch: u64, time: i64) -> LogEntry {
        let record = DocLogRecord {
            kind: DocRecordKind::Delete,
            updated_at_micros: time,
            request_fingerprint: 0,
            idempotency_key: Some("retry".to_owned()),
            mutations: vec![CommittedMutation::NoopDelete {
                key: Bytes::from_static(b"a"),
            }],
        };
        entry(
            position,
            epoch,
            &LogRecord::Data {
                payload: record.encode().unwrap(),
            },
        )
    }

    #[test]
    fn replay_metadata_carries_the_last_document_record_across_epoch_barriers() {
        let mut batch = FoldBatch::new(None);
        assert!(batch.try_apply(&noop(1, 1, 17)).unwrap());
        let (prefix, records) = batch.finish();
        assert_eq!(records.count(), 0);
        let mut next = FoldBatch::after(prefix);
        let barrier = entry(2, 2, &LogRecord::Barrier { epoch: Epoch(2) });
        assert!(next.try_apply(&barrier).unwrap());
        let (prefix, _) = next.finish();
        assert_eq!(prefix.applied_position, LogPosition(2));
        assert_eq!(prefix.applied_hlc_us, 17);
        assert_eq!(
            prefix.folded_replay,
            Some(FoldedReplay {
                applied_epoch: Epoch(2),
                last_mutation_position: LogPosition(1),
            })
        );
    }

    #[test]
    fn old_manifest_metadata_needs_a_document_record_at_its_hlc_or_later() {
        let mut batch = FoldBatch::after(ManifestPrefix::new(LogPosition(1), 50));
        assert!(batch.try_apply(&noop(2, 2, 49)).unwrap());
        assert!(batch.prefix.folded_replay.is_none());
        assert_eq!(batch.prefix.applied_hlc_us, 50);
        assert!(batch.try_apply(&noop(3, 2, 50)).unwrap());
        assert_eq!(
            batch.prefix.folded_replay,
            Some(FoldedReplay {
                applied_epoch: Epoch(2),
                last_mutation_position: LogPosition(3),
            })
        );
    }

    #[test]
    fn byte_and_count_limits_leave_the_entire_next_batch_for_the_next_fold() {
        let record = DocLogRecord {
            kind: DocRecordKind::Batch,
            updated_at_micros: 100,
            request_fingerprint: 0,
            idempotency_key: None,
            mutations: [b"a", b"b"]
                .into_iter()
                .map(|key| CommittedMutation::Put {
                    key: Bytes::from_static(key),
                    new_json: Bytes::from_static(b"{}"),
                    previous: None,
                    expiry: DocumentExpiry::default(),
                })
                .collect(),
        };
        let entry = LogEntry {
            epoch: Epoch(1),
            position: LogPosition(1),
            payload: LogRecord::Data {
                payload: record.encode().unwrap(),
            }
            .encode()
            .unwrap(),
        };
        let mut byte_limited = FoldBatch::new(None);
        byte_limited.input_bytes = MAX_SST_BYTES - entry.payload.len() + 1;
        assert!(!byte_limited.try_apply(&entry).unwrap());
        assert_eq!(byte_limited.applied(), LogPosition(0));
        assert!(byte_limited.records.is_empty());

        let mut count_limited = FoldBatch::new(None);
        count_limited.entry_count = MAX_FOLD_ENTRIES;
        assert!(!count_limited.try_apply(&entry).unwrap());
        assert_eq!(count_limited.applied(), LogPosition(0));
        assert!(count_limited.records.is_empty());

        byte_limited.input_bytes -= 1;
        assert!(byte_limited.try_apply(&entry).unwrap());
        assert_eq!(byte_limited.applied(), entry.position);
        assert_eq!(byte_limited.records.len(), 2);
    }
}
