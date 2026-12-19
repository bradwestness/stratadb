//! A bounded, sorted overlay of complete committed document log entries.

use std::collections::BTreeMap;

use bytes::Bytes;
use strata_substrate::{LogEntry, LogPosition};

use crate::repl::LogRecord;
use crate::sst::{MAX_SST_BYTES, SstRecord, manifest::SstManifest};

use super::FoldError;
use crate::doc::{CommittedMutation, DocLogRecord, DocumentVersion};

const MAX_FOLD_ENTRIES: usize = 65_536;

pub(super) struct FoldBatch {
    applied: LogPosition,
    hlc: u64,
    input_bytes: usize,
    entry_count: usize,
    records: BTreeMap<Bytes, SstRecord>,
}

impl FoldBatch {
    pub(super) fn new(previous: Option<&SstManifest>) -> Self {
        Self::after(
            previous.map_or(LogPosition(0), |base| base.applied_position),
            previous.map_or(0, |base| base.applied_hlc_us),
        )
    }

    pub(super) fn after(applied: LogPosition, hlc: u64) -> Self {
        Self {
            applied,
            hlc,
            input_bytes: 0,
            entry_count: 0,
            records: BTreeMap::new(),
        }
    }

    pub(super) const fn applied(&self) -> LogPosition {
        self.applied
    }

    /// Charges input before decoding so one batch can never split a journal entry.
    pub(super) fn try_apply(&mut self, entry: &LogEntry) -> Result<bool, FoldError> {
        let total = self.input_bytes + entry.payload.len();
        if total > MAX_SST_BYTES || self.entry_count >= MAX_FOLD_ENTRIES {
            return Ok(false);
        }
        if let LogRecord::Data { payload } = LogRecord::decode(&entry.payload)? {
            self.apply_mutations(entry, &DocLogRecord::decode(&payload)?);
        }
        self.applied = entry.position;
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
        self.hlc = self.hlc.max(u64::try_from(timestamp).unwrap_or_default());
        for (key, value) in record
            .mutations
            .iter()
            .filter_map(CommittedMutation::effect)
        {
            self.records.insert(
                key.clone(),
                SstRecord {
                    key: key.clone(),
                    version,
                    updated_at_micros: timestamp,
                    value: value.cloned(),
                },
            );
        }
    }

    pub(super) fn finish(self) -> (LogPosition, u64, impl Iterator<Item = SstRecord>) {
        (self.applied, self.hlc, self.records.into_values())
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use strata_substrate::{Epoch, LogEntry};

    use crate::doc::DocRecordKind;

    use super::*;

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
