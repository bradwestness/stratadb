//! Range scans with block telemetry and binary-searched `seek_ge` primitives over SST bases.

use std::collections::BTreeMap;

use bytes::Bytes;
use strata_substrate::ObjectStore;

use super::{BaseSnapshot, block_overlaps_range, key_in_range, table_overlaps_range};
use crate::sst::{SstReader, SstRecord, SstStoreError};

/// Block-read and seek telemetry collected during an SST range scan or skip-scan seek.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SstScanStats {
    pub blocks_read: u64,
    pub seeks: u64,
}

impl<S: ObjectStore> BaseSnapshot<'_, S> {
    /// Scans all latest records (including tombstones) within `[start, end)` and reports
    /// exact SST block-read statistics.
    pub(crate) async fn scan_range_with_stats(
        &self,
        start: &[u8],
        end: &[u8],
    ) -> Result<(BTreeMap<Bytes, SstRecord>, SstScanStats), SstStoreError> {
        let Some(manifest) = &self.manifest else {
            return Ok((BTreeMap::new(), SstScanStats::default()));
        };
        let tables = self.table_reader();
        let mut merged: BTreeMap<Bytes, SstRecord> = BTreeMap::new();
        let mut stats = SstScanStats {
            blocks_read: 0,
            seeks: 1,
        };
        for table in manifest.levels.iter().flatten() {
            if !table_overlaps_range(table, start, end) {
                continue;
            }
            let reader = Self::open_at_prefix(&tables, manifest, table).await?;
            for block in 0..reader.block_count() {
                if !block_overlaps_range(&reader, block, start, end) {
                    continue;
                }
                stats.blocks_read += 1;
                for record in reader.read_block(block)?.into_iter().flatten() {
                    if !key_in_range(&record.key, start, end) {
                        continue;
                    }
                    let replace = merged
                        .get(&record.key)
                        .is_none_or(|prev| record.version > prev.version);
                    if replace {
                        merged.insert(Bytes::copy_from_slice(&record.key), owned_record(&record));
                    }
                }
            }
        }
        Ok((merged, stats))
    }

    /// Seeks to the smallest key `>= seek_key` (and `< end` when `end` is non-empty) across
    /// all SST levels, reading at most one data block per overlapping SST table via binary
    /// search over each table's block index.
    pub(crate) async fn seek_ge(
        &self,
        seek_key: &[u8],
        end: &[u8],
    ) -> Result<(Option<SstRecord>, SstScanStats), SstStoreError> {
        let Some(manifest) = &self.manifest else {
            return Ok((None, SstScanStats::default()));
        };
        let tables = self.table_reader();
        let mut stats = SstScanStats {
            blocks_read: 0,
            seeks: 1,
        };
        let mut best: Option<SstRecord> = None;
        for table in manifest.levels.iter().flatten() {
            if !table_overlaps_range(table, seek_key, end) {
                continue;
            }
            if let Some(ref cur_best) = best
                && table.min_key.as_ref() > cur_best.key.as_ref()
            {
                continue;
            }
            let reader = Self::open_at_prefix(&tables, manifest, table).await?;
            if let Some(candidate) = seek_table_ge(&reader, seek_key, end, &mut stats)? {
                update_best(&mut best, candidate);
            }
        }
        Ok((best, stats))
    }
}

fn seek_table_ge(
    reader: &SstReader,
    seek_key: &[u8],
    end: &[u8],
    stats: &mut SstScanStats,
) -> Result<Option<SstRecord>, SstStoreError> {
    let block_count = reader.block_count();
    let mut lo = 0usize;
    let mut hi = block_count;
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let max_key = reader.block_keys(mid).map_or(&[][..], |r| *r.end());
        if max_key < seek_key {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    if lo >= block_count {
        return Ok(None);
    }
    if let Some(bounds) = reader.block_keys(lo)
        && !end.is_empty()
        && *bounds.start() >= end
    {
        return Ok(None);
    }
    stats.blocks_read += 1;
    for record in reader.read_block(lo)?.into_iter().flatten() {
        if record.key.as_ref() < seek_key {
            continue;
        }
        if !end.is_empty() && record.key.as_ref() >= end {
            return Ok(None);
        }
        return Ok(Some(owned_record(&record)));
    }
    Ok(None)
}

fn update_best(best: &mut Option<SstRecord>, candidate: SstRecord) {
    let replace = match best {
        None => true,
        Some(cur) => match candidate.key.cmp(&cur.key) {
            std::cmp::Ordering::Less => true,
            std::cmp::Ordering::Equal => candidate.version > cur.version,
            std::cmp::Ordering::Greater => false,
        },
    };
    if replace {
        *best = Some(candidate);
    }
}

fn owned_record(record: &SstRecord) -> SstRecord {
    SstRecord {
        key: Bytes::copy_from_slice(&record.key),
        value: record.value.as_ref().map(|v| Bytes::copy_from_slice(v)),
        ..record.clone()
    }
}
