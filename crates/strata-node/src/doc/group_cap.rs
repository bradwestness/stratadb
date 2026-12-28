//! Per-transaction-group size cap enforcement (`max_group_bytes`, `specs/formats.md` §5).

use std::collections::BTreeMap;

use bytes::Bytes;
use strata_keys::{decode_tuple, exclusive_prefix_end, group_prefix_bytes};
use strata_substrate::Env;

use super::error::DocError;
use super::lookup::bound_staging;
use super::record::{CommittedMutation, DocLogRecord};
use super::store::PartitionDocumentStore;

impl PartitionDocumentStore {
    /// Enforces `config.max_group_bytes` when both `group_depth >= 1` and `max_group_bytes` are
    /// configured.
    ///
    /// Measures live (non-expired, non-tombstoned) bytes across both the memtable overlay and
    /// immutable SST base within the target transaction group, then checks the post-mutation
    /// group byte total. Shrinking mutations and deletes are always permitted so an over-cap
    /// group can be reduced cleanly.
    pub(super) async fn enforce_group_cap<E: Env>(
        &self,
        env: &E,
        record: &DocLogRecord,
    ) -> Result<(), DocError> {
        let (Some(limit), Some(depth)) = (self.config.max_group_bytes, self.config.group_depth)
        else {
            return Ok(());
        };
        if depth == 0 {
            return Ok(());
        }
        let effects: BTreeMap<&Bytes, Option<&Bytes>> = record
            .mutations
            .iter()
            .filter_map(CommittedMutation::effect_with_expiry)
            .map(|(key, val)| (key, val.map(|(json, _)| json)))
            .collect();
        if !effects.values().any(Option::is_some) {
            return Ok(());
        }
        let Some((first_key, _)) = effects.first_key_value() else {
            return Ok(());
        };
        let tuple = decode_tuple(first_key)?;
        let group_prefix = group_prefix_bytes(&tuple.0, depth)?;
        let group_end = exclusive_prefix_end(&tuple.0[..depth])?;
        let now_us = self.effective_expiry_now_us(env);

        let group_docs = bound_staging(
            env.clock(),
            self.state.has_base(),
            self.measure_live_group_docs(&group_prefix, &group_end, now_us),
        )
        .await?;

        let current_bytes: u64 = group_docs.values().copied().sum();
        let mut next_bytes = current_bytes;
        for (key, new_val) in effects {
            if let Some(&old_bytes) = group_docs.get(key.as_ref()) {
                next_bytes = next_bytes.saturating_sub(old_bytes);
            }
            if let Some(new_json) = new_val {
                let doc_bytes = (key.len() as u64).saturating_add(new_json.len() as u64);
                next_bytes = next_bytes.saturating_add(doc_bytes);
            }
        }
        if next_bytes > limit && next_bytes > current_bytes {
            return Err(DocError::GroupSizeLimitExceeded {
                group_prefix,
                limit,
                actual: next_bytes,
            });
        }
        Ok(())
    }

    async fn measure_live_group_docs(
        &self,
        group_prefix: &Bytes,
        group_end: &Bytes,
        now_us: u64,
    ) -> Result<BTreeMap<Bytes, u64>, DocError> {
        let mut live_sizes = BTreeMap::new();
        let base_rows = self.state.scan_base_range(group_prefix, group_end).await?;
        let tombstones = self.state.tombstones();
        for (key, rec) in base_rows {
            if tombstones.contains_key(&key) {
                continue;
            }
            if let Some(val) = rec.value
                && !rec.expiry.is_expired(now_us)
            {
                let size = (key.len() as u64).saturating_add(val.len() as u64);
                live_sizes.insert(key, size);
            }
        }
        let range = group_prefix.clone()..group_end.clone();
        for (key, doc) in self.state.live_documents().range(range) {
            if doc.is_expired(now_us) {
                live_sizes.remove(key);
            } else {
                let size = (key.len() as u64).saturating_add(doc.json.len() as u64);
                live_sizes.insert(key.clone(), size);
            }
        }
        Ok(live_sizes)
    }
}
