//! Bounded in-memory query-metrics sampler and periodic `gen-{g}/advice/` summary writer
//! for `StrataAdmin::GetIndexAdvice` (`specs/formats.md` §5, `specs/client-behavior.md` §4).

use std::collections::BTreeMap;
use std::num::NonZeroU64;
use std::sync::Mutex;

use strata_node::advice::{
    AdviceError, ClauseKind, MAX_ADVICE_JSON_BYTES, NodeAdviceSummary, QueryShapeSample,
    SuggestedField, extract_filter_predicates, format_advice_bucket_utc, normalize_filter_shape,
    write_node_advice_summary,
};
use strata_node::cel::CelProgram;
use strata_node::doc::ScanComponent;
use strata_substrate::ObjectStore;

/// Hard cap on distinct query shapes buffered per flush window to bound node RAM.
const MAX_BUFFERED_SHAPES: usize = 256;

/// Hard per-shape normalized filter length ceiling so oversized filters cannot exhaust
/// [`MAX_ADVICE_JSON_BYTES`] or bloat node RAM.
const MAX_NORMALIZED_FILTER_BYTES: usize = 512;

/// Hard cap on predicate columns retained per buffered shape.
const MAX_PREDICATE_FIELDS_PER_SHAPE: usize = 16;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct ShapeKey {
    namespace: String,
    keyspace: String,
    normalized_filter: String,
    pattern_prefix_depth: usize,
}

#[derive(Clone, Debug)]
struct ShapeAccum {
    predicate_fields: Vec<SuggestedField>,
    observed_scans: u64,
    total_keys_examined: u64,
    total_docs_returned: u64,
}

/// Thread-safe, memory-bounded collector of literal-free scan query shapes on one node.
#[derive(Default)]
pub struct AdviceCollector {
    shapes: Mutex<BTreeMap<ShapeKey, ShapeAccum>>,
}

impl AdviceCollector {
    /// Records one completed `Scan` observation when a CEL filter examined at least one key.
    ///
    /// Strips all literal values via [`normalize_filter_shape`] and [`extract_filter_predicates`]
    /// so user PII/values are never buffered or persisted in advice objects.
    pub fn record_scan(
        &self,
        namespace: &str,
        keyspace: &str,
        filter_cel: Option<&str>,
        pattern_components: &[ScanComponent],
        keys_examined: u64,
        docs_returned: u64,
    ) {
        let Some(expr) = filter_cel else {
            return;
        };
        if keys_examined == 0 || expr.trim().is_empty() {
            return;
        }
        let Ok(prog) = CelProgram::compile(expr) else {
            return;
        };
        let normalized_filter = normalize_filter_shape(prog.ast());
        if normalized_filter.len() > MAX_NORMALIZED_FILTER_BYTES {
            return;
        }
        let predicate_fields: Vec<SuggestedField> = extract_filter_predicates(prog.ast())
            .into_iter()
            .filter_map(|pred| match pred.kind {
                ClauseKind::Equality => Some(SuggestedField {
                    field_path: pred.field_path,
                    is_equality: true,
                    inferred_type: pred.inferred_type,
                }),
                ClauseKind::Range => Some(SuggestedField {
                    field_path: pred.field_path,
                    is_equality: false,
                    inferred_type: pred.inferred_type,
                }),
                ClauseKind::KeyIndex(_) => None,
            })
            .take(MAX_PREDICATE_FIELDS_PER_SHAPE)
            .collect();
        if predicate_fields.is_empty() {
            return;
        }
        let pattern_prefix_depth = pattern_components
            .iter()
            .take_while(|c| matches!(c, ScanComponent::Exact(_)))
            .count();
        let key = ShapeKey {
            namespace: namespace.to_owned(),
            keyspace: keyspace.to_owned(),
            normalized_filter,
            pattern_prefix_depth,
        };
        let mut guard = self
            .shapes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(acc) = guard.get_mut(&key) {
            acc.observed_scans = acc.observed_scans.saturating_add(1);
            acc.total_keys_examined = acc.total_keys_examined.saturating_add(keys_examined);
            acc.total_docs_returned = acc.total_docs_returned.saturating_add(docs_returned);
            return;
        }
        if guard.len() >= MAX_BUFFERED_SHAPES {
            return;
        }
        guard.insert(
            key,
            ShapeAccum {
                predicate_fields,
                observed_scans: 1,
                total_keys_examined: keys_examined,
                total_docs_returned: docs_returned,
            },
        );
    }

    /// Drains buffered query shapes and writes one [`NodeAdviceSummary`] object to `store`.
    ///
    /// Returns `Ok(false)` without writing when no scan shapes were sampled since the last flush.
    pub async fn flush_to_store(
        &self,
        store: &impl ObjectStore,
        generation: NonZeroU64,
        node_id: &str,
        now_ms: u64,
    ) -> Result<bool, AdviceError> {
        let drained = {
            let mut guard = self
                .shapes
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if guard.is_empty() {
                return Ok(false);
            }
            std::mem::take(&mut *guard)
        };
        let mut shapes: Vec<QueryShapeSample> = drained
            .iter()
            .map(|(k, v)| QueryShapeSample {
                namespace: k.namespace.clone(),
                keyspace: k.keyspace.clone(),
                normalized_filter: k.normalized_filter.clone(),
                pattern_prefix_depth: k.pattern_prefix_depth,
                predicate_fields: v.predicate_fields.clone(),
                observed_scans: v.observed_scans,
                total_keys_examined: v.total_keys_examined,
                total_docs_returned: v.total_docs_returned,
            })
            .collect();
        shapes.sort_by(|a, b| {
            let waste_a = a.total_keys_examined.saturating_sub(a.total_docs_returned);
            let waste_b = b.total_keys_examined.saturating_sub(b.total_docs_returned);
            waste_b
                .cmp(&waste_a)
                .then_with(|| b.observed_scans.cmp(&a.observed_scans))
                .then_with(|| a.namespace.cmp(&b.namespace))
                .then_with(|| a.keyspace.cmp(&b.keyspace))
                .then_with(|| a.normalized_filter.cmp(&b.normalized_filter))
        });
        let mut summary = NodeAdviceSummary {
            generation,
            node_id: node_id.to_owned(),
            bucket_utc: format_advice_bucket_utc(now_ms),
            captured_at_ms: now_ms,
            shapes,
        };
        trim_summary_to_budget(&mut summary);
        if summary.shapes.is_empty() {
            return Ok(false);
        }
        match write_node_advice_summary(store, &summary).await {
            Ok(written) => Ok(written),
            Err(err) => {
                // Only re-merge unsent shapes on transient object-store errors; permanent
                // validation/serialization errors must not self-poison future flushes.
                if matches!(err, AdviceError::Store(_)) {
                    self.remerge_drained(drained);
                }
                Err(err)
            }
        }
    }

    fn remerge_drained(&self, drained: BTreeMap<ShapeKey, ShapeAccum>) {
        let mut guard = self
            .shapes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for (k, v) in drained {
            if let Some(acc) = guard.get_mut(&k) {
                acc.observed_scans = acc.observed_scans.saturating_add(v.observed_scans);
                acc.total_keys_examined = acc
                    .total_keys_examined
                    .saturating_add(v.total_keys_examined);
                acc.total_docs_returned = acc
                    .total_docs_returned
                    .saturating_add(v.total_docs_returned);
            } else if guard.len() < MAX_BUFFERED_SHAPES {
                guard.insert(k, v);
            }
        }
    }
}

fn trim_summary_to_budget(summary: &mut NodeAdviceSummary) {
    while !summary.shapes.is_empty() {
        let fits =
            serde_json::to_vec(summary).is_ok_and(|bytes| bytes.len() <= MAX_ADVICE_JSON_BYTES);
        if fits {
            break;
        }
        summary.shapes.pop();
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;

    use strata_node::doc::ScanComponent;
    use strata_substrate::memory::MemoryObjectStore;

    use super::{AdviceCollector, MAX_NORMALIZED_FILTER_BYTES};

    #[tokio::test]
    async fn large_filters_stay_within_budget_and_never_self_poison_flush() {
        let collector = AdviceCollector::default();
        let store = MemoryObjectStore::default();

        // Oversized normalized filters (> MAX_NORMALIZED_FILTER_BYTES) are skipped.
        let huge_terms: Vec<String> = (0..40)
            .map(|i| format!(r#"doc.field_long_name_{i:02} == "val_{i}""#))
            .collect();
        let huge_cel = huge_terms.join(" && ");
        assert!(huge_cel.len() > MAX_NORMALIZED_FILTER_BYTES);
        collector.record_scan("ns", "ks", Some(&huge_cel), &[ScanComponent::Any], 500, 1);

        // Many distinct ~400-byte filters stay bounded and flush cleanly within 256 KiB.
        for i in 0..200 {
            let terms: Vec<String> = (0..8)
                .map(|j| format!(r#"doc.col_{i:03}_sub_{j} == "v""#))
                .collect();
            let cel = terms.join(" && ");
            collector.record_scan("ns", "ks", Some(&cel), &[ScanComponent::Any], 100 + i, 1);
        }

        let written = collector
            .flush_to_store(&store, NonZeroU64::MIN, "node-a", 1_700_000_000_000)
            .await
            .expect("flush must fit within MAX_ADVICE_JSON_BYTES");
        assert!(written);

        // Second flush finds empty buffer (not poisoned/re-buffered).
        let second = collector
            .flush_to_store(&store, NonZeroU64::MIN, "node-a", 1_700_000_060_000)
            .await
            .expect("second flush");
        assert!(!second);
    }
}
