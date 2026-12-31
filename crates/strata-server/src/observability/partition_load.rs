//! Per-partition sliding-window write-QPS tracker and KEDA host autoscaling metric rendering.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::Mutex as StdMutex;

use crate::grpc::ServerContext;

const WINDOW_MS: u64 = 5_000;
const MAX_TRACKED_PARTITIONS: usize = 4_096;

#[derive(Clone, Debug, Default)]
struct PartitionRateWindow {
    window_start_ms: Option<u64>,
    current_count: u64,
    previous_count: u64,
    hot_since_ms: Option<u64>,
    last_split_at_ms: u64,
    last_seen_ms: u64,
}

impl PartitionRateWindow {
    fn roll(&mut self, now_ms: u64) {
        self.last_seen_ms = self.last_seen_ms.max(now_ms);
        let Some(start_ms) = self.window_start_ms else {
            self.window_start_ms = Some(now_ms);
            return;
        };
        let elapsed = now_ms.saturating_sub(start_ms);
        if elapsed >= WINDOW_MS.saturating_mul(2) {
            self.previous_count = 0;
            self.current_count = 0;
            self.window_start_ms = Some(now_ms);
        } else if elapsed >= WINDOW_MS {
            self.previous_count = self.current_count;
            self.current_count = 0;
            self.window_start_ms = Some(start_ms.saturating_add(WINDOW_MS));
        }
    }

    fn qps(&mut self, now_ms: u64) -> u64 {
        self.roll(now_ms);
        let start_ms = self.window_start_ms.unwrap_or(now_ms);
        let elapsed_ms = now_ms.saturating_sub(start_ms).min(WINDOW_MS);
        let prev_weight = WINDOW_MS.saturating_sub(elapsed_ms);
        // Weighted 5 s sliding window count converted to writes/sec.
        let weighted_prev = self
            .previous_count
            .saturating_mul(prev_weight)
            .checked_div(WINDOW_MS)
            .unwrap_or(0);
        let window_total = self.current_count.saturating_add(weighted_prev);
        window_total.saturating_mul(1_000) / WINDOW_MS
    }
}

/// Bounded per-partition write-rate and auto-split cooldown tracker stored on [`super::ServerMetrics`].
#[derive(Default)]
pub struct PartitionWriteTracker {
    inner: StdMutex<BTreeMap<String, PartitionRateWindow>>,
}

fn ensure_capacity(map: &mut BTreeMap<String, PartitionRateWindow>, partition_id: &str) {
    if map.contains_key(partition_id) || map.len() < MAX_TRACKED_PARTITIONS {
        return;
    }
    if let Some(stalest_key) = map
        .iter()
        .min_by(|(a_id, a_w), (b_id, b_w)| {
            a_w.last_seen_ms
                .cmp(&b_w.last_seen_ms)
                .then_with(|| a_id.cmp(b_id))
        })
        .map(|(k, _)| k.clone())
    {
        map.remove(&stalest_key);
    }
}

impl PartitionWriteTracker {
    /// Records `ops` committed write operations on `partition_id` at monotonic `now_ms`.
    pub fn record_write(&self, partition_id: &str, ops: u64, now_ms: u64) {
        if ops == 0 {
            return;
        }
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        ensure_capacity(&mut guard, partition_id);
        let entry = guard.entry(partition_id.to_owned()).or_default();
        entry.roll(now_ms);
        entry.current_count = entry.current_count.saturating_add(ops);
    }

    /// Evaluates `(write_qps, sustained_hot_ms, last_split_at_ms)` for `partition_id` against
    /// `hot_qps_threshold` at monotonic `now_ms`.
    #[must_use]
    pub fn evaluate_load(
        &self,
        partition_id: &str,
        hot_qps_threshold: u64,
        now_ms: u64,
    ) -> (u64, u64, u64) {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(entry) = guard.get_mut(partition_id) else {
            return (0, 0, 0);
        };
        let qps = entry.qps(now_ms);
        let sustained_ms = if hot_qps_threshold > 0 && qps >= hot_qps_threshold {
            let since = *entry.hot_since_ms.get_or_insert(now_ms);
            now_ms.saturating_sub(since)
        } else {
            entry.hot_since_ms = None;
            0
        };
        (qps, sustained_ms, entry.last_split_at_ms)
    }

    /// Records the monotonic timestamp of a completed split on `partition_id` (and seeds child cooldowns).
    pub fn record_split(&self, partition_id: &str, now_ms: u64) {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        ensure_capacity(&mut guard, partition_id);
        let entry = guard.entry(partition_id.to_owned()).or_default();
        entry.last_split_at_ms = now_ms;
        entry.last_seen_ms = entry.last_seen_ms.max(now_ms);
        entry.hot_since_ms = None;
    }

    /// Removes tracking state for a partition no longer owned locally.
    pub fn evict(&self, partition_id: &str) {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.remove(partition_id);
    }

    /// Captures `(partition_id, write_qps)` for every currently tracked partition at `now_ms`.
    #[must_use]
    pub fn snapshot_qps(&self, now_ms: u64) -> Vec<(String, u64)> {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard
            .iter_mut()
            .map(|(pid, win)| (pid.clone(), win.qps(now_ms)))
            .collect()
    }
}

/// Renders KEDA host-scaling gauges (`strata_owned_partitions`, `strata_partition_write_qps`,
/// and multi-partition `strata_upload_lag_ms`) in Prometheus exposition format.
pub(crate) fn render_host_elasticity_prometheus(out: &mut String, ctx: &ServerContext) {
    let node_id = escape_label(&ctx.node_id);
    let zone = escape_label(&ctx.zone);
    let owned_ids = collect_live_owned_partition_ids(ctx);

    let _ = writeln!(
        out,
        "# HELP strata_owned_partitions Total active partitions currently owned by this node."
    );
    let _ = writeln!(out, "# TYPE strata_owned_partitions gauge");
    let _ = writeln!(
        out,
        "strata_owned_partitions{{node_id=\"{node_id}\",zone=\"{zone}\"}} {}",
        owned_ids.len()
    );

    let sample_ms =
        strata_substrate::Clock::now(strata_substrate::Env::clock(ctx.env.as_ref())).0 / 1_000_000;
    let qps_map: BTreeMap<String, u64> = ctx
        .metrics
        .partition_writes
        .snapshot_qps(sample_ms)
        .into_iter()
        .collect();
    let _ = writeln!(
        out,
        "# HELP strata_partition_write_qps Sliding-window write QPS per hosted partition."
    );
    let _ = writeln!(out, "# TYPE strata_partition_write_qps gauge");
    for pid_raw in &owned_ids {
        let pid = escape_label(pid_raw);
        let qps = qps_map.get(pid_raw).copied().unwrap_or(0);
        let _ = writeln!(
            out,
            "strata_partition_write_qps{{node_id=\"{node_id}\",partition_id=\"{pid}\"}} {qps}"
        );
    }
}

fn collect_live_owned_partition_ids(ctx: &ServerContext) -> Vec<String> {
    let mut ids = Vec::new();
    let has_primary_full = ctx.store.try_read().is_ok_and(|g| g.is_some());
    let has_primary_stateless = ctx.stateless.try_read().is_ok_and(|g| g.is_some());
    if has_primary_full || has_primary_stateless {
        ids.push(ctx.partition_id.clone());
    }
    for part in ctx.partitions.list_all_active_nonblocking() {
        if part.partition_id != ctx.partition_id {
            ids.push(part.partition_id.clone());
        }
    }
    ids
}

fn escape_label(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            c => out.push(c),
        }
    }
    out
}

/// Appends KEDA host-scaling gauges (`strata_owned_partitions`, `strata_partition_write_qps`)
/// to an OTLP JSON metric list.
pub(crate) fn append_host_elasticity_otlp(
    metrics: &mut Vec<serde_json::Value>,
    ctx: &ServerContext,
    now_ns: u64,
) {
    let owned_ids = collect_live_owned_partition_ids(ctx);
    let owned = i64::try_from(owned_ids.len()).unwrap_or(i64::MAX);
    metrics.push(serde_json::json!({
        "name": "strata_owned_partitions",
        "description": "Total active partitions currently owned by this node",
        "gauge": {
            "dataPoints": [{
                "timeUnixNano": now_ns.to_string(),
                "asInt": owned.to_string(),
                "attributes": [
                    { "key": "node_id", "value": { "stringValue": ctx.node_id } },
                    { "key": "zone", "value": { "stringValue": ctx.zone } },
                ],
            }]
        }
    }));

    let sample_ms =
        strata_substrate::Clock::now(strata_substrate::Env::clock(ctx.env.as_ref())).0 / 1_000_000;
    let qps_map: BTreeMap<String, u64> = ctx
        .metrics
        .partition_writes
        .snapshot_qps(sample_ms)
        .into_iter()
        .collect();
    let qps_pts: Vec<serde_json::Value> = owned_ids
        .iter()
        .map(|pid| {
            let qps = i64::try_from(qps_map.get(pid).copied().unwrap_or(0)).unwrap_or(i64::MAX);
            serde_json::json!({
                "timeUnixNano": now_ns.to_string(),
                "asInt": qps.to_string(),
                "attributes": [
                    { "key": "node_id", "value": { "stringValue": ctx.node_id } },
                    { "key": "partition_id", "value": { "stringValue": pid } },
                ],
            })
        })
        .collect();
    metrics.push(serde_json::json!({
        "name": "strata_partition_write_qps",
        "description": "Sliding-window write QPS per hosted partition",
        "gauge": { "dataPoints": qps_pts }
    }));
}
