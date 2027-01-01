//! Bounded log-linear latency histogram, throughput reporting, and Prometheus `/metrics` scraping.

use std::fmt::Write as _;
use std::time::Duration;

use serde::{Deserialize, Serialize};

/// Number of sub-buckets per power-of-two decade (64 -> <= 1.56% relative error).
const SUB_BUCKETS: usize = 64;
const SUB_SHIFT: u32 = 6;
/// Covers latencies from 0 us up to ~2^32 us (~4,294 seconds) in fixed O(1) memory (~17 KiB).
const MAX_EXPONENT: usize = 27;
const TOTAL_BUCKETS: usize = SUB_BUCKETS * (MAX_EXPONENT + 1);

/// Fixed-memory log-linear latency histogram (in microseconds) safe for multi-hour soak tests.
#[derive(Clone, Debug)]
pub struct LatencyHistogram {
    counts: Vec<u64>,
    total: u64,
    sum_us: u128,
    min_us: u64,
    max_us: u64,
}

impl Default for LatencyHistogram {
    fn default() -> Self {
        Self::new()
    }
}

impl LatencyHistogram {
    /// Creates an empty fixed-size latency histogram.
    #[must_use]
    pub fn new() -> Self {
        Self {
            counts: vec![0; TOTAL_BUCKETS],
            total: 0,
            sum_us: 0,
            min_us: u64::MAX,
            max_us: 0,
        }
    }

    /// Records one observed latency sample in microseconds.
    pub fn record_us(&mut self, value_us: u64) {
        let idx = bucket_index(value_us);
        self.counts[idx] = self.counts[idx].saturating_add(1);
        self.total = self.total.saturating_add(1);
        self.sum_us = self.sum_us.saturating_add(u128::from(value_us));
        if value_us < self.min_us {
            self.min_us = value_us;
        }
        if value_us > self.max_us {
            self.max_us = value_us;
        }
    }

    /// Records one [`Duration`] sample.
    pub fn record(&mut self, dur: Duration) {
        let us = u64::try_from(dur.as_micros()).unwrap_or(u64::MAX);
        self.record_us(us);
    }

    /// Merges another histogram into `self`.
    pub fn merge(&mut self, other: &Self) {
        if other.total == 0 {
            return;
        }
        for (dst, src) in self.counts.iter_mut().zip(other.counts.iter()) {
            *dst = dst.saturating_add(*src);
        }
        self.total = self.total.saturating_add(other.total);
        self.sum_us = self.sum_us.saturating_add(other.sum_us);
        self.min_us = self.min_us.min(other.min_us);
        self.max_us = self.max_us.max(other.max_us);
    }

    /// Returns the number of recorded samples.
    #[must_use]
    pub const fn count(&self) -> u64 {
        self.total
    }

    /// Returns the approximate percentile value (`0.0..=100.0`) in microseconds.
    #[must_use]
    #[allow(
        clippy::cast_precision_loss,
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss
    )]
    pub fn percentile_us(&self, pct: f64) -> u64 {
        if self.total == 0 {
            return 0;
        }
        let clamped = pct.clamp(0.0, 100.0);
        let rank = ((clamped / 100.0) * (self.total as f64)).ceil().max(1.0) as u64;
        let mut seen = 0_u64;
        for (idx, &cnt) in self.counts.iter().enumerate() {
            if cnt == 0 {
                continue;
            }
            seen = seen.saturating_add(cnt);
            if seen >= rank {
                return bucket_upper_us(idx).min(self.max_us);
            }
        }
        self.max_us
    }

    /// Summarizes recorded latencies, error count, and wall elapsed time into a [`OpStats`].
    #[must_use]
    #[allow(clippy::cast_precision_loss)]
    pub fn summarize(&self, name: impl Into<String>, errors: u64, elapsed: Duration) -> OpStats {
        let secs = elapsed.as_secs_f64().max(1e-6);
        let mean_us = if self.total == 0 {
            0.0
        } else {
            (self.sum_us as f64) / (self.total as f64)
        };
        OpStats {
            name: name.into(),
            ok_ops: self.total,
            error_ops: errors,
            ops_per_sec: (self.total as f64) / secs,
            min_us: if self.total == 0 { 0 } else { self.min_us },
            p50_us: self.percentile_us(50.0),
            p95_us: self.percentile_us(95.0),
            p99_us: self.percentile_us(99.0),
            p999_us: self.percentile_us(99.9),
            max_us: self.max_us,
            mean_us,
        }
    }
}

fn bucket_index(value_us: u64) -> usize {
    if value_us < (SUB_BUCKETS as u64) {
        return usize::try_from(value_us).unwrap_or(0);
    }
    let msb = value_us.ilog2();
    let exp = (msb - SUB_SHIFT) as usize;
    if exp >= MAX_EXPONENT {
        return TOTAL_BUCKETS - 1;
    }
    let sub =
        usize::try_from((value_us >> (msb - SUB_SHIFT)) & ((SUB_BUCKETS as u64) - 1)).unwrap_or(0);
    (exp + 1) * SUB_BUCKETS + sub
}

fn bucket_upper_us(idx: usize) -> u64 {
    if idx < SUB_BUCKETS {
        return idx as u64;
    }
    let exp = (idx / SUB_BUCKETS) - 1;
    let sub = (idx % SUB_BUCKETS) as u64;
    let base = (SUB_BUCKETS as u64 + sub) << exp;
    base.saturating_add((1_u64 << exp).saturating_sub(1))
}

/// Aggregated throughput and percentile latency summary for one operation class.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct OpStats {
    pub name: String,
    pub ok_ops: u64,
    pub error_ops: u64,
    pub ops_per_sec: f64,
    pub min_us: u64,
    pub p50_us: u64,
    pub p95_us: u64,
    pub p99_us: u64,
    pub p999_us: u64,
    pub max_us: u64,
    pub mean_us: f64,
}

/// Full structured report emitted by `strata-bench`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct BenchReport {
    pub workload: String,
    pub elapsed_secs: f64,
    pub operations: Vec<OpStats>,
    pub server_metrics_before: Option<ServerMetricsSnapshot>,
    pub server_metrics_after: Option<ServerMetricsSnapshot>,
    pub notes: Vec<String>,
}

/// Selected Prometheus gauges scraped from `strata-node`'s HTTP `/metrics` endpoint.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ServerMetricsSnapshot {
    pub memtable_bytes: Option<u64>,
    pub retained_journal_bytes: Option<u64>,
    pub upload_lag_ms: Option<u64>,
    pub in_flight_rpcs: Option<u64>,
}

impl BenchReport {
    /// Formats a clean fixed-width table suitable for terminal output.
    #[must_use]
    pub fn render_table(&self) -> String {
        let mut out = String::new();
        let _ = writeln!(
            out,
            "\n=== strata-bench: {} (elapsed: {:.2}s) ===",
            self.workload, self.elapsed_secs
        );
        let _ = writeln!(
            out,
            "{:<18} {:>9} {:>7} {:>10} {:>9} {:>9} {:>9} {:>9} {:>9}",
            "OP", "OK", "ERR", "OPS/S", "P50(ms)", "P95(ms)", "P99(ms)", "P99.9", "MAX(ms)"
        );
        let _ = writeln!(out, "{}", "-".repeat(97));
        for op in &self.operations {
            let _ = writeln!(
                out,
                "{:<18} {:>9} {:>7} {:>10.1} {:>9.2} {:>9.2} {:>9.2} {:>9.2} {:>9.2}",
                op.name,
                op.ok_ops,
                op.error_ops,
                op.ops_per_sec,
                us_to_ms(op.p50_us),
                us_to_ms(op.p95_us),
                us_to_ms(op.p99_us),
                us_to_ms(op.p999_us),
                us_to_ms(op.max_us),
            );
        }
        if let Some(after) = &self.server_metrics_after {
            let _ = writeln!(
                out,
                "server /metrics (after): memtable_bytes={:?} retained_journal_bytes={:?} upload_lag_ms={:?} in_flight_rpcs={:?}",
                after.memtable_bytes,
                after.retained_journal_bytes,
                after.upload_lag_ms,
                after.in_flight_rpcs
            );
        }
        for note in &self.notes {
            let _ = writeln!(out, "note: {note}");
        }
        out
    }
}

#[allow(clippy::cast_precision_loss)]
fn us_to_ms(us: u64) -> f64 {
    (us as f64) / 1_000.0
}

/// Scrapes `GET <metrics_url>` (e.g. `http://127.0.0.1:8080/metrics`) for StrataDB server gauges.
pub async fn scrape_server_metrics(metrics_url: &str) -> Option<ServerMetricsSnapshot> {
    scrape_server_metrics_with_tls(metrics_url, None).await
}

/// Scrapes `GET <metrics_url>` with optional custom CA / mTLS client identity.
pub async fn scrape_server_metrics_with_tls(
    metrics_url: &str,
    tls: Option<&stratadb_client::ClientTlsConfig>,
) -> Option<ServerMetricsSnapshot> {
    strata_server::security::ensure_crypto_provider();
    let mut builder = reqwest::Client::builder().timeout(Duration::from_secs(2));
    if let Some(cfg) = tls {
        if let Some(ca_pem) = &cfg.ca_cert_pem {
            let certs = reqwest::Certificate::from_pem_bundle(ca_pem).ok()?;
            for cert in certs {
                builder = builder.add_root_certificate(cert);
            }
        }
        if let (Some(cert_pem), Some(key_pem)) = (&cfg.client_cert_pem, &cfg.client_key_pem) {
            let mut combined = cert_pem.clone();
            if !combined.ends_with(b"\n") {
                combined.push(b'\n');
            }
            combined.extend_from_slice(key_pem);
            let identity = reqwest::Identity::from_pem(&combined).ok()?;
            builder = builder.identity(identity);
        }
    }
    let client = builder.build().ok()?;
    let body = client
        .get(metrics_url)
        .send()
        .await
        .ok()?
        .text()
        .await
        .ok()?;
    Some(parse_prometheus_gauges(&body))
}

/// Parses StrataDB Prometheus text gauges into a [`ServerMetricsSnapshot`].
#[must_use]
pub fn parse_prometheus_gauges(body: &str) -> ServerMetricsSnapshot {
    let mut snap = ServerMetricsSnapshot::default();
    for line in body.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let mut parts = trimmed.split_whitespace();
        let (Some(metric), Some(raw_val)) = (parts.next(), parts.next()) else {
            continue;
        };
        let Ok(val) = raw_val.parse::<f64>() else {
            continue;
        };
        #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
        let int_val = val.max(0.0) as u64;
        if metric.contains("memtable_bytes") {
            snap.memtable_bytes = Some(int_val);
        } else if metric.contains("retained_journal_bytes") {
            snap.retained_journal_bytes = Some(int_val);
        } else if metric.contains("upload_lag_ms") {
            snap.upload_lag_ms = Some(int_val);
        } else if metric.contains("in_flight_rpcs") {
            snap.in_flight_rpcs = Some(int_val);
        }
    }
    snap
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn histogram_computes_accurate_percentiles_and_merges() {
        let mut a = LatencyHistogram::new();
        let mut b = LatencyHistogram::new();
        for v in 1..=500 {
            a.record_us(v * 10);
        }
        for v in 501..=1000 {
            b.record_us(v * 10);
        }
        a.merge(&b);
        assert_eq!(a.count(), 1000);
        let p50 = a.percentile_us(50.0);
        let p99 = a.percentile_us(99.0);
        assert!((4_900..=5_200).contains(&p50), "p50={p50}");
        assert!((9_800..=10_000).contains(&p99), "p99={p99}");
        assert_eq!(a.percentile_us(100.0), 10_000);
    }

    #[test]
    fn parses_prometheus_server_gauges() {
        let sample = "\
# HELP strata_memtable_bytes Current memtable bytes
strata_memtable_bytes 65536
strata_retained_journal_bytes 1048576
strata_upload_lag_ms 12
strata_in_flight_rpcs 4
";
        let snap = parse_prometheus_gauges(sample);
        assert_eq!(snap.memtable_bytes, Some(65_536));
        assert_eq!(snap.retained_journal_bytes, Some(1_048_576));
        assert_eq!(snap.upload_lag_ms, Some(12));
        assert_eq!(snap.in_flight_rpcs, Some(4));
    }
}
