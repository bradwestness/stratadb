//! Zero-overhead, TTL-cached host and process resource telemetry (`CPU`, `RAM`, `Disk`, uptime).
//!
//! Designed to add negligible load to `strata-node`:
//! - **Zero background threads or timers:** metrics refresh lazily only when `/metrics` is scraped.
//! - **2-second snapshot cache:** repeated scrapes within 2 s return the cached snapshot in memory
//!   without any syscalls or `/proc` reads.
//! - **In-memory kernel pseudo-files only:** on Linux reads `/proc/stat`, `/proc/self/stat`,
//!   `/proc/self/status`, `/proc/meminfo` (plus cgroup v2 `memory.max` / `memory.current` when
//!   container-bounded), and on Unix performs one `statvfs` call on the node's local data volume.

use std::fmt::Write as _;
use std::path::PathBuf;
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// Minimum interval between OS stat refreshes to guarantee negligible scrape overhead.
pub const HOST_STATS_CACHE_TTL: Duration = Duration::from_secs(2);

/// Point-in-time host and process resource snapshot.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct HostStatsSnapshot {
    pub uptime_seconds: f64,
    pub cpu_cores: usize,
    pub host_cpu_percent: Option<f64>,
    pub process_cpu_percent: Option<f64>,
    pub process_rss_bytes: Option<u64>,
    pub host_mem_total_bytes: Option<u64>,
    pub host_mem_used_bytes: Option<u64>,
    pub disk_total_bytes: Option<u64>,
    pub disk_available_bytes: Option<u64>,
}

struct CollectorState {
    disk_path: PathBuf,
    last_sample_at: Option<Instant>,
    cached: HostStatsSnapshot,
    #[cfg(target_os = "linux")]
    prev_host_cpu: Option<(u64, u64)>,
    #[cfg(target_os = "linux")]
    prev_proc_cpu: Option<(u64, Instant)>,
}

/// Lazy, TTL-cached host/process resource collector safe to call on every `/metrics` scrape.
pub struct HostStatsCollector {
    started_at: Instant,
    cpu_cores: usize,
    state: Mutex<CollectorState>,
}

impl Default for HostStatsCollector {
    fn default() -> Self {
        Self::new()
    }
}

impl HostStatsCollector {
    /// Creates a new collector primed with an initial CPU baseline so the first scrape is accurate.
    #[must_use]
    pub fn new() -> Self {
        let now = Instant::now();
        let cpu_cores = std::thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get);
        Self {
            started_at: now,
            cpu_cores,
            state: Mutex::new(CollectorState {
                disk_path: PathBuf::from("."),
                last_sample_at: None,
                cached: HostStatsSnapshot {
                    cpu_cores,
                    ..HostStatsSnapshot::default()
                },
                #[cfg(target_os = "linux")]
                prev_host_cpu: linux::read_host_cpu_jiffies(),
                #[cfg(target_os = "linux")]
                prev_proc_cpu: linux::read_proc_cpu_ticks().map(|t| (t, now)),
            }),
        }
    }

    /// Configures the local filesystem path inspected by `statvfs` for disk usage telemetry.
    pub fn set_disk_path(&self, path: PathBuf) {
        if let Ok(mut guard) = self.state.lock() {
            guard.disk_path = path;
            guard.last_sample_at = None;
        }
    }

    /// Returns a cached snapshot (refreshing at most once per [`HOST_STATS_CACHE_TTL`]).
    #[must_use]
    pub fn snapshot(&self) -> HostStatsSnapshot {
        let now = Instant::now();
        let uptime_seconds = self.started_at.elapsed().as_secs_f64();
        let Ok(mut guard) = self.state.lock() else {
            return HostStatsSnapshot {
                uptime_seconds,
                cpu_cores: self.cpu_cores,
                ..HostStatsSnapshot::default()
            };
        };
        if let Some(last) = guard.last_sample_at
            && now.duration_since(last) < HOST_STATS_CACHE_TTL
        {
            let mut snap = guard.cached.clone();
            snap.uptime_seconds = uptime_seconds;
            return snap;
        }
        let fresh = self.sample_now(&mut guard, now, uptime_seconds);
        guard.cached = fresh.clone();
        guard.last_sample_at = Some(now);
        fresh
    }

    fn sample_now(
        &self,
        state: &mut CollectorState,
        now: Instant,
        uptime_seconds: f64,
    ) -> HostStatsSnapshot {
        let (host_cpu_percent, process_cpu_percent, process_rss_bytes, mem_pair) =
            sample_platform_cpu_mem(state, now);
        let (host_mem_total_bytes, host_mem_used_bytes) = match mem_pair {
            Some((total, used)) => (Some(total), Some(used)),
            None => (None, None),
        };
        let (disk_total_bytes, disk_available_bytes) = match sample_disk_bytes(&state.disk_path) {
            Some((total, avail)) => (Some(total), Some(avail)),
            None => (None, None),
        };
        HostStatsSnapshot {
            uptime_seconds,
            cpu_cores: self.cpu_cores,
            host_cpu_percent,
            process_cpu_percent,
            process_rss_bytes,
            host_mem_total_bytes,
            host_mem_used_bytes,
            disk_total_bytes,
            disk_available_bytes,
        }
    }
}

type CpuMemSample = (Option<f64>, Option<f64>, Option<u64>, Option<(u64, u64)>);

#[cfg(target_os = "linux")]
fn sample_platform_cpu_mem(state: &mut CollectorState, now: Instant) -> CpuMemSample {
    let host_cpu = linux::sample_host_cpu(&mut state.prev_host_cpu);
    let proc_cpu = linux::sample_proc_cpu(&mut state.prev_proc_cpu, now);
    let rss = linux::read_proc_rss_bytes();
    let mem = linux::read_memory_total_and_used();
    (host_cpu, proc_cpu, rss, mem)
}

#[cfg(not(target_os = "linux"))]
fn sample_platform_cpu_mem(_state: &mut CollectorState, _now: Instant) -> CpuMemSample {
    (None, None, None, None)
}

#[cfg(unix)]
fn sample_disk_bytes(path: &std::path::Path) -> Option<(u64, u64)> {
    let probe = if path.exists() {
        path
    } else {
        path.parent()
            .filter(|p| p.exists())
            .unwrap_or_else(|| std::path::Path::new("."))
    };
    let stat = rustix::fs::statvfs(probe).ok()?;
    let block = if stat.f_frsize > 0 {
        stat.f_frsize
    } else {
        stat.f_bsize
    };
    let total = stat.f_blocks.saturating_mul(block);
    let avail = stat.f_bavail.saturating_mul(block);
    Some((total, avail))
}

#[cfg(not(unix))]
fn sample_disk_bytes(_path: &std::path::Path) -> Option<(u64, u64)> {
    None
}

/// Appends host and process resource gauges to a Prometheus text exposition buffer.
pub fn render_host_metrics(out: &mut String, node_id: &str, snap: &HostStatsSnapshot) {
    write_gauge(
        out,
        "strata_process_uptime_seconds",
        "Elapsed seconds since this strata-node process started.",
        node_id,
        &format!("{:.3}", snap.uptime_seconds),
    );
    write_gauge(
        out,
        "strata_host_cpu_cores",
        "Logical CPU cores visible to strata-node.",
        node_id,
        &snap.cpu_cores.to_string(),
    );
    if let Some(pct) = snap.host_cpu_percent {
        write_gauge(
            out,
            "strata_host_cpu_percent",
            "Host CPU utilization percentage across all cores (0-100).",
            node_id,
            &format!("{pct:.2}"),
        );
    }
    if let Some(pct) = snap.process_cpu_percent {
        write_gauge(
            out,
            "strata_process_cpu_percent",
            "strata-node process CPU utilization percentage (0-100 per core).",
            node_id,
            &format!("{pct:.2}"),
        );
    }
    if let Some(rss) = snap.process_rss_bytes {
        write_gauge(
            out,
            "strata_process_resident_memory_bytes",
            "Resident set size (VmRSS) of strata-node in bytes.",
            node_id,
            &rss.to_string(),
        );
    }
    if let Some(total) = snap.host_mem_total_bytes {
        write_gauge(
            out,
            "strata_host_memory_total_bytes",
            "Total host or container cgroup memory in bytes.",
            node_id,
            &total.to_string(),
        );
    }
    if let Some(used) = snap.host_mem_used_bytes {
        write_gauge(
            out,
            "strata_host_memory_used_bytes",
            "Used host or container cgroup memory in bytes.",
            node_id,
            &used.to_string(),
        );
    }
    if let Some(total) = snap.disk_total_bytes {
        write_gauge(
            out,
            "strata_host_disk_total_bytes",
            "Total capacity of the local data volume in bytes.",
            node_id,
            &total.to_string(),
        );
    }
    if let Some(avail) = snap.disk_available_bytes {
        write_gauge(
            out,
            "strata_host_disk_available_bytes",
            "Available free space on the local data volume in bytes.",
            node_id,
            &avail.to_string(),
        );
    }
}

fn write_gauge(out: &mut String, name: &str, help: &str, node_id: &str, val: &str) {
    let _ = writeln!(out, "# HELP {name} {help}");
    let _ = writeln!(out, "# TYPE {name} gauge");
    let _ = writeln!(out, "{name}{{node_id=\"{node_id}\"}} {val}");
}

#[cfg(target_os = "linux")]
mod linux {
    use std::fs;
    use std::time::Instant;

    pub(super) fn read_host_cpu_jiffies() -> Option<(u64, u64)> {
        let text = fs::read_to_string("/proc/stat").ok()?;
        let line = text.lines().next()?;
        let mut parts = line.split_whitespace();
        if parts.next()? != "cpu" {
            return None;
        }
        let nums: Vec<u64> = parts.filter_map(|p| p.parse::<u64>().ok()).collect();
        if nums.len() < 4 {
            return None;
        }
        let total: u64 = nums.iter().copied().sum();
        let idle = nums[3].saturating_add(nums.get(4).copied().unwrap_or(0));
        Some((total, idle))
    }

    #[allow(clippy::cast_precision_loss)]
    pub(super) fn sample_host_cpu(prev: &mut Option<(u64, u64)>) -> Option<f64> {
        let cur = read_host_cpu_jiffies()?;
        let pct = match *prev {
            Some((p_total, p_idle)) => {
                let d_total = cur.0.saturating_sub(p_total);
                let d_idle = cur.1.saturating_sub(p_idle);
                if d_total == 0 {
                    0.0
                } else {
                    let busy = d_total.saturating_sub(d_idle) as f64;
                    ((busy / (d_total as f64)) * 100.0).clamp(0.0, 100.0)
                }
            }
            None => 0.0,
        };
        *prev = Some(cur);
        Some(pct)
    }

    pub(super) fn read_proc_cpu_ticks() -> Option<u64> {
        let text = fs::read_to_string("/proc/self/stat").ok()?;
        let close = text.rfind(')')?;
        let rest = text.get(close + 2..)?;
        let fields: Vec<&str> = rest.split_whitespace().collect();
        // Fields after comm+state: index 11 = utime (field 14), index 12 = stime (field 15).
        let utime: u64 = fields.get(11)?.parse().ok()?;
        let stime: u64 = fields.get(12)?.parse().ok()?;
        Some(utime.saturating_add(stime))
    }

    #[allow(clippy::cast_precision_loss)]
    pub(super) fn sample_proc_cpu(prev: &mut Option<(u64, Instant)>, now: Instant) -> Option<f64> {
        let ticks = read_proc_cpu_ticks()?;
        let hz = rustix::param::clock_ticks_per_second().max(1) as f64;
        let pct = match *prev {
            Some((p_ticks, p_at)) => {
                let dt = now.duration_since(p_at).as_secs_f64();
                if dt <= 0.001 {
                    0.0
                } else {
                    let cpu_secs = (ticks.saturating_sub(p_ticks) as f64) / hz;
                    ((cpu_secs / dt) * 100.0).max(0.0)
                }
            }
            None => 0.0,
        };
        *prev = Some((ticks, now));
        Some(pct)
    }

    pub(super) fn read_proc_rss_bytes() -> Option<u64> {
        let text = fs::read_to_string("/proc/self/status").ok()?;
        for line in text.lines() {
            if let Some(rest) = line.strip_prefix("VmRSS:") {
                let kib: u64 = rest.split_whitespace().next()?.parse().ok()?;
                return Some(kib.saturating_mul(1024));
            }
        }
        None
    }

    pub(super) fn read_memory_total_and_used() -> Option<(u64, u64)> {
        let host = read_proc_meminfo();
        if let Some((cg_max, cg_cur)) = read_cgroup_v2_memory() {
            let capped = match host {
                Some((host_total, _)) => cg_max < host_total,
                None => true,
            };
            if capped && cg_max > 0 {
                return Some((cg_max, cg_cur.min(cg_max)));
            }
        }
        host
    }

    fn read_cgroup_v2_memory() -> Option<(u64, u64)> {
        let max_raw = fs::read_to_string("/sys/fs/cgroup/memory.max").ok()?;
        let max_trim = max_raw.trim();
        if max_trim == "max" {
            return None;
        }
        let max_bytes: u64 = max_trim.parse().ok()?;
        let cur_raw = fs::read_to_string("/sys/fs/cgroup/memory.current").ok()?;
        let cur_bytes: u64 = cur_raw.trim().parse().ok()?;
        Some((max_bytes, cur_bytes))
    }

    fn read_proc_meminfo() -> Option<(u64, u64)> {
        let text = fs::read_to_string("/proc/meminfo").ok()?;
        let mut total_kib: Option<u64> = None;
        let mut avail_kib: Option<u64> = None;
        for line in text.lines() {
            if let Some(rest) = line.strip_prefix("MemTotal:") {
                total_kib = rest.split_whitespace().next().and_then(|s| s.parse().ok());
            } else if let Some(rest) = line.strip_prefix("MemAvailable:") {
                avail_kib = rest.split_whitespace().next().and_then(|s| s.parse().ok());
            }
            if total_kib.is_some() && avail_kib.is_some() {
                break;
            }
        }
        let total = total_kib?.saturating_mul(1024);
        let avail = avail_kib.unwrap_or(0).saturating_mul(1024);
        Some((total, total.saturating_sub(avail)))
    }
}
